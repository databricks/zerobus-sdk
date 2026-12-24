//! Non-consuming snapshots and Arrow exporter callbacks.

use crate::arrow::{validate_arrow_stream_ptr, CArrowStream};
use crate::common::*;
use databricks_zerobus_ingest_sdk::{
    ReconnectReason, StatsExporter, StreamStat, StreamStats, ZerobusError, ZerobusResult,
};
use once_cell::sync::Lazy;
use std::collections::HashMap;
use std::ffi::{c_char, c_void};
use std::mem::{offset_of, size_of};
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::UNIX_EPOCH;

/// Called exactly once when no further callbacks can use the context.
pub type TelemetryFreeCallback = extern "C" fn(user_data: *mut c_void);

pub(crate) struct ContextOwner {
    pub(crate) data: *mut c_void,
    pub(crate) free: Option<TelemetryFreeCallback>,
}

// SAFETY: Registration requires context access and destruction to be thread-safe.
// Rust only passes the pointer back to its owner.
unsafe impl Send for ContextOwner {}
unsafe impl Sync for ContextOwner {}

impl Drop for ContextOwner {
    fn drop(&mut self) {
        if let Some(free) = self.free {
            free(self.data);
        }
    }
}

/// Per-stream snapshot. Set struct_size to sizeof(CStreamStats) before calling.
/// Independent reads can reflect slightly different moments. A snapshot does
/// not clear the last error or drain records. Release last_error_message with
/// zerobus_free_error_message before reusing the output.
#[repr(C)]
#[derive(Default)]
pub struct CStreamStats {
    pub struct_size: usize,
    pub records_in_flight: u64,
    /// -1 until the first fully acknowledged offset.
    pub last_acked_offset: i64,
    pub reconnects: u64,
    /// NULL until an error has been recorded. Other error fields apply only
    /// when non-NULL. The message is UTF-8 and the caller owns it.
    pub last_error_message: *mut c_char,
    pub last_error_timestamp_ms: u64,
    pub last_error_code: i32,
    /// Standard gRPC status or -1 if unavailable.
    pub last_error_grpc_code: i32,
    /// Server retry hint in milliseconds or -1 if absent.
    pub last_error_retry_delay_ms: i64,
    pub last_error_is_retryable: bool,
}

const STATS_MIN_SIZE: usize = offset_of!(CStreamStats, last_error_is_retryable) + size_of::<bool>();

pub(crate) fn write_stats(out: *mut CStreamStats, stats: StreamStats) -> bool {
    // SAFETY: the caller supplies a writable, sized output. Check it before
    // allocating an owned error message, so a failed write cannot leak it.
    if out.is_null()
        || !(STATS_MIN_SIZE..=MAX_STRUCT_SIZE).contains(&unsafe { out.cast::<usize>().read() })
    {
        return false;
    }
    let mut value = CStreamStats {
        records_in_flight: stats.records_in_flight,
        last_acked_offset: stats.last_acked_offset.unwrap_or(-1),
        reconnects: stats.reconnects,
        last_error_grpc_code: -1,
        last_error_retry_delay_ms: -1,
        ..Default::default()
    };
    if let Some(last) = stats.last_error {
        value.last_error_timestamp_ms = last
            .timestamp
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);
        value.last_error_retry_delay_ms = last
            .retry_delay()
            .map_or(-1, |delay| delay.as_millis().try_into().unwrap_or(i64::MAX));
        let result = CResult::error(last.error);
        value.last_error_message = result.error_message;
        value.last_error_code = result.error_code;
        value.last_error_grpc_code = result.grpc_code;
        value.last_error_is_retryable = result.is_retryable;
    }
    // SAFETY: the size check above covers the complete mandatory prefix.
    unsafe { write_sized_struct(out, STATS_MIN_SIZE, STATS_MIN_SIZE, &value) }
}

/// Reads stats from a live gRPC stream handle, including after close.
/// Returns false for NULL, undersized or larger than 4096-byte output. Keep the stream alive
/// throughout the call. The caller owns out->last_error_message.
#[no_mangle]
pub extern "C" fn zerobus_stream_stats(
    stream: *mut CZerobusStream,
    out: *mut CStreamStats,
) -> bool {
    ffi_guard(ptr::null_mut(), false, || {
        if validate_stream_ptr(stream).is_err() {
            return false;
        }
        // SAFETY: the caller guarantees a live non-null stream until this call returns.
        let stream = unsafe { crate::stream::clone_stream_arc(stream) };
        write_stats(out, stream.stats())
    })
}

/// Reads Arrow Flight stats. Same ownership and size rules as zerobus_stream_stats.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_stats(
    stream: *mut CArrowStream,
    out: *mut CStreamStats,
) -> bool {
    ffi_guard(ptr::null_mut(), false, || {
        validate_arrow_stream_ptr(stream).is_ok_and(|s| write_stats(out, s.stats()))
    })
}

pub const ZEROBUS_STAT_BATCH_SENT: i32 = 1;
pub const ZEROBUS_STAT_BATCH_ACKED: i32 = 2;
pub const ZEROBUS_STAT_RECONNECTED: i32 = 3;

/// Arrow Flight telemetry (Beta). Read only fields covered by struct_size
/// and ignore unrecognized kinds. Offsets identify batches, not rows.
#[repr(C)]
#[derive(Default)]
pub struct CArrowStreamStat {
    pub struct_size: usize,
    /// A ZEROBUS_STAT_* value.
    pub kind: i32,
    /// Sent and acknowledged events.
    pub offset: i64,
    /// Sent only. Zero on the first transmission, positive on retries.
    pub attempt: u32,
    /// Sent only. Counts the transmitted suffix on replay.
    pub records: u64,
    pub approximate_wire_bytes: u64,
    pub uncompressed_bytes: u64,
    /// Reconnected only. True for a graceful server rotation.
    pub server_rotation: bool,
}

/// Borrowed event, valid only for this call.
pub type ArrowStatCallback = extern "C" fn(event: *const CArrowStreamStat, user_data: *mut c_void);

pub(crate) struct ArrowExporter {
    callback: ArrowStatCallback,
    owner: ContextOwner,
}

impl StatsExporter for ArrowExporter {
    fn record(&self, stat: StreamStat) {
        let mut event = CArrowStreamStat {
            struct_size: offset_of!(CArrowStreamStat, server_rotation) + size_of::<bool>(),
            ..Default::default()
        };
        match stat {
            StreamStat::BatchSent {
                offset,
                attempt,
                stats,
            } => {
                event.kind = ZEROBUS_STAT_BATCH_SENT;
                event.offset = offset;
                event.attempt = attempt;
                event.records = stats.records;
                event.approximate_wire_bytes = stats.approximate_wire_bytes;
                event.uncompressed_bytes = stats.uncompressed_bytes;
            }
            StreamStat::BatchAcked { offset } => {
                event.kind = ZEROBUS_STAT_BATCH_ACKED;
                event.offset = offset;
            }
            StreamStat::Reconnected { reason } => {
                event.kind = ZEROBUS_STAT_RECONNECTED;
                event.server_rotation = matches!(reason, ReconnectReason::ServerRotation);
            }
            _ => return,
        }
        (self.callback)(&event, self.owner.data);
    }
}

// A numeric key in the growable options never treats an unknown value as a
// function pointer. Resolve it once at creation. The hot path holds an Arc.
static EXPORTERS: Lazy<Mutex<HashMap<u64, Arc<ArrowExporter>>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Registers a reusable Arrow stats callback (Beta). Set stats_exporter_id
/// in the Arrow options to the returned ID. Returns 0 for a NULL callback.
/// The event is valid only during the callback.
/// Ownership of user_data transfers on entry, including on failure.
/// Call zerobus_arrow_stats_unregister when finished creating streams.
/// Callback and free_user_data may run on any thread. They must be thread-safe,
/// must not unwind or call SDK functions, and must return immediately. The
/// callback runs inline on I/O tasks: only update atomics or try a nonblocking
/// enqueue. A stream recreated from the original retains the same exporter.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stats_register(
    callback: Option<extern "C" fn(event: *const CArrowStreamStat, user_data: *mut c_void)>,
    user_data: *mut c_void,
    free_user_data: Option<extern "C" fn(user_data: *mut c_void)>,
) -> u64 {
    let owner = ContextOwner {
        data: user_data,
        free: free_user_data,
    };
    ffi_guard(ptr::null_mut(), 0, move || {
        let Some(callback) = callback else {
            return 0;
        };
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        if id == 0 {
            return 0;
        }
        let exporter = Arc::new(ArrowExporter { callback, owner });
        EXPORTERS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, exporter);
        id
    })
}

/// Makes id unavailable to future creates. Existing streams and pending async
/// creates keep it alive. free_user_data runs once after the final user
/// finishes. Unregistering an unknown ID is a no-op.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stats_unregister(id: u64) {
    ffi_guard(ptr::null_mut(), (), || {
        let old = EXPORTERS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
        drop(old);
    })
}

pub(crate) fn exporter(id: u64) -> ZerobusResult<Option<Arc<ArrowExporter>>> {
    if id == 0 {
        return Ok(None);
    }
    EXPORTERS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&id)
        .map(Arc::clone)
        .map(Some)
        .ok_or_else(|| ZerobusError::InvalidArgument("Unknown Arrow stats_exporter_id".into()))
}

pub const ZEROBUS_METRIC_RECORDS_SENT: i32 = 1;
pub const ZEROBUS_METRIC_BYTES_SENT: i32 = 2;
pub const ZEROBUS_METRIC_RECORDS_ACKED: i32 = 3;
pub const ZEROBUS_METRIC_BYTES_ACKED: i32 = 4;
pub const ZEROBUS_METRIC_RECORDS_IN_FLIGHT: i32 = 5;
pub const ZEROBUS_METRIC_RECONNECTS: i32 = 6;
pub const ZEROBUS_METRIC_ERRORS: i32 = 7;

/// Enables process-wide cumulative metrics on subsequently created streams.
/// Call once before creating streams. Existing streams remain unchanged.
#[no_mangle]
pub extern "C" fn zerobus_enable_stream_metrics() {
    databricks_zerobus_ingest_sdk::internal::enable_stream_metrics();
}

/// Reads a ZEROBUS_METRIC_* counter, or 0 for an unknown kind.
/// Sent counts logical rows accepted for sending, excluding automatic
/// retries. Byte counts measure gRPC record payloads or estimated Arrow buffer
/// sizes. Arrow bytes are acknowledged on full batch durability. Errors count
/// writes to the last-error slot. Only records in flight is a gauge.
#[no_mangle]
pub extern "C" fn zerobus_stream_metric(kind: i32) -> u64 {
    databricks_zerobus_ingest_sdk::internal::stream_metric(kind)
}

#[cfg(test)]
mod tests {
    use super::*;
    use databricks_zerobus_ingest_sdk::BatchStats;
    use std::sync::atomic::AtomicBool;

    static FREED: AtomicBool = AtomicBool::new(false);
    static SEEN: AtomicU64 = AtomicU64::new(0);

    extern "C" fn collect(event: *const CArrowStreamStat, _context: *mut c_void) {
        // SAFETY: the event stays alive throughout the callback.
        let event = unsafe { &*event };
        let flag = match event.kind {
            ZEROBUS_STAT_BATCH_SENT
                if event.attempt == 1
                    && event.offset == 3
                    && event.records == 4
                    && event.approximate_wire_bytes == 6
                    && event.uncompressed_bytes == 8 =>
            {
                1
            }
            ZEROBUS_STAT_BATCH_ACKED if event.offset == 3 => 2,
            ZEROBUS_STAT_RECONNECTED if event.server_rotation => 4,
            _ => 0,
        };
        SEEN.fetch_or(flag, Ordering::Relaxed);
    }

    extern "C" fn release(_data: *mut c_void) {
        FREED.store(true, Ordering::Relaxed);
    }

    #[test]
    fn stream_owns_exporter_after_unregister() {
        let id = zerobus_arrow_stats_register(Some(collect), ptr::null_mut(), Some(release));
        let mut config = crate::arrow::default_arrow_stream_configuration_options();
        config.stats_exporter_id = id;
        // SAFETY: config is initialized in full and has a valid size.
        let options = unsafe { crate::arrow::read_arrow_stream_configuration_options(&config) }
            .unwrap()
            .unwrap();
        let observer = exporter(id).unwrap().unwrap();
        zerobus_arrow_stats_unregister(id);
        assert!(exporter(id).is_err());
        assert!(!FREED.load(Ordering::Relaxed));
        observer.record(StreamStat::BatchSent {
            offset: 3,
            attempt: 1,
            stats: BatchStats::new(4, 6, 8),
        });
        observer.record(StreamStat::BatchAcked { offset: 3 });
        observer.record(StreamStat::Reconnected {
            reason: ReconnectReason::ServerRotation,
        });
        assert_eq!(SEEN.load(Ordering::Relaxed), 7);
        drop(observer);
        assert!(!FREED.load(Ordering::Relaxed));
        drop(options);
        assert!(FREED.load(Ordering::Relaxed));
    }

    #[test]
    fn old_options_cannot_inadvertently_install_an_exporter() {
        let mut config = crate::arrow::default_arrow_stream_configuration_options();
        config.stats_exporter_id = u64::MAX;
        config.struct_size = offset_of!(crate::CArrowStreamConfigurationOptions, stats_exporter_id);
        // SAFETY: config covers all of the declared older and partial sizes.
        let old = unsafe { crate::arrow::read_arrow_stream_configuration_options(&config) }
            .unwrap()
            .unwrap();
        assert_eq!(old.stats_exporter_id, 0);
        config.struct_size += 1;
        assert!(unsafe { crate::arrow::read_arrow_stream_configuration_options(&config) }.is_err());
    }

    #[test]
    fn null_stream_has_no_stats() {
        let mut output = CStreamStats {
            struct_size: size_of::<CStreamStats>(),
            ..Default::default()
        };
        assert!(!zerobus_stream_stats(ptr::null_mut(), &mut output));
        assert!(!zerobus_arrow_stream_stats(ptr::null_mut(), &mut output));
    }
}
