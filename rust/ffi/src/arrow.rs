//! Arrow Flight FFI surface.

use crate::arrow_c_data::{CArrowArray, CArrowSchema};
use crate::common::*;
use crate::federated::{federated_auth, CallbackIdpTokenSupplier, IdpTokenSupplierCallback};
use crate::stream::{
    clone_sdk_arc, invoke_bool_async_callback, invoke_offset_async_callback, SendPtr,
    StreamCreateAuth,
};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use databricks_zerobus_ingest_sdk::internal::arrow_c_data::{
    import_c_data_record_batch, FFI_ArrowArray, FFI_ArrowSchema,
};
use databricks_zerobus_ingest_sdk::internal::{
    abort_arrow_stream_and_wait, arrow_admission_ticket, arrow_admission_ticket_timed,
    arrow_stream_has_ingested_c_data, close_arrow_stream, close_arrow_stream_ordered,
    enqueue_validated_arrow_batch, flush_arrow_stream_ordered, ingest_arrow_ipc_batch_slice,
    mark_arrow_stream_c_data_ingested, prepare_arrow_ipc_batch,
};
use databricks_zerobus_ingest_sdk::{
    ArrowCompression, ArrowDictionaryHandling, ArrowSchema, HeadersProvider, ReconnectReason,
    RecordBatch, StatsExporter, StreamBuilder, StreamStat, ZerobusArrowStream, ZerobusError,
    ZerobusResult, ZerobusSdk,
};
use futures::FutureExt;
use std::future::Future;
use std::io::Write as _;
use std::ops::Deref;
use std::os::raw::{c_char, c_void};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::{Arc, Mutex as StdMutex};
use std::thread;
use std::time::Duration;
use tracing::{error, warn};

// ============================================================================
// Arrow Flight FFI
// ============================================================================

const ARROW_STREAM_SHUTDOWN_WARNING_AFTER: Duration = Duration::from_secs(30);

/// Opaque handle for an Arrow Flight stream.
#[repr(C)]
pub struct CArrowStream {
    _private: [u8; 0],
}

/// No IPC compression.
pub const ZEROBUS_ARROW_COMPRESSION_NONE: i32 = -1;
/// LZ4 frame IPC compression.
pub const ZEROBUS_ARROW_COMPRESSION_LZ4_FRAME: i32 = 0;
/// Zstandard IPC compression.
pub const ZEROBUS_ARROW_COMPRESSION_ZSTD: i32 = 1;
/// Zstandard compression of each whole gRPC request message.
pub const ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD: i32 = 2;

/// Decode dictionary-encoded columns to plain values before sending.
pub const ZEROBUS_ARROW_DICTIONARY_HYDRATE: i32 = 0;
/// Resend dictionaries when their values change.
pub const ZEROBUS_ARROW_DICTIONARY_RESEND: i32 = 1;
/// Send dictionary deltas when possible.
pub const ZEROBUS_ARROW_DICTIONARY_DELTA: i32 = 2;

/// Arrow stream statistic kind (Beta).
#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct CStreamStatKind(pub i32);

impl CStreamStatKind {
    /// A batch was encoded and handed to the transport; this does not confirm
    /// delivery.
    pub const BATCH_SENT: Self = Self(1);
    /// A batch was acknowledged.
    pub const BATCH_ACKED: Self = Self(2);
    /// A stream reconnected.
    pub const RECONNECTED: Self = Self(3);
}

/// Reason for a stream reconnect (Beta).
#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct CReconnectReason(pub i32);

impl CReconnectReason {
    /// No reconnect reason applies, or the reason has no C value.
    pub const NONE: Self = Self(0);
    /// A transient failure triggered recovery.
    pub const TRANSIENT_FAILURE: Self = Self(1);
    /// The server requested a rotation.
    pub const SERVER_ROTATION: Self = Self(2);
}

/// Arrow stream statistic (Beta). Unused fields are zero. Valid only during the
/// callback. `BATCH_SENT` can be missing when a transmission is cancelled before
/// its final frame or its IPC stats cannot be read. The first `BATCH_SENT` for an
/// offset can have attempt > 0, and `BATCH_ACKED` can have no `BATCH_SENT`.
#[repr(C)]
pub struct CStreamStat {
    /// Size of this record. Read only complete fields within this size.
    pub struct_size: usize,
    /// One of the `CStreamStatKind_*` values. Ignore unknown values.
    pub kind: CStreamStatKind,
    /// One of the `CReconnectReason_*` values for a reconnect event. Ignore unknown values.
    pub reason: CReconnectReason,
    /// Batch offset for sent and acknowledged events.
    pub offset: i64,
    /// Transmission attempt: 0 for the first send, greater than 0 for a retry.
    pub attempt: u32,
    /// Always 0.
    pub reserved0: u32,
    /// Rows in this transmission; a retry can contain only a batch suffix.
    pub records: u64,
    /// Encoded FlightData payload bytes, excluding transport framing and schema.
    /// Counts payload handed to the transport, which can be dropped before it
    /// is sent. With `ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD`, this is the size
    /// after gRPC compression.
    pub approximate_wire_bytes: u64,
    /// IPC buffer bytes before compression, excluding metadata and padding.
    pub uncompressed_bytes: u64,
}

// Appended fields need the struct to end at its last field, not in tail padding.
const _: () = assert!(
    std::mem::size_of::<CStreamStat>()
        == std::mem::offset_of!(CStreamStat, uncompressed_bytes) + std::mem::size_of::<u64>()
);

/// Receives an Arrow stream statistic and the caller's user data (Beta).
pub type CStreamStatCallback =
    Option<extern "C" fn(stat: *const CStreamStat, user_data: *mut c_void)>;

/// Configuration options for Arrow Flight streams.
///
/// Zero-initialize the struct (`= {0}`), set `struct_size` to
/// `sizeof(CArrowStreamConfigurationOptions)`, then call
/// `zerobus_arrow_get_default_config` before changing fields. New fields are
/// only appended. An appended field must start at or after the previous
/// `sizeof`. A `struct_size` smaller than the end of
/// `stream_paused_max_wait_time_ms` (88 bytes on 64-bit targets), above 4096
/// bytes, a size inside a stats pointer field, or a larger struct with non-zero
/// unknown bytes fails stream creation with a non-retryable error. Older sizes
/// get defaults for fields they do not cover. Every `bool` field must hold 0 or
/// 1.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct CArrowStreamConfigurationOptions {
    pub struct_size: usize,
    /// Maximum number of batches that can be in-flight (sent but not
    /// acknowledged). Default 1,000.
    ///
    /// Maximum 2,305,843,009,213,693,951 on 64-bit targets and lower on 32-bit
    /// targets: a larger value fails with a non-retryable error before any
    /// connection is opened. In-flight batches allocate nothing up front, so a
    /// huge value below the maximum does not reserve memory.
    pub max_inflight_batches: u64,
    /// Enable reconnects. When create retries are unset, disabling recovery also
    /// disables retries on the first open. An explicit create retry count still
    /// applies to the first open when recovery is disabled.
    pub recovery: bool,
    pub recovery_timeout_ms: u64,
    pub recovery_backoff_ms: u64,
    /// Reconnect retries; also used for first open when create retries are unset
    /// and recovery is enabled. Default: 4.
    pub recovery_retries: u32,
    /// Must be greater than 0: 0 fails with a non-retryable
    /// `ZEROBUS_ERROR_INVALID_ARGUMENT` error before any connection is opened.
    pub server_lack_of_ack_timeout_ms: u64,
    pub flush_timeout_ms: u64,
    pub connection_timeout_ms: u64,
    /// One of the `ZEROBUS_ARROW_COMPRESSION_*` values: IPC LZ4 or zstd, gRPC zstd,
    /// or none. Other values are rejected.
    pub ipc_compression: i32,
    /// When false, use the available server pause grace period for acknowledgments.
    pub has_stream_paused_max_wait_time_ms: bool,
    /// Maximum acknowledgment wait in milliseconds during server-initiated rotation.
    /// 0 skips the ACK wait; a positive value caps it within the server grace period.
    /// Bounded transport cleanup still runs when the value is 0.
    pub stream_paused_max_wait_time_ms: u64,
    /// One of the `ZEROBUS_ARROW_DICTIONARY_*` values; defaults to Hydrate.
    /// Zerobus does not support Arrow dictionaries yet; Resend or Delta with
    /// dictionary-encoded columns fails stream creation with
    /// `ZEROBUS_ERROR_INVALID_SCHEMA`.
    pub dictionary_handling: i32,
    /// Must be 0; another value fails stream creation with a non-retryable error.
    pub reserved0: u32,
    /// Whether create_retries is set. False (default) uses recovery_retries
    /// for first open when recovery is enabled, otherwise no retries.
    pub has_create_retries: bool,
    /// First-open retry count when has_create_retries is true: up to this many
    /// retries; 0 fails fast, including on auth rejection without credential
    /// refresh. Reconnects still use recovery_retries when recovery is enabled.
    /// Each first-open attempt is bounded by recovery_timeout_ms, also while a
    /// headers callback runs: a callback still running at the timeout keeps
    /// running, and the next attempt waits for it. Each retry waits as
    /// recovery_backoff_ms sets; both apply even with recovery disabled.
    pub create_retries: u32,
    /// Optional stats callback (Beta); NULL disables it. It runs inline on the
    /// stream IO task and can run concurrently.
    /// Return at once; do not block, call SDK functions, or unwind. A slow callback
    /// delays acknowledgments, flush and wait. Without a callback, no
    /// callback-specific accounting runs. With one, each batch allocates an
    /// atomic counter, and each send locks an encoder slot. Each data frame
    /// parses an IPC header and locks the slot; the first frame per send attempt
    /// also increments the counter. An acknowledgment that completes batches
    /// allocates an offsets vector and dispatches each event. Each callback
    /// enters and leaves a mutex gate. With gRPC compression, extra frame
    /// tracking and locking measure compressed sizes.
    pub stats_callback: CStreamStatCallback,
    /// Thread-safe data passed to the callback. Keep it valid until a failed create
    /// reports its error, or until the last free of this stream and every stream
    /// recreated from it returns and every scheduled recreate has reported its result.
    /// A pending recreate counts as a stream until it completes. The last of these
    /// frees waits for running callbacks; do not hold a lock they need. No
    /// callback starts after the last free and all scheduled recreates have
    /// completed.
    pub stats_user_data: *mut c_void,
}

// Safety: the caller owns and synchronizes the opaque callback data.
unsafe impl Send for CArrowStreamConfigurationOptions {}

pub(crate) fn c_to_compression(value: i32) -> ZerobusResult<ArrowCompression> {
    match value {
        ZEROBUS_ARROW_COMPRESSION_NONE => Ok(ArrowCompression::Uncompressed),
        ZEROBUS_ARROW_COMPRESSION_LZ4_FRAME => Ok(ArrowCompression::IpcLz4),
        ZEROBUS_ARROW_COMPRESSION_ZSTD => Ok(ArrowCompression::IpcZstd),
        ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD => Ok(ArrowCompression::GrpcZstd),
        other => Err(ZerobusError::InvalidArgument(format!(
            "Unknown ipc_compression {other}; use ZEROBUS_ARROW_COMPRESSION_NONE (-1), \
             ZEROBUS_ARROW_COMPRESSION_LZ4_FRAME (0), ZEROBUS_ARROW_COMPRESSION_ZSTD (1), \
             or ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD (2)"
        ))),
    }
}

pub(crate) fn c_to_dictionary_handling(value: i32) -> ZerobusResult<ArrowDictionaryHandling> {
    match value {
        ZEROBUS_ARROW_DICTIONARY_HYDRATE => Ok(ArrowDictionaryHandling::Hydrate),
        ZEROBUS_ARROW_DICTIONARY_RESEND => Ok(ArrowDictionaryHandling::Resend),
        ZEROBUS_ARROW_DICTIONARY_DELTA => Ok(ArrowDictionaryHandling::Delta),
        other => Err(ZerobusError::InvalidArgument(format!(
            "Unknown dictionary_handling {other}; use ZEROBUS_ARROW_DICTIONARY_HYDRATE (0), \
             ZEROBUS_ARROW_DICTIONARY_RESEND (1), or ZEROBUS_ARROW_DICTIONARY_DELTA (2)"
        ))),
    }
}

pub(crate) fn c_to_stream_paused_ms(c: &CArrowStreamConfigurationOptions) -> Option<u64> {
    c.has_stream_paused_max_wait_time_ms
        .then_some(c.stream_paused_max_wait_time_ms)
}

/// Smallest `struct_size` accepted for Arrow options: the end of the last
/// field when `struct_size` was added. Never changes, even when fields are
/// appended.
pub(crate) const ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE: usize = std::mem::offset_of!(
    CArrowStreamConfigurationOptions,
    stream_paused_max_wait_time_ms
) + std::mem::size_of::<u64>(
);

// The struct and README docs name this size for 64-bit targets.
#[cfg(target_pointer_width = "64")]
const _: () = assert!(ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE == 88);

/// End of the last Arrow-options field this library writes. When appending a
/// field, raise this to its end (not the minimum), give it a default in
/// `default_arrow_stream_configuration_options`, and add any new `bool` to
/// `bool_fields` in `read_arrow_stream_configuration_options`. An appended
/// field must start at or after the previous `sizeof`, and the struct must not
/// end in tail padding (add an explicit reserved field instead), so
/// `struct_size` tells the layouts apart.
pub(crate) const ARROW_STREAM_CONFIGURATION_OPTIONS_FIELDS_END: usize =
    std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_user_data)
        + std::mem::size_of::<*mut c_void>();

// Appended fields begin at the previous size, not in its tail padding, and the
// struct ends at its last field.
const _: () = assert!(
    std::mem::offset_of!(CArrowStreamConfigurationOptions, dictionary_handling)
        == ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE
);
const _: () = assert!(
    std::mem::offset_of!(CArrowStreamConfigurationOptions, has_create_retries)
        == std::mem::offset_of!(CArrowStreamConfigurationOptions, reserved0)
            + std::mem::size_of::<u32>()
);
const _: () = assert!(
    std::mem::size_of::<CArrowStreamConfigurationOptions>()
        == ARROW_STREAM_CONFIGURATION_OPTIONS_FIELDS_END
);
// The prior layout ended at create_retries, with no tail padding.
const ARROW_STREAM_CONFIGURATION_OPTIONS_PRE_STATS_SIZE: usize =
    std::mem::offset_of!(CArrowStreamConfigurationOptions, create_retries)
        + std::mem::size_of::<u32>();
const _: () = assert!(
    std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_callback)
        >= ARROW_STREAM_CONFIGURATION_OPTIONS_PRE_STATS_SIZE
);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(ARROW_STREAM_CONFIGURATION_OPTIONS_PRE_STATS_SIZE == 104);

/// Returns the default Arrow stream options written by the default-config function.
pub(crate) fn default_arrow_stream_configuration_options() -> CArrowStreamConfigurationOptions {
    use databricks_zerobus_ingest_sdk::stream_options::defaults;
    CArrowStreamConfigurationOptions {
        struct_size: std::mem::size_of::<CArrowStreamConfigurationOptions>(),
        max_inflight_batches: 1_000,
        recovery: defaults::RECOVERY,
        recovery_timeout_ms: defaults::RECOVERY_TIMEOUT_MS,
        recovery_backoff_ms: defaults::RECOVERY_BACKOFF_MS,
        recovery_retries: defaults::RECOVERY_RETRIES,
        server_lack_of_ack_timeout_ms: defaults::SERVER_LACK_OF_ACK_TIMEOUT_MS,
        flush_timeout_ms: defaults::FLUSH_TIMEOUT_MS,
        connection_timeout_ms: defaults::CONNECTION_TIMEOUT_MS,
        ipc_compression: ZEROBUS_ARROW_COMPRESSION_ZSTD,
        has_stream_paused_max_wait_time_ms: false,
        stream_paused_max_wait_time_ms: 0,
        dictionary_handling: ZEROBUS_ARROW_DICTIONARY_HYDRATE,
        reserved0: 0,
        has_create_retries: false,
        create_retries: 0,
        stats_callback: None,
        stats_user_data: ptr::null_mut(),
    }
}

impl CArrowStreamConfigurationOptions {
    /// Returns `max_inflight_batches` as the core's `usize`, bounded by the
    /// core maximum: a huge value panics the bounded channel and the
    /// semaphore.
    pub(crate) fn max_inflight_batches_usize(&self) -> ZerobusResult<usize> {
        databricks_zerobus_ingest_sdk::internal::check_max_inflight_batches(
            self.max_inflight_batches,
        )?;
        // The cast is safe after the check: on 32-bit targets the maximum is
        // below `u32::MAX`, and on 64-bit targets `usize` holds every `u64`.
        Ok(self.max_inflight_batches as usize)
    }
}

/// Reads caller Arrow options. NULL means core defaults and gives `None`.
///
/// # Safety
/// A non-null pointer must point to at least `struct_size` readable bytes.
pub(crate) unsafe fn read_arrow_stream_configuration_options(
    options: *const CArrowStreamConfigurationOptions,
) -> ZerobusResult<Option<CArrowStreamConfigurationOptions>> {
    if options.is_null() {
        return Ok(None);
    }
    let given = ptr::read_unaligned(options.cast::<usize>());
    let callback_start = std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_callback);
    let callback_end = callback_start + std::mem::size_of::<CStreamStatCallback>();
    let data_start = std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_user_data);
    let data_end = data_start + std::mem::size_of::<*mut c_void>();
    if (given > callback_start && given < callback_end) || (given > data_start && given < data_end)
    {
        return Err(ZerobusError::InvalidArgument(format!("CArrowStreamConfigurationOptions.struct_size is {given}; it ends inside a stats pointer field")));
    }
    let mut read = read_sized_struct(
        options,
        ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE,
        default_arrow_stream_configuration_options(),
        "CArrowStreamConfigurationOptions",
        &[
            (
                std::mem::offset_of!(CArrowStreamConfigurationOptions, recovery),
                "recovery",
            ),
            (
                std::mem::offset_of!(
                    CArrowStreamConfigurationOptions,
                    has_stream_paused_max_wait_time_ms
                ),
                "has_stream_paused_max_wait_time_ms",
            ),
            (
                std::mem::offset_of!(CArrowStreamConfigurationOptions, has_create_retries),
                "has_create_retries",
            ),
        ],
    )?;
    if read.reserved0 != 0 {
        return Err(ZerobusError::InvalidArgument(format!(
            "CArrowStreamConfigurationOptions.reserved0 is {}; it must be 0",
            read.reserved0
        )));
    }
    if read.struct_size
        < std::mem::offset_of!(CArrowStreamConfigurationOptions, create_retries)
            + std::mem::size_of::<u32>()
    {
        read.has_create_retries = false;
        read.create_retries = 0;
    }
    Ok(Some(read))
}

/// An array of Arrow IPC-encoded batches, returned by `zerobus_arrow_stream_get_unacked_batches`
/// or passed to an `ArrowBatchArrayAsyncCallback`.
/// Must be freed with `zerobus_arrow_free_batch_array`.
///
/// Its layout is fixed forever; a new field means a new struct and new functions.
#[repr(C)]
pub struct CArrowBatchArray {
    /// Array of pointers to IPC-encoded batch bytes.
    pub batches: *mut *mut u8,
    /// Array of byte lengths, one per batch.
    pub lengths: *mut usize,
    /// Number of batches.
    pub count: usize,
}

/// Maps a core stat to its C record. Returns `None` for a variant the C ABI does not name.
pub(crate) fn c_stream_stat(stat: StreamStat) -> Option<CStreamStat> {
    let mut event = CStreamStat {
        struct_size: std::mem::size_of::<CStreamStat>(),
        kind: CStreamStatKind(0),
        reason: CReconnectReason::NONE,
        offset: 0,
        attempt: 0,
        reserved0: 0,
        records: 0,
        approximate_wire_bytes: 0,
        uncompressed_bytes: 0,
    };
    match stat {
        StreamStat::BatchSent {
            offset,
            attempt,
            stats,
        } => {
            event.kind = CStreamStatKind::BATCH_SENT;
            event.offset = offset;
            event.attempt = attempt;
            event.records = stats.records;
            event.approximate_wire_bytes = stats.approximate_wire_bytes;
            event.uncompressed_bytes = stats.uncompressed_bytes;
        }
        StreamStat::BatchAcked { offset } => {
            event.kind = CStreamStatKind::BATCH_ACKED;
            event.offset = offset;
        }
        StreamStat::Reconnected { reason } => {
            event.kind = CStreamStatKind::RECONNECTED;
            event.reason = match reason {
                ReconnectReason::TransientFailure(_) => CReconnectReason::TRANSIENT_FAILURE,
                ReconnectReason::ServerRotation => CReconnectReason::SERVER_ROTATION,
                _ => CReconnectReason::NONE,
            };
        }
        _ => return None,
    }
    Some(event)
}

struct CallbackStatsExporter {
    callback: extern "C" fn(*const CStreamStat, *mut c_void),
    user_data: *mut c_void,
    gate: Arc<AckGate>,
}

// Safety: the caller keeps user_data valid and synchronizes concurrent callbacks.
unsafe impl Send for CallbackStatsExporter {}
unsafe impl Sync for CallbackStatsExporter {}

impl StatsExporter for CallbackStatsExporter {
    fn record(&self, stat: StreamStat) {
        if let Some(event) = c_stream_stat(stat) {
            self.gate.run(|| (self.callback)(&event, self.user_data));
        }
    }
}

/// One stream handle's share of a stats gate.
pub(crate) struct StatsOwner(Option<Arc<CallbackStatsExporter>>);

impl StatsOwner {
    /// Creates the first handle of a new gate, or no gate without a stats callback.
    pub(crate) fn new(options: Option<&CArrowStreamConfigurationOptions>) -> Self {
        Self(options.and_then(|options| {
            options.stats_callback.map(|callback| {
                Arc::new(CallbackStatsExporter {
                    callback,
                    user_data: options.stats_user_data,
                    gate: Arc::new(AckGate::new()),
                })
            })
        }))
    }

    /// Takes a gate share for a recreated stream. A failed recreate drops it
    /// before its error is reported.
    ///
    /// # Safety
    /// `stream` must be a live pointer returned by an Arrow stream create function.
    pub(crate) unsafe fn share(stream: *mut CArrowStream) -> Self {
        let handle = &*(stream as *const ArrowStreamHandle);
        let stats = handle
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let gate = stats.as_ref().and_then(|owner| owner.0.clone());
        if let Some(gate) = &gate {
            gate.gate.acquire_handle();
        }
        Self(gate)
    }

    /// Sets the gate as the stats exporter of `builder`.
    pub(crate) fn apply<'a>(&self, builder: StreamBuilder<'a>) -> StreamBuilder<'a> {
        match &self.0 {
            Some(gate) => builder.stats_exporter(Arc::clone(gate)),
            None => builder,
        }
    }
}

impl Drop for StatsOwner {
    fn drop(&mut self) {
        if let Some(gate) = &self.0 {
            gate.gate.release_handle_blocking();
        }
    }
}

// Every `*mut CArrowStream` must come from `ArrowStreamHandle::into_raw`; casts back are
// not type-checked.
// The core stream is first so internal C Data test hooks can inspect the opaque handle.
#[repr(C)]
pub(crate) struct ArrowStreamHandle {
    stream: ZerobusArrowStream,
    stats: StdMutex<Option<StatsOwner>>,
}

impl ArrowStreamHandle {
    pub(crate) fn new(stream: ZerobusArrowStream, stats: StatsOwner) -> Self {
        Self {
            stream,
            stats: StdMutex::new(Some(stats)),
        }
    }

    pub(crate) fn into_raw(self) -> *mut CArrowStream {
        Arc::into_raw(Arc::new(self)) as *mut CArrowStream
    }
}

impl Deref for ArrowStreamHandle {
    type Target = ZerobusArrowStream;

    fn deref(&self) -> &Self::Target {
        &self.stream
    }
}

/// Callback for `zerobus_arrow_stream_get_unacked_batches_async`.
///
/// On success the recipient owns `batches` and frees it with
/// `zerobus_arrow_free_batch_array`. On failure `batches` is empty. `result` and
/// its error message are valid only during the callback. The callback runs on an
/// SDK runtime thread and must not unwind. Blocking FFI calls, such as flush,
/// close, wait, or synchronous recreate, fail with `ZEROBUS_ERROR_PANIC` on this
/// thread; hand that work to another thread.
///
/// The callback must not be NULL. A NULL callback makes the async call return
/// false with a non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no
/// task.
pub type ArrowBatchArrayAsyncCallback = Option<
    extern "C" fn(batches: CArrowBatchArray, result: *const CResult, user_data: *mut c_void),
>;

const EMPTY_ARROW_BATCH_ARRAY: CArrowBatchArray = CArrowBatchArray {
    batches: ptr::null_mut(),
    lengths: ptr::null_mut(),
    count: 0,
};

// ---- Arrow pointer validation helpers ----

pub(crate) fn validate_arrow_stream_ptr<'a>(
    stream: *mut CArrowStream,
) -> Result<&'a ZerobusArrowStream, &'static str> {
    if stream.is_null() {
        return Err("Arrow stream pointer is null");
    }
    unsafe { Ok(&(*(stream as *const ArrowStreamHandle)).stream) }
}

/// Clones the reference held by a live Arrow stream handle.
///
/// # Safety
/// `stream` must be a live pointer returned by an Arrow stream create function.
pub(crate) unsafe fn clone_arrow_stream_arc(stream: *mut CArrowStream) -> Arc<ArrowStreamHandle> {
    Arc::increment_strong_count(stream as *const ArrowStreamHandle);
    Arc::from_raw(stream as *const ArrowStreamHandle)
}

/// Sources whose async recreate is still copying C Data batches, by stream address.
static PENDING_C_DATA_COPIES: StdMutex<Vec<usize>> = StdMutex::new(Vec::new());

fn pending_c_data_copies() -> std::sync::MutexGuard<'static, Vec<usize>> {
    PENDING_C_DATA_COPIES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Stops free from dropping a source's unacknowledged batches until the copy ends.
/// The holder must retain an Arc to the source until this guard is dropped.
pub(crate) struct CDataCopyGuard(usize);

impl CDataCopyGuard {
    pub(crate) fn new(stream: &ZerobusArrowStream) -> Self {
        let key = stream as *const ZerobusArrowStream as usize;
        pending_c_data_copies().push(key);
        Self(key)
    }
}

impl Drop for CDataCopyGuard {
    fn drop(&mut self) {
        let mut pending = pending_c_data_copies();
        if let Some(index) = pending.iter().position(|key| *key == self.0) {
            pending.swap_remove(index);
        }
    }
}

pub(crate) fn c_data_copy_pending(stream: &ZerobusArrowStream) -> bool {
    let key = stream as *const ZerobusArrowStream as usize;
    pending_c_data_copies().contains(&key)
}

// ---- Arrow IPC helpers ----

/// Deserializes an `Arc<ArrowSchema>` from Arrow IPC stream bytes (schema-only stream).
#[allow(clippy::result_large_err)]
pub(crate) fn ipc_bytes_to_schema(
    bytes: &[u8],
) -> ZerobusResult<std::sync::Arc<databricks_zerobus_ingest_sdk::ArrowSchema>> {
    use std::io::Cursor;
    let cursor = Cursor::new(bytes);
    let reader = StreamReader::try_new(cursor, None).map_err(|e| {
        ZerobusError::InvalidArgument(format!("Failed to parse Arrow IPC schema: {e}"))
    })?;
    Ok(reader.schema().clone())
}

/// Serializes a `RecordBatch` to Arrow IPC stream bytes (schema + one batch).
#[allow(clippy::result_large_err)]
fn record_batch_to_ipc_bytes(batch: &RecordBatch) -> ZerobusResult<Vec<u8>> {
    let mut buf = Vec::new();
    let mut writer = StreamWriter::try_new(&mut buf, batch.schema().as_ref()).map_err(|e| {
        ZerobusError::InvalidArgument(format!("Failed to create Arrow IPC writer: {e}"))
    })?;
    writer.write(batch).map_err(|e| {
        ZerobusError::InvalidArgument(format!("Failed to write Arrow IPC batch: {e}"))
    })?;
    writer.finish().map_err(|e| {
        ZerobusError::InvalidArgument(format!("Failed to finish Arrow IPC stream: {e}"))
    })?;
    Ok(buf)
}

/// Copies a batch into SDK-owned buffers through Arrow IPC.
///
/// Each call writes its own IPC stream, so a dictionary used by several batches is
/// copied once per batch.
pub(crate) fn copy_record_batch_through_ipc(
    stream: &ZerobusArrowStream,
    batch: &RecordBatch,
) -> ZerobusResult<RecordBatch> {
    let bytes = record_batch_to_ipc_bytes(batch)?;
    prepare_arrow_ipc_batch(stream, &bytes)
}

pub(crate) fn apply_c_arrow_stream_options<'a>(
    builder: StreamBuilder<'a>,
    c: &CArrowStreamConfigurationOptions,
) -> ZerobusResult<StreamBuilder<'a>> {
    let builder = builder
        .max_inflight_batches(c.max_inflight_batches_usize()?)
        .recovery(c.recovery)
        .recovery_timeout_ms(c.recovery_timeout_ms)
        .recovery_backoff_ms(c.recovery_backoff_ms)
        .recovery_retries(c.recovery_retries)
        .server_lack_of_ack_timeout_ms(c.server_lack_of_ack_timeout_ms)
        .flush_timeout_ms(c.flush_timeout_ms)
        .connection_timeout_ms(c.connection_timeout_ms)
        .compression(c_to_compression(c.ipc_compression)?)
        .dictionary_handling(c_to_dictionary_handling(c.dictionary_handling)?)
        .stream_paused_max_wait_time_ms(c_to_stream_paused_ms(c));
    let builder = match optional_create_retries(c.has_create_retries, c.create_retries) {
        Some(retries) => builder.create_retries(retries),
        None => builder,
    };
    Ok(builder)
}

pub(crate) async fn build_arrow_stream_from_parts(
    sdk_ref: &ZerobusSdk,
    table_name: String,
    schema: Arc<ArrowSchema>,
    auth: StreamCreateAuth,
    options: Option<CArrowStreamConfigurationOptions>,
) -> ZerobusResult<ArrowStreamHandle> {
    // Test-only hook: a create for this table name panics inside the guarded
    // future, so a test can prove the completion callback still runs.
    #[cfg(test)]
    if table_name == "panic.test.create" {
        panic!("test-injected async create panic");
    }

    let stats = StatsOwner::new(options.as_ref());
    let mut builder = auth
        .apply_to_builder(sdk_ref.stream_builder().table(table_name))
        .arrow(schema);
    if let Some(options) = options.as_ref() {
        builder = apply_c_arrow_stream_options(builder, options)?;
    }
    let stream = stats.apply(builder).build_arrow().await?;
    Ok(ArrowStreamHandle::new(stream, stats))
}

// ---- Arrow FFI functions ----

/// Creates an Arrow Flight stream authenticated with OAuth client credentials.
///
/// `schema_ipc_bytes` must point to Arrow IPC stream bytes encoding only the schema
/// (write an empty IPC stream with just the schema message).
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_arrow_stream(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    schema_ipc_bytes: *const u8,
    schema_ipc_len: usize,
    client_id: *const c_char,
    client_secret: *const c_char,
    options: *const CArrowStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CArrowStream {
    ffi_guard(result, ptr::null_mut(), move || {
        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };

        let res = RUNTIME.block_on(async {
            let arrow_options = unsafe { read_arrow_stream_configuration_options(options) }
                .map_err(CResult::error)?;
            let table_name_str = unsafe {
                c_str_to_string(table_name).map_err(|e| {
                    CResult::message(e, false, input_error_code(table_name.is_null()))
                })?
            };
            let client_id_str = unsafe {
                c_str_to_string(client_id).map_err(|e| {
                    CResult::message(e, false, input_error_code(client_id.is_null()))
                })?
            };
            let client_secret_str = unsafe {
                c_str_to_string(client_secret).map_err(|e| {
                    CResult::message(e, false, input_error_code(client_secret.is_null()))
                })?
            };

            if schema_ipc_bytes.is_null() || schema_ipc_len == 0 {
                return Err(CResult::message(
                    "Schema IPC bytes are required for Arrow stream",
                    false,
                    input_error_code(schema_ipc_bytes.is_null()),
                ));
            }
            let schema_bytes =
                unsafe { std::slice::from_raw_parts(schema_ipc_bytes, schema_ipc_len) };
            let schema = ipc_bytes_to_schema(schema_bytes).map_err(CResult::error)?;

            let stream = build_arrow_stream_from_parts(
                &sdk_ref,
                table_name_str,
                schema,
                StreamCreateAuth::OAuth {
                    client_id: client_id_str,
                    client_secret: client_secret_str,
                },
                arrow_options,
            )
            .await
            .map_err(CResult::error)?;
            Ok::<*mut CArrowStream, CResult>(stream.into_raw())
        });

        match res {
            Ok(ptr) => {
                write_success_result(result);
                ptr
            }
            Err(err) => {
                write_result(result, err);
                ptr::null_mut()
            }
        }
    })
}

/// Creates an Arrow Flight stream with a custom headers provider callback.
///
/// `schema_ipc_bytes` must point to Arrow IPC stream bytes encoding only the schema.
///
/// Ownership of `user_data` / `free_user_data` follows
/// `zerobus_sdk_create_stream_with_headers_provider` — once called the FFI owns
/// `user_data` and invokes `free_user_data` exactly once on every path, after
/// the last owner drops and its callbacks return, which can be after a failed
/// create returns. The caller must never free `user_data` itself. A null hook
/// gives no signal that the last callback has returned, so `user_data` and the
/// callback must then stay valid for the life of the process.
///
/// `headers_callback` must not be NULL: a NULL one fails the create with a non-retryable
/// `ZEROBUS_ERROR_INVALID_POINTER` error, and `free_user_data` is still called
/// when set.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_arrow_stream_with_headers_provider(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    schema_ipc_bytes: *const u8,
    schema_ipc_len: usize,
    headers_callback: HeadersProviderCallback,
    user_data: *mut std::ffi::c_void,
    // Written inline (not via HeadersProviderFreeCallback) so cbindgen emits a
    // nullable C function pointer instead of an opaque struct.
    free_user_data: Option<extern "C" fn(user_data: *mut std::ffi::c_void)>,
    options: *const CArrowStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CArrowStream {
    if !result_size_valid(result) {
        if let Some(free) = free_user_data {
            free(user_data);
        }
        return ptr::null_mut();
    }
    ffi_guard(result, ptr::null_mut(), move || {
        let Some(headers_callback) = require_callback(
            headers_callback,
            "headers_callback must not be NULL",
            user_data,
            free_user_data,
            result,
        ) else {
            return ptr::null_mut();
        };
        // INVARIANT: construct the provider Arc *before* any fallible work (see
        // the proto path in stream.rs). It owns `user_data`, so its Drop invokes
        // `free_user_data` exactly once on every path — the free-once contract
        // the wrappers rely on. Moving this after an early-return would leak
        // `user_data`, since the wrappers do not free on failure.
        let headers_provider: Arc<dyn HeadersProvider> = Arc::new(CallbackHeadersProvider::new(
            headers_callback,
            user_data,
            free_user_data,
        ));

        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };

        let res = RUNTIME.block_on(async {
            let arrow_options = unsafe { read_arrow_stream_configuration_options(options) }
                .map_err(CResult::error)?;
            let table_name_str = unsafe {
                c_str_to_string(table_name).map_err(|e| {
                    CResult::message(e, false, input_error_code(table_name.is_null()))
                })?
            };

            if schema_ipc_bytes.is_null() || schema_ipc_len == 0 {
                return Err(CResult::message(
                    "Schema IPC bytes are required for Arrow stream",
                    false,
                    input_error_code(schema_ipc_bytes.is_null()),
                ));
            }
            let schema_bytes =
                unsafe { std::slice::from_raw_parts(schema_ipc_bytes, schema_ipc_len) };
            let schema = ipc_bytes_to_schema(schema_bytes).map_err(CResult::error)?;

            let stream = build_arrow_stream_from_parts(
                &sdk_ref,
                table_name_str,
                schema,
                StreamCreateAuth::HeadersProvider { headers_provider },
                arrow_options,
            )
            .await
            .map_err(CResult::error)?;
            Ok::<*mut CArrowStream, CResult>(stream.into_raw())
        });

        match res {
            Ok(ptr) => {
                write_success_result(result);
                ptr
            }
            Err(err) => {
                write_result(result, err);
                ptr::null_mut()
            }
        }
    })
}

/// Creates an Arrow Flight stream authenticated by external-IdP token
/// federation (for example Microsoft Entra ID).
///
/// `schema_ipc_bytes` must point to Arrow IPC stream bytes encoding only the
/// schema. `idp_token_callback`, `client_id`, and `cache_identity` follow
/// `zerobus_sdk_create_stream_with_federated_token`, as does the ownership of
/// `user_data` / `free_user_data`: once called the FFI owns `user_data` and
/// invokes `free_user_data` exactly once on every path, possibly just after a
/// failed create returns. The caller must never free `user_data` itself.
///
/// `idp_token_callback` must not be NULL: a NULL one fails the create with a non-retryable
/// `ZEROBUS_ERROR_INVALID_POINTER` error, and `free_user_data` is still called
/// when set.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_arrow_stream_with_federated_token(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    schema_ipc_bytes: *const u8,
    schema_ipc_len: usize,
    idp_token_callback: IdpTokenSupplierCallback,
    user_data: *mut std::ffi::c_void,
    // Written inline so cbindgen emits a nullable C function pointer.
    free_user_data: Option<extern "C" fn(user_data: *mut std::ffi::c_void)>,
    client_id: *const c_char,
    cache_identity: *const c_char,
    options: *const CArrowStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CArrowStream {
    if !result_size_valid(result) {
        if let Some(free) = free_user_data {
            free(user_data);
        }
        return ptr::null_mut();
    }
    ffi_guard(result, ptr::null_mut(), move || {
        let Some(idp_token_callback) = require_callback(
            idp_token_callback,
            "idp_token_callback must not be NULL",
            user_data,
            free_user_data,
            result,
        ) else {
            return ptr::null_mut();
        };
        // INVARIANT: take ownership of `user_data` *before* any fallible work, so
        // that the supplier's Drop frees it exactly once on every error path below.
        let owner = CallbackIdpTokenSupplier::new(idp_token_callback, user_data, free_user_data);

        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };

        let res = RUNTIME.block_on(async {
            let arrow_options = unsafe { read_arrow_stream_configuration_options(options) }
                .map_err(CResult::error)?;
            let auth = unsafe { federated_auth(owner, client_id, cache_identity) }
                .map_err(|err| CResult::input_error(err, cache_identity.is_null()))?;
            let table_name_str = unsafe { required_c_str(table_name)? };

            if schema_ipc_bytes.is_null() || schema_ipc_len == 0 {
                return Err(CResult::input_error(
                    ZerobusError::InvalidArgument(
                        "Schema IPC bytes are required for Arrow stream".to_string(),
                    ),
                    schema_ipc_bytes.is_null(),
                ));
            }
            let schema_bytes =
                unsafe { std::slice::from_raw_parts(schema_ipc_bytes, schema_ipc_len) };
            let schema = ipc_bytes_to_schema(schema_bytes).map_err(CResult::error)?;

            // Keep the typed error so a transient IdP failure stays retryable.
            let stream = build_arrow_stream_from_parts(
                &sdk_ref,
                table_name_str,
                schema,
                StreamCreateAuth::Federated(auth),
                arrow_options,
            )
            .await
            .map_err(CResult::error)?;
            Ok::<*mut CArrowStream, CResult>(stream.into_raw())
        });

        match res {
            Ok(ptr) => {
                write_success_result(result);
                ptr
            }
            Err(err) => {
                write_result(result, err);
                ptr::null_mut()
            }
        }
    })
}

/// Logs a fatal reason and aborts the process. While a log callback is set,
/// `error!` only queues the record and stderr output is off, so the reason is
/// also printed to stderr. Without a callback, the fmt layer handles stderr output
/// when `RUST_LOG` enables the event.
fn fatal(message: &str) -> ! {
    error!(message = %message);
    if crate::logging::callback_active() {
        let _ = writeln!(std::io::stderr(), "{message}");
    }
    std::process::abort();
}

fn abort_and_drop_arrow_stream(stream: Arc<ArrowStreamHandle>) {
    let mut stream = Some(stream);
    let shutdown = catch_unwind(AssertUnwindSafe(|| {
        let stream_ref = stream
            .as_ref()
            .expect("Arrow stream must remain owned during shutdown");
        RUNTIME.block_on(async {
            let shutdown = async {
                // The abort drops unacknowledged batches; a pending recreate copy needs them.
                while c_data_copy_pending(stream_ref) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                abort_arrow_stream_and_wait(stream_ref).await;
                // Pending operations release their batches before their stream reference.
                // This wait keeps the release fence while a pending operation still holds
                // its clone after the abort, for example a pending C Data ingest.
                while Arc::strong_count(stream_ref) != 1 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            tokio::pin!(shutdown);
            while tokio::time::timeout(ARROW_STREAM_SHUTDOWN_WARNING_AFTER, &mut shutdown)
                .await
                .is_err()
            {
                warn!(
                    threshold_seconds = ARROW_STREAM_SHUTDOWN_WARNING_AFTER.as_secs(),
                    "Arrow stream background shutdown is still running; continuing to wait"
                );
            }
        });
        drop(
            stream
                .take()
                .expect("Arrow stream must remain owned until shutdown completes"),
        );
    }));

    if shutdown.is_err() {
        fatal("Arrow stream shutdown or destruction panicked; aborting process");
    }
}

fn abort_and_drop_arrow_stream_on_thread(stream: Arc<ArrowStreamHandle>) {
    let stream_slot = Arc::new(StdMutex::new(Some(stream)));
    let worker_slot = Arc::clone(&stream_slot);
    let worker = thread::Builder::new()
        .name("zerobus-arrow-free".to_string())
        .spawn(move || {
            let mut slot = worker_slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let stream = slot
                .take()
                .expect("Arrow stream shutdown has exactly one owner");
            drop(slot);
            abort_and_drop_arrow_stream(stream);
        });

    let worker = match worker {
        Ok(worker) => worker,
        Err(error) => {
            // Leaking only the stream cannot preserve the callback guarantee: an ACK
            // can already have moved the last SDK-owned batch into the request body,
            // which may release it after this function returns.
            error!(%error, "Unable to start Arrow stream shutdown thread; aborting process");
            if crate::logging::callback_active() {
                let _ = writeln!(
                    std::io::stderr(),
                    "Unable to start Arrow stream shutdown thread; aborting process error={error}"
                );
            }
            std::process::abort();
        }
    };

    if worker.join().is_err() {
        fatal("Arrow stream shutdown thread panicked; aborting process");
    }
}

/// Frees an Arrow Flight stream instance. Free does not flush, and it drops
/// unacknowledged batches for both stream kinds.
///
/// To keep the data: call `zerobus_arrow_stream_close` after every ingest callback has
/// run, or wait for a successful `zerobus_arrow_stream_close_async` callback. A successful
/// async close covers every earlier async ingest that succeeded. Check each ingest callback:
/// a failed ingest is not kept. Wait for callbacks of ingests that may still be starting on
/// other threads. Then free the stream. If close fails, read
/// `zerobus_arrow_stream_get_unacked_batches` before free, not from inside a callback, or
/// call `zerobus_arrow_stream_get_unacked_batches_async` and free in its callback.
///
/// IPC-only streams: free does not block except while the last handle waits for
/// a running stats callback. Pending async operations still run, and the
/// stream runs with them, headers-provider and token callbacks included, until the last
/// one completes. Without a `free_user_data` hook, nothing tells the caller when
/// `user_data` is safe to free. To free it, pass a `free_user_data` hook: it runs only
/// after the last headers-provider or token callback has returned.
/// Each async completion callback runs once and can run after free returns.
///
/// C Data streams: once the stream accepts an Arrow C Data batch, free aborts it and blocks
/// until background shutdown completes, every Flight request body reaches EOF or is dropped,
/// and all retained foreign owners are released. Unacknowledged batches are dropped after
/// a pending `zerobus_sdk_recreate_arrow_stream_with_copy_async` finishes copying them. Free
/// does not wait for that recreate's connection, authentication, or replay. Other pending
/// async operations fail, except an ingest that already queued its batch: it still reports its
/// offset. Each async completion callback runs once and can run after free returns.
/// If shutdown takes longer than 30 seconds, it logs a warning every 30 seconds while
/// continuing to wait; it does not return on a timeout.
/// When the calling restrictions below are respected, no C Data release callback for that
/// stream can run after this function returns. During required C Data shutdown, an internal
/// shutdown panic, a required helper-thread spawn failure, or a helper-thread panic terminates the
/// process rather than returning without that guarantee.
///
/// Do not call this function from the only thread, event loop, or runtime lock that a C Data
/// release callback needs in order to complete. For example, a caller must not hold the Python
/// GIL if a release callback must reacquire it, or block a single-threaded event loop/runtime
/// used by that callback. Offload this synchronous function to a blocking or OS thread, release
/// any required runtime locks, and continue servicing the event loop until the call completes.
///
/// Do not call any function on this handle concurrently with free. Already-scheduled
/// operations and their completion callbacks may run; a completion callback may free its
/// stream. After C Data import, do not call free from a C Data release, headers-provider,
/// or token callback of this stream. Shutdown waits for C Data release callbacks, not for
/// headers-provider or token callbacks: one of those can still be running when free returns,
/// and `free_user_data` runs after it returns.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_free(stream: *mut CArrowStream) {
    ffi_guard(ptr::null_mut(), (), move || {
        if !stream.is_null() {
            unsafe {
                let stream = Arc::from_raw(stream as *const ArrowStreamHandle);
                let stats = stream
                    .stats
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                drop(stats);
                if !arrow_stream_has_ingested_c_data(&stream) {
                    drop(stream);
                    return;
                }
                match tokio::runtime::Handle::try_current() {
                    Ok(handle)
                        if handle.runtime_flavor()
                            == tokio::runtime::RuntimeFlavor::MultiThread =>
                    {
                        tokio::task::block_in_place(|| abort_and_drop_arrow_stream(stream));
                    }
                    Ok(_) => abort_and_drop_arrow_stream_on_thread(stream),
                    Err(_) => abort_and_drop_arrow_stream(stream),
                }
            }
        }
    })
}

/// Ingests one Arrow RecordBatch supplied as Arrow IPC stream bytes.
///
/// `ipc_bytes` must be a valid Arrow IPC stream (schema + one record batch).
/// The bytes are deserialised to a RecordBatch internally. Works with all
/// compression settings. Returns the logical offset assigned to this batch, or -1 on error.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_ingest_batch(
    stream: *mut CArrowStream,
    ipc_bytes: *const u8,
    ipc_len: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, -1, move || {
        if ipc_bytes.is_null() || ipc_len == 0 {
            write_error_code(
                result,
                "IPC bytes are required",
                false,
                input_error_code(ipc_bytes.is_null()),
            );
            return -1;
        }

        let stream_ref = match validate_arrow_stream_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return -1;
            }
        };

        let bytes = unsafe { std::slice::from_raw_parts(ipc_bytes, ipc_len) };

        let offset_res = RUNTIME.block_on(ingest_arrow_ipc_batch_slice(stream_ref, bytes));

        match offset_res {
            Ok(offset) => {
                write_success_result(result);
                offset
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                -1
            }
        }
    })
}

/// Releases a C Data pair the caller handed over, when both pointers are non-null.
///
/// # Safety
///
/// Each non-null pointer must be valid for reads and writes and point to an initialized
/// Arrow C Data struct. A struct that is already released is allowed: dropping it does
/// nothing. The storage stays with the caller, and its release callback is cleared after
/// this call.
unsafe fn release_c_data_pair(array: *mut CArrowArray, schema: *mut CArrowSchema) {
    if !array.is_null() && !schema.is_null() {
        unsafe {
            drop(FFI_ArrowArray::from_raw(array.cast::<FFI_ArrowArray>()));
            drop(FFI_ArrowSchema::from_raw(schema.cast::<FFI_ArrowSchema>()));
        }
    }
}

fn with_imported_c_data<R: Copy>(
    stream: *mut CArrowStream,
    array: *mut CArrowArray,
    schema: *mut CArrowSchema,
    result: *mut CResult,
    failure: R,
    stream_owner: Option<&ZerobusArrowStream>,
    ingest: impl FnOnce(&ZerobusArrowStream, RecordBatch) -> R,
) -> R {
    if !result_size_valid(result) {
        unsafe { release_c_data_pair(array, schema) };
        return failure;
    }
    ffi_guard(result, failure, move || {
        if array.is_null() || schema.is_null() {
            write_error_code(
                result,
                "ArrowArray and ArrowSchema pointers are required",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return failure;
        }
        let array = unsafe { FFI_ArrowArray::from_raw(array.cast::<FFI_ArrowArray>()) };
        let schema = unsafe { FFI_ArrowSchema::from_raw(schema.cast::<FFI_ArrowSchema>()) };
        if array.is_released() || schema.release().is_none() {
            write_invalid_argument(
                result,
                "Arrow C Data input has already been released",
                false,
            );
            return failure;
        }
        let stream = match stream_owner {
            Some(stream) => stream,
            None => match validate_arrow_stream_ptr(stream) {
                Ok(stream) => stream,
                Err(message) => {
                    write_error_code(result, message, false, ZEROBUS_ERROR_INVALID_POINTER);
                    return failure;
                }
            },
        };
        let batch = match unsafe { import_c_data_record_batch(array, schema) } {
            Ok(batch) => batch,
            Err(error) => {
                write_result(result, CResult::error(error));
                return failure;
            }
        };
        mark_arrow_stream_c_data_ingested(stream);
        ingest(stream, batch)
    })
}

/// Ingests one canonical Arrow C Data Interface RecordBatch.
///
/// When both `array` and `schema` are non-null, this function consumes them on
/// every success or error path. Their release callbacks are cleared before
/// validation, and the imported buffers may remain owned by the stream until
/// acknowledgment, recovery finalization, or stream destruction.
/// Once valid C Data is imported, `zerobus_arrow_stream_free` uses complete
/// shutdown for that stream; later IPC ingestion does not revert this mode.
///
/// Every non-null pointer must address a valid, properly aligned canonical
/// `ArrowArray` / `ArrowSchema` structure satisfying the Arrow C Data
/// Interface. All referenced children, dictionaries, buffers, `private_data`,
/// and release callbacks must remain valid for the lifetime required by the
/// producer contract. After ownership transfer, release callbacks may run on
/// any thread that drops the final owner, including SDK runtime/transport
/// threads or the thread calling `zerobus_arrow_stream_free`. They must be
/// thread-safe and must not unwind or throw across the C ABI.
///
/// Malformed, dangling, or malicious structures are caller undefined behavior
/// and cannot be safely validated by this function.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_ingest_c_data(
    stream: *mut CArrowStream,
    array: *mut CArrowArray,
    schema: *mut CArrowSchema,
    result: *mut CResult,
) -> i64 {
    ffi_guard(ptr::null_mut(), -1, move || {
        with_imported_c_data(
            stream,
            array,
            schema,
            result,
            -1,
            None,
            |stream, batch| match RUNTIME.block_on(stream.ingest_batch(batch)) {
                Ok(offset) => {
                    write_success_result(result);
                    offset
                }
                Err(error) => {
                    write_result(result, CResult::error(error));
                    -1
                }
            },
        )
    })
}

/// Ingests one Arrow RecordBatch supplied as Arrow IPC stream bytes.
///
/// Equivalent to `zerobus_arrow_stream_ingest_batch`. Both functions deserialise the IPC
/// bytes to a `RecordBatch` and re-encode with the stream's compression settings, so
/// either works regardless of whether the stream was created with compression.
/// Returns the logical offset assigned to this batch, or -1 on error.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_ingest_batch_via_record_batch(
    stream: *mut CArrowStream,
    ipc_bytes: *const u8,
    ipc_len: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, -1, move || {
        if ipc_bytes.is_null() || ipc_len == 0 {
            write_error_code(
                result,
                "IPC bytes are required",
                false,
                input_error_code(ipc_bytes.is_null()),
            );
            return -1;
        }

        let stream_ref = match validate_arrow_stream_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return -1;
            }
        };

        let bytes = unsafe { std::slice::from_raw_parts(ipc_bytes, ipc_len) };

        let offset_res = RUNTIME.block_on(ingest_arrow_ipc_batch_slice(stream_ref, bytes));

        match offset_res {
            Ok(offset) => {
                write_success_result(result);
                offset
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                -1
            }
        }
    })
}

/// Waits until the server acknowledges the batch at the given logical offset.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_wait_for_offset(
    stream: *mut CArrowStream,
    offset: i64,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream_ref = match validate_arrow_stream_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };

        let res = RUNTIME.block_on(async { stream_ref.wait_for_offset(offset).await });

        match res {
            Ok(()) => {
                write_success_result(result);
                true
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                false
            }
        }
    })
}

/// Flushes pending batches and waits for their acknowledgment. Only ingests that
/// have an offset when the call starts are covered. Not ordered with async calls; wait
/// for their ingest callbacks first.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_flush(
    stream: *mut CArrowStream,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream_ref = match validate_arrow_stream_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };

        let res = RUNTIME.block_on(async { stream_ref.flush().await });

        match res {
            Ok(()) => {
                write_success_result(result);
                true
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                false
            }
        }
    })
}

/// Gracefully closes the stream, flushing pending batches first. Only ingests
/// that have an offset when the call starts are covered. Not ordered with async calls;
/// wait for their ingest callbacks first. Call close only after
/// every other call on this handle has returned, and every async call after its
/// callback has run. The exception is `zerobus_arrow_stream_get_stats`, which may
/// run during close. On failure, unacknowledged batches stay readable with
/// `zerobus_arrow_stream_get_unacked_batches` or its async form until free.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_close(
    stream: *mut CArrowStream,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream_ref = match validate_arrow_stream_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };

        let res = RUNTIME.block_on(async { close_arrow_stream(stream_ref).await });

        match res {
            Ok(()) => {
                write_success_result(result);
                true
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                false
            }
        }
    })
}

/// Returns all unacknowledged batches from a closed or failed stream as Arrow IPC bytes.
///
/// Each batch is serialized as a self-contained Arrow IPC stream (schema + one batch).
/// The returned array must be freed with `zerobus_arrow_free_batch_array`.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_get_unacked_batches(
    stream: *mut CArrowStream,
    result: *mut CResult,
) -> CArrowBatchArray {
    ffi_guard(result, EMPTY_ARROW_BATCH_ARRAY, move || {
        let stream_ref = match validate_arrow_stream_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return EMPTY_ARROW_BATCH_ARRAY;
            }
        };

        let batches_res = RUNTIME.block_on(async { stream_ref.get_unacked_batches().await });

        match batches_res
            .and_then(|batches| arrow_batches_to_ipc(batches).map(ipc_batches_to_c_array))
        {
            Ok(array) => {
                write_success_result(result);
                array
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                EMPTY_ARROW_BATCH_ARRAY
            }
        }
    })
}

// Encodes each batch as its own IPC stream. On an error or a panic, the batches
// already encoded drop with `owned`.
#[allow(clippy::result_large_err)]
fn arrow_batches_to_ipc(batches: Vec<RecordBatch>) -> ZerobusResult<Vec<Box<[u8]>>> {
    let mut owned: Vec<Box<[u8]>> = Vec::with_capacity(batches.len());
    for batch in &batches {
        owned.push(record_batch_to_ipc_bytes(batch)?.into_boxed_slice());
    }
    Ok(owned)
}

// Infallible: pre-sized pushes, `Box::into_raw`, and `into_boxed_slice` on
// len == capacity vecs never panic, so no batch can leak between taking raw
// ownership and returning. `into_boxed_slice` guarantees capacity == len, so the
// matching `Box::from_raw` in `zerobus_arrow_free_batch_array` is sound.
fn ipc_batches_to_c_array(owned: Vec<Box<[u8]>>) -> CArrowBatchArray {
    if owned.is_empty() {
        return EMPTY_ARROW_BATCH_ARRAY;
    }
    let count = owned.len();
    let mut batch_ptrs: Vec<*mut u8> = Vec::with_capacity(count);
    let mut batch_lens: Vec<usize> = Vec::with_capacity(count);
    for bytes in owned {
        batch_lens.push(bytes.len());
        batch_ptrs.push(Box::into_raw(bytes) as *mut u8);
    }
    CArrowBatchArray {
        batches: Box::into_raw(batch_ptrs.into_boxed_slice()) as *mut *mut u8,
        lengths: Box::into_raw(batch_lens.into_boxed_slice()) as *mut usize,
        count,
    }
}

/// Frees a `CArrowBatchArray` returned by `zerobus_arrow_stream_get_unacked_batches`
/// or passed to an `ArrowBatchArrayAsyncCallback`.
#[no_mangle]
pub extern "C" fn zerobus_arrow_free_batch_array(array: CArrowBatchArray) {
    ffi_guard(ptr::null_mut(), (), move || {
        if array.count == 0 {
            return;
        }
        unsafe {
            if !array.batches.is_null() && !array.lengths.is_null() {
                // Reconstruct as Box<[T]> using the original length. This is safe because
                // the pointers were produced by Box::into_raw(vec.into_boxed_slice()),
                // which guarantees capacity == len.
                let ptrs = Box::from_raw(std::ptr::slice_from_raw_parts_mut(
                    array.batches,
                    array.count,
                ));
                let lens = Box::from_raw(std::ptr::slice_from_raw_parts_mut(
                    array.lengths,
                    array.count,
                ));
                for (&ptr, &len) in ptrs.iter().zip(lens.iter()) {
                    if !ptr.is_null() && len > 0 {
                        // Each batch slice was produced by Box::into_raw(bytes.into_boxed_slice()),
                        // so capacity == len and this reconstruction is sound.
                        let _ = Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len));
                    }
                }
            }
        }
    })
}

/// Returns whether the Arrow stream has been closed.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_is_closed(stream: *mut CArrowStream) -> bool {
    // No CResult out-param; on a caught panic return `true` (treat as closed),
    // matching the answer for an invalid handle.
    ffi_guard(
        ptr::null_mut(),
        true,
        move || match validate_arrow_stream_ptr(stream) {
            Ok(s) => s.is_closed(),
            Err(_) => true,
        },
    )
}

/// (Beta) Writes a snapshot of Arrow stream counters to `out`.
///
/// See `zerobus_stream_get_stats` for the output and error contract. Safe to
/// call from any thread, including during close, but not during free.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_get_stats(
    stream: *mut CArrowStream,
    out: *mut CStreamStats,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream = match validate_arrow_stream_ptr(stream) {
            Ok(stream) => stream,
            Err(message) => {
                write_error_code(result, message, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        write_stream_stats(out, result, || stream.stats())
    })
}

/// Fills `out` with the default Arrow stream configuration options.
///
/// Zero-initialize the struct (`= {0}`) and set `out->struct_size =
/// sizeof(CArrowStreamConfigurationOptions)` first. `out` must point to at least
/// `out->struct_size` writable bytes. Writes only those bytes, zeroes any part
/// this library does not know, and leaves `struct_size` as set. Returns false
/// and writes nothing when `out` is NULL or `struct_size` is smaller than the
/// end of `stream_paused_max_wait_time_ms` (88 bytes on 64-bit targets) or
/// above 4096 bytes. Safe to call from any thread.
// Not wrapped in `ffi_guard`: copies constants into the caller's struct and
// cannot panic.
#[no_mangle]
pub extern "C" fn zerobus_arrow_get_default_config(
    out: *mut CArrowStreamConfigurationOptions,
) -> bool {
    unsafe {
        write_sized_struct(
            out,
            ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE,
            ARROW_STREAM_CONFIGURATION_OPTIONS_FIELDS_END,
            &default_arrow_stream_configuration_options(),
        )
    }
}

// A completed future is dropped before the callback, so a callback may free its stream.
pub(crate) fn spawn_arrow<T: Send + 'static, C: Send + 'static>(
    future: impl Future<Output = ZerobusResult<T>> + Send + 'static,
    callback: C,
    user_data: *mut c_void,
    failure: T,
    invoke: fn(C, T, CResult, *mut c_void),
) {
    let user_data = SendPtr::new(user_data);
    RUNTIME.spawn(async move {
        let outcome = AssertUnwindSafe(future).catch_unwind().await;
        let (value, result) = match outcome {
            Ok(Ok(value)) => (value, CResult::success()),
            Ok(Err(error)) => (failure, CResult::error(error)),
            Err(payload) => {
                let message = panic_message(payload.as_ref());
                error!(panic = %message, "Arrow async operation panicked");
                (
                    failure,
                    CResult::message(&message, false, ZEROBUS_ERROR_PANIC),
                )
            }
        };
        invoke(callback, value, result, user_data.get());
    });
}

pub(crate) fn spawn_arrow_offset(
    future: impl Future<Output = ZerobusResult<i64>> + Send + 'static,
    callback: extern "C" fn(i64, *const CResult, *mut c_void),
    user_data: *mut c_void,
) {
    spawn_arrow(
        future,
        callback,
        user_data,
        -1,
        invoke_offset_async_callback,
    );
}

pub(crate) fn spawn_arrow_bool(
    future: impl Future<Output = ZerobusResult<()>> + Send + 'static,
    callback: extern "C" fn(bool, *const CResult, *mut c_void),
    user_data: *mut c_void,
) {
    spawn_arrow(
        async move { future.await.map(|()| true) },
        callback,
        user_data,
        false,
        invoke_bool_async_callback,
    );
}

/// Schedules ingestion of an Arrow IPC stream containing one record batch.
///
/// Decodes `ipc_bytes` before returning; the decoded batch owns its buffers, so
/// the caller can release its bytes after the call. Invalid result size, null
/// stream or bytes, empty bytes, malformed IPC, schema mismatch, empty batch,
/// or a scheduling panic returns false without a callback. An invalid result size
/// is not written. Later ingest errors arrive in the callback. On success, the
/// callback runs once on an SDK runtime thread, possibly before return. `user_data`
/// must remain valid until the callback returns.
/// `max_inflight_batches` bounds admitted batches, not scheduled calls. Each call retains
/// the decoded batch while waiting for capacity. Bound the scheduling window, for example
/// by waiting for callbacks and flushing every N batches.
/// Sequential async ingest, flush and close calls on this stream are admitted in
/// submission order: a call is ordered after every such call on the same stream that
/// returned before it started, on any thread. Callbacks may run in a different order.
/// The callback offset means the batch is queued, not durable; see
/// `zerobus_arrow_stream_free` for how to keep the data.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_ingest_batch_async(
    stream: *mut CArrowStream,
    ipc_bytes: *const u8,
    ipc_len: usize,
    callback: OffsetAsyncCallback,
    user_data: *mut c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if ipc_bytes.is_null() || ipc_len == 0 {
            write_error_code(
                result,
                "IPC bytes are required",
                false,
                input_error_code(ipc_bytes.is_null()),
            );
            return false;
        }
        if stream.is_null() {
            write_error_code(
                result,
                "Arrow stream pointer is null",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return false;
        }
        let stream = unsafe { clone_arrow_stream_arc(stream) };
        let bytes = unsafe { std::slice::from_raw_parts(ipc_bytes, ipc_len) };
        let batch = match prepare_arrow_ipc_batch(stream.as_ref(), bytes) {
            Ok(batch) => batch,
            Err(error) => {
                write_result(result, CResult::error(error));
                return false;
            }
        };
        write_success_result(result);
        let ticket = arrow_admission_ticket(&stream);
        spawn_arrow_offset(
            async move {
                let admission = ticket.wait().await;
                let outcome = enqueue_validated_arrow_batch(stream.as_ref(), batch).await;
                drop(admission);
                outcome
            },
            callback,
            user_data,
        );
        true
    })
}

/// Schedules ingestion of one Arrow C Data RecordBatch.
///
/// The pair is imported before return and follows the ownership and release rules of
/// `zerobus_arrow_stream_ingest_c_data`, including on validation failure. On success,
/// the callback runs once on an SDK runtime thread, possibly before this function
/// returns. A NULL callback returns false with a non-retryable
/// `ZEROBUS_ERROR_INVALID_POINTER` error and does not schedule a task. Invalid
/// result size, null pointers, released or invalid C Data, or a scheduling panic
/// returns false without a callback. An invalid result size is not written. Later
/// ingest errors, including a schema mismatch and an empty batch, arrive in the
/// callback.
/// `user_data` must remain valid until the callback returns.
/// `max_inflight_batches` bounds admitted batches, not scheduled calls. Each call retains
/// imported C Data while waiting for capacity. Bound the scheduling window, for example
/// by waiting for callbacks and flushing every N batches.
/// Sequential async ingest, flush and close calls on this stream are admitted in
/// submission order: a call is ordered after every such call on the same stream that
/// returned before it started, on any thread. Callbacks may run in a different order.
/// The callback offset means the batch is queued, not durable; see
/// `zerobus_arrow_stream_free` for how to keep the data.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_ingest_c_data_async(
    stream: *mut CArrowStream,
    array: *mut CArrowArray,
    schema: *mut CArrowSchema,
    callback: OffsetAsyncCallback,
    user_data: *mut c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(ptr::null_mut(), false, move || {
        let Some(callback) = callback else {
            // Consume the pair as on every other validation failure.
            unsafe { release_c_data_pair(array, schema) };
            write_null_callback(result);
            return false;
        };

        // Keep the C Data import borrow backed until it returns, before scheduling.
        let stream_owner = if result_size_valid(result)
            && !array.is_null()
            && !schema.is_null()
            && !stream.is_null()
        {
            Some(unsafe { clone_arrow_stream_arc(stream) })
        } else {
            None
        };
        let mut batch = None;
        let scheduled = with_imported_c_data(
            stream,
            array,
            schema,
            result,
            false,
            stream_owner.as_deref().map(|v| &**v),
            |_, imported_batch| {
                batch = Some(imported_batch);
                true
            },
        );
        if !scheduled {
            return false;
        }

        // The outer guard runs with a null result, so a panic after the import
        // would return false with the caller's result still saying success.
        // This inner guard reports such a panic in the result like the IPC
        // entry points do. Success is written before the spawn, so a callback
        // that runs first cannot race the write; a scheduling panic overwrites
        // it with the panic error.
        ffi_guard(result, false, move || {
            let batch = batch.expect("successful C Data import returns a batch");
            let stream = stream_owner.expect("successful C Data import has a stream owner");
            write_success_result(result);
            let ticket = arrow_admission_ticket(&stream);
            spawn_arrow_offset(
                async move {
                    let admission = ticket.wait().await;
                    let outcome = stream.ingest_batch(batch).await;
                    drop(admission);
                    outcome
                },
                callback,
                user_data,
            );
            true
        })
    })
}

/// Schedules a wait for an Arrow batch offset.
///
/// Returns false without a callback on validation failure. Otherwise the callback runs
/// once on an SDK runtime thread, possibly before return. `user_data` must remain valid
/// until the callback returns. See `BoolAsyncCallback` for callback restrictions.
/// The wait does not take a turn after earlier async calls, so an acknowledged offset
/// succeeds at once, and the wait does not block later calls. Callbacks may run out of
/// order. If the offset is not acknowledged within `flush_timeout_ms`, the callback
/// reports a timeout (`ZEROBUS_ERROR_STREAM_CLOSED`).
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_wait_for_offset_async(
    stream: *mut CArrowStream,
    offset: i64,
    callback: BoolAsyncCallback,
    user_data: *mut c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if let Err(message) = validate_arrow_stream_ptr(stream) {
            write_error_code(result, message, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }
        let stream = unsafe { clone_arrow_stream_arc(stream) };
        write_success_result(result);
        spawn_arrow_bool(
            async move { stream.wait_for_offset(offset).await },
            callback,
            user_data,
        );
        true
    })
}

/// Schedules a flush of pending Arrow batches.
///
/// Returns false without a callback on validation failure. Otherwise the callback runs
/// once on an SDK runtime thread, possibly before return. `user_data` must remain valid
/// until the callback returns. See `BoolAsyncCallback` for callback restrictions.
/// Covers all earlier sequentially submitted async ingests that succeed, even if
/// their callbacks have not run. Callbacks may run in a different order.
/// The wait for earlier calls and the acknowledgment wait share one `flush_timeout_ms`,
/// counted from this call. When it runs out, the callback reports the flush timeout
/// (`ZEROBUS_ERROR_STREAM_CLOSED`, the same error as a flush that misses its
/// acknowledgments). If the budget runs out before the flush's turn, the flush covers
/// nothing and fails with the flush timeout, or with the stream's own error if the
/// stream has failed.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_flush_async(
    stream: *mut CArrowStream,
    callback: BoolAsyncCallback,
    user_data: *mut c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if let Err(message) = validate_arrow_stream_ptr(stream) {
            write_error_code(result, message, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }
        let stream = unsafe { clone_arrow_stream_arc(stream) };
        write_success_result(result);
        let ticket = arrow_admission_ticket_timed(&stream);
        spawn_arrow_bool(
            async move { flush_arrow_stream_ordered(&stream, ticket).await },
            callback,
            user_data,
        );
        true
    })
}

/// Schedules a graceful close of the Arrow stream.
///
/// Returns false without a callback on validation failure. Otherwise the callback runs
/// once on an SDK runtime thread, possibly before return. `user_data` must remain valid
/// until the callback returns. See `BoolAsyncCallback` for callback restrictions.
/// Covers all earlier sequentially submitted async ingests that succeed, even if
/// their callbacks have not run. Callbacks may run in a different order.
/// The wait for earlier calls and the close share one `flush_timeout_ms`, counted from
/// this call. If that wait runs out, close publishes anyway, so every earlier async
/// ingest that has not yet queued its batch (still waiting for its turn or for capacity)
/// fails with `ZEROBUS_ERROR_INVALID_STATE`. The usual cause is a recovery that is still
/// running: close interrupts it and reports the error that started it, such as
/// `ZEROBUS_ERROR_STREAM_CLOSED` after a server ack timeout or
/// `ZEROBUS_ERROR_CONNECTION_TIMEOUT` after a reconnect timed out, even if the covered
/// batches are durable. Otherwise close succeeds only if the batches it covers are
/// acknowledged by the deadline, and else reports the flush timeout
/// (`ZEROBUS_ERROR_STREAM_CLOSED`). Transport cleanup can add up to 500 ms after the
/// budget before the callback runs.
/// A wait or flush still running when close starts can fail; use the close result
/// instead. Do not race synchronous calls with this close. The exception is
/// `zerobus_arrow_stream_get_stats`, which may run during close. On failure,
/// unacknowledged batches stay readable with `zerobus_arrow_stream_get_unacked_batches`
/// or its async form until free.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_close_async(
    stream: *mut CArrowStream,
    callback: BoolAsyncCallback,
    user_data: *mut c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if let Err(message) = validate_arrow_stream_ptr(stream) {
            write_error_code(result, message, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }
        let stream = unsafe { clone_arrow_stream_arc(stream) };
        write_success_result(result);
        let ticket = arrow_admission_ticket_timed(&stream);
        spawn_arrow_bool(
            async move { close_arrow_stream_ordered(&stream, ticket).await },
            callback,
            user_data,
        );
        true
    })
}

/// Schedules a read of the unacknowledged batches of a closed or failed stream.
///
/// The callback receives the same array as `zerobus_arrow_stream_get_unacked_batches`
/// and owns it. Unlike that call, this one does not block, so it may be called
/// from an SDK callback. Returns false without a callback on validation failure.
/// An open stream fails in the callback with non-retryable
/// `ZEROBUS_ERROR_INVALID_STATE` and an empty array. Otherwise the callback runs
/// once on an SDK runtime thread, possibly before return, including when the task
/// panics, which surfaces as a non-retryable `ZEROBUS_ERROR_PANIC` failure.
/// `user_data` must remain valid until the callback returns. Do not free the stream
/// before the callback runs: free drops the unacknowledged batches. The callback
/// may free the stream.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_get_unacked_batches_async(
    stream: *mut CArrowStream,
    callback: ArrowBatchArrayAsyncCallback,
    user_data: *mut c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if let Err(message) = validate_arrow_stream_ptr(stream) {
            write_error_code(result, message, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }
        let stream = unsafe { clone_arrow_stream_arc(stream) };
        write_success_result(result);
        spawn_arrow(
            async move {
                let batches = stream.get_unacked_batches().await?;
                // The batches drop in the encoder, before this task drops
                // `stream`, as C Data free requires.
                encode_off_runtime(batches, arrow_batches_to_ipc).await
            },
            callback,
            user_data,
            Vec::new(),
            invoke_batch_array_async_callback,
        );
        true
    })
}

// IPC encoding is CPU work, so `encode` runs off the runtime workers and drops
// `batches` there. A panic in `encode` resumes on the calling task, so
// `spawn_arrow` reports it as `ZEROBUS_ERROR_PANIC`.
pub(crate) async fn encode_off_runtime(
    batches: Vec<RecordBatch>,
    encode: fn(Vec<RecordBatch>) -> ZerobusResult<Vec<Box<[u8]>>>,
) -> ZerobusResult<Vec<Box<[u8]>>> {
    match tokio::task::spawn_blocking(move || encode(batches)).await {
        Ok(batches) => batches,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => unreachable!("the static FFI runtime is never dropped"),
    }
}

pub(crate) fn invoke_batch_array_async_callback(
    callback: extern "C" fn(CArrowBatchArray, *const CResult, *mut c_void),
    batches: Vec<Box<[u8]>>,
    result: CResult,
    user_data: *mut c_void,
) {
    let batches = std::mem::ManuallyDrop::new(ipc_batches_to_c_array(batches));
    let callback_result = result;
    let panicked = catch_unwind(AssertUnwindSafe(|| unsafe {
        callback(std::ptr::read(&*batches), &callback_result, user_data)
    }))
    .is_err();
    if panicked {
        error!("async Arrow batch array callback panicked; contained at FFI boundary");
        zerobus_arrow_free_batch_array(std::mem::ManuallyDrop::into_inner(batches));
    }
    if !callback_result.error_message.is_null() {
        crate::stream::zerobus_free_error_message(callback_result.error_message);
    }
}

#[cfg(test)]
mod stats_gate_tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    };

    struct State {
        calls: AtomicUsize,
        entered: mpsc::Sender<()>,
        proceed: StdMutex<mpsc::Receiver<()>>,
    }

    extern "C" fn callback(_event: *const CStreamStat, user_data: *mut c_void) {
        let state = unsafe { &*(user_data as *const State) };
        state.calls.fetch_add(1, Ordering::SeqCst);
        let _ = state.entered.send(());
        let _ = state.proceed.lock().unwrap().recv();
    }

    #[test]
    fn failed_stats_recreate_releases_gate_share() {
        extern "C" fn noop_callback(_event: *const CStreamStat, _user_data: *mut c_void) {}
        let exporter = Arc::new(CallbackStatsExporter {
            callback: noop_callback,
            user_data: ptr::null_mut(),
            gate: Arc::new(AckGate::new()),
        });
        let (_server, endpoint) = RUNTIME
            .block_on(zerobus_test_support::flight::scripted::start_mock_flight_server())
            .unwrap();
        let sdk = ZerobusSdk::builder()
            .endpoint(endpoint)
            .unity_catalog_url("https://example.com")
            .tls_config(Arc::new(databricks_zerobus_ingest_sdk::NoTlsConfig))
            .build()
            .unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let stream = RUNTIME
            .block_on(
                sdk.stream_builder()
                    .table("catalog.schema.table")
                    .no_auth()
                    .arrow(schema)
                    .stats_exporter(Arc::clone(&exporter))
                    .build_arrow(),
            )
            .unwrap();
        let stream =
            ArrowStreamHandle::new(stream, StatsOwner(Some(Arc::clone(&exporter)))).into_raw();
        let pending = unsafe { StatsOwner::share(stream) };
        zerobus_arrow_stream_free(stream);

        let mut admitted = false;
        exporter.gate.run(|| admitted = true);
        assert!(admitted, "a pending recreate keeps the gate open");
        drop(pending); // The recreate failed.
        let mut admitted = false;
        exporter.gate.run(|| admitted = true);
        assert!(!admitted, "a failed recreate must close the gate");
    }

    #[test]
    fn stats_exporter_uses_ack_gate_until_last_release() {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (proceed_tx, proceed_rx) = mpsc::channel();
        let state = Box::new(State {
            calls: AtomicUsize::new(0),
            entered: entered_tx,
            proceed: StdMutex::new(proceed_rx),
        });
        let exporter = Arc::new(CallbackStatsExporter {
            callback,
            user_data: (&*state as *const State).cast_mut().cast(),
            gate: Arc::new(AckGate::new()),
        });
        let (_server, endpoint) = RUNTIME
            .block_on(zerobus_test_support::flight::scripted::start_mock_flight_server())
            .unwrap();
        let sdk = ZerobusSdk::builder()
            .endpoint(endpoint)
            .unity_catalog_url("https://example.com")
            .tls_config(Arc::new(databricks_zerobus_ingest_sdk::NoTlsConfig))
            .build()
            .unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let stream = RUNTIME
            .block_on(
                sdk.stream_builder()
                    .table("catalog.schema.table")
                    .no_auth()
                    .arrow(schema)
                    .stats_exporter(Arc::clone(&exporter))
                    .build_arrow(),
            )
            .unwrap();
        let stream = ArrowStreamHandle::new(stream, StatsOwner(Some(Arc::clone(&exporter))))
            .into_raw() as usize;
        let running = Arc::clone(&exporter);
        let task = std::thread::spawn(move || running.record(StreamStat::BatchAcked { offset: 1 }));
        entered_rx.recv_timeout(Duration::from_secs(20)).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let free = std::thread::spawn(move || {
            zerobus_arrow_stream_free(stream as *mut CArrowStream);
            done_tx.send(()).unwrap();
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let mut admitted = false;
            exporter.gate.run(|| admitted = true);
            if !admitted {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "gate did not close");
            std::thread::yield_now();
        }
        assert!(done_rx.try_recv().is_err());
        proceed_tx.send(()).unwrap();
        done_rx.recv_timeout(Duration::from_secs(20)).unwrap();
        task.join().unwrap();
        free.join().unwrap();
        exporter.record(StreamStat::BatchAcked { offset: 2 });
        assert_eq!(state.calls.load(Ordering::SeqCst), 1);
    }
}
