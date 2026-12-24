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
    abort_arrow_stream_and_wait, arrow_stream_has_ingested_c_data, close_arrow_stream_ordered,
    enqueue_validated_arrow_batch, flush_arrow_stream_ordered, ingest_arrow_ipc_batch_slice,
    mark_arrow_stream_c_data_ingested, prepare_arrow_ipc_batch,
};
use databricks_zerobus_ingest_sdk::{
    ArrowCompression, ArrowDictionaryHandling, ArrowSchema, HeadersProvider, RecordBatch,
    StreamBuilder, ZerobusArrowStream, ZerobusError, ZerobusResult, ZerobusSdk,
};
use futures::FutureExt;
use std::future::Future;
use std::io::Write as _;
use std::os::raw::{c_char, c_void};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::thread;
use std::time::Duration;
use tokio::sync::oneshot;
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

/// Configuration options for Arrow Flight streams.
///
/// Zero-initialize the struct (`= {0}`), set `struct_size` to
/// `sizeof(CArrowStreamConfigurationOptions)`, then call
/// `zerobus_arrow_get_default_config` before changing fields. New fields are
/// only appended. An appended field must start at or after the previous
/// `sizeof`. A `struct_size` smaller than the end of
/// `stream_paused_max_wait_time_ms` (88 bytes on 64-bit targets), above 4096
/// bytes, or a larger struct with non-zero unknown bytes, fails stream creation
/// with a non-retryable error. Older sizes get defaults for fields they do not
/// cover. Every `bool` field must hold 0 or 1.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct CArrowStreamConfigurationOptions {
    pub struct_size: usize,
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
    /// Must be 0; another value fails stream creation with a non-retryable
    /// error. Reserved for ABI compatibility.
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
    /// Optional ID from zerobus_arrow_stats_register. Zero disables telemetry.
    pub stats_exporter_id: u64,
}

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
    std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_exporter_id)
        + std::mem::size_of::<u64>();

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
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<CArrowStreamConfigurationOptions>() == 112);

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
        stats_exporter_id: 0,
    }
}

impl CArrowStreamConfigurationOptions {
    /// Returns `max_inflight_batches` as the core's `usize`.
    pub(crate) fn max_inflight_batches_usize(&self) -> ZerobusResult<usize> {
        usize::try_from(self.max_inflight_batches).map_err(|_| {
            ZerobusError::InvalidArgument(format!(
                "max_inflight_batches {} exceeds the maximum {}",
                self.max_inflight_batches,
                usize::MAX
            ))
        })
    }
}

pub(crate) struct ArrowOptions {
    config: CArrowStreamConfigurationOptions,
    exporter: Option<Arc<crate::telemetry::ArrowExporter>>,
}

impl std::ops::Deref for ArrowOptions {
    type Target = CArrowStreamConfigurationOptions;

    fn deref(&self) -> &Self::Target {
        &self.config
    }
}

/// Reads caller Arrow options. NULL means core defaults and gives `None`.
///
/// # Safety
/// A non-null pointer must point to at least `struct_size` readable bytes.
pub(crate) unsafe fn read_arrow_stream_configuration_options(
    options: *const CArrowStreamConfigurationOptions,
) -> ZerobusResult<Option<ArrowOptions>> {
    if options.is_null() {
        return Ok(None);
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
    let start = std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_exporter_id);
    if read.struct_size > start && read.struct_size < start + std::mem::size_of::<u64>() {
        return Err(ZerobusError::InvalidArgument(
            "Arrow struct_size ends inside stats_exporter_id".into(),
        ));
    }
    Ok(Some(ArrowOptions {
        exporter: crate::telemetry::exporter(read.stats_exporter_id)?,
        config: read,
    }))
}

/// An array of Arrow IPC-encoded batches, returned by `zerobus_arrow_stream_get_unacked_batches`.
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

/// One-shot callback for an unacknowledged batch snapshot.
/// The recipient owns `batches` and must free it with `zerobus_arrow_free_batch_array`.
/// `result` is valid only during the callback. Runs on an SDK runtime thread;
/// it must not unwind or call blocking FFI operations other than stream free.
pub type ArrowBatchArrayAsyncCallback = extern "C" fn(
    batches: CArrowBatchArray,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
);

// The core stream is first so test hooks can inspect it through the opaque pointer.
#[repr(C)]
pub(crate) struct FfiArrowStream {
    stream: ZerobusArrowStream,
    recreation: AtomicU8,
    tail: StdMutex<Option<oneshot::Receiver<()>>>,
    snapshots: Arc<tokio::sync::RwLock<()>>,
}

impl FfiArrowStream {
    // A strong reference keeps the handle live, but C Data free explicitly
    // clears retained batches. Reserve the snapshot before returning to C,
    // even if the async operation has not been polled yet.
    pub(crate) fn reserve_snapshot(&self) -> tokio::sync::OwnedRwLockReadGuard<()> {
        Arc::clone(&self.snapshots)
            .try_read_owned()
            .expect("free must not race scheduling")
    }
}

impl std::ops::Deref for FfiArrowStream {
    type Target = ZerobusArrowStream;
    fn deref(&self) -> &Self::Target {
        &self.stream
    }
}

pub(crate) fn arrow_stream_into_raw(stream: ZerobusArrowStream) -> *mut CArrowStream {
    Arc::into_raw(Arc::new(FfiArrowStream {
        stream,
        recreation: AtomicU8::new(RECREATE_AVAILABLE),
        tail: StdMutex::new(None),
        snapshots: Arc::default(),
    })) as *mut CArrowStream
}

const RECREATE_AVAILABLE: u8 = 0;
const RECREATE_IN_PROGRESS: u8 = 1;
const RECREATE_SUCCEEDED: u8 = 2;

// A failed attempt leaves the source snapshot available for a retry.
pub(crate) struct ArrowRecreation<'a> {
    state: &'a AtomicU8,
    succeeded: bool,
}

impl<'a> ArrowRecreation<'a> {
    #[allow(clippy::result_large_err)]
    pub(crate) fn begin(stream: &'a FfiArrowStream) -> ZerobusResult<Self> {
        match stream.recreation.compare_exchange(
            RECREATE_AVAILABLE,
            RECREATE_IN_PROGRESS,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Ok(Self {
                state: &stream.recreation,
                succeeded: false,
            }),
            Err(RECREATE_IN_PROGRESS) => Err(ZerobusError::InvalidStateError(
                "Arrow stream recreation is already in progress".to_string(),
            )),
            Err(_) => Err(ZerobusError::InvalidStateError(
                "Arrow stream has already been recreated; use its replacement".to_string(),
            )),
        }
    }

    pub(crate) fn finish(mut self) {
        self.succeeded = true;
    }
}

impl Drop for ArrowRecreation<'_> {
    fn drop(&mut self) {
        self.state.store(
            if self.succeeded {
                RECREATE_SUCCEEDED
            } else {
                RECREATE_AVAILABLE
            },
            Ordering::Release,
        );
    }
}

// Reserve a position before spawning: workers may poll in any order. Only
// wake the immediate successor, even when many ingests are waiting for space.
// Dropping an admitted ticket advances the queue on both success and error.
struct AdmissionTicket {
    previous: Option<oneshot::Receiver<()>>,
    next: Option<oneshot::Sender<()>>,
}

impl AdmissionTicket {
    fn new(stream: &FfiArrowStream) -> Self {
        let (next, tail) = oneshot::channel();
        let previous = stream
            .tail
            .lock()
            .expect("Arrow admission lock")
            .replace(tail);
        Self {
            previous,
            next: Some(next),
        }
    }

    async fn wait(&mut self) -> ZerobusResult<()> {
        if let Some(previous) = &mut self.previous {
            previous
                .await
                .map_err(|_| ZerobusError::InvalidStateError("Arrow admission stopped".into()))?;
            self.previous = None;
        }
        Ok(())
    }
}

impl Drop for AdmissionTicket {
    fn drop(&mut self) {
        // A cancelled task that never reached the front must not let a later
        // submission overtake a still-running predecessor.
        if self.previous.is_none() {
            if let Some(next) = self.next.take() {
                let _ = next.send(());
            }
        }
    }
}

// ---- Arrow pointer validation helpers ----

pub(crate) fn validate_arrow_stream_ptr<'a>(
    stream: *mut CArrowStream,
) -> Result<&'a FfiArrowStream, &'static str> {
    if stream.is_null() {
        return Err("Arrow stream pointer is null");
    }
    unsafe { Ok(&*(stream as *const FfiArrowStream)) }
}

/// Clones the reference held by a live Arrow stream handle.
///
/// # Safety
/// `stream` must be a live pointer returned by an Arrow stream create function.
pub(crate) unsafe fn clone_arrow_stream_arc(stream: *mut CArrowStream) -> Arc<FfiArrowStream> {
    Arc::increment_strong_count(stream as *const FfiArrowStream);
    Arc::from_raw(stream as *const FfiArrowStream)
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
pub(crate) fn record_batch_to_ipc_bytes(batch: &RecordBatch) -> ZerobusResult<Vec<u8>> {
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

pub(crate) fn apply_c_arrow_stream_options<'a>(
    builder: StreamBuilder<'a>,
    c: &ArrowOptions,
) -> ZerobusResult<StreamBuilder<'a>> {
    let builder = match &c.exporter {
        Some(exporter) => builder.stats_exporter(Arc::clone(exporter)),
        None => builder,
    };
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
    options: Option<&ArrowOptions>,
) -> ZerobusResult<ZerobusArrowStream> {
    let mut builder = auth
        .apply_to_builder(sdk_ref.stream_builder().table(table_name))
        .arrow(schema);
    if let Some(options) = options {
        builder = apply_c_arrow_stream_options(builder, options)?;
    }
    builder.build_arrow().await
}

// ---- Arrow FFI functions ----

/// Creates an Arrow Flight stream authenticated with OAuth client credentials.
///
/// `schema_ipc_bytes` must point to Arrow IPC stream bytes encoding only the schema
/// (write an empty IPC stream with just the schema message).
///
/// Fails with a non-retryable error when called from inside an ack, headers,
/// or async completion callback.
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
        if blocking_call_in_ffi_callback(result) {
            return ptr::null_mut();
        }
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

            let mut builder = sdk_ref
                .stream_builder()
                .table(table_name_str)
                .oauth(client_id_str, client_secret_str)
                .arrow(schema);
            if let Some(options) = arrow_options.as_ref() {
                builder = apply_c_arrow_stream_options(builder, options).map_err(CResult::error)?;
            }

            let stream = builder.build_arrow().await.map_err(CResult::error)?;

            Ok::<*mut CArrowStream, CResult>(arrow_stream_into_raw(stream))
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
/// Fails with a non-retryable error when called from inside an ack, headers,
/// or async completion callback.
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
        if blocking_call_in_ffi_callback(result) {
            return ptr::null_mut();
        }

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

            let mut builder = sdk_ref
                .stream_builder()
                .table(table_name_str)
                .headers_provider(headers_provider)
                .arrow(schema);
            if let Some(options) = arrow_options.as_ref() {
                builder = apply_c_arrow_stream_options(builder, options).map_err(CResult::error)?;
            }

            let stream = builder.build_arrow().await.map_err(CResult::error)?;

            Ok::<*mut CArrowStream, CResult>(arrow_stream_into_raw(stream))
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
/// Fails with a non-retryable error when called from inside an ack, headers,
/// or async completion callback.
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
        // INVARIANT: take ownership of `user_data` *before* any fallible work, so
        // that the supplier's Drop frees it exactly once on every error path below.
        let owner = CallbackIdpTokenSupplier::new(idp_token_callback, user_data, free_user_data);
        if blocking_call_in_ffi_callback(result) {
            return ptr::null_mut();
        }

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

            let mut builder = sdk_ref
                .stream_builder()
                .table(table_name_str)
                .federated_auth(auth.idp_token_supplier, auth.client_id)
                .arrow(schema);
            if let Some(options) = arrow_options.as_ref() {
                builder = apply_c_arrow_stream_options(builder, options).map_err(CResult::error)?;
            }

            // Keep the typed error so a transient IdP failure stays retryable.
            let stream = builder.build_arrow().await.map_err(CResult::error)?;
            Ok::<*mut CArrowStream, CResult>(arrow_stream_into_raw(stream))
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

fn abort_and_drop_arrow_stream(stream: Arc<FfiArrowStream>) {
    let mut stream = Some(stream);
    let shutdown = catch_unwind(AssertUnwindSafe(|| {
        let stream_ref = stream
            .as_ref()
            .expect("Arrow stream must remain owned during shutdown");
        RUNTIME.block_on(async {
            let shutdown = async {
                // Wait only for scheduled snapshots before aborting. Other
                // operations can depend on the abort to release capacity.
                let _exclusive = stream_ref.snapshots.write().await;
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

fn abort_and_drop_arrow_stream_on_thread(stream: Arc<FfiArrowStream>) {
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
/// To keep the data: wait until every ingest callback has run, then call
/// `zerobus_arrow_stream_close` or wait for a successful
/// `zerobus_arrow_stream_close_async` callback, then free. If close fails, read
/// `zerobus_arrow_stream_get_unacked_batches` before free, not from inside a
/// callback.
///
/// IPC-only streams: free does not block. Pending async operations still run, and the
/// stream runs with them, headers-provider and token callbacks included, until the last
/// one completes. Without a `free_user_data` hook, nothing tells the caller when
/// `user_data` is safe to free. To free it, pass a `free_user_data` hook: it runs only
/// after the last headers-provider or token callback has returned.
/// Each callback runs once and can run after free returns.
///
/// C Data streams: once the stream accepts an Arrow C Data batch, free aborts it and blocks
/// until background shutdown completes, every Flight request body reaches EOF or is dropped,
/// and all retained foreign owners are released. Free lets scheduled snapshots and
/// with-copy recreations capture the unacknowledged batches before discarding them.
/// Other pending operations can fail on abort. An ingest that already queued its batch
/// still reports its offset. Each callback runs once and can run after free returns.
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
                let stream = Arc::from_raw(stream as *const FfiArrowStream);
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

async fn ingest_ordered_ipc(stream: &FfiArrowStream, bytes: &[u8]) -> ZerobusResult<i64> {
    use databricks_zerobus_ingest_sdk::internal::arrow_stream_ingest_admission_closed;

    let mut ticket = AdmissionTicket::new(stream);
    // Decode concurrently on caller threads. Even a failed decode must take
    // its turn so the next submission cannot overtake the preceding one.
    let batch = (!arrow_stream_ingest_admission_closed(stream))
        .then(|| prepare_arrow_ipc_batch(stream, bytes));
    ticket.wait().await?;
    match batch {
        Some(batch) if !arrow_stream_ingest_admission_closed(stream) => {
            enqueue_validated_arrow_batch(stream, batch?).await
        }
        // Preserve the core's closed-stream error, even for invalid bytes.
        _ => ingest_arrow_ipc_batch_slice(stream, bytes).await,
    }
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

        let offset_res = RUNTIME.block_on(ingest_ordered_ipc(stream_ref, bytes));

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
    stream_owner: Option<&FfiArrowStream>,
    ingest: impl FnOnce(&FfiArrowStream, RecordBatch) -> R,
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
            |stream, batch| match RUNTIME.block_on(async {
                let mut ticket = AdmissionTicket::new(stream);
                ticket.wait().await?;
                stream.ingest_batch(batch).await
            }) {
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

        let offset_res = RUNTIME.block_on(ingest_ordered_ipc(stream_ref, bytes));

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

/// Flushes pending batches and waits for their acknowledgment.
/// Covers all earlier successful ingests, including asynchronous submissions.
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

        let res = RUNTIME.block_on(async {
            let mut ticket = AdmissionTicket::new(stream_ref);
            ticket.wait().await?;
            flush_arrow_stream_ordered(stream_ref, move || drop(ticket)).await
        });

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

/// Gracefully closes the stream, flushing pending batches first. This includes
/// earlier asynchronous ingests. Finish pending waits and flushes before close.
/// On failure, unacknowledged batches stay readable with
/// `zerobus_arrow_stream_get_unacked_batches` until free.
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

        let res = RUNTIME.block_on(async {
            let mut ticket = AdmissionTicket::new(stream_ref);
            ticket.wait().await?;
            close_arrow_stream_ordered(stream_ref, move || drop(ticket)).await
        });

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
    ffi_guard(
        result,
        CArrowBatchArray {
            batches: ptr::null_mut(),
            lengths: ptr::null_mut(),
            count: 0,
        },
        move || {
            let empty = CArrowBatchArray {
                batches: ptr::null_mut(),
                lengths: ptr::null_mut(),
                count: 0,
            };

            let stream_ref = match validate_arrow_stream_ptr(stream) {
                Ok(s) => s,
                Err(msg) => {
                    write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                    return empty;
                }
            };

            let batches_res = RUNTIME.block_on(async { stream_ref.get_unacked_batches().await });

            match batches_res {
                Ok(batches) => match arrow_batches_to_c_array(batches) {
                    Ok(array) => {
                        write_success_result(result);
                        array
                    }
                    Err(err) => {
                        write_result(result, CResult::error(err));
                        empty
                    }
                },
                Err(err) => {
                    write_result(result, CResult::error(err));
                    empty
                }
            }
        },
    )
}

#[allow(clippy::result_large_err)]
fn arrow_batches_to_bytes(batches: Vec<RecordBatch>) -> ZerobusResult<Vec<Vec<u8>>> {
    batches.iter().map(record_batch_to_ipc_bytes).collect()
}

fn arrow_bytes_to_c_array(batches: Vec<Vec<u8>>) -> CArrowBatchArray {
    let mut owned = Vec::with_capacity(batches.len());
    for batch in batches {
        owned.push(batch.into_boxed_slice());
    }
    let count = owned.len();
    if count == 0 {
        return CArrowBatchArray {
            batches: ptr::null_mut(),
            lengths: ptr::null_mut(),
            count: 0,
        };
    }
    let mut pointers = Vec::with_capacity(count);
    let mut lengths = Vec::with_capacity(count);
    for bytes in owned {
        lengths.push(bytes.len());
        pointers.push(Box::into_raw(bytes) as *mut u8);
    }
    CArrowBatchArray {
        batches: Box::into_raw(pointers.into_boxed_slice()) as *mut *mut u8,
        lengths: Box::into_raw(lengths.into_boxed_slice()) as *mut usize,
        count,
    }
}

#[allow(clippy::result_large_err)]
fn arrow_batches_to_c_array(batches: Vec<RecordBatch>) -> ZerobusResult<CArrowBatchArray> {
    arrow_batches_to_bytes(batches).map(arrow_bytes_to_c_array)
}

/// Frees a `CArrowBatchArray` returned by `zerobus_arrow_stream_get_unacked_batches`
/// or transferred to an `ArrowBatchArrayAsyncCallback`.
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
        let _scope = FfiCallbackScope::enter();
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
/// Sequential calls receive offsets in submission order. Callbacks can run out of order.
/// The callback offset means the batch is queued, not durable;
/// see `zerobus_arrow_stream_free` for how to keep the data.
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
        let mut ticket = AdmissionTicket::new(&stream);
        write_success_result(result);
        spawn_arrow_offset(
            async move {
                ticket.wait().await?;
                enqueue_validated_arrow_batch(stream.as_ref(), batch).await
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
/// Sequential calls receive offsets in submission order. Callbacks can run out of order.
/// The callback offset means the batch is queued, not durable;
/// see `zerobus_arrow_stream_free` for how to keep the data.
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
            stream_owner.as_deref(),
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
            let mut ticket = AdmissionTicket::new(&stream);
            write_success_result(result);
            spawn_arrow_offset(
                async move {
                    ticket.wait().await?;
                    stream.ingest_batch(batch).await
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
/// Covers all earlier successful ingests, even if their callbacks are still pending.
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
        let mut ticket = AdmissionTicket::new(&stream);
        write_success_result(result);
        spawn_arrow_bool(
            async move {
                ticket.wait().await?;
                flush_arrow_stream_ordered(&stream, move || drop(ticket)).await
            },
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
/// Covers all earlier successful ingests, even if their callbacks are still pending.
/// A wait or flush still running when close starts may fail. Use the close result.
/// On failure, unacknowledged batches stay readable with
/// `zerobus_arrow_stream_get_unacked_batches` until free.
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
        let mut ticket = AdmissionTicket::new(&stream);
        write_success_result(result);
        spawn_arrow_bool(
            async move {
                ticket.wait().await?;
                close_arrow_stream_ordered(&stream, move || drop(ticket)).await
            },
            callback,
            user_data,
        );
        true
    })
}

/// Schedules an IPC snapshot of a closed stream. On a true return the callback
/// runs once, possibly before return, and owns the returned array. On false no
/// callback runs. Keep user_data valid until the callback returns.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_get_unacked_batches_async(
    stream: *mut CArrowStream,
    callback: ArrowBatchArrayAsyncCallback,
    user_data: *mut c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        if let Err(message) = validate_arrow_stream_ptr(stream) {
            write_error_code(result, message, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }
        // SAFETY: the caller keeps the handle live through scheduling.
        let stream = unsafe { clone_arrow_stream_arc(stream) };
        let snapshot = stream.reserve_snapshot();
        write_success_result(result);
        spawn_arrow(
            async move {
                let batches = stream.get_unacked_batches().await?;
                drop(snapshot);
                // Keep the stream alive until serialization drops the foreign buffers.
                tokio::task::spawn_blocking(move || {
                    let output = arrow_batches_to_bytes(batches);
                    drop(stream);
                    output
                })
                .await
                .map_err(|e| {
                    ZerobusError::InvalidStateError(format!("Arrow snapshot failed: {e}"))
                })?
            },
            callback,
            user_data,
            Vec::new(),
            |callback, batches, result, data| {
                callback(arrow_bytes_to_c_array(batches), &result, data);
                crate::stream::zerobus_free_error_message(result.error_message);
            },
        );
        true
    })
}
