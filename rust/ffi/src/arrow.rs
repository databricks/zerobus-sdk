//! Arrow Flight FFI surface.

use crate::arrow_c_data::{CArrowArray, CArrowSchema};
use crate::common::*;
use crate::federated::{federated_auth, CallbackIdpTokenSupplier, IdpTokenSupplierCallback};
use crate::stream::{
    clone_sdk_arc, invoke_bool_async_callback, invoke_offset_async_callback, SendPtr,
    StreamCreateAuth,
};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use bytes::Bytes;
use databricks_zerobus_ingest_sdk::internal::arrow_c_data::{
    import_c_data_record_batch, FFI_ArrowArray, FFI_ArrowSchema,
};
use databricks_zerobus_ingest_sdk::internal::{
    abort_arrow_stream_and_wait, arrow_stream_has_ingested_c_data, close_arrow_stream_ordered,
    flush_arrow_stream_ordered, mark_arrow_stream_c_data_ingested,
};
use databricks_zerobus_ingest_sdk::{
    ArrowCompression, ArrowDictionaryHandling, ArrowSchema, HeadersProvider, RecordBatch,
    StreamBuilder, ZerobusArrowStream, ZerobusError, ZerobusResult, ZerobusSdk,
};
use std::os::raw::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::thread;
use std::time::Duration;
use tokio::sync::Notify;
use tracing::{error, warn};

// ============================================================================
// Arrow Flight FFI
// ============================================================================

const ARROW_STREAM_SHUTDOWN_WARNING_AFTER: Duration = Duration::from_secs(30);

/// Opaque handle for an Arrow Flight stream.
///
/// FFI pointers hold one strong reference to an internal Arrow stream handle.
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
    pub recovery: bool,
    pub recovery_timeout_ms: u64,
    pub recovery_backoff_ms: u64,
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

// The first appended field starts at the original sizeof, and the struct ends
// at its last field.
const _: () = assert!(
    std::mem::offset_of!(CArrowStreamConfigurationOptions, dictionary_handling)
        == ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE
);
const _: () = assert!(
    std::mem::size_of::<CArrowStreamConfigurationOptions>()
        == ARROW_STREAM_CONFIGURATION_OPTIONS_FIELDS_END
);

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
    let config = read_sized_struct(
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
        ],
    )?;
    if config.reserved0 != 0 {
        return Err(ZerobusError::InvalidArgument(format!(
            "CArrowStreamConfigurationOptions.reserved0 is {}; it must be 0",
            config.reserved0
        )));
    }
    let start = std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_exporter_id);
    if config.struct_size > start && config.struct_size < start + std::mem::size_of::<u64>() {
        return Err(ZerobusError::InvalidArgument(
            "Arrow struct_size ends inside stats_exporter_id".into(),
        ));
    }
    Ok(Some(ArrowOptions {
        exporter: crate::telemetry::exporter(config.stats_exporter_id)?,
        config,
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

/// One-shot callback for an asynchronously created Arrow stream.
/// `result` is valid only during the callback. The recipient owns a successful stream.
/// Runs on an SDK runtime thread; it must not unwind or call blocking FFI operations,
/// except `zerobus_arrow_stream_free` as documented.
pub type CreateArrowStreamAsyncCallback = extern "C" fn(
    stream: *mut CArrowStream,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
);

/// One-shot callback for an unacknowledged batch snapshot.
/// The recipient owns `batches` and must free it with `zerobus_arrow_free_batch_array`.
/// `result` is valid only during the callback. Runs on an SDK runtime thread;
/// it must not unwind or call blocking FFI operations other than stream free.
pub type ArrowBatchArrayAsyncCallback = extern "C" fn(
    batches: CArrowBatchArray,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
);

// ---- Arrow pointer validation helpers ----

// The core stream is first so test hooks can inspect it through the opaque pointer.
#[repr(C)]
pub(crate) struct FfiArrowStream {
    stream: ZerobusArrowStream,
    async_state: Arc<ArrowAsyncData>,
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
        async_state: Arc::new(ArrowAsyncData::default()),
    })) as *mut CArrowStream
}

/// The handle must remain valid while this function acquires its reference.
pub(crate) fn validate_arrow_stream_ptr(
    stream: *mut CArrowStream,
) -> Result<Arc<FfiArrowStream>, &'static str> {
    if stream.is_null() {
        return Err("Arrow stream pointer is null");
    }
    let stream = stream as *const FfiArrowStream;
    // SAFETY: this is a live Arc handle, synchronized against free by the caller.
    unsafe {
        Arc::increment_strong_count(stream);
        Ok(Arc::from_raw(stream))
    }
}

#[derive(Default)]
struct ArrowAsyncData {
    count: AtomicUsize,
    idle: Notify,
    cancel: tokio::sync::watch::Sender<bool>,
    recreate_cancel: tokio::sync::watch::Sender<bool>,
    next_ticket: AtomicU64,
    serving_ticket: AtomicU64,
    stopped: AtomicBool,
    admission: Notify,
}

struct AdmissionTicket {
    state: Arc<ArrowAsyncData>,
    number: u64,
    acquired: bool,
    done: bool,
}

impl AdmissionTicket {
    fn new(stream: &FfiArrowStream) -> Self {
        let state = Arc::clone(&stream.async_state);
        let number = state.next_ticket.fetch_add(1, Ordering::Relaxed);
        Self {
            state,
            number,
            acquired: false,
            done: false,
        }
    }

    async fn wait(&mut self) -> bool {
        loop {
            let notified = self.state.admission.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.state.stopped.load(Ordering::Acquire) {
                self.done = true;
                return false;
            }
            if self.state.serving_ticket.load(Ordering::Acquire) == self.number {
                self.acquired = true;
                return true;
            }
            notified.await;
        }
    }
}

impl Drop for AdmissionTicket {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        if self.acquired {
            self.state.serving_ticket.fetch_add(1, Ordering::Release);
        } else {
            // A task that disappears before admission cannot strand later tickets.
            self.state.stopped.store(true, Ordering::Release);
        }
        self.state.admission.notify_waiters();
    }
}

fn cancelled_arrow_result() -> CResult {
    CResult::message("Arrow stream was freed", false, ZEROBUS_ERROR_STREAM_CLOSED)
}

async fn wait_for_cancellation(state: &ArrowAsyncData) {
    let mut cancel = state.cancel.subscribe();
    if !*cancel.borrow_and_update() {
        let _ = cancel.changed().await;
    }
}

pub(crate) struct ArrowAsyncDataGuard(Arc<ArrowAsyncData>);

impl Drop for ArrowAsyncDataGuard {
    fn drop(&mut self) {
        if self.0.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

pub(crate) fn recreate_cancellation(stream: &FfiArrowStream) -> tokio::sync::watch::Receiver<bool> {
    stream.async_state.recreate_cancel.subscribe()
}

pub(crate) fn track_async_data(stream: &Arc<FfiArrowStream>) -> ArrowAsyncDataGuard {
    let state = Arc::clone(&stream.async_state);
    state.count.fetch_add(1, Ordering::Relaxed);
    ArrowAsyncDataGuard(state)
}

async fn wait_for_async_data(data: &ArrowAsyncData) {
    loop {
        let notified = data.idle.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if data.count.load(Ordering::Acquire) == 0 {
            break;
        }
        if tokio::time::timeout(ARROW_STREAM_SHUTDOWN_WARNING_AFTER, notified)
            .await
            .is_err()
        {
            warn!(
                threshold_seconds = ARROW_STREAM_SHUTDOWN_WARNING_AFTER.as_secs(),
                "Arrow stream async buffer shutdown is still running; continuing to wait"
            );
        }
    }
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

pub(crate) fn apply_c_arrow_stream_options<'a>(
    builder: StreamBuilder<'a>,
    c: &ArrowOptions,
) -> ZerobusResult<StreamBuilder<'a>> {
    let builder = match &c.exporter {
        Some(exporter) => builder.stats_exporter(Arc::clone(exporter)),
        None => builder,
    };
    Ok(builder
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
        .stream_paused_max_wait_time_ms(c_to_stream_paused_ms(c)))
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
/// `user_data` and invokes `free_user_data` exactly once on every path (on
/// success after any in-flight `get_headers` returns; on failure before
/// returning null). The caller must never free `user_data` itself.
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

fn abort_and_drop_arrow_stream(stream: Arc<FfiArrowStream>) {
    let mut stream = Some(stream);
    let shutdown = catch_unwind(AssertUnwindSafe(|| {
        let stream_ref = stream
            .as_ref()
            .expect("Arrow stream must remain owned during shutdown");
        RUNTIME.block_on(wait_for_async_data(&stream_ref.async_state));
        RUNTIME.block_on(async {
            let shutdown = abort_arrow_stream_and_wait(stream_ref);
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
        RUNTIME.block_on(wait_for_async_data(&stream_ref.async_state));
        // An ingest admitted before cancellation may have raced the first drain.
        RUNTIME.block_on(abort_arrow_stream_and_wait(stream_ref));
        drop(
            stream
                .take()
                .expect("Arrow stream must remain owned until shutdown completes"),
        );
    }));

    if shutdown.is_err() {
        error!("Arrow stream shutdown or destruction panicked; aborting process");
        std::process::abort();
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
            std::process::abort();
        }
    };

    if worker.join().is_err() {
        error!("Arrow stream shutdown thread panicked; aborting process");
        std::process::abort();
    }
}

/// Frees an Arrow Flight stream instance.
///
/// IPC-only streams preserve best-effort, nonblocking destruction. Once a stream accepts an
/// Arrow C Data batch, this call instead blocks until background shutdown completes, every Flight
/// request body reaches EOF or is dropped, and this stream releases its retained foreign owners.
/// If shutdown takes longer than 30 seconds, it logs a warning every 30 seconds while continuing
/// to wait; it does not return on a timeout. When the restrictions below are respected, no C Data
/// release callback for that stream runs after this function returns, except for batches shared
/// with a recreated stream. During required C Data shutdown, an internal shutdown panic, a required
/// helper-thread spawn failure, or a helper-thread panic terminates the process instead of returning
/// without that guarantee.
///
/// Do not call this function from the only thread, event loop, or runtime lock that a release
/// callback needs in order to complete. For example, a caller must not hold the Python GIL if a
/// release callback must reacquire it, or block a single-threaded event loop/runtime used by that
/// callback. Offload this synchronous function to a blocking or OS thread, release any required
/// runtime locks, and continue servicing the event loop until the call completes.
///
/// Do not race this function with a synchronous call or an async scheduling call on the same
/// handle. After an async scheduling call returns, pending operations may outlive the handle;
/// for C Data streams, free waits until they no longer own foreign buffers. An async completion
/// callback may free its stream. Freeing the same stream reentrantly from a C Data release or
/// headers-provider callback is unsupported because shutdown can wait for that callback.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_free(stream: *mut CArrowStream) {
    ffi_guard(ptr::null_mut(), (), move || {
        if !stream.is_null() {
            unsafe {
                // SAFETY: this consumes the handle's one Arc reference exactly once.
                let stream = Arc::from_raw(stream as *const FfiArrowStream);
                stream.async_state.stopped.store(true, Ordering::Release);
                stream.async_state.admission.notify_waiters();
                stream.async_state.recreate_cancel.send_replace(true);
                if !arrow_stream_has_ingested_c_data(&stream) {
                    drop(stream);
                    return;
                }
                stream.async_state.cancel.send_replace(true);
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

        let mut ticket = AdmissionTicket::new(&stream_ref);
        let offset_res = RUNTIME.block_on(async {
            if !ticket.wait().await {
                return Err(cancelled_arrow_result());
            }
            stream_ref
                .ingest_ipc_batch(Bytes::copy_from_slice(bytes))
                .await
                .map_err(CResult::error)
        });

        match offset_res {
            Ok(offset) => {
                write_success_result(result);
                offset
            }
            Err(err) => {
                write_result(result, err);
                -1
            }
        }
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
    if !result_size_valid(result) {
        // Both inputs transfer ownership even when the result cannot be written.
        if !array.is_null() && !schema.is_null() {
            unsafe {
                drop(FFI_ArrowArray::from_raw(array.cast::<FFI_ArrowArray>()));
                drop(FFI_ArrowSchema::from_raw(schema.cast::<FFI_ArrowSchema>()));
            }
        }
        return -1;
    }
    ffi_guard(result, -1, move || {
        if array.is_null() || schema.is_null() {
            write_error_code(
                result,
                "ArrowArray and ArrowSchema pointers are required",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return -1;
        }

        let array = unsafe { FFI_ArrowArray::from_raw(array.cast::<FFI_ArrowArray>()) };
        let schema = unsafe { FFI_ArrowSchema::from_raw(schema.cast::<FFI_ArrowSchema>()) };

        if array.is_released() || schema.release().is_none() {
            write_invalid_argument(
                result,
                "Arrow C Data input has already been released",
                false,
            );
            return -1;
        }

        let stream_ref = match validate_arrow_stream_ptr(stream) {
            Ok(stream) => stream,
            Err(message) => {
                write_error_code(result, message, false, ZEROBUS_ERROR_INVALID_POINTER);
                return -1;
            }
        };

        let batch = match unsafe { import_c_data_record_batch(array, schema) } {
            Ok(batch) => batch,
            Err(error) => {
                write_result(result, CResult::error(error));
                return -1;
            }
        };
        mark_arrow_stream_c_data_ingested(&stream_ref);

        let mut ticket = AdmissionTicket::new(&stream_ref);
        let result_value = RUNTIME.block_on(async {
            if !ticket.wait().await {
                return Err(cancelled_arrow_result());
            }
            stream_ref.ingest_batch(batch).await.map_err(CResult::error)
        });
        match result_value {
            Ok(offset) => {
                write_success_result(result);
                offset
            }
            Err(error) => {
                write_result(result, error);
                -1
            }
        }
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

        let mut ticket = AdmissionTicket::new(&stream_ref);
        let offset_res = RUNTIME.block_on(async {
            if !ticket.wait().await {
                return Err(cancelled_arrow_result());
            }
            stream_ref
                .ingest_ipc_batch(bytes::Bytes::copy_from_slice(bytes))
                .await
                .map_err(CResult::error)
        });

        match offset_res {
            Ok(offset) => {
                write_success_result(result);
                offset
            }
            Err(err) => {
                write_result(result, err);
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

/// Flushes all pending batches and waits for their acknowledgment.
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

        let mut ticket = AdmissionTicket::new(&stream_ref);
        let res = RUNTIME.block_on(async {
            if !ticket.wait().await {
                return Err(cancelled_arrow_result());
            }
            flush_arrow_stream_ordered(&stream_ref, move || drop(ticket))
                .await
                .map_err(CResult::error)
        });

        match res {
            Ok(()) => {
                write_success_result(result);
                true
            }
            Err(err) => {
                write_result(result, err);
                false
            }
        }
    })
}

/// Gracefully closes the stream, flushing all pending batches first.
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

        let mut ticket = AdmissionTicket::new(&stream_ref);
        let res = RUNTIME.block_on(async {
            if !ticket.wait().await {
                return Err(cancelled_arrow_result());
            }
            close_arrow_stream_ordered(&stream_ref, move || drop(ticket))
                .await
                .map_err(CResult::error)
        });

        match res {
            Ok(()) => {
                write_success_result(result);
                true
            }
            Err(err) => {
                write_result(result, err);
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

/// Queues an IPC batch and reports its offset through `callback`.
/// Input bytes are copied before return. A true return means the callback is scheduled;
/// a false return means validation failed and no callback will run. Sequential ingest,
/// flush and close calls are admitted in call order, including across sync and async APIs.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_ingest_batch_async(
    stream: *mut CArrowStream,
    ipc_bytes: *const u8,
    ipc_len: usize,
    callback: OffsetAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        if ipc_bytes.is_null() || ipc_len == 0 {
            write_error_code(
                result,
                "IPC bytes are required",
                false,
                input_error_code(ipc_bytes.is_null()),
            );
            return false;
        }
        let stream = match validate_arrow_stream_ptr(stream) {
            Ok(stream) => stream,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        // SAFETY: the caller supplies ipc_len readable bytes for the duration of this call.
        let data =
            Bytes::copy_from_slice(unsafe { std::slice::from_raw_parts(ipc_bytes, ipc_len) });
        let mut ticket = AdmissionTicket::new(&stream);
        let user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            let (offset, result) = if !ticket.wait().await {
                (-1, cancelled_arrow_result())
            } else {
                tokio::select! {
                    biased;
                    _ = wait_for_cancellation(&stream.async_state) => (-1, cancelled_arrow_result()),
                    result = stream.ingest_ipc_batch(data) => match result {
                        Ok(offset) => (offset, CResult::success()),
                        Err(error) => (-1, CResult::error(error)),
                    }
                }
            };
            drop(ticket);
            invoke_offset_async_callback(callback, offset, result, user_data.get());
            drop(stream);
        });
        true
    })
}

/// Queues an Arrow C Data batch and reports its offset through `callback`.
/// When both inputs are non-null, ownership transfers even on failure. A pending
/// operation gives up its foreign buffers before its callback runs.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_ingest_c_data_async(
    stream: *mut CArrowStream,
    array: *mut CArrowArray,
    schema: *mut CArrowSchema,
    callback: OffsetAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    let result_valid = result_size_valid(result);
    if array.is_null() || schema.is_null() {
        if result_valid {
            write_error_code(
                result,
                "ArrowArray and ArrowSchema pointers are required",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
        }
        return false;
    }
    // SAFETY: both pointers identify valid canonical C Data and ownership transfers together.
    let array = unsafe { FFI_ArrowArray::from_raw(array.cast()) };
    // SAFETY: both pointers identify valid canonical C Data and ownership transfers together.
    let schema = unsafe { FFI_ArrowSchema::from_raw(schema.cast()) };
    if !result_valid {
        return false;
    }
    ffi_guard(result, false, move || {
        if array.is_released() || schema.release().is_none() {
            write_invalid_argument(
                result,
                "Arrow C Data input has already been released",
                false,
            );
            return false;
        }
        let stream = match validate_arrow_stream_ptr(stream) {
            Ok(stream) => stream,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        // SAFETY: the producer supplied valid C Data and transferred its ownership above.
        let batch = match unsafe { import_c_data_record_batch(array, schema) } {
            Ok(batch) => batch,
            Err(error) => {
                write_result(result, CResult::error(error));
                return false;
            }
        };
        mark_arrow_stream_c_data_ingested(&stream);
        let data_guard = track_async_data(&stream);
        let mut ticket = AdmissionTicket::new(&stream);
        let user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            let mut batch = Some(batch);
            let (offset, result) = if !ticket.wait().await {
                drop(batch.take());
                (-1, cancelled_arrow_result())
            } else {
                // A pending ingest has no assigned offset when cancellation wins.
                tokio::select! {
                    biased;
                    _ = wait_for_cancellation(&stream.async_state) => (-1, cancelled_arrow_result()),
                    result = stream.ingest_batch(batch.take().expect("batch is owned once")) => match result {
                        Ok(offset) => (offset, CResult::success()),
                        Err(error) => (-1, CResult::error(error)),
                    }
                }
            };
            drop(ticket);
            drop(data_guard);
            invoke_offset_async_callback(callback, offset, result, user_data.get());
            drop(stream);
        });
        true
    })
}

/// Waits for an Arrow offset on a background task.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_wait_for_offset_async(
    stream: *mut CArrowStream,
    offset: i64,
    callback: BoolAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream = match validate_arrow_stream_ptr(stream) {
            Ok(stream) => stream,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            let (value, result) = tokio::select! {
                biased;
                _ = wait_for_cancellation(&stream.async_state) => (false, cancelled_arrow_result()),
                result = stream.wait_for_offset(offset) => match result {
                    Ok(()) => (true, CResult::success()),
                    Err(error) => (false, CResult::error(error)),
                }
            };
            invoke_bool_async_callback(callback, value, result, user_data.get());
            drop(stream);
        });
        true
    })
}

/// Flushes an Arrow stream on a background task.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_flush_async(
    stream: *mut CArrowStream,
    callback: BoolAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream = match validate_arrow_stream_ptr(stream) {
            Ok(stream) => stream,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let mut ticket = AdmissionTicket::new(&stream);
        let user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            let (value, result) = if !ticket.wait().await {
                (false, cancelled_arrow_result())
            } else {
                let operation = flush_arrow_stream_ordered(&stream, move || drop(ticket));
                tokio::select! {
                    biased;
                    _ = wait_for_cancellation(&stream.async_state) => (false, cancelled_arrow_result()),
                    result = operation => match result {
                        Ok(()) => (true, CResult::success()),
                        Err(error) => (false, CResult::error(error)),
                    }
                }
            };
            invoke_bool_async_callback(callback, value, result, user_data.get());
            drop(stream);
        });
        true
    })
}

/// Closes an Arrow stream on a background task.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_close_async(
    stream: *mut CArrowStream,
    callback: BoolAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream = match validate_arrow_stream_ptr(stream) {
            Ok(stream) => stream,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let mut ticket = AdmissionTicket::new(&stream);
        let user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            let (value, result) = if !ticket.wait().await {
                (false, cancelled_arrow_result())
            } else {
                let operation = close_arrow_stream_ordered(&stream, move || drop(ticket));
                tokio::select! {
                    biased;
                    _ = wait_for_cancellation(&stream.async_state) => (false, cancelled_arrow_result()),
                    result = operation => match result {
                        Ok(()) => (true, CResult::success()),
                        Err(error) => (false, CResult::error(error)),
                    }
                }
            };
            invoke_bool_async_callback(callback, value, result, user_data.get());
            drop(stream);
        });
        true
    })
}

pub(crate) fn invoke_create_arrow_stream_async_callback(
    callback: CreateArrowStreamAsyncCallback,
    stream: *mut CArrowStream,
    result: CResult,
    user_data: *mut std::ffi::c_void,
) {
    let _scope = FfiCallbackScope::enter();
    if catch_unwind(AssertUnwindSafe(|| callback(stream, &result, user_data))).is_err() {
        error!("async Arrow create callback panicked");
    }
    if !result.error_message.is_null() {
        // SAFETY: CResult owns this error string until the callback returns.
        unsafe { drop(std::ffi::CString::from_raw(result.error_message)) };
    }
}

/// Retrieves unacknowledged batches on a background task.
/// The callback owns the returned array and must free it with
/// `zerobus_arrow_free_batch_array`.
#[no_mangle]
pub extern "C" fn zerobus_arrow_stream_get_unacked_batches_async(
    stream: *mut CArrowStream,
    callback: ArrowBatchArrayAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream = match validate_arrow_stream_ptr(stream) {
            Ok(stream) => stream,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let data_guard = track_async_data(&stream);
        let user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            let result = match stream.get_unacked_batches().await {
                Ok(batches) => {
                    match tokio::task::spawn_blocking(move || arrow_batches_to_bytes(batches)).await
                    {
                        Ok(Ok(bytes)) => Ok(bytes),
                        Ok(Err(error)) => Err(CResult::error(error)),
                        Err(error) => Err(CResult::message(
                            &format!("Arrow batch serialization failed: {error}"),
                            false,
                            ZEROBUS_ERROR_PANIC,
                        )),
                    }
                }
                Err(error) => Err(CResult::error(error)),
            };
            drop(data_guard);
            let (batches, result) = match result {
                Ok(bytes) => (arrow_bytes_to_c_array(bytes), CResult::success()),
                Err(error) => (arrow_bytes_to_c_array(Vec::new()), error),
            };
            let batches = std::mem::ManuallyDrop::new(batches);
            // SAFETY: the copy transfers ownership of the array to the callback.
            let panicked = catch_unwind(AssertUnwindSafe(|| {
                let _scope = FfiCallbackScope::enter();
                callback(unsafe { ptr::read(&*batches) }, &result, user_data.get())
            }))
            .is_err();
            if panicked {
                error!("async Arrow batch callback panicked");
                // The callback already owns the array, even when it panics.
            }
            if !result.error_message.is_null() {
                // SAFETY: CResult owns this error string until the callback returns.
                unsafe { drop(std::ffi::CString::from_raw(result.error_message)) };
            }
            drop(stream);
        });
        true
    })
}
