//! Shared FFI types and helpers used across the FFI surface modules.

use async_trait::async_trait;
use databricks_zerobus_ingest_sdk::{
    AckCallback, EncodedRecord, GrpcCode, HeadersProvider, OffsetId, ZerobusError, ZerobusResult,
    ZerobusStream,
};
use once_cell::sync::Lazy;
use std::any::Any;
use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::ffi::{CStr, CString};
use std::mem::offset_of;
use std::os::raw::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use tokio::runtime::Runtime;

// Global Tokio runtime for handling async Rust calls
pub(crate) static RUNTIME: Lazy<Runtime> =
    Lazy::new(|| Runtime::new().expect("Failed to create Tokio runtime"));

// Global cache for header keys to prevent memory leaks
// Header keys are typically a small set of constant strings (e.g., "Authorization", "Content-Type")
// We intern them once to avoid leaking memory on every callback
static HEADER_KEY_CACHE: Lazy<Mutex<HashSet<&'static str>>> =
    Lazy::new(|| Mutex::new(HashSet::new()));

/// Intern a header key string to prevent memory leaks
/// Only leaks memory for unique keys, not on every call
pub(crate) fn intern_header_key(key: String) -> &'static str {
    // Recover from a poisoned lock instead of propagating the panic: the
    // interned keys remain valid, so reusing the set after a panic is safe.
    let mut cache = HEADER_KEY_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    // Check if we already have this key
    if let Some(&existing) = cache.iter().find(|&&k| k == key.as_str()) {
        return existing;
    }

    // Only leak if it's a new key (typically happens once per unique header name)
    let static_key: &'static str = Box::leak(key.into_boxed_str());
    cache.insert(static_key);
    static_key
}

// Opaque types for Go
#[repr(C)]
pub struct CZerobusSdk {
    _private: [u8; 0],
}

#[repr(C)]
pub struct CZerobusStream {
    _private: [u8; 0],
}

/// No error.
pub const ZEROBUS_ERROR_NONE: i32 = 0;
/// Channel creation failed.
pub const ZEROBUS_ERROR_CHANNEL_CREATION: i32 = 1;
/// Stream creation failed.
pub const ZEROBUS_ERROR_CREATE_STREAM: i32 = 2;
/// TLS connection failed.
pub const ZEROBUS_ERROR_TLS_CONNECTION: i32 = 3;
/// The Zerobus endpoint is invalid.
pub const ZEROBUS_ERROR_INVALID_ZEROBUS_ENDPOINT: i32 = 4;
/// The table name is invalid.
pub const ZEROBUS_ERROR_INVALID_TABLE_NAME: i32 = 5;
/// The workspace URL is invalid.
pub const ZEROBUS_ERROR_INVALID_UC_ENDPOINT: i32 = 6;
/// The workspace token is invalid.
pub const ZEROBUS_ERROR_INVALID_UC_TOKEN: i32 = 7;
/// The stream is closed.
pub const ZEROBUS_ERROR_STREAM_CLOSED: i32 = 8;
/// An argument is invalid.
pub const ZEROBUS_ERROR_INVALID_ARGUMENT: i32 = 9;
/// The schema is invalid.
pub const ZEROBUS_ERROR_INVALID_SCHEMA: i32 = 10;
/// The server response was unexpected.
pub const ZEROBUS_ERROR_UNEXPECTED_STREAM_RESPONSE: i32 = 11;
/// The stream state is invalid.
pub const ZEROBUS_ERROR_INVALID_STATE: i32 = 12;
/// A connection timed out.
pub const ZEROBUS_ERROR_CONNECTION_TIMEOUT: i32 = 13;
/// Token fetch failed.
pub const ZEROBUS_ERROR_TOKEN_FETCH: i32 = 14;
/// The token endpoint is temporarily unavailable.
pub const ZEROBUS_ERROR_TOKEN_TEMPORARILY_UNAVAILABLE: i32 = 15;
/// Schema fetch failed.
pub const ZEROBUS_ERROR_SCHEMA_FETCH: i32 = 16;
/// Unary ingest failed.
pub const ZEROBUS_ERROR_UNARY_INGEST: i32 = 17;
/// A required pointer or handle is invalid.
pub const ZEROBUS_ERROR_INVALID_POINTER: i32 = 18;
/// The FFI caught a panic.
pub const ZEROBUS_ERROR_PANIC: i32 = 19;
/// Reserved for concurrent headers callbacks; unused, as a stream runs one callback at a time.
pub const ZEROBUS_ERROR_CONCURRENT_HEADERS_CALLBACK: i32 = 20;
/// A synchronous create or blocking multiplexed call ran inside a callback.
pub const ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK: i32 = 21;
/// An error kind with no code in this library.
pub const ZEROBUS_ERROR_UNKNOWN: i32 = 22;

/// Result of an FFI call. Zero-initialize it and set `struct_size` to
/// `sizeof(CResult)` before the call. The minimum is the end of `grpc_code`
/// and the maximum is 4096 bytes. Larger sizes up to the maximum are accepted;
/// fields are written and remaining bytes zeroed. A size outside that range
/// fails without writing; owned callback data is still freed.
/// Async callbacks receive the end of the last field the library writes in
/// `struct_size`; read a field only if `struct_size` covers its end.
#[repr(C)]
pub struct CResult {
    pub struct_size: usize,
    pub success: bool,
    pub error_message: *mut c_char,
    pub is_retryable: bool,
    /// Stable `ZEROBUS_ERROR_*` value; values may be added and are never reused.
    /// Treat unrecognized values as `ZEROBUS_ERROR_UNKNOWN`.
    pub error_code: i32,
    /// Standard gRPC status (0-16) for CREATE_STREAM, STREAM_CLOSED, or
    /// UNARY_INGEST; -1 for other errors or when no status is available.
    pub grpc_code: i32,
}

/// Smallest `struct_size` accepted for `CResult`: the end of `grpc_code`.
/// Never changes, even when fields are appended.
pub(crate) const CRESULT_MIN_SIZE: usize =
    offset_of!(CResult, grpc_code) + std::mem::size_of::<i32>();

/// End of the last `CResult` field this library writes; today the same value
/// as `CRESULT_MIN_SIZE`. Raise this (not the minimum) when appending a field,
/// and pass it as `fields_end` to `write_sized_struct`.
pub(crate) const CRESULT_FIELDS_END: usize = CRESULT_MIN_SIZE;

/// Represents a single record (either Proto or JSON)
///
/// Its layout is fixed forever; a new field means a new struct and new functions.
#[repr(C)]
pub struct CRecord {
    pub is_json: bool,
    pub data: *mut u8,
    pub data_len: usize,
}

/// Represents an array of records.
///
/// Its layout is fixed forever; a new field means a new struct and new functions.
#[repr(C)]
pub struct CRecordArray {
    pub records: *mut CRecord,
    pub len: usize,
}

impl CResult {
    /// Base for library-provided results: all fields zeroed and `struct_size`
    /// at `CRESULT_FIELDS_END`, the end of the last field the library writes.
    /// Padding is not part of the contract: a caller reads a field only when
    /// the callback's `struct_size` covers the field's end.
    pub(crate) fn zeroed() -> Self {
        let mut result: Self = unsafe { std::mem::zeroed() };
        result.struct_size = CRESULT_FIELDS_END;
        result
    }

    pub(crate) fn message(message: &str, is_retryable: bool, error_code: i32) -> Self {
        CResult {
            success: false,
            error_message: CString::new(message)
                .unwrap_or_else(|_| CString::new("Error message contains null byte").unwrap())
                .into_raw(),
            is_retryable,
            error_code,
            grpc_code: -1,
            ..Self::zeroed()
        }
    }

    pub(crate) fn success() -> Self {
        CResult {
            success: true,
            error_message: ptr::null_mut(),
            is_retryable: false,
            error_code: ZEROBUS_ERROR_NONE,
            grpc_code: -1,
            ..Self::zeroed()
        }
    }

    /// Error for the check of one input: an invalid argument becomes
    /// `ZEROBUS_ERROR_INVALID_POINTER` when that input is NULL. Call it at the
    /// check that failed, so a NULL input elsewhere can't change the code.
    pub(crate) fn input_error(err: ZerobusError, is_null: bool) -> Self {
        let mut result = Self::error(err);
        if result.error_code == ZEROBUS_ERROR_INVALID_ARGUMENT {
            result.error_code = input_error_code(is_null);
        }
        result
    }

    pub(crate) fn error(err: ZerobusError) -> Self {
        let is_retryable = err.is_retryable();
        let error_code = match &err {
            ZerobusError::ChannelCreationError(_) => ZEROBUS_ERROR_CHANNEL_CREATION,
            ZerobusError::CreateStreamError(_) => ZEROBUS_ERROR_CREATE_STREAM,
            ZerobusError::FailedToEstablishTlsConnectionError => ZEROBUS_ERROR_TLS_CONNECTION,
            ZerobusError::InvalidZerobusEndpointError(_) => ZEROBUS_ERROR_INVALID_ZEROBUS_ENDPOINT,
            ZerobusError::InvalidTableName(_) => ZEROBUS_ERROR_INVALID_TABLE_NAME,
            ZerobusError::InvalidUCEndpointError(_) => ZEROBUS_ERROR_INVALID_UC_ENDPOINT,
            ZerobusError::InvalidUCTokenError(_) => ZEROBUS_ERROR_INVALID_UC_TOKEN,
            ZerobusError::StreamClosedError(_) => ZEROBUS_ERROR_STREAM_CLOSED,
            ZerobusError::InvalidArgument(_) => ZEROBUS_ERROR_INVALID_ARGUMENT,
            ZerobusError::InvalidSchema { .. } => ZEROBUS_ERROR_INVALID_SCHEMA,
            #[cfg(feature = "avro")]
            ZerobusError::AvroSchemaParseError(_) => ZEROBUS_ERROR_INVALID_SCHEMA,
            #[cfg(feature = "avro")]
            ZerobusError::AvroEncodingError(_) => ZEROBUS_ERROR_INVALID_ARGUMENT,
            ZerobusError::UnexpectedStreamResponseError(_) => {
                ZEROBUS_ERROR_UNEXPECTED_STREAM_RESPONSE
            }
            ZerobusError::InvalidStateError(_) => ZEROBUS_ERROR_INVALID_STATE,
            ZerobusError::ConnectionTimeout(_) => ZEROBUS_ERROR_CONNECTION_TIMEOUT,
            ZerobusError::TokenFetchError(_) => ZEROBUS_ERROR_TOKEN_FETCH,
            ZerobusError::TokenTemporarilyUnavailable { .. } => {
                ZEROBUS_ERROR_TOKEN_TEMPORARILY_UNAVAILABLE
            }
            ZerobusError::SchemaFetchError { .. } => ZEROBUS_ERROR_SCHEMA_FETCH,
            ZerobusError::UnaryIngestError(_) => ZEROBUS_ERROR_UNARY_INGEST,
            _ => ZEROBUS_ERROR_UNKNOWN,
        };
        let grpc_code = match &err {
            ZerobusError::CreateStreamError(status)
            | ZerobusError::StreamClosedError(status)
            | ZerobusError::UnaryIngestError(status) => match status.code() {
                GrpcCode::Ok => 0,
                GrpcCode::Cancelled => 1,
                GrpcCode::Unknown => 2,
                GrpcCode::InvalidArgument => 3,
                GrpcCode::DeadlineExceeded => 4,
                GrpcCode::NotFound => 5,
                GrpcCode::AlreadyExists => 6,
                GrpcCode::PermissionDenied => 7,
                GrpcCode::ResourceExhausted => 8,
                GrpcCode::FailedPrecondition => 9,
                GrpcCode::Aborted => 10,
                GrpcCode::OutOfRange => 11,
                GrpcCode::Unimplemented => 12,
                GrpcCode::Internal => 13,
                GrpcCode::Unavailable => 14,
                GrpcCode::DataLoss => 15,
                GrpcCode::Unauthenticated => 16,
                _ => 2, // Future gRPC codes map to UNKNOWN.
            },
            _ => -1,
        };
        let message = CString::new(err.to_string())
            .unwrap_or_else(|_| CString::new("Unknown error").unwrap());
        CResult {
            success: false,
            error_message: message.into_raw(),
            is_retryable,
            error_code,
            grpc_code,
            ..Self::zeroed()
        }
    }
}

/// `record_type` value for compiled protobuf records.
pub const ZEROBUS_RECORD_TYPE_PROTO: i32 = 1;
/// `record_type` value for JSON records.
pub const ZEROBUS_RECORD_TYPE_JSON: i32 = 2;

/// Stream configuration options.
///
/// Zero-initialize the struct (`= {0}`), set `struct_size` to
/// `sizeof(CStreamConfigurationOptions)`, then call `zerobus_get_default_config`
/// before changing fields. New fields are only appended. An appended field
/// must start at or after the previous `sizeof`. A library reads the first
/// `struct_size` bytes. A `struct_size` smaller than the end of
/// `ack_user_data` (128 bytes on 64-bit targets), above 4096 bytes, or a larger
/// struct with non-zero bytes this library does not know, makes stream
/// creation fail with a non-retryable error. A struct from an older header (at
/// least the minimum) gets defaults for the fields it does not cover. Every
/// `bool` field must hold 0 or 1.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct CStreamConfigurationOptions {
    pub struct_size: usize,
    pub max_inflight_requests: u64,
    /// Enable reconnects. When create retries are unset, disabling recovery also
    /// disables retries on the first open. An explicit create retry count still
    /// applies to the first open when recovery is disabled.
    pub recovery: bool,
    pub recovery_timeout_ms: u64,
    pub recovery_backoff_ms: u64,
    /// Reconnect retry count; also used for first open when create retries are
    /// unset and recovery is enabled. Default: 4.
    pub recovery_retries: u32,
    pub server_lack_of_ack_timeout_ms: u64,
    pub flush_timeout_ms: u64,
    /// One of the `ZEROBUS_RECORD_TYPE_*` values. Other values are rejected.
    pub record_type: i32,
    pub stream_paused_max_wait_time_ms: u64,
    pub has_stream_paused_max_wait_time_ms: bool,
    pub callback_max_wait_time_ms: u64,
    pub has_callback_max_wait_time_ms: bool,
    /// Optional ack callback. When either pointer is non-null, acks/errors are
    /// delivered asynchronously instead of only via wait_for_offset / flush.
    /// Callbacks run serialized per stream on a background task, so keep them
    /// lightweight; ack_user_data and shared state need their own sync. A
    /// stream recreated from it shares the callback, so the two streams can
    /// call it at the same time.
    /// ack_on_ack: once per logical ingest submission (one batch call produces
    /// one callback), in order; monotonic (offset N => all <= N).
    /// ack_on_error: relays core error text as-is; may also surface from ingest / flush.
    /// A callback can still run after close() returns, but not after
    /// zerobus_stream_free (or zerobus_persistent_stream_free) returns: free
    /// waits for a running callback to finish and skips later ones. So keep
    /// both pointers and ack_user_data alive until free returns. A stream
    /// recreated with zerobus_sdk_recreate_stream (or _async) shares the
    /// callback, so then keep them alive until the last of those streams is
    /// freed; a recreate that is still running counts as one of them, until
    /// it completes. Because free can block while
    /// a callback runs, a callback must not wait for something the freeing
    /// thread holds (deadlock). A free called from inside the callback does
    /// not wait for that callback.
    /// error_message is valid only during the call (copy to keep). Callbacks must
    /// not unwind across the C boundary (panics are contained and logged).
    // Signatures are written inline rather than via the AckOn*Callback aliases
    // so cbindgen emits nullable C function pointers instead of an opaque struct.
    pub ack_on_ack: Option<extern "C" fn(offset_id: i64, user_data: *mut std::ffi::c_void)>,
    pub ack_on_error: Option<
        extern "C" fn(
            offset_id: i64,
            error_message: *const c_char,
            user_data: *mut std::ffi::c_void,
        ),
    >,
    pub ack_user_data: *mut std::ffi::c_void,
    /// When false, the core default `max_ingest_payload_bytes` applies (10,420,224 bytes).
    pub has_max_ingest_payload_bytes: bool,
    /// Maximum total encoded bytes per ingest call for JSON, protobuf and Avro.
    /// Must be at least 1 when `has_max_ingest_payload_bytes` is true.
    /// A larger ingest call fails with a non-retryable error before any send;
    /// the `_nowait` calls drop such a record without reporting it. A value
    /// above the default passes this check, but the server rejects a request
    /// above 10 MiB.
    pub max_ingest_payload_bytes: u64,
    /// When false, a new persistent stream numbers its first record 0. Only a
    /// persistent create honors a set flag: on an ephemeral create, or on a
    /// resume, it fails with a non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`.
    pub has_offset_id_seed: bool,
    /// Offset of the first record of a new persistent stream, from 0 to 2^62.
    /// Read only when `has_offset_id_seed` is true. A seed above 0 makes the
    /// stream's resume watermark `offset_id_seed - 1`. A server without seed
    /// support ignores a seed above 0, and the stream then fails on its first
    /// record.
    pub offset_id_seed: i64,
    /// Whether create_retries is set. False (default) uses recovery_retries
    /// for first open when recovery is enabled, otherwise no retries.
    pub has_create_retries: bool,
    /// First-open retry count when has_create_retries is true: up to this many
    /// retries; 0 fails fast, including on auth rejection without credential
    /// refresh. This also bounds persistent create and resume. A retried
    /// persistent create is not idempotent: because the request carries no
    /// client-supplied stream ID, a lost response can leave an orphaned stream.
    /// Set has_create_retries = true and create_retries = 0 to keep create to
    /// one attempt; a resume retry reuses the stream ID and is safe. Reconnects
    /// still use recovery_retries when recovery is enabled. Each first-open
    /// attempt is bounded by recovery_timeout_ms, also while a headers callback
    /// runs: a callback still running at the timeout keeps running, and the next
    /// attempt waits for it. Each retry waits as recovery_backoff_ms sets; both
    /// apply even with recovery disabled.
    pub create_retries: u32,
}

pub(crate) fn optional_create_retries(has: bool, value: u32) -> Option<u32> {
    has.then_some(value)
}

// Safety: this POD struct only carries scalars, function pointers, and an
// opaque user_data pointer whose synchronization remains the caller's contract.
unsafe impl Send for CStreamConfigurationOptions {}

// Appended fields begin at the previous size, not in its tail padding.
const _: () = assert!(
    std::mem::offset_of!(CStreamConfigurationOptions, has_max_ingest_payload_bytes)
        == STREAM_CONFIGURATION_OPTIONS_MIN_SIZE
);
const _: () = assert!(
    std::mem::offset_of!(CStreamConfigurationOptions, has_offset_id_seed)
        == std::mem::offset_of!(CStreamConfigurationOptions, max_ingest_payload_bytes)
            + std::mem::size_of::<u64>()
);
const _: () = assert!(
    std::mem::offset_of!(CStreamConfigurationOptions, has_create_retries)
        == std::mem::offset_of!(CStreamConfigurationOptions, offset_id_seed)
            + std::mem::size_of::<i64>()
);

/// Borrow a UTF-8 input for synchronous parsing.
///
/// # Safety
/// A non-null pointer must address an immutable, NUL-terminated string
/// that remains readable for the entire returned lifetime.
pub(crate) unsafe fn borrow_c_str<'a>(value: *const c_char) -> Result<&'a str, &'static str> {
    if value.is_null() {
        return Err("Null pointer passed");
    }
    // SAFETY: the caller keeps the non-null string alive for the borrow.
    unsafe { CStr::from_ptr(value) }
        .to_str()
        .map_err(|_| "Invalid UTF-8 string")
}

pub(crate) unsafe fn c_str_to_string(c_str: *const c_char) -> Result<String, &'static str> {
    // SAFETY: this function requires the input to be valid until the copy completes.
    unsafe { borrow_c_str(c_str) }.map(str::to_owned)
}

/// Read a required C string. A failure carries its own error code:
/// `ZEROBUS_ERROR_INVALID_POINTER` for NULL, else invalid argument.
pub(crate) unsafe fn required_c_str(c_str: *const c_char) -> Result<String, CResult> {
    c_str_to_string(c_str).map_err(|e| {
        CResult::input_error(
            ZerobusError::InvalidArgument(e.to_string()),
            c_str.is_null(),
        )
    })
}

/// Smallest `struct_size` accepted for `CStreamConfigurationOptions`: the end
/// of `ack_user_data`, its last field when `struct_size` was added. Never
/// changes, even when fields are appended.
pub(crate) const STREAM_CONFIGURATION_OPTIONS_MIN_SIZE: usize =
    std::mem::offset_of!(CStreamConfigurationOptions, ack_user_data)
        + std::mem::size_of::<*mut std::ffi::c_void>();

// The minimum is documented for 64-bit targets; pin the full layout too.
#[cfg(target_pointer_width = "64")]
const _: () = assert!(STREAM_CONFIGURATION_OPTIONS_MIN_SIZE == 128);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<CStreamConfigurationOptions>() == 168);

/// End of the last `CStreamConfigurationOptions` field this library writes.
/// When appending a field, raise this to its end (not the minimum). Give the
/// new field a default in `default_stream_configuration_options`, which fills
/// fields a smaller caller struct does not cover. A new `bool` field also goes
/// in the `bool_fields` list in `read_stream_configuration_options`. An
/// appended field must start at or after the previous `sizeof`, and the struct
/// must not end in tail padding (add an explicit reserved field instead), so
/// `struct_size` tells the layouts apart.
pub(crate) const STREAM_CONFIGURATION_OPTIONS_FIELDS_END: usize =
    std::mem::offset_of!(CStreamConfigurationOptions, create_retries) + std::mem::size_of::<u32>();

// The struct ends at its last field, with no tail padding.
const _: () = assert!(
    std::mem::size_of::<CStreamConfigurationOptions>() == STREAM_CONFIGURATION_OPTIONS_FIELDS_END
);

/// Returns the default stream options that `zerobus_get_default_config` writes.
pub(crate) fn default_stream_configuration_options() -> CStreamConfigurationOptions {
    use databricks_zerobus_ingest_sdk::stream_options::defaults;
    CStreamConfigurationOptions {
        struct_size: std::mem::size_of::<CStreamConfigurationOptions>(),
        max_inflight_requests: 1_000_000,
        recovery: defaults::RECOVERY,
        recovery_timeout_ms: defaults::RECOVERY_TIMEOUT_MS,
        recovery_backoff_ms: defaults::RECOVERY_BACKOFF_MS,
        recovery_retries: defaults::RECOVERY_RETRIES,
        server_lack_of_ack_timeout_ms: defaults::SERVER_LACK_OF_ACK_TIMEOUT_MS,
        flush_timeout_ms: defaults::FLUSH_TIMEOUT_MS,
        record_type: ZEROBUS_RECORD_TYPE_PROTO,
        stream_paused_max_wait_time_ms: 0,
        has_stream_paused_max_wait_time_ms: false,
        callback_max_wait_time_ms: defaults::CALLBACK_MAX_WAIT_TIME_MS,
        has_callback_max_wait_time_ms: true,
        ack_on_ack: None,
        ack_on_error: None,
        ack_user_data: ptr::null_mut(),
        has_max_ingest_payload_bytes: false,
        max_ingest_payload_bytes: defaults::MAX_INGEST_PAYLOAD_BYTES as u64,
        has_offset_id_seed: false,
        offset_id_seed: 0,
        has_create_retries: false,
        create_retries: 0,
    }
}

impl CStreamConfigurationOptions {
    /// Returns `offset_id_seed` when its presence flag is set, or `None` so the
    /// core applies no seed.
    pub(crate) fn offset_id_seed(&self) -> Option<i64> {
        self.has_offset_id_seed.then_some(self.offset_id_seed)
    }

    /// Returns `max_inflight_requests` as the core's `usize`.
    pub(crate) fn max_inflight_requests_usize(&self) -> ZerobusResult<usize> {
        usize::try_from(self.max_inflight_requests).map_err(|_| {
            ZerobusError::InvalidArgument(format!(
                "max_inflight_requests {} exceeds the maximum {}",
                self.max_inflight_requests,
                usize::MAX
            ))
        })
    }

    /// Returns `max_ingest_payload_bytes` as the core's `usize` when set, or
    /// `None` to keep the core default.
    pub(crate) fn max_ingest_payload_bytes_usize(&self) -> ZerobusResult<Option<usize>> {
        if !self.has_max_ingest_payload_bytes {
            return Ok(None);
        }
        if self.max_ingest_payload_bytes == 0 {
            return Err(ZerobusError::InvalidArgument(
                "max_ingest_payload_bytes must be at least 1".to_string(),
            ));
        }
        usize::try_from(self.max_ingest_payload_bytes)
            .map(Some)
            .map_err(|_| {
                ZerobusError::InvalidArgument(format!(
                    "max_ingest_payload_bytes {} exceeds the maximum {}",
                    self.max_ingest_payload_bytes,
                    usize::MAX
                ))
            })
    }
}

/// Reads caller stream options. NULL means core defaults and gives `None`.
///
/// # Safety
/// A non-null `options` must point to at least `options->struct_size`
/// readable bytes.
pub(crate) unsafe fn read_stream_configuration_options(
    options: *const CStreamConfigurationOptions,
) -> ZerobusResult<Option<CStreamConfigurationOptions>> {
    if options.is_null() {
        return Ok(None);
    }
    let mut read = read_sized_struct(
        options,
        STREAM_CONFIGURATION_OPTIONS_MIN_SIZE,
        default_stream_configuration_options(),
        "CStreamConfigurationOptions",
        &[
            (
                offset_of!(CStreamConfigurationOptions, recovery),
                "recovery",
            ),
            (
                offset_of!(
                    CStreamConfigurationOptions,
                    has_stream_paused_max_wait_time_ms
                ),
                "has_stream_paused_max_wait_time_ms",
            ),
            (
                offset_of!(CStreamConfigurationOptions, has_callback_max_wait_time_ms),
                "has_callback_max_wait_time_ms",
            ),
            (
                offset_of!(CStreamConfigurationOptions, has_max_ingest_payload_bytes),
                "has_max_ingest_payload_bytes",
            ),
            (
                offset_of!(CStreamConfigurationOptions, has_offset_id_seed),
                "has_offset_id_seed",
            ),
            (
                offset_of!(CStreamConfigurationOptions, has_create_retries),
                "has_create_retries",
            ),
        ],
    )?;
    if read.struct_size
        < offset_of!(CStreamConfigurationOptions, create_retries) + std::mem::size_of::<u32>()
    {
        read.has_create_retries = false;
        read.create_retries = 0;
    }
    Ok(Some(read))
}

/// Largest `struct_size` accepted by the sized-struct helpers.
pub(crate) const MAX_STRUCT_SIZE: usize = 4096;

/// Reads a caller struct whose first field is `uintptr_t struct_size`.
///
/// Copies `min(struct_size, size_of::<T>())` bytes over `defaults`, so a field
/// the caller's struct does not cover keeps its default. Rejects a
/// `struct_size` below `min_size` or above 4096 bytes, and a larger struct whose
/// bytes past `size_of::<T>()` are not all zero. Rejects a byte other than 0 or
/// 1 at each `bool_fields` offset the caller's struct covers, since another value
/// in a Rust `bool` is undefined behavior.
///
/// # Safety
/// `T` must be `#[repr(C)]` with a `usize` first field. `ptr` must be non-null
/// and point to at least `struct_size` readable bytes.
pub(crate) unsafe fn read_sized_struct<T: Copy>(
    ptr: *const T,
    min_size: usize,
    defaults: T,
    name: &str,
    bool_fields: &[(usize, &str)],
) -> ZerobusResult<T> {
    let full_size = std::mem::size_of::<T>();
    let given = ptr::read_unaligned(ptr.cast::<usize>());
    if given < min_size {
        return Err(ZerobusError::InvalidArgument(format!(
            "{name}.struct_size is {given}; the minimum is {min_size}"
        )));
    }
    if given > MAX_STRUCT_SIZE {
        return Err(ZerobusError::InvalidArgument(format!(
            "{name}.struct_size is {given}; the maximum is {MAX_STRUCT_SIZE}"
        )));
    }
    if given > full_size {
        let tail = std::slice::from_raw_parts(ptr.cast::<u8>().add(full_size), given - full_size);
        if tail.iter().any(|b| *b != 0) {
            return Err(ZerobusError::InvalidArgument(format!(
                "{name}.struct_size is {given}, larger than the {full_size} bytes this \
                 library knows, and the extra bytes are not zero; use a newer library or \
                 leave the newer fields unset"
            )));
        }
    }
    let copy_len = given.min(full_size);
    for (offset, field) in bool_fields {
        if *offset < copy_len {
            let byte = ptr::read(ptr.cast::<u8>().add(*offset));
            if byte > 1 {
                return Err(ZerobusError::InvalidArgument(format!(
                    "{name}.{field} is {byte}; expected 0 or 1"
                )));
            }
        }
    }
    let mut out = defaults;
    ptr::copy_nonoverlapping(
        ptr.cast::<u8>(),
        (&mut out as *mut T).cast::<u8>(),
        copy_len,
    );
    Ok(out)
}

/// Writes `value` into a caller struct whose first field is `uintptr_t
/// struct_size`, leaving that field as the caller set it. Writes the first
/// `min(struct_size, fields_end)` bytes and zeroes the rest of `struct_size`.
/// Grow `fields_end` when appending fields; keep `min_size` unchanged.
/// Touches nothing past `struct_size`. Returns false and writes nothing when
/// `out` is NULL or `struct_size` is below `min_size` or above 4096 bytes.
///
/// # Safety
/// `T` must be `#[repr(C)]` with a `usize` first field. A non-null `out` must
/// point to at least `struct_size` writable bytes. `fields_end` must be between
/// `size_of::<usize>()` and `size_of::<T>()`, inclusive.
pub(crate) unsafe fn write_sized_struct<T>(
    out: *mut T,
    min_size: usize,
    fields_end: usize,
    value: &T,
) -> bool {
    if out.is_null() {
        return false;
    }
    let given = ptr::read(out.cast::<usize>());
    if given < min_size || given > MAX_STRUCT_SIZE {
        return false;
    }
    let header = std::mem::size_of::<usize>();
    let len = given.min(fields_end);
    ptr::copy_nonoverlapping(
        (value as *const T).cast::<u8>().add(header),
        out.cast::<u8>().add(header),
        len - header,
    );
    if given > len {
        ptr::write_bytes(out.cast::<u8>().add(len), 0, given - len);
    }
    true
}

/// Record type selected through the C API's integer `record_type` option.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CRecordType {
    Proto,
    Json,
}

/// Maps a `record_type` value, rejecting every value but the
/// `ZEROBUS_RECORD_TYPE_*` ones.
pub(crate) fn c_record_type(value: i32) -> ZerobusResult<CRecordType> {
    match value {
        ZEROBUS_RECORD_TYPE_PROTO => Ok(CRecordType::Proto),
        ZEROBUS_RECORD_TYPE_JSON => Ok(CRecordType::Json),
        0 => Err(ZerobusError::InvalidArgument(
            "Record type is not specified".to_string(),
        )),
        4 => Err(ZerobusError::InvalidArgument(
            if cfg!(feature = "avro") {
                "Avro record type requires zerobus_sdk_create_avro_stream_with_auth, which takes the writer schema"
            } else {
                "Avro record type is not supported: the library was built without the avro feature; use zerobus_sdk_create_avro_stream_with_auth from a build with --features avro"
            }.to_string(),
        )),
        other => Err(ZerobusError::InvalidArgument(format!(
            "Unknown record_type {other}; use ZEROBUS_RECORD_TYPE_PROTO (1) or \
             ZEROBUS_RECORD_TYPE_JSON (2)"
        ))),
    }
}

/// A single header key-value pair for C FFI.
///
/// Its layout is fixed forever; a new field means a new struct and new functions.
/// Allocate text with `zerobus_alloc_cstring`. The SDK frees both strings.
/// Values for keys ending in `-bin` must be standard base64 text, padded or
/// unpadded. Use `zerobus_alloc_binary_header_value` for raw bytes.
#[repr(C)]
pub struct CHeader {
    pub key: *mut c_char,
    pub value: *mut c_char,
}

/// A collection of headers filled by the headers provider callback.
///
/// The SDK zeroes this buffer and sets `struct_size` to its size before the
/// callback. Write only fields fully covered by that size. Set `struct_size`
/// to the size written, at most the supplied size; leaving it unchanged means
/// the whole supplied buffer was written. The minimum is the end of
/// `error_message`. An invalid returned size fails the call with a
/// non-retryable error; cleanup uses only complete fields covered by that size,
/// capped at the supplied buffer size.
///
/// `error_message` is null on success. A plain message reports a permanent
/// error; a message built by `zerobus_alloc_retryable_error_message` reports a
/// temporary error. First-open retries follow `create_retries` (or, when unset,
/// `recovery_retries` if recovery is enabled); reconnect retries follow recovery
/// and `recovery_retries`.
/// `zerobus_alloc_cstring` can return null. Store a non-null message on failure,
/// because a null `error_message` means success.
///
/// `headers` must come from `zerobus_alloc_header_array`, and `error_message`
/// from `zerobus_alloc_cstring` or `zerobus_alloc_retryable_error_message`. The
/// SDK owns and frees these contents after each call, not the struct itself.
/// The callback must not free them or use static or shared memory.
#[repr(C)]
pub struct CHeaders {
    pub struct_size: usize,
    pub headers: *mut CHeader,
    pub count: usize,
    pub error_message: *mut c_char,
}

/// Smallest accepted size: the end of `error_message`. Never changes.
pub(crate) const CHEADERS_MIN_SIZE: usize =
    offset_of!(CHeaders, error_message) + std::mem::size_of::<*mut c_char>();

/// Function pointer type for the headers provider callback.
/// A `user-agent` value returned by a `HeadersProviderCallback` is sent before
/// the SDK value in the same header.
/// Fill the SDK-owned `out` buffer using the `CHeaders` size contract.
/// A plain `error_message` reports a permanent error; one built with
/// `zerobus_alloc_retryable_error_message` reports a temporary error. Retry
/// limits follow the first-open and reconnect options described by `CHeaders`.
/// It runs on an internal blocking thread, one call at a time per stream. The
/// SDK cannot interrupt it, so put a timeout inside it. A call can still be
/// running after a failed create returns; state it uses must stay valid until
/// it returns. A call from a failed create can still be running when a later
/// create passes the same `user_data`, so calls can overlap; make the callback
/// safe for concurrent calls.
pub type HeadersProviderCallback =
    extern "C" fn(user_data: *mut std::ffi::c_void, out: *mut CHeaders);

/// Function pointer type for releasing the headers provider's `user_data`.
///
/// The FFI owns `user_data`: this is invoked exactly once, when the last
/// reference to the provider drops. A running headers callback holds its own
/// reference, so the free runs only after that callback has returned, even when
/// the create failed or the stream was freed first.
///
/// May run on an internal SDK thread (a runtime or blocking-pool thread, not
/// necessarily the thread that created the stream), so it must be safe to call
/// from any thread.
pub type HeadersProviderFreeCallback = extern "C" fn(user_data: *mut std::ffi::c_void);

/// Authentication kind for `CStreamAuth`. Zero is not a valid kind.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct CStreamAuthKind(pub u32);

impl CStreamAuthKind {
    /// Authenticate with a headers callback.
    pub const HEADERS_PROVIDER: CStreamAuthKind = CStreamAuthKind(1);
    /// Authenticate with OAuth client credentials.
    pub const OAUTH: CStreamAuthKind = CStreamAuthKind(2);
    /// Authenticate with a personal access token (Private Preview).
    #[cfg(feature = "pat-auth")]
    pub const PAT: CStreamAuthKind = CStreamAuthKind(3);
    /// Authenticate with an external IdP token.
    pub const FEDERATED: CStreamAuthKind = CStreamAuthKind(4);
}

/// Stream authentication. Zero the struct, including padding, and set
/// `struct_size` to `sizeof(CStreamAuth)` before setting the kind and fields.
/// The minimum accepted size is the end of `cache_identity` (80 bytes on
/// 64-bit targets). Sizes below that minimum or above 4096 are rejected.
/// Unknown trailing bytes must be zero.
///
/// HEADERS_PROVIDER uses `headers_callback`; OAUTH uses `client_id` and
/// `client_secret`. Both ignore other kinds' fields. PAT uses `token` and
/// rejects `headers_callback`, `client_id`, `client_secret`,
/// `idp_token_callback`, and `cache_identity`. FEDERATED uses
/// `idp_token_callback`, `cache_identity`, and optional `client_id`; a null
/// `client_id` selects account federation. It rejects `headers_callback`,
/// `client_secret`, and `token`. PAT requires the `pat-auth` feature.
/// A null `CStreamAuth` pointer or a null required field fails with
/// `ZEROBUS_ERROR_INVALID_POINTER`; a bad size, an unknown kind or a rejected
/// field fails with `ZEROBUS_ERROR_INVALID_ARGUMENT`.
///
/// A null struct, or one with a size below the minimum or above 4096, leaves
/// `user_data` with the caller. Otherwise, the FFI takes it when
/// `free_user_data` is set, even if another size or field check rejects the
/// struct. The hook runs exactly once: at once if no callback owner takes
/// `user_data`; otherwise after the last owner drops and its callbacks return,
/// which can be after a failed create returns. A null hook gives no signal that
/// the last callback has returned, so `user_data` and the callbacks must then
/// stay valid for the life of the process.
/// Callbacks and the free hook may run on internal threads, must be thread-safe,
/// and must not unwind across the C boundary.
/// Strings and the struct need only remain valid until the create call returns.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct CStreamAuth {
    pub struct_size: usize,
    pub kind: CStreamAuthKind,
    /// Required for HEADERS_PROVIDER; follows `HeadersProviderCallback`.
    pub headers_callback:
        Option<extern "C" fn(user_data: *mut std::ffi::c_void, out: *mut CHeaders)>,
    pub user_data: *mut std::ffi::c_void,
    pub free_user_data: Option<extern "C" fn(user_data: *mut std::ffi::c_void)>,
    /// Required for OAUTH; optional federation client ID for FEDERATED.
    pub client_id: *const c_char,
    /// Required for OAUTH.
    pub client_secret: *const c_char,
    /// Required for PAT.
    pub token: *const c_char,
    /// Required for FEDERATED; follows `IdpTokenSupplierCallback`.
    pub idp_token_callback: Option<
        extern "C" fn(user_data: *mut std::ffi::c_void, out: *mut crate::federated::CIdpToken),
    >,
    /// A stable, non-empty id for one logical federated identity. For account-level
    /// federation, streams on the same SDK that write the same table with the same id
    /// share one exchanged token, and two ids never share one. Workload identity
    /// federation caches by `client_id` instead.
    /// Never derive it from a pointer, which can be reused.
    pub cache_identity: *const c_char,
}

/// Smallest `struct_size` accepted for `CStreamAuth`: the end of
/// `cache_identity`, its last field in the first version. Never changes,
/// even when fields are appended.
pub(crate) const C_STREAM_AUTH_MIN_SIZE: usize =
    offset_of!(CStreamAuth, cache_identity) + std::mem::size_of::<*const c_char>();

#[cfg(target_pointer_width = "64")]
const _: () = assert!(C_STREAM_AUTH_MIN_SIZE == 80);

pub(crate) const NULL_STREAM_AUTH: &str = "CStreamAuth pointer is null";
pub(crate) const STREAM_AUTH_TOO_SMALL: &str =
    "CStreamAuth struct_size is not the size of a known CStreamAuth version; set it to sizeof(CStreamAuth)";
pub(crate) const STREAM_AUTH_TOO_LARGE: &str =
    "CStreamAuth struct_size is too large; set it to sizeof(CStreamAuth)";
pub(crate) const STREAM_AUTH_UNKNOWN_FIELDS: &str =
    "CStreamAuth sets fields this library does not support; zero them or use a newer library";

/// Copies `*auth` and rejects nonzero unknown trailing bytes.
///
/// # Safety
/// A non-null `auth` must point to at least `struct_size` readable bytes.
pub(crate) unsafe fn read_stream_auth(
    auth: *const CStreamAuth,
) -> Result<CStreamAuth, &'static str> {
    if auth.is_null() {
        return Err(NULL_STREAM_AUTH);
    }
    // Zero is valid for every field, including nullable callbacks.
    read_sized_struct(
        auth,
        C_STREAM_AUTH_MIN_SIZE,
        std::mem::zeroed(),
        "CStreamAuth",
        &[],
    )
    .map_err(|_| {
        let size = ptr::read_unaligned(auth.cast::<usize>());
        if size < C_STREAM_AUTH_MIN_SIZE {
            STREAM_AUTH_TOO_SMALL
        } else if size > MAX_STRUCT_SIZE {
            STREAM_AUTH_TOO_LARGE
        } else {
            STREAM_AUTH_UNKNOWN_FIELDS
        }
    })
}

thread_local! {
    /// Set while an FFI callback runs on this thread.
    static IN_FFI_CALLBACK: Cell<bool> = const { Cell::new(false) };
}

/// Marks the current thread as running an FFI callback until dropped.
pub(crate) struct FfiCallbackScope {
    previous: bool,
    _not_send: std::marker::PhantomData<*const ()>,
}

impl FfiCallbackScope {
    pub(crate) fn enter() -> Self {
        Self {
            previous: IN_FFI_CALLBACK.with(|flag| flag.replace(true)),
            _not_send: std::marker::PhantomData,
        }
    }
}

impl Drop for FfiCallbackScope {
    fn drop(&mut self) {
        IN_FFI_CALLBACK.with(|flag| flag.set(self.previous));
    }
}

pub(crate) const BLOCKING_CALL_IN_FFI_CALLBACK: &str =
    "Synchronous stream create calls and blocking multiplexed stream calls (ingest, \
     wait_for_message_id, flush, close, get_unacked_records) cannot be called from an \
     FFI callback: callbacks may run on runtime threads that must not block. Use the \
     _async calls where they exist, or hand the work to another thread.";

/// Fails a blocking call made from inside an FFI callback, where blocking
/// the runtime thread could deadlock a close that waits for the callback.
pub(crate) fn blocking_call_in_ffi_callback(result: *mut CResult) -> bool {
    let inside = IN_FFI_CALLBACK.with(Cell::get);
    if inside {
        write_error_code(
            result,
            BLOCKING_CALL_IN_FFI_CALLBACK,
            false,
            ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK,
        );
    }
    inside
}

/// Calls `free` (when set) on `user_data` that nothing else took. A panic in
/// `free` is logged and contained. `owner` names the owner in that log line.
pub(crate) fn release_user_data(
    user_data: *mut std::ffi::c_void,
    free: Option<extern "C" fn(user_data: *mut std::ffi::c_void)>,
    owner: &str,
) {
    if let Some(free) = free {
        // Contain panics: unwinding across the FFI boundary is UB.
        if catch_unwind(AssertUnwindSafe(|| free(user_data))).is_err() {
            tracing::error!("{owner} free callback panicked; contained at FFI boundary");
        }
    }
}

/// Queues calls into a C headers callback shared by every sub-stream.
///
/// A mux hands one custom provider to all of its sub-streams, which open and
/// recover independently. `CallbackHeadersProvider` rejects overlapping calls,
/// so this wrapper serializes them, keeping the contract that the C callback
/// need not be reentrant.
pub(crate) struct SerializedHeadersProvider {
    inner: Arc<dyn HeadersProvider>,
    lock: tokio::sync::Mutex<()>,
}

impl SerializedHeadersProvider {
    pub(crate) fn new(inner: Arc<dyn HeadersProvider>) -> Self {
        Self {
            inner,
            lock: tokio::sync::Mutex::new(()),
        }
    }
}

#[async_trait]
impl HeadersProvider for SerializedHeadersProvider {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        let _guard = self.lock.lock().await;
        self.inner.get_headers().await
    }
}

/// Function pointer type for async stream creation completion.
///
/// The callback must not be NULL. A NULL callback makes the async call return
/// false with a non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no
/// task.
///
/// `stream` is non-null on success and null on failure. `result` points to a
/// `CResult` valid only for the duration of the call; copy any error text during
/// the callback if you need to retain it.
///
/// Invoked from a background task, so it must be thread-safe and must not
/// unwind across the FFI boundary.
pub type CreateStreamAsyncCallback = Option<
    extern "C" fn(
        stream: *mut CZerobusStream,
        result: *const CResult,
        user_data: *mut std::ffi::c_void,
    ),
>;

/// Function pointer type for async offset-returning operations.
///
/// The callback must not be NULL. A NULL callback makes the async call return
/// false with a non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no
/// task.
///
/// `result` points to a `CResult` valid only for the duration of the call; copy
/// any error text during the callback if you need to retain it. Callbacks run on an SDK
/// runtime thread; hand blocking FFI work to another thread. The Arrow stream free
/// function is permitted from a completion callback under its documented restrictions.
pub type OffsetAsyncCallback =
    Option<extern "C" fn(offset: i64, result: *const CResult, user_data: *mut std::ffi::c_void)>;

/// Function pointer type for async bool-returning operations.
///
/// The callback must not be NULL. A NULL callback makes the async call return
/// false with a non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no
/// task.
///
/// `result` points to a `CResult` valid only for the duration of the call; copy
/// any error text during the callback if you need to retain it. Callbacks run on an SDK
/// runtime thread; hand blocking FFI work to another thread. The Arrow stream free
/// function is permitted from a completion callback under its documented restrictions.
pub type BoolAsyncCallback =
    Option<extern "C" fn(value: bool, result: *const CResult, user_data: *mut std::ffi::c_void)>;

/// Function pointer type for async `CRecordArray`-returning operations.
///
/// The callback must not be NULL. A NULL callback makes the async call return
/// false with a non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no
/// task.
///
/// On success, ownership of `records` transfers to the callback recipient, who
/// must free it with `zerobus_free_record_array`. `result` points to a `CResult`
/// valid only for the duration of the call; copy any error text during the
/// callback if you need to retain it.
pub type RecordArrayAsyncCallback = Option<
    extern "C" fn(records: CRecordArray, result: *const CResult, user_data: *mut std::ffi::c_void),
>;

/// Rust struct that wraps a Go/C callback and implements HeadersProvider.
///
/// The callback runs on a blocking thread, so a slow callback does not stall
/// the runtime's worker threads. The callback lock lets only one call run at a
/// time: its guard moves into the blocking closure and is released only when
/// the callback returns, so a call that starts after a timed-out one waits for
/// the lock instead of running the callback a second time at once.
pub(crate) struct CallbackHeadersProvider {
    state: Arc<CallbackHeadersState>,
    callback_lock: Arc<tokio::sync::Mutex<()>>,
}

/// The callback and its `user_data`, shared with the blocking task that runs
/// the callback.
///
/// Owns `user_data` when `free_user_data` is set: the destroy callback fires
/// from `Drop`, i.e. once every task that could call the callback is gone,
/// including a blocking task whose caller has stopped waiting for it.
struct CallbackHeadersState {
    callback: HeadersProviderCallback,
    user_data: *mut std::ffi::c_void,
    free_user_data: Option<HeadersProviderFreeCallback>,
}

impl CallbackHeadersProvider {
    pub(crate) fn new(
        callback: HeadersProviderCallback,
        user_data: *mut std::ffi::c_void,
        free_user_data: Option<HeadersProviderFreeCallback>,
    ) -> Self {
        Self {
            state: Arc::new(CallbackHeadersState {
                callback,
                user_data,
                free_user_data,
            }),
            callback_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }
}

impl Drop for CallbackHeadersState {
    fn drop(&mut self) {
        if let Some(free) = self.free_user_data {
            let user_data = self.user_data;
            // Contain panics: unwinding across the FFI boundary is UB.
            if catch_unwind(AssertUnwindSafe(|| free(user_data))).is_err() {
                tracing::error!(
                    "headers provider free callback panicked; contained at FFI boundary"
                );
            }
        }
    }
}

// Safety: the callback must be callable from any thread; the callback lock in
// CallbackHeadersProvider keeps calls from overlapping.
unsafe impl Send for CallbackHeadersState {}
unsafe impl Sync for CallbackHeadersState {}

#[async_trait]
impl HeadersProvider for CallbackHeadersProvider {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        let guard = Arc::clone(&self.callback_lock).lock_owned().await;
        let state = Arc::clone(&self.state);
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            state.call()
        })
        .await
        .map_err(|error| {
            ZerobusError::TokenFetchError(format!(
                "Headers provider error: callback task failed: {error}"
            ))
        })?
    }
}

impl CallbackHeadersState {
    /// Calls the callback and converts its result. Runs on a blocking thread.
    fn call(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        // Call the callback with a zeroed, library-owned buffer.
        let buffer_size = std::mem::size_of::<CHeaders>();
        let mut c_headers: CHeaders = unsafe { std::mem::zeroed() };
        c_headers.struct_size = buffer_size;
        // Providers may wait for credentials on another thread. Allow Tokio to
        // keep serving unrelated streams even when all workers enter callbacks.
        // The callback still runs inline and borrows the same output buffer.
        let mut invoke = || {
            let _scope = FfiCallbackScope::enter();
            (self.callback)(self.user_data, &mut c_headers)
        };
        if tokio::runtime::Handle::try_current().is_ok_and(|runtime| {
            runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
        }) {
            tokio::task::block_in_place(invoke);
        } else {
            invoke();
        }

        // Do not use read_sized_struct here: an oversize value must not make
        // us read past the buffer we actually gave to the callback.
        let returned_size = c_headers.struct_size;
        if !(CHEADERS_MIN_SIZE..=buffer_size).contains(&returned_size) {
            zerobus_free_headers(&mut c_headers);
            return Err(ZerobusError::InvalidArgument(format!(
                "Headers provider error: CHeaders.struct_size is {returned_size}; \
                 expected {CHEADERS_MIN_SIZE}..={buffer_size}"
            )));
        }

        // Discard any bytes the callback did not claim to write. When fields
        // are appended, a partially covered field must also keep its default.
        unsafe {
            ptr::write_bytes(
                (&mut c_headers as *mut CHeaders)
                    .cast::<u8>()
                    .add(returned_size),
                0,
                buffer_size - returned_size,
            );
        }

        // Check for error
        if !c_headers.error_message.is_null() {
            let error_str = unsafe {
                CStr::from_ptr(c_headers.error_message)
                    .to_string_lossy()
                    .into_owned()
            };
            zerobus_free_headers(&mut c_headers);
            // A message from `zerobus_alloc_retryable_error_message` carries the
            // marker prefix and reports a temporary failure; strip the marker
            // and surface it as a retryable error.
            if let Some(msg) = error_str.strip_prefix(RETRYABLE_ERROR_MARKER) {
                return Err(ZerobusError::TokenFetchError(format!(
                    "Headers provider error: {msg}"
                )));
            }
            return Err(ZerobusError::InvalidArgument(format!(
                "Headers provider error: {}",
                error_str
            )));
        }

        // Validate before converting, so a malformed result interns no keys.
        if c_headers.count > 0 {
            let problem = if c_headers.headers.is_null() {
                Some(format!(
                    "count {} with a null header array",
                    c_headers.count
                ))
            } else {
                let headers_slice =
                    unsafe { std::slice::from_raw_parts(c_headers.headers, c_headers.count) };
                headers_slice
                    .iter()
                    .enumerate()
                    .find_map(|(index, header)| {
                        if header.key.is_null() {
                            Some(format!("a null header key at index {index}"))
                        } else if header.value.is_null() {
                            Some(format!("a null header value at index {index}"))
                        } else {
                            None
                        }
                    })
            };
            if let Some(problem) = problem {
                zerobus_free_headers(&mut c_headers);
                return Err(ZerobusError::InvalidArgument(format!(
                    "Headers provider error: callback returned {problem}; \
                     return a header array from zerobus_alloc_header_array \
                     with every key and value set, or a count of 0"
                )));
            }
        }

        // Convert C headers to Rust HashMap
        let mut headers = HashMap::new();
        if c_headers.count > 0 {
            unsafe {
                let headers_slice = std::slice::from_raw_parts(c_headers.headers, c_headers.count);
                for header in headers_slice {
                    let key = CStr::from_ptr(header.key).to_string_lossy().into_owned();
                    let value = CStr::from_ptr(header.value).to_string_lossy().into_owned();

                    // Use interned keys to minimize memory leaks.
                    // Only unique header names are leaked,
                    // typically fewer than 10 strings per process.
                    let static_key = intern_header_key(key);
                    headers.insert(static_key, value);
                }
            }
        }

        zerobus_free_headers(&mut c_headers);
        Ok(headers)
    }
}

/// Allocate a zeroed `CHeader` array of `count` elements for a headers callback
/// to store in the `CHeaders` it fills.
///
/// Uses the same allocator `zerobus_free_headers` frees with (`libc::calloc` /
/// `libc::free`), keeping the alloc/free pair on one heap — needed on Windows,
/// where the caller and this static library can resolve to different CRT heaps.
/// Zero-initialised so a partially populated array is safe to free (unset
/// pointers are null and skipped). Returns null if `count` is 0 or alloc fails.
// Not wrapped in `ffi_guard`: pure `calloc`, returns null on failure, cannot panic.
#[no_mangle]
pub extern "C" fn zerobus_alloc_header_array(count: usize) -> *mut CHeader {
    if count == 0 {
        return ptr::null_mut();
    }
    unsafe { libc::calloc(count, std::mem::size_of::<CHeader>()) as *mut CHeader }
}

/// Duplicate `len` bytes from `data` into a NUL-terminated C string for a
/// headers callback to store in a `CHeader` key/value or `CHeaders`
/// error_message.
///
/// Allocated as a Rust `CString`, matching the `CString::from_raw` that
/// `zerobus_free_headers` frees it with (see `zerobus_alloc_header_array` for
/// why same-allocator matters). `len` of 0 yields an empty string. Returns null
/// on alloc failure or if the input has an interior NUL byte.
// Not wrapped in `ffi_guard`: null-checks input, returns null on failure, cannot panic.
#[no_mangle]
pub extern "C" fn zerobus_alloc_cstring(data: *const u8, len: usize) -> *mut c_char {
    let bytes: &[u8] = if len == 0 {
        &[]
    } else if data.is_null() {
        return ptr::null_mut();
    } else {
        unsafe { std::slice::from_raw_parts(data, len) }
    };
    match CString::new(bytes) {
        Ok(s) => s.into_raw(),
        Err(_) => ptr::null_mut(),
    }
}

/// Copies arbitrary bytes into a base64 value for a `-bin` header. Assign the
/// result to CHeader.value and release via zerobus_free_headers. Zero length
/// permits NULL. Otherwise data must point to len readable bytes.
#[no_mangle]
pub extern "C" fn zerobus_alloc_binary_header_value(data: *const u8, len: usize) -> *mut c_char {
    use base64::{engine::general_purpose::STANDARD, Engine};
    ffi_guard(ptr::null_mut(), ptr::null_mut(), || {
        let bytes = if len == 0 {
            &[][..]
        } else if data.is_null() || len > isize::MAX as usize {
            return ptr::null_mut();
        } else {
            // SAFETY: the caller lends len bytes for this call only.
            unsafe { std::slice::from_raw_parts(data, len) }
        };
        CString::new(STANDARD.encode(bytes)).map_or(ptr::null_mut(), CString::into_raw)
    })
}

/// Prefix marking a headers-callback error message as retryable. Written by
/// `zerobus_alloc_retryable_error_message` and stripped by `get_headers`; kept
/// private so it never reaches `zerobus.h`.
const RETRYABLE_ERROR_MARKER: &str = "\x1fzerobus:retryable\x1f";

/// Build a retryable error message for a headers callback to store in
/// `CHeaders.error_message`, reporting a temporary failure. Retry limits follow
/// the first-open and reconnect options described by `CHeaders` (a message from
/// `zerobus_alloc_cstring` reports a permanent error).
///
/// The result is `len` bytes from `data` prefixed with a private marker the SDK
/// strips. A null `data` or `len` of 0 yields a marker-only message. Interior
/// NUL bytes are replaced with spaces, since a C string cannot carry them.
/// Never returns null. Allocated as a Rust `CString`; the SDK frees it with the
/// headers like any `error_message`, and the caller must not free it.
/// Thread-safe: can be called from any thread.
// Not wrapped in `ffi_guard`: the body only copies bytes and allocates, so it
// cannot panic (allocation failure aborts), and it never returns null.
#[no_mangle]
pub extern "C" fn zerobus_alloc_retryable_error_message(
    data: *const u8,
    len: usize,
) -> *mut c_char {
    let mut message = RETRYABLE_ERROR_MARKER.as_bytes().to_vec();
    if len > 0 && !data.is_null() {
        message.extend(
            unsafe { std::slice::from_raw_parts(data, len) }
                .iter()
                .map(|&byte| if byte == 0 { b' ' } else { byte }),
        );
    }
    match CString::new(message) {
        Ok(s) => s.into_raw(),
        // Unreachable: the marker holds no NUL and input NULs were replaced.
        // Fall back to a marker-only message so the return stays non-null.
        Err(_) => CString::new(RETRYABLE_ERROR_MARKER)
            .expect("marker contains no NUL bytes")
            .into_raw(),
    }
}

/// Free the contents of `headers`, not the caller-owned struct. Null is a no-op.
/// Read only complete fields covered by `struct_size`, capped at this library's
/// struct size even if the reported size is invalid. Without a complete count,
/// the array itself is freed but its elements cannot be identified and are leaked.
/// The caller must supply valid pointers in each covered field.
#[no_mangle]
pub extern "C" fn zerobus_free_headers(headers: *mut CHeaders) {
    ffi_guard(ptr::null_mut(), (), move || {
        if headers.is_null() {
            return;
        }
        unsafe {
            let size = ptr::read(headers.cast::<usize>()).min(std::mem::size_of::<CHeaders>());
            let headers_end = offset_of!(CHeaders, headers) + std::mem::size_of::<*mut CHeader>();
            let count_end = offset_of!(CHeaders, count) + std::mem::size_of::<usize>();
            if size >= headers_end {
                let array = (*headers).headers;
                if !array.is_null() {
                    let count = if size >= count_end {
                        (*headers).count
                    } else {
                        0
                    };
                    let headers_slice = std::slice::from_raw_parts_mut(array, count);
                    for header in headers_slice {
                        if !header.key.is_null() {
                            let _ = CString::from_raw(header.key);
                        }
                        if !header.value.is_null() {
                            let _ = CString::from_raw(header.value);
                        }
                    }
                    libc::free(array as *mut std::ffi::c_void);
                }
            }
            if size >= CHEADERS_MIN_SIZE && !(*headers).error_message.is_null() {
                let _ = CString::from_raw((*headers).error_message);
            }
        }
    })
}

/// Function pointer type for the ack-success callback.
/// Called with the acknowledged offset and the caller's user_data.
/// Invoked from a background task, so it must be thread-safe.
pub type AckOnAckCallback = extern "C" fn(offset_id: i64, user_data: *mut std::ffi::c_void);

/// Function pointer type for the ack-error callback.
/// The error_message is only valid for the duration of the call; copy it to retain it.
/// Invoked from a background task, so it must be thread-safe.
pub type AckOnErrorCallback =
    extern "C" fn(offset_id: i64, error_message: *const c_char, user_data: *mut std::ffi::c_void);

/// Stops the ack callbacks of a stream when its last FFI handle is freed.
///
/// The stream's `Drop` aborts the callback task but does not wait for it, so a
/// callback that is running at free time would otherwise keep using
/// `ack_user_data` after free returns. Free closes the gate and waits for the
/// running callback; a callback that starts after that is skipped.
///
/// One gate counts every handle that shares its callback: recreating a stream
/// reuses the old stream's callback, so the gate closes only when the last of
/// those handles is freed. A recreate holds a handle from its call until it
/// completes.
pub(crate) struct AckGate {
    state: Mutex<AckGateState>,
    idle: Condvar,
}

struct AckGateState {
    handles: usize,
    running: usize,
    closed: bool,
}

thread_local! {
    // The gate whose callback this thread runs now, so that a free from inside
    // the callback does not wait for itself.
    static RUNNING_ACK_GATE: Cell<*const AckGate> = const { Cell::new(ptr::null()) };
}

impl AckGate {
    /// Creates an open gate with one handle.
    fn new() -> Self {
        Self {
            state: Mutex::new(AckGateState {
                handles: 1,
                running: 0,
                closed: false,
            }),
            idle: Condvar::new(),
        }
    }

    // A user callback panic is contained before the lock is taken again, so
    // poisoning is not expected; keep going with the inner state if it happens.
    fn lock(&self) -> MutexGuard<'_, AckGateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts one more handle that shares this gate (a recreate in progress,
    /// then the recreated stream).
    pub(crate) fn acquire_handle(&self) {
        self.lock().handles += 1;
    }

    /// Releases one handle. The last one closes the gate and waits until no
    /// callback runs. When this thread is inside a callback of this gate (a
    /// free from inside the callback), it waits only for the callbacks of
    /// other threads.
    pub(crate) fn release_handle(&self) {
        let mut state = self.lock();
        state.handles = state.handles.saturating_sub(1);
        if state.handles > 0 {
            return;
        }
        state.closed = true;
        let own = usize::from(RUNNING_ACK_GATE.with(|gate| ptr::eq(gate.get(), self)));
        while state.running > own {
            state = self
                .idle
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Releases one handle as `release_handle` does. The last release waits
    /// for a running callback; on a runtime worker, let the runtime move its
    /// other tasks away first (as arrow.rs does).
    pub(crate) fn release_handle_blocking(&self) {
        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| self.release_handle());
            }
            _ => self.release_handle(),
        }
    }

    /// Runs `f` unless the gate is closed. `f` must not panic.
    fn run(&self, f: impl FnOnce()) {
        {
            let mut state = self.lock();
            if state.closed {
                return;
            }
            state.running += 1;
        }
        let previous = RUNNING_ACK_GATE.with(|gate| gate.replace(self));
        f();
        RUNNING_ACK_GATE.with(|gate| gate.set(previous));
        let mut state = self.lock();
        state.running -= 1;
        // Only the last release waits, and only after it closed the gate.
        if state.closed {
            self.idle.notify_all();
        }
    }
}

/// Rust struct that wraps C callbacks and implements the core AckCallback trait.
/// The caller must keep user_data alive until the last `zerobus_stream_free`
/// of the stream (and of every stream recreated from it) returns.
pub(crate) struct CallbackAckCallback {
    on_ack: Option<AckOnAckCallback>,
    on_error: Option<AckOnErrorCallback>,
    user_data: *mut std::ffi::c_void,
    gate: Arc<AckGate>,
}

impl CallbackAckCallback {
    pub(crate) fn new(
        on_ack: Option<AckOnAckCallback>,
        on_error: Option<AckOnErrorCallback>,
        user_data: *mut std::ffi::c_void,
    ) -> Self {
        Self {
            on_ack,
            on_error,
            user_data,
            gate: Arc::new(AckGate::new()),
        }
    }

    /// The gate that free closes for this callback.
    pub(crate) fn gate(&self) -> &Arc<AckGate> {
        &self.gate
    }
}

/// The ack gate of a stream, if the FFI set an ack callback on it.
pub(crate) fn stream_ack_gate(stream: &ZerobusStream) -> Option<&Arc<AckGate>> {
    let callback = stream.options.ack_callback.as_ref()?;
    callback
        .as_any()?
        .downcast_ref::<CallbackAckCallback>()
        .map(|callback| callback.gate())
}

/// A gate handle that a recreate takes for the new stream. Drop releases it,
/// so a failed or panicking recreate does not keep the gate open; `keep` hands
/// it to the new stream instead.
pub(crate) struct RecreateGateHandle(Option<Arc<AckGate>>);

impl RecreateGateHandle {
    /// Takes a handle on the ack gate of `stream`, if it has one.
    pub(crate) fn acquire(stream: &ZerobusStream) -> Self {
        let gate = stream_ack_gate(stream).cloned();
        if let Some(gate) = &gate {
            gate.acquire_handle();
        }
        Self(gate)
    }

    /// Keeps the handle for the new stream, which shares the gate.
    pub(crate) fn keep(mut self) {
        self.0 = None;
    }
}

impl Drop for RecreateGateHandle {
    fn drop(&mut self) {
        if let Some(gate) = self.0.take() {
            gate.release_handle_blocking();
        }
    }
}

// Safety: each stream's callback handler is a single sequential task; a stream
// recreated from it shares this callback, so two tasks can call it at once.
// The gate state is behind a mutex. user_data thread-safety is the caller's
// contract (see the field docs); the raw pointer is only shared, not derefed here.
unsafe impl Send for CallbackAckCallback {}
unsafe impl Sync for CallbackAckCallback {}

impl AckCallback for CallbackAckCallback {
    fn on_ack(&self, offset_id: OffsetId) {
        if let Some(cb) = self.on_ack {
            self.gate.run(|| {
                let _scope = FfiCallbackScope::enter();
                // Contain panics: unwinding across the FFI boundary is UB. Log
                // rather than silently discard a panicking user callback.
                if catch_unwind(AssertUnwindSafe(|| cb(offset_id, self.user_data))).is_err() {
                    tracing::error!(
                        offset_id,
                        "ack on_ack callback panicked; contained at FFI boundary"
                    );
                }
            });
        }
    }

    fn on_error(&self, offset_id: OffsetId, error_message: &str) {
        if let Some(cb) = self.on_error {
            // NUL-terminated copy valid for the call; fall back on interior NUL.
            let c_message = CString::new(error_message)
                .unwrap_or_else(|_| CString::new("error message contained NUL byte").unwrap());
            self.gate.run(|| {
                let _scope = FfiCallbackScope::enter();
                // Contain panics: unwinding across the FFI boundary is UB. Log
                // rather than silently discard a panicking user callback.
                let result = catch_unwind(AssertUnwindSafe(|| {
                    cb(offset_id, c_message.as_ptr(), self.user_data)
                }));
                if result.is_err() {
                    tracing::error!(
                        offset_id,
                        "ack on_error callback panicked; contained at FFI boundary"
                    );
                }
            });
        }
    }

    fn as_any(&self) -> Option<&dyn Any> {
        Some(self)
    }
}

// Test-only drop observation for `CallbackAckCallback` (created internally, so
// tests can't hold a `Weak`). `#[cfg(test)]` keeps the shipped library
// unchanged. Counts only drops keyed to `ACK_DROP_SENTINEL_CREATE_FAIL_TESTS`,
// so other tests' callbacks (null `user_data`) don't perturb the count.
#[cfg(test)]
pub(crate) static ACK_CALLBACK_DROP_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Sentinel `ack_user_data` reserved for the create-failure ack-drop tests.
#[cfg(test)]
pub(crate) static ACK_DROP_SENTINEL_CREATE_FAIL_TESTS: u8 = 0;

#[cfg(test)]
impl Drop for CallbackAckCallback {
    fn drop(&mut self) {
        if std::ptr::eq(
            self.user_data as *const u8,
            &ACK_DROP_SENTINEL_CREATE_FAIL_TESTS,
        ) {
            ACK_CALLBACK_DROP_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

/// Safe wrapper to validate SDK pointer
pub(crate) fn validate_sdk_ptr(sdk: *mut CZerobusSdk) -> Result<(), &'static str> {
    if sdk.is_null() {
        return Err("SDK pointer is null");
    }
    Ok(())
}

/// Copies a record, accepting a null pointer only for an empty record.
///
/// # Safety
/// A non-null `data` must point to `len` readable bytes for the duration of
/// the call when the length is representable as a slice.
pub(crate) unsafe fn copy_bytes(
    data: *const u8,
    len: usize,
) -> Result<Vec<u8>, (&'static str, i32)> {
    if len == 0 {
        Ok(Vec::new())
    } else if data.is_null() {
        Err(("Invalid data pointer", ZEROBUS_ERROR_INVALID_POINTER))
    } else if len > isize::MAX as usize {
        Err(("Invalid data length", ZEROBUS_ERROR_INVALID_ARGUMENT))
    } else {
        Ok(std::slice::from_raw_parts(data, len).to_vec())
    }
}

/// The largest record count whose pointer or length array is a valid slice:
/// `slice::from_raw_parts` needs it to span at most `isize::MAX` bytes.
pub(crate) const MAX_RECORDS: usize = isize::MAX as usize / std::mem::size_of::<*const u8>();

/// Copies a C array of protobuf payloads so the caller may free them on return.
/// The entire batch is copied or rejected before submitting any record.
///
/// # Safety
/// For a count in `1..=MAX_RECORDS`, the two arrays must each contain
/// `num_records` readable entries. Each pair must meet the safety
/// requirements of `copy_bytes`.
pub(crate) unsafe fn copy_proto_records(
    records: *const *const u8,
    record_lens: *const usize,
    num_records: usize,
) -> Result<Vec<EncodedRecord>, (&'static str, i32)> {
    if num_records == 0 {
        return Ok(Vec::new());
    }
    if num_records > MAX_RECORDS {
        return Err(("Invalid record count", ZEROBUS_ERROR_INVALID_ARGUMENT));
    }
    let ptrs = std::slice::from_raw_parts(records, num_records);
    let lens = std::slice::from_raw_parts(record_lens, num_records);
    let mut payloads = Vec::with_capacity(num_records);
    for (&data, &len) in ptrs.iter().zip(lens) {
        payloads.push(EncodedRecord::Proto(copy_bytes(data, len)?));
    }
    Ok(payloads)
}

/// Safe wrapper to validate stream pointer
pub(crate) fn validate_stream_ptr(stream: *mut CZerobusStream) -> Result<(), &'static str> {
    if stream.is_null() {
        return Err("Stream pointer is null");
    }
    Ok(())
}

/// True when a non-null result can hold the ABI's mandatory fields and its
/// `struct_size` is at most `MAX_STRUCT_SIZE`, the cap `write_sized_struct` uses.
pub(crate) fn result_size_valid(result: *mut CResult) -> bool {
    result.is_null() || {
        let given = unsafe { ptr::read(result.cast::<usize>()) };
        (CRESULT_MIN_SIZE..=MAX_STRUCT_SIZE).contains(&given)
    }
}

/// Write a result, or free its message if no result was requested.
pub(crate) fn write_result(result: *mut CResult, value: CResult) {
    if result.is_null() {
        if !value.error_message.is_null() {
            unsafe {
                drop(CString::from_raw(value.error_message));
            }
        }
        return;
    }
    unsafe {
        write_sized_struct(result, CRESULT_MIN_SIZE, CRESULT_FIELDS_END, &value);
    }
}

/// Write a message with an explicit error code.
pub(crate) fn write_error_code(
    result: *mut CResult,
    message: &str,
    is_retryable: bool,
    error_code: i32,
) {
    if !result.is_null() && result_size_valid(result) {
        unsafe {
            // A panic after a previous write must not leak the previous message.
            if !(*result).error_message.is_null() {
                drop(CString::from_raw((*result).error_message));
            }
        }
        write_result(result, CResult::message(message, is_retryable, error_code));
    }
}

/// Classify a null input pointer separately from invalid input.
pub(crate) fn input_error_code(is_null: bool) -> i32 {
    if is_null {
        ZEROBUS_ERROR_INVALID_POINTER
    } else {
        ZEROBUS_ERROR_INVALID_ARGUMENT
    }
}

/// Write the non-retryable invalid-pointer error for a NULL async callback.
pub(crate) fn write_null_callback(result: *mut CResult) {
    write_error_code(
        result,
        "Callback must not be NULL",
        false,
        ZEROBUS_ERROR_INVALID_POINTER,
    );
}

/// Write an invalid-argument error.
pub(crate) fn write_invalid_argument(result: *mut CResult, message: &str, is_retryable: bool) {
    write_error_code(
        result,
        message,
        is_retryable,
        ZEROBUS_ERROR_INVALID_ARGUMENT,
    );
}

pub(crate) fn write_success_result(result: *mut CResult) {
    write_result(result, CResult::success());
}

/// Best-effort human-readable message extracted from a caught panic payload.
pub(crate) fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        format!("Rust panic caught at FFI boundary: {s}")
    } else if let Some(s) = payload.downcast_ref::<String>() {
        format!("Rust panic caught at FFI boundary: {s}")
    } else {
        "Rust panic caught at FFI boundary".to_string()
    }
}

/// Runs an FFI entry point's body, catching any panic so it cannot cross the
/// `extern "C"` boundary. On a caught panic it writes a non-retryable error to
/// `result` and returns `sentinel`, the function's normal failure value. Pass a
/// null `result` for entry points that have no `CResult` out-parameter.
/// A result whose `struct_size` is below `CRESULT_MIN_SIZE` or above
/// `MAX_STRUCT_SIZE` returns the sentinel without running or writing.
pub(crate) fn ffi_guard<R>(result: *mut CResult, sentinel: R, body: impl FnOnce() -> R) -> R {
    if !result_size_valid(result) {
        return sentinel;
    }
    // AssertUnwindSafe is sound here: on a caught panic the call is abandoned
    // and the sentinel returned, so partially-updated state is never observed.
    match catch_unwind(AssertUnwindSafe(body)) {
        Ok(value) => value,
        Err(payload) => {
            write_error_code(
                result,
                &panic_message(payload.as_ref()),
                false,
                ZEROBUS_ERROR_PANIC,
            );
            sentinel
        }
    }
}

#[cfg(test)]
mod common_tests {
    use super::*;

    /// `intern_header_key` must keep working after its lock is poisoned by a
    /// panic. Lives here to reach the private `HEADER_KEY_CACHE`.
    #[test]
    fn test_intern_header_key_recovers_from_poisoned_lock() {
        // Poison the global mutex: lock it and panic while holding the guard.
        let poisoned = std::thread::spawn(|| {
            let _guard = HEADER_KEY_CACHE.lock().unwrap();
            panic!("poison HEADER_KEY_CACHE on purpose");
        })
        .join();
        assert!(poisoned.is_err(), "the spawned thread should have panicked");
        assert!(
            HEADER_KEY_CACHE.lock().is_err(),
            "the lock should now be poisoned"
        );

        // Interning must still work despite the poison — no panic, correct value,
        // and still interned (same pointer on a second call).
        let k1 = intern_header_key("X-Poison-Recovery-Test".to_string());
        assert_eq!(k1, "X-Poison-Recovery-Test");
        let k2 = intern_header_key("X-Poison-Recovery-Test".to_string());
        assert_eq!(k1.as_ptr(), k2.as_ptr());
    }
}
