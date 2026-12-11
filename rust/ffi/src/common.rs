//! Shared FFI types and helpers used across the FFI surface modules.

use crate::stream::StreamCreateAuth;
use async_trait::async_trait;
use databricks_zerobus_ingest_sdk::{
    AckCallback, HeadersProvider, OffsetId, ZerobusError, ZerobusResult, ZerobusSdk, ZerobusStream,
};
use once_cell::sync::Lazy;
use std::any::Any;
use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;
use tracing_subscriber::{fmt, EnvFilter};

// Global Tokio runtime for handling async Rust calls
pub(crate) static RUNTIME: Lazy<Runtime> =
    Lazy::new(|| Runtime::new().expect("Failed to create Tokio runtime"));

// Flag to track if logging has been initialized
static LOGGING_INITIALIZED: AtomicBool = AtomicBool::new(false);

/// Initialize tracing subscriber for Rust logs
/// Can be controlled via RUST_LOG environment variable
/// Examples:
///   RUST_LOG=info           - Show info and above
///   RUST_LOG=debug          - Show debug and above
///   RUST_LOG=trace          - Show all logs
///   RUST_LOG=databricks_zerobus_ingest_sdk=debug - Show only SDK logs at debug level
pub(crate) fn init_logging() {
    if LOGGING_INITIALIZED.swap(true, Ordering::SeqCst) {
        return;
    }

    let _ = fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
}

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

// Result type for FFI calls
#[repr(C)]
pub struct CResult {
    pub success: bool,
    pub error_message: *mut c_char,
    pub is_retryable: bool,
}

/// Represents a single record (either Proto or JSON)
#[repr(C)]
pub struct CRecord {
    pub is_json: bool,
    pub data: *mut u8,
    pub data_len: usize,
}

/// Represents an array of records
#[repr(C)]
pub struct CRecordArray {
    pub records: *mut CRecord,
    pub len: usize,
}

impl CResult {
    pub(crate) fn success() -> Self {
        CResult {
            success: true,
            error_message: ptr::null_mut(),
            is_retryable: false,
        }
    }

    pub(crate) fn error(err: ZerobusError) -> Self {
        let is_retryable = err.is_retryable();
        let message = CString::new(err.to_string())
            .unwrap_or_else(|_| CString::new("Unknown error").unwrap());

        CResult {
            success: false,
            error_message: message.into_raw(),
            is_retryable,
        }
    }
}

// Configuration options
#[repr(C)]
#[derive(Clone, Copy)]
pub struct CStreamConfigurationOptions {
    pub max_inflight_requests: usize,
    pub recovery: bool,
    pub recovery_timeout_ms: u64,
    pub recovery_backoff_ms: u64,
    pub recovery_retries: u32,
    pub server_lack_of_ack_timeout_ms: u64,
    pub flush_timeout_ms: u64,
    pub record_type: i32,
    pub stream_paused_max_wait_time_ms: u64,
    pub has_stream_paused_max_wait_time_ms: bool,
    pub callback_max_wait_time_ms: u64,
    pub has_callback_max_wait_time_ms: bool,
    /// Optional ack callback. When either pointer is non-null, acks/errors are
    /// delivered asynchronously instead of only via wait_for_offset / flush.
    /// Fired serialized on a background task, so keep them lightweight;
    /// ack_user_data and shared state need their own sync.
    /// ack_on_ack: once per logical ingest submission (one batch call produces
    /// one callback), in order; monotonic (offset N => all <= N).
    /// ack_on_error: relays core error text as-is; may also surface from ingest / flush.
    /// A synchronously running callback can outlive close() (abort only cancels
    /// at an await), so keep both pointers and ack_user_data alive until the
    /// callback object is destroyed, not merely until close() returns.
    /// error_message is valid only during the call (copy to keep). Callbacks must
    /// not unwind across the C boundary (panics are contained and logged).
    /// Multiplexed streams reject `ack_on_ack` and `ack_on_error` and ignore
    /// `ack_user_data`; pass the mux create function's own ack parameters
    /// instead.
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
}

// Safety: this POD struct only carries scalars, function pointers, and an
// opaque user_data pointer whose synchronization remains the caller's contract.
unsafe impl Send for CStreamConfigurationOptions {}

// Helper to convert C string to Rust String
pub(crate) unsafe fn c_str_to_string(c_str: *const c_char) -> Result<String, &'static str> {
    if c_str.is_null() {
        return Err("Null pointer passed");
    }
    CStr::from_ptr(c_str)
        .to_str()
        .map(|s| s.to_string())
        .map_err(|_| "Invalid UTF-8 string")
}

/// Converts a C string argument to a Rust string.
pub(crate) unsafe fn c_str_arg(value: *const c_char) -> ZerobusResult<String> {
    c_str_to_string(value).map_err(|e| ZerobusError::InvalidArgument(e.to_string()))
}

/// Record type selected through the C API's integer `record_type` option.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CRecordType {
    Unspecified,
    Proto,
    Json,
    Avro,
}

pub(crate) fn c_record_type(value: i32) -> CRecordType {
    match value {
        1 => CRecordType::Proto,
        2 => CRecordType::Json,
        4 => CRecordType::Avro,
        _ => CRecordType::Unspecified,
    }
}

/// A single header key-value pair for C FFI.
///
/// `key` and `value` must come from `zerobus_alloc_cstring`. The SDK frees them.
#[repr(C)]
pub struct CHeader {
    pub key: *mut c_char,
    pub value: *mut c_char,
}

/// A collection of headers returned from the headers provider callback.
///
/// `error_message` is null on success. A plain message reports a permanent
/// error; a message built by `zerobus_alloc_retryable_error_message` reports a
/// temporary error the SDK retries when recovery is enabled.
/// `zerobus_alloc_cstring` can return null. Store a non-null message on failure,
/// because a null `error_message` means success.
///
/// `headers` must come from `zerobus_alloc_header_array`, and `error_message`
/// from `zerobus_alloc_cstring` or `zerobus_alloc_retryable_error_message`. The
/// SDK takes ownership of the whole `CHeaders` and frees it after each call, so
/// the callback must not free it or return static or shared memory.
#[repr(C)]
pub struct CHeaders {
    pub headers: *mut CHeader,
    pub count: usize,
    pub error_message: *mut c_char,
}

/// Function pointer type for the headers provider callback.
/// The callback should return a CHeaders struct.
/// A plain `error_message` reports a permanent error; one built with
/// `zerobus_alloc_retryable_error_message` reports a temporary error the SDK
/// retries when recovery is enabled.
/// The SDK frees the returned CHeaders (see `CHeaders`); the callback must not.
pub type HeadersProviderCallback = extern "C" fn(user_data: *mut std::ffi::c_void) -> CHeaders;

/// Function pointer type for releasing the headers provider's `user_data`.
///
/// The FFI owns `user_data`: this is invoked exactly once, when the last `Arc`
/// referencing the provider drops. Because the supervisor task holds its own
/// `Arc` clone across an in-flight `get_headers` call, that drop is guaranteed
/// to happen only after any synchronous callback has returned — closing the
/// use-after-free window that a wrapper freeing `user_data` right after
/// `close()` would otherwise leave open.
///
/// May run on an internal SDK thread (a tokio worker, not necessarily the
/// thread that created the stream), so it must be safe to call from any thread.
pub type HeadersProviderFreeCallback = extern "C" fn(user_data: *mut std::ffi::c_void);

/// Kind of authentication a `CStreamAuth` selects (Beta). 0 is not a valid
/// kind, so a zeroed `CStreamAuth` is rejected.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct CStreamAuthKind(pub u32);

impl CStreamAuthKind {
    /// Authenticate with `headers_callback`, `user_data` and `free_user_data`.
    pub const HEADERS_PROVIDER: CStreamAuthKind = CStreamAuthKind(1);
    /// Authenticate with the OAuth client credentials `client_id` and
    /// `client_secret`.
    pub const OAUTH: CStreamAuthKind = CStreamAuthKind(2);
    /// Authenticate with a personal access token (Private Preview, `pat-auth`).
    #[cfg(feature = "pat-auth")]
    pub const PAT: CStreamAuthKind = CStreamAuthKind(3);
}

/// How a stream authenticates (Beta). Passed by pointer; the FFI copies it
/// before the create returns.
///
/// Zero the whole struct first (with `memset`, so padding is zero too), then
/// set `struct_size` to `sizeof(CStreamAuth)`, `kind` to a `CStreamAuthKind`,
/// and the fields the kind uses. Later versions only append fields and kinds,
/// and only pointer-sized fields, so a newer struct has no tail padding: the
/// FFI reads only the first `struct_size` bytes, so a field past them counts
/// as zero, and a program built against an older header keeps working. A
/// `struct_size` below `sizeof(CStreamAuth)` must be the `sizeof(CStreamAuth)`
/// of an earlier header, so it never ends inside a field. A library older than
/// the header rejects a kind it does not know, and a newer field that is not
/// zero. A `struct_size` above 4096 is rejected.
///
/// `user_data` and `free_user_data` follow the ownership rules of the
/// function that takes the `CStreamAuth`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct CStreamAuth {
    pub struct_size: usize,
    pub kind: CStreamAuthKind,
    /// For `CStreamAuthKind_HEADERS_PROVIDER`: returns the headers to send;
    /// must not be NULL. Same contract as `HeadersProviderCallback`.
    // Written inline (not via HeadersProviderCallback) so cbindgen emits a
    // nullable C function pointer instead of an opaque struct.
    pub headers_callback: Option<extern "C" fn(user_data: *mut std::ffi::c_void) -> CHeaders>,
    pub user_data: *mut std::ffi::c_void,
    pub free_user_data: Option<extern "C" fn(user_data: *mut std::ffi::c_void)>,
    /// For `CStreamAuthKind_OAUTH`: the client ID; must not be NULL.
    pub client_id: *const c_char,
    /// For `CStreamAuthKind_OAUTH`: the client secret; must not be NULL.
    pub client_secret: *const c_char,
    /// For `CStreamAuthKind_PAT`: the personal access token; must not be NULL
    /// or empty.
    pub token: *const c_char,
}

/// The smallest `struct_size` the FFI accepts: the first `CStreamAuth` version,
/// which ends at `free_user_data`. Fixed, so it does not grow when a field is
/// appended.
const C_STREAM_AUTH_MIN_SIZE: usize = std::mem::offset_of!(CStreamAuth, free_user_data)
    + std::mem::size_of::<Option<extern "C" fn(user_data: *mut std::ffi::c_void)>>();

/// `sizeof(CStreamAuth)` of every released header, oldest first. A smaller
/// `struct_size` than the current one must be one of them, so no field is
/// copied in part. Append the new size when adding fields. Each entry is
/// fixed (it ends at a named field), so an append does not change it.
const C_STREAM_AUTH_VERSION_SIZES: [usize; 3] = [
    C_STREAM_AUTH_MIN_SIZE,
    std::mem::offset_of!(CStreamAuth, client_secret) + std::mem::size_of::<*const c_char>(),
    std::mem::offset_of!(CStreamAuth, token) + std::mem::size_of::<*const c_char>(),
];

// The last entry must be the current size. A field appended without a new
// entry fails the build here.
const _: () = assert!(
    C_STREAM_AUTH_VERSION_SIZES[C_STREAM_AUTH_VERSION_SIZES.len() - 1]
        == std::mem::size_of::<CStreamAuth>()
);

/// The largest `struct_size` the FFI accepts, so a garbage value cannot make
/// the unknown-field check read far past the struct.
const C_STREAM_AUTH_MAX_SIZE: usize = 4096;

pub(crate) const NULL_STREAM_AUTH: &str = "CStreamAuth pointer is null";
pub(crate) const STREAM_AUTH_TOO_SMALL: &str =
    "CStreamAuth struct_size is too small; set it to sizeof(CStreamAuth)";
pub(crate) const STREAM_AUTH_PARTIAL_FIELD: &str =
    "CStreamAuth struct_size ends inside a field; set it to sizeof(CStreamAuth)";
pub(crate) const STREAM_AUTH_TOO_LARGE: &str =
    "CStreamAuth struct_size is too large; set it to sizeof(CStreamAuth)";
pub(crate) const STREAM_AUTH_UNKNOWN_FIELDS: &str =
    "CStreamAuth sets fields this library does not support; zero them or use a newer library";

/// Copies `*auth`, reading only its first `struct_size` bytes; fields past
/// them stay zero. Bytes past the fields this library knows must be zero.
///
/// # Safety
/// A non-null `auth` must point to at least `struct_size` readable bytes.
pub(crate) unsafe fn read_stream_auth(
    auth: *const CStreamAuth,
) -> Result<CStreamAuth, &'static str> {
    if auth.is_null() {
        return Err(NULL_STREAM_AUTH);
    }
    let struct_size = ptr::addr_of!((*auth).struct_size).read_unaligned();
    if struct_size < C_STREAM_AUTH_MIN_SIZE {
        return Err(STREAM_AUTH_TOO_SMALL);
    }
    if struct_size > C_STREAM_AUTH_MAX_SIZE {
        return Err(STREAM_AUTH_TOO_LARGE);
    }
    let known_size = std::mem::size_of::<CStreamAuth>();
    if struct_size < known_size && !C_STREAM_AUTH_VERSION_SIZES.contains(&struct_size) {
        return Err(STREAM_AUTH_PARTIAL_FIELD);
    }
    if struct_size > known_size {
        let unknown =
            std::slice::from_raw_parts(auth.cast::<u8>().add(known_size), struct_size - known_size);
        if unknown.iter().any(|&b| b != 0) {
            return Err(STREAM_AUTH_UNKNOWN_FIELDS);
        }
    }
    // All-zero bytes are a valid `CStreamAuth`: integers, NULL pointers and
    // `None` callbacks.
    let mut copy = std::mem::MaybeUninit::<CStreamAuth>::zeroed();
    ptr::copy_nonoverlapping(
        auth.cast::<u8>(),
        copy.as_mut_ptr().cast::<u8>(),
        struct_size.min(known_size),
    );
    Ok(copy.assume_init())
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
        write_error_result(result, BLOCKING_CALL_IN_FFI_CALLBACK, false);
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

pub(crate) const NULL_HEADERS_CALLBACK: &str =
    "CStreamAuth headers_callback must not be NULL for CStreamAuthKind_HEADERS_PROVIDER";
pub(crate) const UNKNOWN_STREAM_AUTH_KIND: &str =
    "CStreamAuth kind is not a CStreamAuthKind this library supports";
/// `CStreamAuthKind::PAT`, which exists only with `pat-auth`. A default build
/// still matches this value, so its error names the feature.
const PAT_KIND: CStreamAuthKind = CStreamAuthKind(3);
#[cfg(feature = "pat-auth")]
const PAT_UNUSED_FIELDS_NOT_NULL: &str =
    "CStreamAuth headers_callback, client_id and client_secret must be NULL for CStreamAuthKind_PAT";
#[cfg(not(feature = "pat-auth"))]
const PAT_FEATURE_REQUIRED: &str = "CStreamAuthKind_PAT requires the pat-auth feature";

/// Reads `auth` into the core's auth. Once `auth` is readable, its
/// `user_data` is owned here: a headers provider takes it, or it is released
/// before this returns.
///
/// # Safety
/// See `read_stream_auth`; non-null OAuth and PAT strings must be valid C strings.
pub(crate) unsafe fn take_stream_auth(auth: *const CStreamAuth) -> ZerobusResult<StreamCreateAuth> {
    let invalid = |msg: &str| ZerobusError::InvalidArgument(msg.to_string());
    let auth = read_stream_auth(auth).map_err(invalid)?;
    if auth.kind == CStreamAuthKind::HEADERS_PROVIDER {
        if let Some(callback) = auth.headers_callback {
            let headers_provider: Arc<dyn HeadersProvider> =
                Arc::new(SerializedHeadersProvider::new(
                    CallbackHeadersProvider::new(callback, auth.user_data, auth.free_user_data),
                ));
            return Ok(StreamCreateAuth::HeadersProvider { headers_provider });
        }
    }
    // Copy credentials before `user_data` is released: the caller may keep
    // them in it.
    let result = match auth.kind {
        CStreamAuthKind::OAUTH => c_str_arg(auth.client_id).and_then(|client_id| {
            Ok(StreamCreateAuth::OAuth {
                client_id,
                client_secret: c_str_arg(auth.client_secret)?,
            })
        }),
        CStreamAuthKind::HEADERS_PROVIDER => Err(invalid(NULL_HEADERS_CALLBACK)),
        PAT_KIND => {
            #[cfg(feature = "pat-auth")]
            {
                if auth.headers_callback.is_some()
                    || !auth.client_id.is_null()
                    || !auth.client_secret.is_null()
                {
                    Err(invalid(PAT_UNUSED_FIELDS_NOT_NULL))
                } else {
                    c_str_arg(auth.token)
                        .map(|token| StreamCreateAuth::PersonalAccessToken { token })
                }
            }
            #[cfg(not(feature = "pat-auth"))]
            {
                Err(invalid(PAT_FEATURE_REQUIRED))
            }
        }
        _ => Err(invalid(UNKNOWN_STREAM_AUTH_KIND)),
    };
    release_user_data(auth.user_data, auth.free_user_data, "stream auth");
    result
}

/// Queues calls into a C headers callback shared by every sub-stream.
///
/// A mux hands one custom provider to all of its sub-streams, which open and
/// recover independently. `CallbackHeadersProvider` rejects overlapping calls,
/// so this wrapper serializes them, keeping the contract that the C callback
/// need not be reentrant.
pub(crate) struct SerializedHeadersProvider {
    inner: CallbackHeadersProvider,
    lock: tokio::sync::Mutex<()>,
}

impl SerializedHeadersProvider {
    pub(crate) fn new(inner: CallbackHeadersProvider) -> Self {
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
/// `stream` is non-null on success and null on failure. `result` points to a
/// `CResult` valid only for the duration of the call; copy any error text during
/// the callback if you need to retain it.
///
/// Invoked from a background task, so it must be thread-safe and must not
/// unwind across the FFI boundary.
pub type CreateStreamAsyncCallback = extern "C" fn(
    stream: *mut CZerobusStream,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
);

/// Function pointer type for async offset-returning operations.
///
/// `result` points to a `CResult` valid only for the duration of the call; copy
/// any error text during the callback if you need to retain it.
pub type OffsetAsyncCallback =
    extern "C" fn(offset: i64, result: *const CResult, user_data: *mut std::ffi::c_void);

/// Function pointer type for async bool-returning operations.
///
/// `result` points to a `CResult` valid only for the duration of the call; copy
/// any error text during the callback if you need to retain it.
pub type BoolAsyncCallback =
    extern "C" fn(value: bool, result: *const CResult, user_data: *mut std::ffi::c_void);

/// Function pointer type for async `CRecordArray`-returning operations.
///
/// On success, ownership of `records` transfers to the callback recipient, who
/// must free it with `zerobus_free_record_array`. `result` points to a `CResult`
/// valid only for the duration of the call; copy any error text during the
/// callback if you need to retain it.
pub type RecordArrayAsyncCallback =
    extern "C" fn(records: CRecordArray, result: *const CResult, user_data: *mut std::ffi::c_void);

/// Rust struct that wraps a Go/C callback and implements HeadersProvider.
///
/// Owns `user_data` when `free_user_data` is set: the destroy callback fires
/// from `Drop`, i.e. once every task that could call `get_headers` is gone.
pub(crate) struct CallbackHeadersProvider {
    callback: HeadersProviderCallback,
    user_data: *mut std::ffi::c_void,
    free_user_data: Option<HeadersProviderFreeCallback>,
    in_use: AtomicBool, // Track concurrent access to detect thread-safety issues
}

impl CallbackHeadersProvider {
    pub(crate) fn new(
        callback: HeadersProviderCallback,
        user_data: *mut std::ffi::c_void,
        free_user_data: Option<HeadersProviderFreeCallback>,
    ) -> Self {
        Self {
            callback,
            user_data,
            free_user_data,
            in_use: AtomicBool::new(false),
        }
    }
}

impl Drop for CallbackHeadersProvider {
    fn drop(&mut self) {
        release_user_data(self.user_data, self.free_user_data, "headers provider");
    }
}

// Safety: We assume the headers provider callback is thread-safe, but we
// validate it at runtime.
unsafe impl Send for CallbackHeadersProvider {}
unsafe impl Sync for CallbackHeadersProvider {}

#[async_trait]
impl HeadersProvider for CallbackHeadersProvider {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        // Check for concurrent access (indicates thread-safety issue)
        if self.in_use.swap(true, Ordering::SeqCst) {
            return Err(ZerobusError::InvalidArgument(
                "Concurrent headers provider callback detected - the callback must be thread-safe"
                    .to_string(),
            ));
        }

        // Call the callback synchronously.
        let c_headers = {
            let _scope = FfiCallbackScope::enter();
            (self.callback)(self.user_data)
        };

        // Release the lock before processing
        self.in_use.store(false, Ordering::SeqCst);

        // Check for error
        if !c_headers.error_message.is_null() {
            let error_str = unsafe {
                CStr::from_ptr(c_headers.error_message)
                    .to_string_lossy()
                    .into_owned()
            };
            zerobus_free_headers(c_headers);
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
                zerobus_free_headers(c_headers);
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

        zerobus_free_headers(c_headers);
        Ok(headers)
    }
}

/// Allocate a zeroed `CHeader` array of `count` elements for a headers callback
/// to populate and return in a `CHeaders`.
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

/// Prefix marking a headers-callback error message as retryable. Written by
/// `zerobus_alloc_retryable_error_message` and stripped by `get_headers`; kept
/// private so it never reaches `zerobus.h`.
const RETRYABLE_ERROR_MARKER: &str = "\x1fzerobus:retryable\x1f";

/// Build a retryable error message for a headers callback to store in
/// `CHeaders.error_message`, reporting a temporary failure the SDK retries when
/// recovery is enabled (a message from `zerobus_alloc_cstring` reports a
/// permanent error).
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

/// Free headers returned from callback
#[no_mangle]
pub extern "C" fn zerobus_free_headers(headers: CHeaders) {
    ffi_guard(ptr::null_mut(), (), move || {
        if !headers.headers.is_null() {
            unsafe {
                let headers_slice = std::slice::from_raw_parts_mut(headers.headers, headers.count);
                for header in headers_slice {
                    if !header.key.is_null() {
                        let _ = CString::from_raw(header.key);
                    }
                    if !header.value.is_null() {
                        let _ = CString::from_raw(header.value);
                    }
                }
                libc::free(headers.headers as *mut std::ffi::c_void);
            }
        }
        if !headers.error_message.is_null() {
            unsafe {
                let _ = CString::from_raw(headers.error_message);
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

/// Rust struct that wraps C callbacks and implements the core AckCallback trait.
/// The caller must keep user_data alive until the stream is closed and freed.
pub(crate) struct CallbackAckCallback {
    on_ack: Option<AckOnAckCallback>,
    on_error: Option<AckOnErrorCallback>,
    user_data: *mut std::ffi::c_void,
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
        }
    }
}

// Safety: the struct holds no mutable state. An ordinary stream calls it from a
// single sequential task; a multiplexed stream shares it across sub-stream
// tasks, so calls may be concurrent. Either way, user_data thread-safety is the
// caller's contract; the raw pointer is only shared, not derefed here.
unsafe impl Send for CallbackAckCallback {}
unsafe impl Sync for CallbackAckCallback {}

impl AckCallback for CallbackAckCallback {
    fn on_ack(&self, offset_id: OffsetId) {
        if let Some(cb) = self.on_ack {
            let _scope = FfiCallbackScope::enter();
            // Contain panics: unwinding across the FFI boundary is UB. Log rather
            // than silently discard a panicking user callback.
            if catch_unwind(AssertUnwindSafe(|| cb(offset_id, self.user_data))).is_err() {
                tracing::error!(
                    offset_id,
                    "ack on_ack callback panicked; contained at FFI boundary"
                );
            }
        }
    }

    fn on_error(&self, offset_id: OffsetId, error_message: &str) {
        if let Some(cb) = self.on_error {
            let _scope = FfiCallbackScope::enter();
            // NUL-terminated copy valid for the call; fall back on interior NUL.
            let c_message = CString::new(error_message)
                .unwrap_or_else(|_| CString::new("error message contained NUL byte").unwrap());
            // Contain panics: unwinding across the FFI boundary is UB. Log rather
            // than silently discard a panicking user callback.
            let result = catch_unwind(AssertUnwindSafe(|| {
                cb(offset_id, c_message.as_ptr(), self.user_data)
            }));
            if result.is_err() {
                tracing::error!(
                    offset_id,
                    "ack on_error callback panicked; contained at FFI boundary"
                );
            }
        }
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
            ACK_CALLBACK_DROP_COUNT.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Safe wrapper to validate SDK pointer
pub(crate) fn validate_sdk_ptr<'a>(sdk: *mut CZerobusSdk) -> Result<&'a ZerobusSdk, &'static str> {
    if sdk.is_null() {
        return Err("SDK pointer is null");
    }
    // Still unsafe, but centralized and validated
    unsafe { Ok(&*(sdk as *const ZerobusSdk)) }
}

/// Borrows the bytes of one record in a batch.
///
/// A caller can pass a NULL pointer for an empty record (Go does this for an
/// empty `[]byte`). `slice::from_raw_parts` needs a non-null pointer even for
/// length 0, so an empty record returns an empty slice without reading `ptr`.
///
/// # Safety
///
/// If `len > 0`, `ptr` must point to `len` readable bytes that stay valid for `'a`.
pub(crate) unsafe fn record_bytes<'a>(ptr: *const u8, len: usize) -> &'a [u8] {
    if len == 0 {
        &[]
    } else {
        std::slice::from_raw_parts(ptr, len)
    }
}

/// Safe wrapper to validate stream pointer
pub(crate) fn validate_stream_ptr<'a>(
    stream: *mut CZerobusStream,
) -> Result<&'a ZerobusStream, &'static str> {
    if stream.is_null() {
        return Err("Stream pointer is null");
    }
    unsafe { Ok(&*(stream as *const ZerobusStream)) }
}

/// Safe wrapper to validate mutable stream pointer
pub(crate) fn validate_stream_ptr_mut<'a>(
    stream: *mut CZerobusStream,
) -> Result<&'a mut ZerobusStream, &'static str> {
    if stream.is_null() {
        return Err("Stream pointer is null");
    }
    unsafe { Ok(&mut *(stream as *mut ZerobusStream)) }
}

/// Helper to write error result
pub(crate) fn write_error_result(result: *mut CResult, message: &str, is_retryable: bool) {
    if !result.is_null() {
        unsafe {
            // Free any message left by a prior write before overwriting. This closes a
            // leak on the panic path: a guarded body can populate `result` via
            // `write_error_result` and then panic, after which `ffi_guard`'s panic arm
            // writes again. Callers pass a zero-initialized `CResult` (error_message
            // NULL), so the first write frees nothing.
            if !(*result).error_message.is_null() {
                drop(CString::from_raw((*result).error_message));
            }
            *result = CResult {
                success: false,
                error_message: CString::new(message)
                    .unwrap_or_else(|_| CString::new("Error message contains null byte").unwrap())
                    .into_raw(),
                is_retryable,
            };
        }
    }
}

/// Helper to write success result
pub(crate) fn write_success_result(result: *mut CResult) {
    if !result.is_null() {
        unsafe {
            *result = CResult::success();
        }
    }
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
pub(crate) fn ffi_guard<R>(result: *mut CResult, sentinel: R, body: impl FnOnce() -> R) -> R {
    // AssertUnwindSafe is sound here: on a caught panic the call is abandoned
    // and the sentinel returned, so partially-updated state is never observed.
    match catch_unwind(AssertUnwindSafe(body)) {
        Ok(value) => value,
        Err(payload) => {
            write_error_result(result, &panic_message(payload.as_ref()), false);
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
