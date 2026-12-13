//! C callback bridge for external-IdP token federation.
//!
//! The Rust core's `FederatedTokenProvider` does the RFC 8693 exchange, caching,
//! and refresh. This module only adapts a C callback that yields the current
//! external IdP token (for example a Microsoft Entra ID JWT) into the core's
//! [`IdpTokenSupplier`].

use databricks_zerobus_ingest_sdk::{
    IdpTokenCallback, IdpTokenSupplier, ZerobusError, ZerobusResult,
};
use std::ffi::{c_void, CStr, CString};
use std::mem::{offset_of, size_of, MaybeUninit};
use std::os::raw::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::Arc;

use crate::common::c_str_to_string;

/// The result of an IdP token callback.
///
/// On success set `token` and leave `error_message` null. On failure set
/// `error_message` (and `is_retryable`) and leave `token` null. Allocate both
/// strings with `zerobus_alloc_cstring`, not `malloc`: the FFI takes ownership
/// and frees them with its own allocator, and on Windows the caller's heap and
/// this library's can differ. If both are set, the error wins and both are
/// freed.
///
/// The SDK zeroes the buffer and sets `struct_size` to its capacity. Write only
/// complete fields covered by it. Set `struct_size` to the size written, at
/// most the supplied size; leaving it unchanged means the full buffer was
/// written. The minimum is the end of `is_retryable`. Invalid sizes fail
/// permanently; cleanup uses only complete fields covered by the returned size,
/// capped at the supplied buffer size.
#[repr(C)]
pub struct CIdpToken {
    pub struct_size: usize,
    /// The current external IdP token, or null on failure.
    pub token: *mut c_char,
    /// A description of the failure, or null on success.
    pub error_message: *mut c_char,
    /// Whether the failure is transient. A retryable failure is retried like a
    /// failed OAuth token request; a non-retryable one stops stream recovery.
    /// Ignored on success, but must still be 0 or 1: any other byte fails the
    /// call.
    pub is_retryable: bool,
    /// Must be 0 where the returned size covers it: any other byte fails the
    /// call. Ends the struct at its last field, with no tail padding.
    pub reserved0: [u8; 7],
}

/// Smallest accepted size: the end of `is_retryable`. Never changes.
pub(crate) const CIDP_TOKEN_MIN_SIZE: usize =
    offset_of!(CIdpToken, is_retryable) + size_of::<bool>();

// The struct ends at its last field, with no tail padding.
const _: () = assert!(size_of::<CIdpToken>() == offset_of!(CIdpToken, reserved0) + 7);

/// Function pointer type for the IdP token callback.
/// Fill the SDK-owned `out` buffer using the `CIdpToken` size contract.
///
/// Called only when the SDK must mint or refresh the exchanged Databricks token
/// (a cache miss or a proactive refresh), never per request. It runs on an
/// internal blocking thread, may run concurrently for streams on different
/// tables, and may perform a network call, so it must be thread-safe. It must
/// not unwind across the FFI boundary.
pub type IdpTokenSupplierCallback = extern "C" fn(user_data: *mut c_void, out: *mut CIdpToken);

/// Owns a C IdP token callback and its `user_data`.
///
/// When `free_user_data` is set it fires from `Drop`, i.e. once the last
/// reference is gone. Every in-flight callback holds its own `Arc` clone, so
/// that happens only after any running callback has returned.
pub(crate) struct CallbackIdpTokenSupplier {
    callback: IdpTokenSupplierCallback,
    user_data: *mut c_void,
    free_user_data: Option<extern "C" fn(user_data: *mut c_void)>,
}

// Safety: the callback contract requires thread safety, and `user_data` is only
// passed back to that callback and to `free_user_data`.
unsafe impl Send for CallbackIdpTokenSupplier {}
unsafe impl Sync for CallbackIdpTokenSupplier {}

impl CallbackIdpTokenSupplier {
    /// Takes ownership of `user_data`. Construct this before any fallible work
    /// in an FFI entry point so that its `Drop` frees `user_data` on every path.
    pub(crate) fn new(
        callback: IdpTokenSupplierCallback,
        user_data: *mut c_void,
        free_user_data: Option<extern "C" fn(user_data: *mut c_void)>,
    ) -> Arc<Self> {
        Arc::new(Self {
            callback,
            user_data,
            free_user_data,
        })
    }

    /// Calls the C callback on the current thread and takes ownership of the
    /// strings it returns.
    pub(crate) fn get_token(&self) -> ZerobusResult<String> {
        let buffer_size = size_of::<CIdpToken>();
        let mut raw = MaybeUninit::<CIdpToken>::uninit();
        let out = raw.as_mut_ptr();
        // Zero the whole buffer in place, so fields the callback does not write
        // read as 0. Keep it untyped and read fields through raw pointers: the
        // callback may leave is_retryable outside 0 or 1, which is not a valid
        // Rust bool.
        unsafe {
            ptr::write_bytes(out.cast::<u8>(), 0, size_of::<CIdpToken>());
            ptr::addr_of_mut!((*out).struct_size).write(buffer_size);
        }
        (self.callback)(self.user_data, out);

        // Bound cleanup by the supplied buffer and by complete reported fields.
        // Never read an oversized result beyond the buffer given to the callback.
        let returned_size = unsafe { ptr::read(ptr::addr_of!((*out).struct_size)) };
        let covered = returned_size.min(buffer_size);
        let token = if covered >= offset_of!(CIdpToken, token) + size_of::<*mut c_char>() {
            unsafe { take_c_string(ptr::read(ptr::addr_of!((*out).token))) }
        } else {
            None
        };
        let error_message =
            if covered >= offset_of!(CIdpToken, error_message) + size_of::<*mut c_char>() {
                unsafe { take_c_string(ptr::read(ptr::addr_of!((*out).error_message))) }
            } else {
                None
            };
        if !(CIDP_TOKEN_MIN_SIZE..=buffer_size).contains(&returned_size) {
            return Err(supplier_invalid_argument(format!(
                "CIdpToken.struct_size is {returned_size}; expected {CIDP_TOKEN_MIN_SIZE}..={buffer_size}"
            )));
        }
        // Read the bool as a byte first: a C caller can supply a non-boolean byte.
        let retryable =
            unsafe { ptr::read(out.cast::<u8>().add(offset_of!(CIdpToken, is_retryable))) };
        if retryable > 1 {
            return Err(supplier_invalid_argument(format!(
                "CIdpToken.is_retryable is {retryable}; expected 0 or 1"
            )));
        }
        // returned_size is at most buffer_size here.
        let reserved = unsafe {
            std::slice::from_raw_parts(out.cast::<u8>(), returned_size)
                .get(offset_of!(CIdpToken, reserved0)..)
                .unwrap_or(&[])
        };
        if reserved.iter().any(|b| *b != 0) {
            return Err(supplier_invalid_argument(
                "CIdpToken.reserved0 is not zero; leave it 0",
            ));
        }
        if let Some(message) = error_message {
            return Err(if retryable != 0 {
                supplier_retryable_error(message)
            } else {
                supplier_invalid_argument(message)
            });
        }
        match token {
            Some(token) if !token.is_empty() => Ok(token),
            Some(_) => Err(supplier_invalid_argument(
                "callback returned an empty token",
            )),
            None => Err(supplier_invalid_argument(
                "callback returned neither a token nor an error",
            )),
        }
    }
}

impl Drop for CallbackIdpTokenSupplier {
    fn drop(&mut self) {
        if let Some(free) = self.free_user_data {
            let user_data = self.user_data;
            // Contain panics: unwinding across the FFI boundary is UB.
            if catch_unwind(AssertUnwindSafe(|| free(user_data))).is_err() {
                tracing::error!(
                    "IdP token supplier free callback panicked; contained at FFI boundary"
                );
            }
        }
    }
}

/// Validated federation arguments for `StreamBuilder::federated_auth`.
pub(crate) struct FederatedAuth {
    pub(crate) idp_token_supplier: IdpTokenSupplier,
    /// The Databricks service principal for workload identity federation, or
    /// `None` for account-level federation.
    pub(crate) client_id: Option<String>,
}

/// Wraps `owner` as the core's [`IdpTokenSupplier`] and validates the C
/// arguments.
///
/// `cache_identity` is the wrapper's stable id for one logical federated
/// identity (for example a random id fixed when a Go `FederatedToken` is
/// built). For account-level federation it partitions the token cache: streams
/// on the same SDK that write the same table with the same id share one
/// exchanged token, and two ids never share one.
/// Workload identity federation caches by `client_id` instead. It must never be
/// derived from a pointer, which the allocator can reuse.
///
/// A null `client_id` selects account-level federation. On error `owner` is
/// dropped, which frees `user_data`.
///
/// # Safety
///
/// `client_id` and `cache_identity` must each be null or a valid NUL-terminated
/// string.
pub(crate) unsafe fn federated_auth(
    owner: Arc<CallbackIdpTokenSupplier>,
    client_id: *const c_char,
    cache_identity: *const c_char,
) -> Result<FederatedAuth, ZerobusError> {
    let cache_identity = c_str_to_string(cache_identity).map_err(|_| {
        ZerobusError::InvalidArgument("cache_identity must be a non-null UTF-8 string".to_string())
    })?;
    if cache_identity.trim().is_empty() {
        return Err(ZerobusError::InvalidArgument(
            "cache_identity must not be empty".to_string(),
        ));
    }

    let client_id = if client_id.is_null() {
        None
    } else {
        let client_id = c_str_to_string(client_id).map_err(|_| {
            ZerobusError::InvalidArgument("client_id must be a UTF-8 string".to_string())
        })?;
        if client_id.trim().is_empty() {
            return Err(ZerobusError::InvalidArgument(
                "client_id must not be empty; pass null for account-level federation".to_string(),
            ));
        }
        Some(client_id)
    };

    Ok(FederatedAuth {
        idp_token_supplier: idp_token_supplier(owner, cache_identity),
        client_id,
    })
}

/// Adapts the C callback to the core's async [`IdpTokenSupplier`].
///
/// The callback runs on a blocking thread, so a slow IdP round-trip does not
/// stall the runtime's worker threads.
///
/// A blocking thread can't be cancelled, so a hung callback keeps its thread
/// even after the SDK's timeout gives up on it. The callback lock caps that at
/// one thread per stream: the guard moves into the blocking closure and is
/// released only when the callback returns, so a retry or a later refresh
/// waits for the lock (and times out) instead of starting another call.
fn idp_token_supplier(owner: Arc<CallbackIdpTokenSupplier>, identity: String) -> IdpTokenSupplier {
    let callback_lock = Arc::new(tokio::sync::Mutex::new(()));
    let call: IdpTokenCallback = Arc::new(move || {
        let owner = Arc::clone(&owner);
        let callback_lock = Arc::clone(&callback_lock);
        Box::pin(async move {
            let guard = callback_lock.lock_owned().await;
            tokio::task::spawn_blocking(move || {
                let _guard = guard;
                owner.get_token()
            })
            .await
            .map_err(|error| supplier_retryable_error(format!("callback task failed: {error}")))?
        })
    });
    IdpTokenSupplier::with_identity(call, identity)
}

/// Copies and frees a C string returned by the callback. Null yields `None`.
///
/// # Safety
///
/// `ptr` must be null or a string allocated with `zerobus_alloc_cstring` that is
/// not used after this call.
unsafe fn take_c_string(ptr: *mut c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    let value = CStr::from_ptr(ptr).to_string_lossy().into_owned();
    // Same ownership convention as `zerobus_free_headers`.
    drop(CString::from_raw(ptr));
    Some(value)
}

fn supplier_invalid_argument(message: impl Into<String>) -> ZerobusError {
    ZerobusError::InvalidArgument(format!("IdP token supplier error: {}", message.into()))
}

fn supplier_retryable_error(message: impl Into<String>) -> ZerobusError {
    ZerobusError::TokenFetchError(format!("IdP token supplier error: {}", message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        tests::default_config, zerobus_free_error_message, zerobus_sdk_builder_build,
        zerobus_sdk_builder_endpoint, zerobus_sdk_builder_new,
        zerobus_sdk_builder_unity_catalog_url, zerobus_sdk_create_arrow_stream_with_auth,
        zerobus_sdk_create_arrow_stream_with_federated_token,
        zerobus_sdk_create_stream_with_auth_async, zerobus_sdk_create_stream_with_federated_token,
        zerobus_sdk_free, CResult, CStreamAuth, CStreamAuthKind, CZerobusSdk, CZerobusStream,
    };
    use std::collections::VecDeque;
    use std::ptr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    enum Reply {
        Token(&'static str),
        Error(&'static str, bool),
        Both,
        Neither,
    }

    /// Per-test callback state, passed as `user_data` so parallel tests never
    /// share counters.
    #[derive(Default)]
    struct State {
        replies: Mutex<VecDeque<Reply>>,
        calls: AtomicUsize,
        frees: Arc<AtomicUsize>,
    }

    fn c_string(value: &str) -> *mut c_char {
        CString::new(value).unwrap().into_raw()
    }

    extern "C" fn scripted(user_data: *mut c_void, out: *mut CIdpToken) {
        let state = unsafe { &*(user_data as *const State) };
        state.calls.fetch_add(1, Ordering::SeqCst);
        let reply = state.replies.lock().unwrap().pop_front();
        let (token, error_message, is_retryable) = match reply {
            Some(Reply::Token(token)) => (c_string(token), ptr::null_mut(), false),
            Some(Reply::Error(message, retryable)) => {
                (ptr::null_mut(), c_string(message), retryable)
            }
            Some(Reply::Both) => (c_string("tok"), c_string("both set"), true),
            Some(Reply::Neither) | None => (ptr::null_mut(), ptr::null_mut(), false),
        };
        unsafe {
            (*out).token = token;
            (*out).error_message = error_message;
            (*out).is_retryable = is_retryable;
        }
    }

    extern "C" fn free_state(user_data: *mut c_void) {
        let state = unsafe { Arc::from_raw(user_data as *const State) };
        state.frees.fetch_add(1, Ordering::SeqCst);
    }

    /// Hands a new `State` to the FFI. Returns the `user_data` pointer and the
    /// free counter, which outlives the state.
    fn hand_over(replies: Vec<Reply>) -> (*mut c_void, Arc<State>, Arc<AtomicUsize>) {
        let state = Arc::new(State {
            replies: Mutex::new(replies.into()),
            ..Default::default()
        });
        let frees = Arc::clone(&state.frees);
        let user_data = Arc::into_raw(Arc::clone(&state)) as *mut c_void;
        (user_data, state, frees)
    }

    fn sdk(unity_catalog_url: &str) -> *mut CZerobusSdk {
        let endpoint = CString::new("https://1234567890.zerobus.databricks.com").unwrap();
        let uc = CString::new(unity_catalog_url).unwrap();
        let builder = zerobus_sdk_builder_new();
        zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        zerobus_sdk_builder_unity_catalog_url(builder, uc.as_ptr());
        let mut result = result();
        let sdk = zerobus_sdk_builder_build(builder, &mut result);
        assert!(result.success && !sdk.is_null());
        sdk
    }

    fn result() -> CResult {
        CResult {
            success: true,
            error_message: ptr::null_mut(),
            is_retryable: false,
            ..CResult::success()
        }
    }

    fn take_message(result: &mut CResult) -> String {
        assert!(!result.success);
        let message = unsafe { CStr::from_ptr(result.error_message) }
            .to_string_lossy()
            .into_owned();
        zerobus_free_error_message(result.error_message);
        result.error_message = ptr::null_mut();
        message
    }

    #[test]
    fn callback_replies_map_to_tokens_and_errors() {
        let (user_data, state, frees) = hand_over(vec![
            Reply::Token("idp-token"),
            Reply::Error("transient", true),
            Reply::Error("permanent", false),
            Reply::Token(""),
            Reply::Neither,
            Reply::Both,
        ]);
        let owner = CallbackIdpTokenSupplier::new(scripted, user_data, Some(free_state));

        assert_eq!(owner.get_token().unwrap(), "idp-token");

        let err = owner.get_token().unwrap_err();
        assert!(matches!(err, ZerobusError::TokenFetchError(_)), "{err:?}");
        assert!(err.is_retryable());
        assert!(err
            .to_string()
            .contains("IdP token supplier error: transient"));

        let err = owner.get_token().unwrap_err();
        assert!(matches!(err, ZerobusError::InvalidArgument(_)), "{err:?}");
        assert!(!err.is_retryable());
        assert!(err.to_string().contains("permanent"));

        let err = owner.get_token().unwrap_err();
        assert!(err.to_string().contains("empty token"), "{err}");
        let err = owner.get_token().unwrap_err();
        assert!(
            err.to_string().contains("neither a token nor an error"),
            "{err}"
        );
        // The error wins when both are set (and both strings are freed).
        let err = owner.get_token().unwrap_err();
        assert!(
            err.is_retryable() && err.to_string().contains("both set"),
            "{err}"
        );

        assert_eq!(state.calls.load(Ordering::SeqCst), 6);
        assert_eq!(frees.load(Ordering::SeqCst), 0);
        drop(owner);
        assert_eq!(
            frees.load(Ordering::SeqCst),
            1,
            "free_user_data must run once on drop"
        );
    }

    #[test]
    fn federated_auth_validates_arguments() {
        let identity = CString::new("go:abc").unwrap();
        let blank = CString::new("  ").unwrap();
        let sp = CString::new("sp-client-id").unwrap();

        let cases: [(*const c_char, *const c_char, Option<&str>); 4] = [
            (ptr::null(), identity.as_ptr(), None),
            (
                sp.as_ptr(),
                ptr::null(),
                Some("cache_identity must be a non-null"),
            ),
            (
                sp.as_ptr(),
                blank.as_ptr(),
                Some("cache_identity must not be empty"),
            ),
            (
                blank.as_ptr(),
                identity.as_ptr(),
                Some("client_id must not be empty"),
            ),
        ];
        for (client_id, cache_identity, expected_error) in cases {
            let (user_data, _state, frees) = hand_over(vec![]);
            let owner = CallbackIdpTokenSupplier::new(scripted, user_data, Some(free_state));
            match (
                unsafe { federated_auth(owner, client_id, cache_identity) },
                expected_error,
            ) {
                (Ok(auth), None) => {
                    assert_eq!(auth.client_id, None);
                    drop(auth);
                }
                (Err(err), Some(expected)) => {
                    assert!(!err.is_retryable());
                    assert!(err.to_string().contains(expected), "{err}");
                }
                (other, _) => panic!("unexpected outcome: {:?}", other.map(|a| a.client_id)),
            }
            assert_eq!(
                frees.load(Ordering::SeqCst),
                1,
                "free_user_data must run once"
            );
        }

        let (user_data, _state, frees) = hand_over(vec![]);
        let owner = CallbackIdpTokenSupplier::new(scripted, user_data, Some(free_state));
        let auth = unsafe { federated_auth(owner, sp.as_ptr(), identity.as_ptr()) }.unwrap();
        assert_eq!(auth.client_id.as_deref(), Some("sp-client-id"));
        drop(auth);
        assert_eq!(frees.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn create_stream_rejects_zero_struct_size() {
        let identity = CString::new("go:abc").unwrap();
        let table = CString::new("catalog.schema.table").unwrap();
        let sdk = sdk("http://127.0.0.1:9");
        let mut options = default_config();
        options.struct_size = 0;

        let (user_data, _state, frees) = hand_over(vec![]);
        let mut res = result();
        let stream = zerobus_sdk_create_stream_with_federated_token(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            scripted,
            user_data,
            Some(free_state),
            ptr::null(),
            identity.as_ptr(),
            &options,
            &mut res,
        );
        assert!(
            stream.is_null(),
            "a zero struct_size must not create a stream"
        );
        assert!(!res.is_retryable);
        let message = take_message(&mut res);
        assert!(
            message.contains("struct_size is 0; the minimum is"),
            "unexpected error message: {message}"
        );
        assert_eq!(
            frees.load(Ordering::SeqCst),
            1,
            "free_user_data must run once"
        );
        zerobus_sdk_free(sdk);
    }

    #[test]
    fn create_arrow_stream_rejects_zero_struct_size() {
        let identity = CString::new("go:abc").unwrap();
        let table = CString::new("catalog.schema.table").unwrap();
        let sdk = sdk("http://127.0.0.1:9");
        let mut options = crate::arrow::default_arrow_stream_configuration_options();
        options.struct_size = 0;

        let (user_data, _state, frees) = hand_over(vec![]);
        let mut res = result();
        let stream = zerobus_sdk_create_arrow_stream_with_federated_token(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            scripted,
            user_data,
            Some(free_state),
            ptr::null(),
            identity.as_ptr(),
            &options,
            &mut res,
        );
        assert!(
            stream.is_null(),
            "a zero struct_size must not create a stream"
        );
        assert!(!res.is_retryable);
        let message = take_message(&mut res);
        assert!(
            message.contains("struct_size is 0; the minimum is"),
            "unexpected error message: {message}"
        );
        assert_eq!(
            frees.load(Ordering::SeqCst),
            1,
            "free_user_data must run once"
        );
        zerobus_sdk_free(sdk);
    }

    #[test]
    fn create_frees_user_data_once_on_failure() {
        let identity = CString::new("go:abc").unwrap();
        let table = CString::new("catalog.schema.table").unwrap();
        let sdk = sdk("http://127.0.0.1:9");
        let options = default_config();

        // A null SDK, then a missing cache identity, on both entry points.
        for (sdk_ptr, cache_identity) in [(ptr::null_mut(), identity.as_ptr()), (sdk, ptr::null())]
        {
            let (user_data, state, frees) = hand_over(vec![]);
            let mut res = result();
            let stream = zerobus_sdk_create_stream_with_federated_token(
                sdk_ptr,
                table.as_ptr(),
                ptr::null(),
                0,
                scripted,
                user_data,
                Some(free_state),
                ptr::null(),
                cache_identity,
                &options,
                &mut res,
            );
            assert!(stream.is_null());
            take_message(&mut res);
            assert_eq!(frees.load(Ordering::SeqCst), 1);
            assert_eq!(state.calls.load(Ordering::SeqCst), 0);

            let (user_data, _state, frees) = hand_over(vec![]);
            let mut res = result();
            let stream = zerobus_sdk_create_arrow_stream_with_federated_token(
                sdk_ptr,
                table.as_ptr(),
                ptr::null(),
                0,
                scripted,
                user_data,
                Some(free_state),
                ptr::null(),
                cache_identity,
                ptr::null(),
                &mut res,
            );
            assert!(stream.is_null());
            take_message(&mut res);
            assert_eq!(frees.load(Ordering::SeqCst), 1);
        }
        zerobus_sdk_free(sdk);
    }

    #[test]
    fn create_stream_surfaces_supplier_error() {
        let identity = CString::new("go:abc").unwrap();
        let sp = CString::new("sp-client-id").unwrap();
        let table = CString::new("catalog.schema.table").unwrap();
        let sdk = sdk("http://127.0.0.1:9");
        let mut options = default_config();
        options.recovery = false;
        options.record_type = 2; // JSON

        for client_id in [ptr::null(), sp.as_ptr()] {
            let (user_data, state, frees) = hand_over(vec![Reply::Error("idp unavailable", false)]);
            let mut res = result();
            let stream = zerobus_sdk_create_stream_with_federated_token(
                sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                scripted,
                user_data,
                Some(free_state),
                client_id,
                identity.as_ptr(),
                &options,
                &mut res,
            );
            assert!(stream.is_null());
            assert!(!res.is_retryable);
            let message = take_message(&mut res);
            assert!(message.contains("idp unavailable"), "{message}");
            assert_eq!(state.calls.load(Ordering::SeqCst), 1);
            // This failure happens inside the stream's supervisor task, which drops
            // its reference to the supplier as it shuts down, possibly just after
            // create returns. Wait for that single free.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while frees.load(Ordering::SeqCst) == 0 && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            assert_eq!(
                frees.load(Ordering::SeqCst),
                1,
                "free_user_data must run exactly once"
            );
        }
        zerobus_sdk_free(sdk);
    }

    /// Per completion: (stream_is_null, success, is_retryable, error_code).
    #[derive(Default)]
    struct AuthCompletions(Mutex<Vec<(bool, bool, bool, i32)>>);

    extern "C" fn record_auth_completion(
        stream: *mut CZerobusStream,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        let completions = unsafe { &*(user_data as *const AuthCompletions) };
        let result = unsafe { &*result };
        completions.0.lock().unwrap().push((
            stream.is_null(),
            result.success,
            result.is_retryable,
            result.error_code,
        ));
    }

    fn wait_until(done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !done() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    #[test]
    fn create_stream_with_auth_async_surfaces_supplier_error_once() {
        let table = CString::new("catalog.schema.table").unwrap();
        let sdk = sdk("http://127.0.0.1:9");
        let mut options = default_config();
        options.recovery = false;
        options.record_type = 2; // JSON

        let (user_data, state, frees) = hand_over(vec![Reply::Error("idp unavailable", false)]);
        let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<CStreamAuth>();
        auth.kind = CStreamAuthKind::FEDERATED;
        auth.idp_token_callback = Some(scripted);
        auth.user_data = user_data;
        auth.free_user_data = Some(free_state);
        auth.cache_identity = c"go:abc".as_ptr();

        // Leaked: a late callback after a failed assert must not touch freed memory.
        let completions: &AuthCompletions = Box::leak(Box::default());
        let mut res = result();
        res.success = false;
        let scheduled = zerobus_sdk_create_stream_with_auth_async(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            &auth,
            &options,
            record_auth_completion,
            completions as *const AuthCompletions as *mut c_void,
            &mut res,
        );
        assert!(scheduled, "the async create should schedule");
        assert!(res.success, "scheduling should succeed");

        wait_until(|| !completions.0.lock().unwrap().is_empty());
        assert_eq!(state.calls.load(Ordering::SeqCst), 1, "one supplier call");
        wait_until(|| frees.load(Ordering::SeqCst) > 0);
        assert_eq!(frees.load(Ordering::SeqCst), 1, "free_user_data");
        // Checked after the free, so a late second completion also fails.
        assert_eq!(
            *completions.0.lock().unwrap(),
            vec![(true, false, false, crate::ZEROBUS_ERROR_INVALID_ARGUMENT)]
        );
        zerobus_sdk_free(sdk);
    }

    /// The Arrow create with a `CStreamAuth` reaches the federated supplier
    /// too, and reports its permanent error the same way.
    #[test]
    fn create_arrow_stream_with_auth_surfaces_supplier_error() {
        let identity = CString::new("go:abc").unwrap();
        let sp = CString::new("sp-client-id").unwrap();
        let table = CString::new("catalog.schema.table").unwrap();
        let sdk = sdk("http://127.0.0.1:9");

        let field = arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false);
        let schema = arrow_schema::Schema::new(vec![field]);
        let mut schema_bytes = Vec::new();
        arrow_ipc::writer::StreamWriter::try_new(&mut schema_bytes, &schema)
            .unwrap()
            .finish()
            .unwrap();

        let mut options = crate::arrow::default_arrow_stream_configuration_options();
        options.recovery = false;

        for client_id in [ptr::null(), sp.as_ptr()] {
            let (user_data, state, frees) = hand_over(vec![Reply::Error("idp unavailable", false)]);
            let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
            auth.struct_size = std::mem::size_of::<CStreamAuth>();
            auth.kind = CStreamAuthKind::FEDERATED;
            auth.idp_token_callback = Some(scripted);
            auth.user_data = user_data;
            auth.free_user_data = Some(free_state);
            auth.cache_identity = identity.as_ptr();
            auth.client_id = client_id;

            let mut res = result();
            let stream = zerobus_sdk_create_arrow_stream_with_auth(
                sdk,
                table.as_ptr(),
                schema_bytes.as_ptr(),
                schema_bytes.len(),
                &auth,
                &options,
                &mut res,
            );
            assert!(stream.is_null());
            assert_eq!(res.error_code, crate::ZEROBUS_ERROR_INVALID_ARGUMENT);
            assert!(!res.is_retryable);
            assert_eq!(res.grpc_code, -1);
            take_message(&mut res);
            assert_eq!(state.calls.load(Ordering::SeqCst), 1);
            // This failure happens inside the stream's supervisor task, which
            // drops its reference to the supplier as it shuts down, possibly
            // just after create returns. Wait for that single free.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while frees.load(Ordering::SeqCst) == 0 && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            assert_eq!(
                frees.load(Ordering::SeqCst),
                1,
                "free_user_data must run exactly once"
            );
        }
        zerobus_sdk_free(sdk);
    }
}
