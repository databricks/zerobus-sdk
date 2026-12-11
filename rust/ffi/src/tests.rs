use crate::{
    c_record_type, encoded_records_to_c_array, ffi_guard, intern_header_key, validate_sdk_ptr,
    validate_stream_ptr, write_error_result, write_success_result, zerobus_alloc_cstring,
    zerobus_alloc_retryable_error_message, zerobus_free_error_message, zerobus_free_record_array,
    zerobus_get_default_config, zerobus_sdk_builder_application_name, zerobus_sdk_builder_build,
    zerobus_sdk_builder_connection_per_stream, zerobus_sdk_builder_disable_tls,
    zerobus_sdk_builder_endpoint, zerobus_sdk_builder_free, zerobus_sdk_builder_new,
    zerobus_sdk_builder_sdk_identifier, zerobus_sdk_builder_unity_catalog_url,
    zerobus_sdk_create_stream, zerobus_sdk_create_stream_async,
    zerobus_sdk_create_stream_with_headers_provider_async, zerobus_sdk_free,
    zerobus_sdk_recreate_stream_async, zerobus_stream_close_async, zerobus_stream_flush_async,
    zerobus_stream_free, zerobus_stream_get_unacked_records_async,
    zerobus_stream_ingest_json_record_async, zerobus_stream_ingest_json_records_async,
    zerobus_stream_ingest_proto_record_async, zerobus_stream_ingest_proto_records_async,
    zerobus_stream_wait_for_offset_async, CHeaders, CRecordArray, CRecordType, CResult,
    CallbackHeadersProvider, ZerobusError,
};
use databricks_zerobus_ingest_sdk::{EncodedRecord, HeadersProvider};
use std::ffi::{CStr, CString};
use std::ptr;
use std::sync::mpsc;
use std::time::Duration;

// Helper for c_str_to_string since it's private
unsafe fn test_c_str_to_string(c_str: *const std::os::raw::c_char) -> Result<String, &'static str> {
    if c_str.is_null() {
        return Err("Null pointer passed");
    }
    CStr::from_ptr(c_str)
        .to_str()
        .map(|s| s.to_string())
        .map_err(|_| "Invalid UTF-8 string")
}

// ========================================================================
// Safety Wrapper Tests
// ========================================================================

#[test]
fn test_validate_sdk_ptr_null() {
    let result = validate_sdk_ptr(ptr::null_mut());
    assert!(result.is_err());
    assert_eq!(result.err().unwrap(), "SDK pointer is null");
}

#[test]
fn test_validate_stream_ptr_null() {
    let result = validate_stream_ptr(ptr::null_mut());
    assert!(result.is_err());
    assert_eq!(result.err().unwrap(), "Stream pointer is null");
}

#[test]
fn test_write_error_result() {
    let mut result = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };

    write_error_result(&mut result as *mut CResult, "Test error", true);

    assert!(!result.success);
    assert!(!result.error_message.is_null());
    assert!(result.is_retryable);

    // Clean up
    unsafe {
        if !result.error_message.is_null() {
            let _ = CString::from_raw(result.error_message);
        }
    }
}

#[test]
fn test_write_success_result() {
    let mut result = CResult {
        success: false,
        error_message: CString::new("error").unwrap().into_raw(),
        is_retryable: true,
    };

    write_success_result(&mut result as *mut CResult);

    assert!(result.success);
    assert!(result.error_message.is_null());
    assert!(!result.is_retryable);
}

#[test]
fn test_write_error_result_with_null_pointer() {
    // Should not panic when result pointer is null
    write_error_result(ptr::null_mut(), "Test error", false);
    // If we get here, test passed
}

#[test]
fn test_write_success_result_with_null_pointer() {
    // Should not panic when result pointer is null
    write_success_result(ptr::null_mut());
    // If we get here, test passed
}

// ========================================================================
// Header Key Cache Tests
// ========================================================================

#[test]
fn test_intern_header_key_caches_keys() {
    // First call - should create new entry
    let key1 = intern_header_key("Authorization".to_string());

    // Second call with same string - should return cached entry
    let key2 = intern_header_key("Authorization".to_string());

    // Should be the same pointer (same address in memory)
    assert_eq!(key1.as_ptr(), key2.as_ptr());
}

#[test]
fn test_intern_header_key_different_keys() {
    let key1 = intern_header_key("Authorization".to_string());
    let key2 = intern_header_key("Content-Type".to_string());

    // Different keys should have different pointers
    assert_ne!(key1.as_ptr(), key2.as_ptr());
    assert_eq!(key1, "Authorization");
    assert_eq!(key2, "Content-Type");
}

#[test]
fn test_intern_header_key_prevents_duplicate_leaks() {
    // Clear the cache first (can't actually do this safely in test, but we can verify behavior)
    let initial_key = intern_header_key("X-Test-Header".to_string());

    // Call many times
    for _ in 0..100 {
        let key = intern_header_key("X-Test-Header".to_string());
        // All should point to the same memory location
        assert_eq!(initial_key.as_ptr(), key.as_ptr());
    }
}

// ========================================================================
// CResult Tests
// ========================================================================

#[test]
fn test_cresult_success() {
    let result = CResult::success();
    assert!(result.success);
    assert!(result.error_message.is_null());
    assert!(!result.is_retryable);
}

#[test]
fn test_cresult_error() {
    let error = ZerobusError::InvalidArgument("Test error".to_string());
    let result = CResult::error(error);

    assert!(!result.success);
    assert!(!result.error_message.is_null());

    // Verify error message
    let msg = unsafe { CStr::from_ptr(result.error_message).to_string_lossy() };
    assert!(msg.contains("Test error"));

    // Clean up
    unsafe {
        let _ = CString::from_raw(result.error_message);
    }
}

// ========================================================================
// Configuration Tests
// ========================================================================

#[test]
fn test_c_record_type_mapping() {
    assert_eq!(c_record_type(1), CRecordType::Proto);
    assert_eq!(c_record_type(2), CRecordType::Json);
    assert_eq!(c_record_type(4), CRecordType::Avro);
    assert_eq!(c_record_type(999), CRecordType::Unspecified);
    assert_eq!(c_record_type(0), CRecordType::Unspecified);
}

// ========================================================================
// zerobus_sdk_builder Tests
// ========================================================================

/// Builds an SDK via the C builder API. Caller frees the SDK and any
/// error message.
fn build_via_c_builder(
    endpoint: &str,
    unity_catalog_url: &str,
    sdk_identifier: Option<&str>,
    application_name: Option<&str>,
) -> (*mut crate::CZerobusSdk, CResult) {
    let endpoint_c = CString::new(endpoint).unwrap();
    let uc_c = CString::new(unity_catalog_url).unwrap();

    let builder = zerobus_sdk_builder_new();
    assert!(!builder.is_null());

    zerobus_sdk_builder_endpoint(builder, endpoint_c.as_ptr());
    zerobus_sdk_builder_unity_catalog_url(builder, uc_c.as_ptr());

    if let Some(id) = sdk_identifier {
        let id_c = CString::new(id).unwrap();
        zerobus_sdk_builder_sdk_identifier(builder, id_c.as_ptr());
    }
    if let Some(app) = application_name {
        let app_c = CString::new(app).unwrap();
        zerobus_sdk_builder_application_name(builder, app_c.as_ptr());
    }

    let mut result = CResult {
        success: false,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    (sdk, result)
}

#[test]
fn test_builder_minimal() {
    let (sdk, result) =
        build_via_c_builder("https://workspace.zerobus.databricks.com", "", None, None);
    assert!(result.success, "expected success, got error");
    assert!(!sdk.is_null());
    zerobus_sdk_free(sdk);
}

#[test]
fn test_builder_with_sdk_identifier() {
    let (sdk, result) = build_via_c_builder(
        "https://workspace.zerobus.databricks.com",
        "",
        Some("zerobus-sdk-go/1.3.0"),
        None,
    );
    assert!(result.success);
    assert!(!sdk.is_null());
    zerobus_sdk_free(sdk);
}

#[test]
fn test_builder_with_application_name() {
    let (sdk, result) = build_via_c_builder(
        "https://workspace.zerobus.databricks.com",
        "",
        None,
        Some("my-app/1.0"),
    );
    assert!(result.success);
    assert!(!sdk.is_null());
    zerobus_sdk_free(sdk);
}

#[test]
fn test_builder_both_user_agent_options() {
    let (sdk, result) = build_via_c_builder(
        "https://workspace.zerobus.databricks.com",
        "",
        Some("zerobus-sdk-go/1.3.0"),
        Some("my-app/1.0"),
    );
    assert!(result.success);
    assert!(!sdk.is_null());
    zerobus_sdk_free(sdk);
}

#[test]
fn test_builder_empty_strings_are_noops() {
    // Empty identifier/application_name must not produce a trailing space.
    let (sdk, result) = build_via_c_builder(
        "https://workspace.zerobus.databricks.com",
        "",
        Some(""),
        Some(""),
    );
    assert!(result.success);
    assert!(!sdk.is_null());
    zerobus_sdk_free(sdk);
}

#[test]
fn test_builder_build_consumes_on_error() {
    // Missing endpoint fails build. Builder must still be consumed —
    // don't _free the pointer afterward (use-after-free).
    let builder = zerobus_sdk_builder_new();
    let mut result = CResult {
        success: false,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(sdk.is_null());
    assert!(!result.success);
    zerobus_free_error_message(result.error_message);
}

#[test]
fn test_builder_free_without_build() {
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_free(builder);
}

#[test]
fn test_builder_free_on_null_is_safe() {
    zerobus_sdk_builder_free(ptr::null_mut());
}

#[test]
fn test_builder_setters_on_null_are_safe() {
    let s = CString::new("x").unwrap();
    zerobus_sdk_builder_endpoint(ptr::null_mut(), s.as_ptr());
    zerobus_sdk_builder_unity_catalog_url(ptr::null_mut(), s.as_ptr());
    zerobus_sdk_builder_sdk_identifier(ptr::null_mut(), s.as_ptr());
    zerobus_sdk_builder_application_name(ptr::null_mut(), s.as_ptr());
    zerobus_sdk_builder_connection_per_stream(ptr::null_mut(), false);
    zerobus_sdk_builder_disable_tls(ptr::null_mut());
}

#[test]
fn test_sdk_builder_connection_per_stream_can_be_disabled() {
    let endpoint_c = CString::new("https://workspace.zerobus.databricks.com").unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint_c.as_ptr());
    zerobus_sdk_builder_connection_per_stream(builder, false);

    let mut result = CResult::success();
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(!sdk.is_null());
    assert!(result.success);
    zerobus_sdk_free(sdk);
}

#[test]
fn test_builder_disable_tls_for_plain_http() {
    let endpoint_c = CString::new("http://localhost:50051").unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint_c.as_ptr());
    zerobus_sdk_builder_disable_tls(builder);
    let mut result = CResult {
        success: false,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(result.success);
    assert!(!sdk.is_null());
    zerobus_sdk_free(sdk);
}

#[test]
fn test_get_default_config() {
    let config = zerobus_get_default_config();

    // Verify it returns reasonable defaults
    assert!(config.max_inflight_requests > 0);
    assert_eq!(config.record_type, 1); // Proto
}

#[test]
fn test_create_stream_retryable_error_sets_retryable_flag() {
    // Build an SDK that points to an unreachable local endpoint so stream
    // creation fails with a retryable transport/setup error.
    let endpoint_c = CString::new("http://127.0.0.1:1").unwrap();
    let uc_c = CString::new("http://127.0.0.1:1").unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint_c.as_ptr());
    zerobus_sdk_builder_unity_catalog_url(builder, uc_c.as_ptr());
    zerobus_sdk_builder_disable_tls(builder);

    let mut build_result = CResult {
        success: false,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    let sdk = zerobus_sdk_builder_build(builder, &mut build_result as *mut CResult);
    assert!(build_result.success, "SDK build should succeed");
    assert!(!sdk.is_null(), "SDK pointer should be non-null");

    let table = CString::new("main.default.events").unwrap();
    let client_id = CString::new("client-id").unwrap();
    let client_secret = CString::new("client-secret").unwrap();
    let mut opts = zerobus_get_default_config();
    opts.record_type = 2; // JSON stream: no proto descriptor required.

    let mut create_result = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };

    let stream = zerobus_sdk_create_stream(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        client_id.as_ptr(),
        client_secret.as_ptr(),
        &opts as *const _,
        &mut create_result as *mut CResult,
    );

    assert!(stream.is_null(), "create_stream should fail");
    assert!(!create_result.success, "result should indicate failure");
    assert!(
        create_result.is_retryable,
        "retryable create failures must set is_retryable=true"
    );

    zerobus_free_error_message(create_result.error_message);
    zerobus_sdk_free(sdk);
}

#[test]
fn test_arrow_create_empty_schema_is_non_retryable() {
    extern "C" fn empty_headers(_user_data: *mut std::ffi::c_void) -> CHeaders {
        CHeaders {
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        }
    }
    let (sdk, result) = build_via_c_builder("http://127.0.0.1:1", "http://127.0.0.1:1", None, None);
    assert!(result.success && !sdk.is_null(), "SDK builder must succeed");
    let table = CString::new("main.default.events").unwrap();
    let credential = CString::new("credential").unwrap();
    // A non-null pointer with zero length must still count as an empty schema.
    let schema = [0u8];
    for with_headers in [false, true] {
        let mut result = CResult::success();
        let stream = if with_headers {
            crate::zerobus_sdk_create_arrow_stream_with_headers_provider(
                sdk,
                table.as_ptr(),
                schema.as_ptr(),
                0,
                empty_headers,
                ptr::null_mut(),
                None,
                ptr::null(),
                &mut result,
            )
        } else {
            crate::zerobus_sdk_create_arrow_stream(
                sdk,
                table.as_ptr(),
                schema.as_ptr(),
                0,
                credential.as_ptr(),
                credential.as_ptr(),
                ptr::null(),
                &mut result,
            )
        };
        assert!(
            stream.is_null(),
            "empty schema must not create a stream: headers={with_headers}"
        );
        assert!(
            !result.success && !result.is_retryable,
            "empty schema must be a permanent error: headers={with_headers}"
        );
        assert!(
            !result.error_message.is_null(),
            "empty schema error must have a message: headers={with_headers}"
        );
        let message = unsafe { CStr::from_ptr(result.error_message) }
            .to_string_lossy()
            .into_owned();
        zerobus_free_error_message(result.error_message);
        assert_eq!(
            message, "Schema IPC bytes are required for Arrow stream",
            "wrong empty schema message: headers={with_headers}"
        );
    }
    zerobus_sdk_free(sdk);
}

#[test]
fn test_create_stream_async_reports_completion_error_via_callback() {
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let client_id = CString::new("client-id").unwrap();
    let client_secret = CString::new("client-secret").unwrap();
    let mut create_result = unwritten_result();
    let (user_data, receiver) = create_stream_outcome_channel();

    let started = zerobus_sdk_create_stream_async(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        client_id.as_ptr(),
        client_secret.as_ptr(),
        ptr::null(),
        send_create_stream_outcome,
        user_data,
        &mut create_result as *mut CResult,
    );
    assert_create_stream_scheduled(started, user_data, &create_result, "create_stream_async");

    let (stream_is_null, callback_success, callback_retryable, callback_message) = receiver
        .recv_timeout(Duration::from_secs(2))
        .expect("callback should be invoked");
    assert!(
        stream_is_null,
        "callback should receive a null stream on failure"
    );
    assert!(!callback_success, "callback result should indicate failure");
    assert!(
        !callback_retryable,
        "missing proto descriptor should be reported as a non-retryable error"
    );
    assert!(
        callback_message.contains("Proto descriptor is required for Proto record type"),
        "callback should surface the create error"
    );

    zerobus_sdk_free(sdk);
}

#[test]
fn test_create_stream_with_headers_provider_async_reports_completion_error_via_callback() {
    extern "C" fn headers_callback(_user_data: *mut std::ffi::c_void) -> CHeaders {
        CHeaders {
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        }
    }

    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let mut create_result = unwritten_result();
    let (user_data, receiver) = create_stream_outcome_channel();

    let started = zerobus_sdk_create_stream_with_headers_provider_async(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        headers_callback,
        ptr::null_mut(),
        None,
        ptr::null(),
        send_create_stream_outcome,
        user_data,
        &mut create_result as *mut CResult,
    );
    assert_create_stream_scheduled(
        started,
        user_data,
        &create_result,
        "create_stream_with_headers_provider_async",
    );

    let (stream_is_null, callback_success, callback_retryable, callback_message) = receiver
        .recv_timeout(Duration::from_secs(2))
        .expect("callback should be invoked");
    assert!(
        stream_is_null,
        "callback should receive a null stream on failure"
    );
    assert!(!callback_success, "callback result should indicate failure");
    assert!(
        !callback_retryable,
        "missing proto descriptor should be reported as a non-retryable error"
    );
    assert!(
        callback_message.contains("Proto descriptor is required for Proto record type"),
        "callback should surface the create error"
    );

    zerobus_sdk_free(sdk);
}

// Points at a closed local port, so a create that reaches the network fails with
// a retryable connection error. A non-retryable failure therefore comes from
// local validation, which is how the empty-token tests tell the two apart.
fn build_unreachable_sdk() -> *mut crate::CZerobusSdk {
    let endpoint_c = CString::new("http://127.0.0.1:1").unwrap();
    let uc_c = CString::new("http://127.0.0.1:1").unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint_c.as_ptr());
    zerobus_sdk_builder_unity_catalog_url(builder, uc_c.as_ptr());
    zerobus_sdk_builder_disable_tls(builder);

    let mut build_result = unwritten_result();
    let sdk = zerobus_sdk_builder_build(builder, &mut build_result as *mut CResult);
    assert!(build_result.success, "SDK build should succeed");
    assert!(!sdk.is_null(), "SDK pointer should be non-null");
    sdk
}

// (stream_is_null, success, is_retryable, error_message) as the create callback saw them.
type CreateStreamOutcome = (bool, bool, bool, String);

// The callback owns the boxed sender, so it never touches memory the test
// thread dropped after giving up on the receive.
fn create_stream_outcome_channel() -> (*mut std::ffi::c_void, mpsc::Receiver<CreateStreamOutcome>) {
    let (sender, receiver) = mpsc::channel::<CreateStreamOutcome>();
    (
        Box::into_raw(Box::new(sender)) as *mut std::ffi::c_void,
        receiver,
    )
}

// `user_data` must come from `create_stream_outcome_channel`. The `CResult` is
// only valid during the call, so the message is copied before it is sent. A
// panic here would abort, so a receiver that already timed out is ignored.
extern "C" fn send_create_stream_outcome(
    stream: *mut crate::CZerobusStream,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
) {
    let sender = unsafe { Box::from_raw(user_data as *mut mpsc::Sender<CreateStreamOutcome>) };
    let result_ref = unsafe { &*result };
    let error_message = if result_ref.error_message.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(result_ref.error_message) }
            .to_string_lossy()
            .into_owned()
    };
    let _ = sender.send((
        stream.is_null(),
        result_ref.success,
        result_ref.is_retryable,
        error_message,
    ));
    if !stream.is_null() {
        zerobus_stream_free(stream);
    }
}

// `user_data` must come from `create_stream_outcome_channel`. Every entry point
// returns false only before it spawns, so the callback never runs and the boxed
// sender is reclaimed here instead of leaking when the assert fails.
fn assert_create_stream_scheduled(
    started: bool,
    user_data: *mut std::ffi::c_void,
    create_result: &CResult,
    entry_point: &str,
) {
    if !started {
        drop(unsafe { Box::from_raw(user_data as *mut mpsc::Sender<CreateStreamOutcome>) });
    }
    assert!(started, "{entry_point} should schedule the task");
    assert!(create_result.success, "scheduling result should succeed");
}

#[cfg(feature = "pat-auth")]
mod pat_auth {
    use super::*;
    use crate::{zerobus_sdk_create_stream_with_pat, zerobus_sdk_create_stream_with_pat_async};

    // Upper bound on waiting for a create callback in `create_stream_with_pat_async_outcome`.
    const CREATE_CALLBACK_RECV_TIMEOUT: Duration = Duration::from_secs(10);

    // JSON keeps the descriptor check out of the way, so the token is what's validated.
    // Recovery is off and the 2 s `recovery_timeout_ms` cap is well below the
    // `CREATE_CALLBACK_RECV_TIMEOUT` that `create_stream_with_pat_async_outcome`
    // waits, so a create that reaches the closed port always fails in time.
    fn json_stream_config() -> crate::CStreamConfigurationOptions {
        let mut opts = zerobus_get_default_config();
        opts.record_type = 2; // CRecordType::Json
        opts.recovery = false;
        opts.recovery_timeout_ms = 2_000;
        opts
    }

    // Schedules a PAT create on `sdk` and returns what its callback reported.
    fn create_stream_with_pat_async_outcome(
        sdk: *mut crate::CZerobusSdk,
        token: &CStr,
    ) -> CreateStreamOutcome {
        let table = CString::new("main.default.events").unwrap();
        let opts = json_stream_config();
        let mut create_result = unwritten_result();
        let (user_data, receiver) = create_stream_outcome_channel();

        let started = zerobus_sdk_create_stream_with_pat_async(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            token.as_ptr(),
            &opts as *const _,
            send_create_stream_outcome,
            user_data,
            &mut create_result as *mut CResult,
        );
        assert_create_stream_scheduled(
            started,
            user_data,
            &create_result,
            "create_stream_with_pat_async",
        );

        receiver
            .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
            .expect("callback should be invoked")
    }

    #[test]
    fn test_create_stream_with_pat_empty_token_is_non_retryable_error() {
        let sdk = build_unreachable_sdk();
        let table = CString::new("main.default.events").unwrap();
        let token = CString::new("").unwrap();
        let opts = json_stream_config();
        let mut create_result = presumed_success_result();

        let stream = zerobus_sdk_create_stream_with_pat(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            token.as_ptr(),
            &opts as *const _,
            &mut create_result as *mut CResult,
        );

        assert!(stream.is_null(), "an empty token must not create a stream");
        let (success, retryable, msg) = drain_result(&mut create_result);
        assert!(!success, "result should indicate failure");
        assert!(
            !retryable,
            "an empty token is a caller error and must not be retryable"
        );
        assert!(
            msg.contains("personal access token must not be empty"),
            "unexpected error message: {msg}"
        );

        zerobus_sdk_free(sdk);
    }

    #[test]
    fn test_create_stream_with_pat_retryable_error_sets_retryable_flag() {
        // A non-empty token passes local validation, so the create reaches the
        // network and fails on the closed port.
        let sdk = build_unreachable_sdk();
        let table = CString::new("main.default.events").unwrap();
        let token = CString::new("dapi-test-token").unwrap();
        let opts = json_stream_config();
        let mut create_result = presumed_success_result();

        let stream = zerobus_sdk_create_stream_with_pat(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            token.as_ptr(),
            &opts as *const _,
            &mut create_result as *mut CResult,
        );

        assert!(stream.is_null(), "create_stream_with_pat should fail");
        let (success, retryable, msg) = drain_result(&mut create_result);
        assert!(!success, "result should indicate failure");
        assert!(
            retryable,
            "retryable create failures must set is_retryable=true"
        );
        assert!(!msg.is_empty(), "the failure should carry an error message");
        assert!(
            !msg.contains("dapi-test-token"),
            "the token must not reach the error message: {msg}"
        );

        zerobus_sdk_free(sdk);
    }

    #[test]
    fn test_create_stream_with_pat_async_reports_completion_error_via_callback() {
        let sdk = build_unreachable_sdk();
        let token = CString::new("").unwrap();

        let (stream_is_null, callback_success, callback_retryable, callback_message) =
            create_stream_with_pat_async_outcome(sdk, &token);

        assert!(
            stream_is_null,
            "callback should receive a null stream on failure"
        );
        assert!(!callback_success, "callback result should indicate failure");
        assert!(
            !callback_retryable,
            "an empty token should be reported as a non-retryable error"
        );
        assert!(
            callback_message.contains("personal access token must not be empty"),
            "unexpected callback error message: {callback_message}"
        );

        zerobus_sdk_free(sdk);
    }

    #[test]
    fn test_create_stream_with_pat_async_reports_retryable_error_via_callback() {
        // A non-empty token passes local validation, so the create reaches the
        // network and the closed port's failure arrives through the callback.
        let sdk = build_unreachable_sdk();
        let token = CString::new("dapi-test-token").unwrap();

        let (stream_is_null, callback_success, callback_retryable, callback_message) =
            create_stream_with_pat_async_outcome(sdk, &token);

        assert!(
            stream_is_null,
            "callback should receive a null stream on failure"
        );
        assert!(!callback_success, "callback result should indicate failure");
        assert!(
            callback_retryable,
            "a connection failure should be reported as retryable"
        );
        assert!(
            !callback_message.is_empty(),
            "callback should surface the create error"
        );
        assert!(
            !callback_message.contains("dapi-test-token"),
            "the token must not reach the callback error message: {callback_message}"
        );

        zerobus_sdk_free(sdk);
    }

    #[test]
    fn test_create_stream_with_pat_rejects_null_token() {
        extern "C" fn unscheduled_callback(
            _stream: *mut crate::CZerobusStream,
            _result: *const CResult,
            _user_data: *mut std::ffi::c_void,
        ) {
        }

        let sdk = build_unreachable_sdk();
        let table = CString::new("main.default.events").unwrap();
        let opts = json_stream_config();

        let mut sync_result = presumed_success_result();
        let stream = zerobus_sdk_create_stream_with_pat(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            ptr::null(),
            &opts as *const _,
            &mut sync_result as *mut CResult,
        );
        assert!(stream.is_null(), "a null token must not create a stream");
        let (success, retryable, msg) = drain_result(&mut sync_result);
        assert!(!success, "a null token should fail");
        assert!(!retryable, "a null token must not be retryable");
        assert!(
            msg.contains("Null pointer passed"),
            "unexpected error message: {msg}"
        );

        let mut async_result = presumed_success_result();
        let started = zerobus_sdk_create_stream_with_pat_async(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            ptr::null(),
            &opts as *const _,
            unscheduled_callback,
            ptr::null_mut(),
            &mut async_result as *mut CResult,
        );
        assert!(!started, "a null token must fail before scheduling");
        let (success, retryable, msg) = drain_result(&mut async_result);
        assert!(!success, "a null token should fail");
        assert!(!retryable, "a null token must not be retryable");
        assert!(
            msg.contains("Null pointer passed"),
            "unexpected error message: {msg}"
        );

        zerobus_sdk_free(sdk);
    }
}

#[test]
fn test_async_overloads_fail_fast_on_invalid_input() {
    extern "C" fn stream_cb(
        _stream: *mut crate::CZerobusStream,
        _result: *const CResult,
        _user_data: *mut std::ffi::c_void,
    ) {
    }

    extern "C" fn offset_cb(
        _offset: i64,
        _result: *const CResult,
        _user_data: *mut std::ffi::c_void,
    ) {
    }

    extern "C" fn bool_cb(
        _value: bool,
        _result: *const CResult,
        _user_data: *mut std::ffi::c_void,
    ) {
    }

    extern "C" fn records_cb(
        _records: CRecordArray,
        _result: *const CResult,
        _user_data: *mut std::ffi::c_void,
    ) {
    }

    extern "C" fn headers_cb(_user_data: *mut std::ffi::c_void) -> CHeaders {
        CHeaders {
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        }
    }

    let mut r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };

    let table = CString::new("main.default.events").unwrap();
    let client_id = CString::new("cid").unwrap();
    let client_secret = CString::new("secret").unwrap();
    let json = CString::new("{}").unwrap();

    assert!(!zerobus_sdk_create_stream_async(
        ptr::null_mut(),
        table.as_ptr(),
        ptr::null(),
        0,
        client_id.as_ptr(),
        client_secret.as_ptr(),
        ptr::null(),
        stream_cb,
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    #[cfg(feature = "pat-auth")]
    {
        let token = CString::new("dapi-token").unwrap();
        r = CResult {
            success: true,
            error_message: ptr::null_mut(),
            is_retryable: false,
        };
        assert!(!crate::zerobus_sdk_create_stream_with_pat_async(
            ptr::null_mut(),
            table.as_ptr(),
            ptr::null(),
            0,
            token.as_ptr(),
            ptr::null(),
            stream_cb,
            ptr::null_mut(),
            &mut r as *mut CResult,
        ));
        assert!(!r.success);
        zerobus_free_error_message(r.error_message);
    }

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    assert!(!zerobus_sdk_create_stream_with_headers_provider_async(
        ptr::null_mut(),
        table.as_ptr(),
        ptr::null(),
        0,
        headers_cb,
        ptr::null_mut(),
        None,
        ptr::null(),
        stream_cb,
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    assert!(!zerobus_sdk_recreate_stream_async(
        ptr::null_mut(),
        ptr::null_mut(),
        stream_cb,
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    assert!(!zerobus_stream_ingest_proto_record_async(
        ptr::null_mut(),
        ptr::null(),
        0,
        offset_cb,
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    assert!(!zerobus_stream_ingest_json_record_async(
        ptr::null_mut(),
        json.as_ptr(),
        offset_cb,
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    assert!(!zerobus_stream_ingest_proto_records_async(
        ptr::null_mut(),
        ptr::null(),
        ptr::null(),
        1,
        offset_cb,
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    assert!(!zerobus_stream_ingest_json_records_async(
        ptr::null_mut(),
        ptr::null(),
        1,
        offset_cb,
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    assert!(!zerobus_stream_wait_for_offset_async(
        ptr::null_mut(),
        1,
        bool_cb,
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    assert!(!zerobus_stream_flush_async(
        ptr::null_mut(),
        bool_cb,
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    assert!(!zerobus_stream_get_unacked_records_async(
        ptr::null_mut(),
        records_cb,
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    };
    assert!(!zerobus_stream_close_async(
        ptr::null_mut(),
        bool_cb,
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);
}

// ========================================================================
// Record Array Conversion Tests
// ========================================================================

#[test]
fn test_encoded_records_to_c_array_round_trip() {
    let records = vec![
        EncodedRecord::Json(r#"{"id":1}"#.to_string()),
        EncodedRecord::Proto(vec![1, 2, 3]),
        EncodedRecord::Json(r#"{"id":2}"#.to_string()),
    ];
    let expected: [(bool, &[u8]); 3] = [
        (true, br#"{"id":1}"#),
        (false, &[1, 2, 3]),
        (true, br#"{"id":2}"#),
    ];

    let array = encoded_records_to_c_array(records).unwrap();

    assert_eq!(array.len, expected.len());
    let c_records = unsafe { std::slice::from_raw_parts(array.records, array.len) };
    for (c_record, (is_json, bytes)) in c_records.iter().zip(expected) {
        assert_eq!(c_record.is_json, is_json);
        let data = unsafe { std::slice::from_raw_parts(c_record.data, c_record.data_len) };
        assert_eq!(data, bytes);
    }

    zerobus_free_record_array(array);
}

// ========================================================================
// C String Conversion Tests
// ========================================================================

#[test]
fn test_c_str_to_string_valid() {
    let test_str = CString::new("Hello, World!").unwrap();
    let result = unsafe { test_c_str_to_string(test_str.as_ptr()) };

    assert!(result.is_ok());
    assert_eq!(result.unwrap(), "Hello, World!");
}

#[test]
fn test_c_str_to_string_null() {
    let result = unsafe { test_c_str_to_string(ptr::null()) };
    assert!(result.is_err());
    assert_eq!(result.unwrap_err(), "Null pointer passed");
}

#[test]
fn test_c_str_to_string_empty() {
    let test_str = CString::new("").unwrap();
    let result = unsafe { test_c_str_to_string(test_str.as_ptr()) };

    assert!(result.is_ok());
    assert_eq!(result.unwrap(), "");
}

// ========================================================================
// Memory Management Tests
// ========================================================================

#[test]
fn test_zerobus_free_error_message_null() {
    // Should not panic with null pointer
    zerobus_free_error_message(ptr::null_mut());
}

#[test]
fn test_zerobus_free_error_message_valid() {
    let msg = CString::new("Test error").unwrap().into_raw();
    zerobus_free_error_message(msg);
    // If we get here without crashing, test passed
}

// ========================================================================
// Thread Safety Tests
// ========================================================================

#[test]
fn test_callback_headers_provider_sequential() {
    extern "C" fn test_callback(_user_data: *mut std::ffi::c_void) -> CHeaders {
        CHeaders {
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        }
    }

    let provider = CallbackHeadersProvider::new(test_callback, ptr::null_mut(), None);

    // Sequential calls should work fine
    let rt = tokio::runtime::Runtime::new().unwrap();
    let result1 = rt.block_on(provider.get_headers());
    assert!(result1.is_ok());

    let result2 = rt.block_on(provider.get_headers());
    assert!(result2.is_ok());
}

#[test]
fn test_callback_headers_provider_returns_headers() {
    extern "C" fn test_callback(_user_data: *mut std::ffi::c_void) -> CHeaders {
        // Allocate with the FFI helpers, so zerobus_free_headers frees them
        // with the matching allocator.
        let key = b"Authorization";
        let value = b"Bearer test-token";
        let headers = crate::zerobus_alloc_header_array(1);
        unsafe {
            *headers = crate::CHeader {
                key: zerobus_alloc_cstring(key.as_ptr(), key.len()),
                value: zerobus_alloc_cstring(value.as_ptr(), value.len()),
            };
        }

        CHeaders {
            headers,
            count: 1,
            error_message: ptr::null_mut(),
        }
    }

    let provider = CallbackHeadersProvider::new(test_callback, ptr::null_mut(), None);

    let rt = tokio::runtime::Runtime::new().unwrap();
    let result = rt.block_on(provider.get_headers());

    assert!(result.is_ok());
    let headers = result.unwrap();
    assert_eq!(headers.len(), 1);
    assert!(headers.contains_key("Authorization"));
}

#[test]
fn test_headers_provider_concurrent_callback_returns_thread_safety_error() {
    struct BlockingInput {
        entered: AtomicBool,
        release: AtomicBool,
    }

    extern "C" fn blocking_callback(user_data: *mut std::ffi::c_void) -> CHeaders {
        let input = unsafe { &*(user_data as *const BlockingInput) };
        input.entered.store(true, AtomicOrdering::SeqCst);
        while !input.release.load(AtomicOrdering::SeqCst) {
            std::thread::yield_now();
        }
        CHeaders {
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        }
    }

    let input = BlockingInput {
        entered: AtomicBool::new(false),
        release: AtomicBool::new(false),
    };
    let provider = Arc::new(CallbackHeadersProvider::new(
        blocking_callback,
        (&input as *const BlockingInput).cast_mut().cast(),
        None,
    ));
    let in_flight = Arc::clone(&provider);
    let worker_runtime = tokio::runtime::Runtime::new().unwrap();
    let worker = std::thread::spawn(move || worker_runtime.block_on(in_flight.get_headers()));

    while !input.entered.load(AtomicOrdering::SeqCst) {
        std::thread::yield_now();
    }

    // Run the second call on its own thread and bound the wait: if the overlap
    // guard regresses, this call blocks in the callback instead of failing, and
    // an unbounded wait here would hang the test rather than fail it.
    let concurrent_provider = Arc::clone(&provider);
    let (sender, receiver) = mpsc::channel();
    let concurrent = std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let _ = sender.send(runtime.block_on(concurrent_provider.get_headers()));
    });

    let concurrent_result = receiver.recv_timeout(Duration::from_secs(10));

    // Release before asserting, so a regressed blocking second call still
    // returns and both threads can join.
    input.release.store(true, AtomicOrdering::SeqCst);
    let worker_result = worker.join();
    let concurrent_join = concurrent.join();

    assert!(worker_result.is_ok(), "blocking callback worker must join");
    assert!(
        concurrent_join.is_ok(),
        "concurrent get_headers thread must join"
    );
    let concurrent_result = concurrent_result.expect(
        "concurrent get_headers must return; a blocked call means the overlap guard regressed",
    );
    match &concurrent_result {
        Err(ZerobusError::InvalidArgument(message)) => assert_eq!(
            message,
            "Concurrent headers provider callback detected - the callback must be thread-safe"
        ),
        other => panic!("expected concurrent-callback InvalidArgument, got {other:?}"),
    }
}

// The provider owns `user_data`: dropping it must invoke `free_user_data`
// exactly once. This is the mechanism that closes the recovery-vs-teardown
// UAF — the destroy fires from Drop, i.e. after every task that could call
// get_headers is gone, not when the wrapper's close() returns.
#[test]
fn test_headers_provider_free_user_data_called_on_drop() {
    static FREE_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static FREE_SENTINEL: u8 = 0;

    extern "C" fn callback(_user_data: *mut std::ffi::c_void) -> CHeaders {
        CHeaders {
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        }
    }
    extern "C" fn free_user_data(user_data: *mut std::ffi::c_void) {
        // Only count the sentinel we own, so nothing else perturbs the count.
        if std::ptr::eq(user_data as *const u8, &FREE_SENTINEL) {
            FREE_COUNT.fetch_add(1, AtomicOrdering::SeqCst);
        }
    }

    let user_data = (&FREE_SENTINEL as *const u8) as *mut std::ffi::c_void;
    let before = FREE_COUNT.load(AtomicOrdering::SeqCst);
    {
        let provider = CallbackHeadersProvider::new(callback, user_data, Some(free_user_data));
        assert_eq!(
            FREE_COUNT.load(AtomicOrdering::SeqCst),
            before,
            "free must not run while the provider is alive"
        );
        drop(provider);
    }
    assert_eq!(
        FREE_COUNT.load(AtomicOrdering::SeqCst) - before,
        1,
        "free_user_data must run exactly once when the provider drops"
    );
}

// Reproduces the recovery-vs-teardown race the fix targets: one Arc clone
// (the supervisor task) is inside a blocking synchronous get_headers while
// another Arc (the stream's struct field) is dropped by teardown. free must
// NOT fire while the callback is in flight, and must fire exactly once once
// the in-flight clone finally drops. If free ran on the teardown drop, the
// callback would be touching freed user_data — the original UAF.
#[test]
fn test_headers_provider_free_deferred_until_in_flight_callback_returns() {
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    static ENTERED: AtomicBool = AtomicBool::new(false);
    static RELEASE: AtomicBool = AtomicBool::new(false);
    static FREE_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static SENTINEL: u8 = 0;

    // Blocks in-flight until the main thread releases it, mirroring a slow
    // get_headers on a worker thread during recovery.
    extern "C" fn blocking_callback(_user_data: *mut std::ffi::c_void) -> CHeaders {
        ENTERED.store(true, AtomicOrdering::SeqCst);
        while !RELEASE.load(AtomicOrdering::SeqCst) {
            std::thread::yield_now();
        }
        CHeaders {
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        }
    }
    extern "C" fn free_user_data(user_data: *mut std::ffi::c_void) {
        if std::ptr::eq(user_data as *const u8, &SENTINEL) {
            FREE_COUNT.fetch_add(1, AtomicOrdering::SeqCst);
        }
    }

    let user_data = (&SENTINEL as *const u8) as *mut std::ffi::c_void;
    let provider = Arc::new(CallbackHeadersProvider::new(
        blocking_callback,
        user_data,
        Some(free_user_data),
    ));
    let in_flight = Arc::clone(&provider); // the "supervisor" clone

    let worker = std::thread::spawn(move || {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let _ = rt.block_on(in_flight.get_headers());
        // in_flight drops here, after the callback returns.
    });

    // Wait until the callback is in flight, then simulate teardown dropping
    // the struct-field Arc while the worker still holds its clone.
    while !ENTERED.load(AtomicOrdering::SeqCst) {
        std::thread::yield_now();
    }
    drop(provider);
    assert_eq!(
        FREE_COUNT.load(AtomicOrdering::SeqCst),
        0,
        "free must not run while a get_headers callback is in flight"
    );

    // Let the callback return; the last Arc now drops on the worker.
    RELEASE.store(true, AtomicOrdering::SeqCst);
    worker.join().unwrap();
    assert_eq!(
        FREE_COUNT.load(AtomicOrdering::SeqCst),
        1,
        "free must run exactly once, after the in-flight callback returned"
    );
}

// A null free_user_data opts out of ownership: Drop must not call anything.
#[test]
fn test_headers_provider_no_free_callback_is_noop_on_drop() {
    extern "C" fn callback(_user_data: *mut std::ffi::c_void) -> CHeaders {
        CHeaders {
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        }
    }
    // No free callback: dropping must be a no-op (and must not deref user_data).
    let provider = CallbackHeadersProvider::new(callback, ptr::null_mut(), None);
    drop(provider);
}

// ========================================================================
// Headers Provider Error Tests
// ========================================================================

struct HeadersErrorCallbackInput {
    data: *const u8,
    len: usize,
    retryable: bool,
    returned_non_null: AtomicBool,
}

extern "C" fn headers_error_callback(user_data: *mut std::ffi::c_void) -> CHeaders {
    let input = unsafe { &*(user_data as *const HeadersErrorCallbackInput) };
    let error_message = if input.retryable {
        zerobus_alloc_retryable_error_message(input.data, input.len)
    } else {
        zerobus_alloc_cstring(input.data, input.len)
    };
    input
        .returned_non_null
        .store(!error_message.is_null(), AtomicOrdering::SeqCst);
    CHeaders {
        headers: ptr::null_mut(),
        count: 0,
        error_message,
    }
}

fn get_headers_error(data: *const u8, len: usize, retryable: bool, case: &str) -> ZerobusError {
    let input = HeadersErrorCallbackInput {
        data,
        len,
        retryable,
        returned_non_null: AtomicBool::new(false),
    };
    let provider = CallbackHeadersProvider::new(
        headers_error_callback,
        (&input as *const HeadersErrorCallbackInput)
            .cast_mut()
            .cast(),
        None,
    );
    let result = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(provider.get_headers());
    assert!(
        input.returned_non_null.load(AtomicOrdering::SeqCst),
        "helper returned NULL for {case}"
    );
    result.expect_err(&format!("expected provider error for {case}"))
}

#[test]
fn test_headers_provider_error_classification() {
    // The marker const is private to common, so read it from the helper's marker-only output.
    let marker_ptr = zerobus_alloc_retryable_error_message(ptr::null(), 0);
    assert!(!marker_ptr.is_null(), "marker helper must return a string");
    let marker = unsafe { CStr::from_ptr(marker_ptr) }
        .to_string_lossy()
        .into_owned();
    zerobus_free_error_message(marker_ptr);
    let embedded = format!("x{marker}y");
    let (interior_nul, invalid_utf8) = (b"a\0b", [0xffu8]);
    // (case, data, len, retryable, expected text after "Headers provider error: ").
    // A retryable row uses the helper and expects TokenFetchError; a plain row
    // uses zerobus_alloc_cstring and expects InvalidArgument.
    let cases: [(&str, *const u8, usize, bool, &str); 8] = [
        ("plain", b"boom".as_ptr(), 4, false, "boom"),
        ("marked", b"boom".as_ptr(), 4, true, "boom"),
        ("null zero", ptr::null(), 0, true, ""),
        ("null nonzero", ptr::null(), 5, true, ""),
        ("non-null zero", b"ignored".as_ptr(), 0, true, ""),
        ("interior NUL", interior_nul.as_ptr(), 3, true, "a b"),
        ("invalid UTF-8", invalid_utf8.as_ptr(), 1, true, "\u{FFFD}"),
        (
            "embedded marker",
            embedded.as_ptr(),
            embedded.len(),
            false,
            &embedded,
        ),
    ];
    for (case, data, len, retryable, text) in cases {
        let error = get_headers_error(data, len, retryable, case);
        assert_eq!(
            error.is_retryable(),
            retryable,
            "wrong retryability for {case}"
        );
        let expected = format!("Headers provider error: {text}");
        match &error {
            ZerobusError::TokenFetchError(message) if retryable => {
                assert_eq!(message, &expected, "wrong message for {case}")
            }
            ZerobusError::InvalidArgument(message) if !retryable => {
                assert_eq!(message, &expected, "wrong message for {case}")
            }
            _ => panic!("wrong error variant for {case}: {error:?}"),
        }
    }
}

#[test]
fn test_headers_provider_malformed_headers_are_rejected() {
    extern "C" fn malformed(user_data: *mut std::ffi::c_void) -> CHeaders {
        // The case index selects the malformed shape, in the order of cases below.
        let case = unsafe { *(user_data as *const usize) };
        if case == 0 {
            return CHeaders {
                headers: ptr::null_mut(),
                count: 2,
                error_message: ptr::null_mut(),
            };
        }
        if case == 1 {
            // Index 0 is fully valid; index 1 has a null key.
            let headers = crate::zerobus_alloc_header_array(2);
            unsafe {
                *headers = crate::CHeader {
                    key: zerobus_alloc_cstring(b"key".as_ptr(), 3),
                    value: zerobus_alloc_cstring(b"value".as_ptr(), 5),
                };
                *headers.add(1) = crate::CHeader {
                    key: ptr::null_mut(),
                    value: zerobus_alloc_cstring(b"value".as_ptr(), 5),
                };
            }
            return CHeaders {
                headers,
                count: 2,
                error_message: ptr::null_mut(),
            };
        }
        let headers = crate::zerobus_alloc_header_array(1);
        unsafe {
            *headers = crate::CHeader {
                key: zerobus_alloc_cstring(b"key".as_ptr(), 3),
                value: ptr::null_mut(),
            };
        }
        CHeaders {
            headers,
            count: 1,
            error_message: ptr::null_mut(),
        }
    }
    let cases = [
        "count 2 with a null header array",
        "a null header key at index 1",
        "a null header value at index 0",
    ];
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (case, problem) in cases.iter().enumerate() {
        let provider = CallbackHeadersProvider::new(
            malformed,
            (&case as *const usize).cast_mut().cast(),
            None,
        );
        let error = runtime
            .block_on(provider.get_headers())
            .err()
            .unwrap_or_else(|| panic!("malformed headers must fail: {problem}"));
        assert!(
            !error.is_retryable(),
            "malformed headers must be permanent: {problem}"
        );
        match error {
            ZerobusError::InvalidArgument(message) => {
                let expected = format!(
                    "Headers provider error: callback returned {problem}; \
                     return a header array from zerobus_alloc_header_array \
                     with every key and value set, \
                     or a count of 0"
                );
                assert_eq!(message, expected, "wrong message for {problem}")
            }
            other => panic!("expected InvalidArgument for {problem}, got {other:?}"),
        }
    }
}

// ========================================================================
// Ack callback bridge tests
// ========================================================================

use crate::CallbackAckCallback;
use databricks_zerobus_ingest_sdk::AckCallback as _AckCallbackTrait;
use std::os::raw::c_char;
use std::sync::atomic::{AtomicI64, Ordering as AtomicOrdering};

// extern "C" callbacks can't capture, so they record into these statics.
// Tests reset the slots before use.
static LAST_ACK_OFFSET: AtomicI64 = AtomicI64::new(-1);
static LAST_ERROR_OFFSET: AtomicI64 = AtomicI64::new(-1);
static ACK_CALL_COUNT: AtomicI64 = AtomicI64::new(0);

extern "C" fn record_ack(offset_id: i64, _user_data: *mut std::ffi::c_void) {
    LAST_ACK_OFFSET.store(offset_id, AtomicOrdering::SeqCst);
    ACK_CALL_COUNT.fetch_add(1, AtomicOrdering::SeqCst);
}

extern "C" fn record_error(
    offset_id: i64,
    error_message: *const c_char,
    _user_data: *mut std::ffi::c_void,
) {
    LAST_ERROR_OFFSET.store(offset_id, AtomicOrdering::SeqCst);
    // The message must be a valid NUL-terminated string for the call's duration.
    assert!(!error_message.is_null());
    let msg = unsafe { CStr::from_ptr(error_message) }
        .to_str()
        .expect("error message must be valid UTF-8");
    assert_eq!(msg, "boom");
}

#[test]
fn test_callback_ack_bridge_on_ack() {
    LAST_ACK_OFFSET.store(-1, AtomicOrdering::SeqCst);
    ACK_CALL_COUNT.store(0, AtomicOrdering::SeqCst);

    let cb = CallbackAckCallback::new(Some(record_ack), None, ptr::null_mut());
    cb.on_ack(42);

    assert_eq!(LAST_ACK_OFFSET.load(AtomicOrdering::SeqCst), 42);
    assert_eq!(ACK_CALL_COUNT.load(AtomicOrdering::SeqCst), 1);
}

#[test]
fn test_callback_ack_bridge_on_error_marshals_message() {
    LAST_ERROR_OFFSET.store(-1, AtomicOrdering::SeqCst);

    let cb = CallbackAckCallback::new(None, Some(record_error), ptr::null_mut());
    cb.on_error(7, "boom");

    assert_eq!(LAST_ERROR_OFFSET.load(AtomicOrdering::SeqCst), 7);
}

#[test]
fn test_callback_ack_bridge_null_callbacks_are_noops() {
    // Neither pointer set: invoking both entry points must not panic.
    let cb = CallbackAckCallback::new(None, None, ptr::null_mut());
    cb.on_ack(1);
    cb.on_error(2, "ignored");
}

#[test]
fn test_default_config_has_no_ack_callback() {
    let config = zerobus_get_default_config();
    assert!(config.ack_on_ack.is_none());
    assert!(config.ack_on_error.is_none());
    assert!(config.ack_user_data.is_null());
}

// ========================================================================
// Ack callback live-stream teardown / use-after-free tests
// ========================================================================
//
// Drive a real `CallbackAckCallback` (over a heap `user_data`) through the
// real callback-handler task via `CallbackHandlerHarness`, then tear it down
// through the production teardown path. Assert the contract `close()` relies
// on: no callback fires after teardown returns, so `user_data` is safe to
// free then. Each callback dereferences `user_data`, so a post-teardown call
// is a use-after-free ASan catches.
//
// Scenarios:
//   - bounded wait (`Some(ms)`): fast callbacks drain within the budget.
//   - unbounded wait (`None`): fast callbacks drain, no budget.
//   - a callback still running past the bounded budget: the drain times out
//     and the task is aborted. abort() can't preempt synchronous callback
//     code, so the callback runs to completion — `user_data` must outlive the
//     callback, not merely `teardown()`.

use databricks_zerobus_ingest_sdk::CallbackHandlerHarness;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;

// Heap user_data each callback dereferences; a post-free call is a UAF ASan
// catches, and `magic` detects a freed/garbage box. `block_ms` lets a callback
// stay synchronously in-flight (to outrun a bounded teardown budget); `started`
// / `finished` let the test observe a callback's execution window.
#[repr(C)]
struct AckUserData {
    magic: u64,
    calls: AtomicU64,
    block_ms: u64,
    started: AtomicBool,
    finished: AtomicBool,
}

const ACK_MAGIC: u64 = 0x00C0_FFEE_1234_5678;

// Body shared by the ack/error trampolines: dereference `user_data` at entry
// and again after any synchronous block, so a free during the block is a UAF.
fn run_live_callback(user_data: *mut std::ffi::c_void) {
    assert!(!user_data.is_null(), "user_data must be live on callback");
    let data = unsafe { &*(user_data as *const AckUserData) };
    assert_eq!(data.magic, ACK_MAGIC, "user_data was freed or corrupted");
    data.started.store(true, AtomicOrdering::SeqCst);
    if data.block_ms > 0 {
        // Synchronous block: abort() can't preempt this, so the callback (and
        // its `user_data` access below) outlives a bounded teardown budget.
        std::thread::sleep(std::time::Duration::from_millis(data.block_ms));
    }
    assert_eq!(
        data.magic, ACK_MAGIC,
        "user_data was freed or corrupted mid-callback"
    );
    data.calls.fetch_add(1, AtomicOrdering::SeqCst);
    data.finished.store(true, AtomicOrdering::SeqCst);
}

// extern "C" callbacks act purely through `user_data`, like a real C consumer.
extern "C" fn live_ack(_offset_id: i64, user_data: *mut std::ffi::c_void) {
    run_live_callback(user_data);
}

extern "C" fn live_error(
    _offset_id: i64,
    error_message: *const c_char,
    user_data: *mut std::ffi::c_void,
) {
    assert!(!error_message.is_null());
    run_live_callback(user_data);
}

// Real ack bridge over a fresh heap user_data; returns the raw pointer so the
// test frees it after teardown, proving the no-UAF contract. `block_ms` makes
// each callback stay synchronously in-flight for that long.
fn make_live_callback_blocking(block_ms: u64) -> (Arc<CallbackAckCallback>, *mut AckUserData) {
    let user_data = Box::into_raw(Box::new(AckUserData {
        magic: ACK_MAGIC,
        calls: AtomicU64::new(0),
        block_ms,
        started: AtomicBool::new(false),
        finished: AtomicBool::new(false),
    }));
    let cb = CallbackAckCallback::new(
        Some(live_ack),
        Some(live_error),
        user_data as *mut std::ffi::c_void,
    );
    (Arc::new(cb), user_data)
}

// Non-blocking callback (the common case).
fn make_live_callback() -> (Arc<CallbackAckCallback>, *mut AckUserData) {
    make_live_callback_blocking(0)
}

// Poll until `expected` callbacks land, instead of a fixed sleep.
async fn wait_for_calls(user_data: *const AckUserData, expected: u64) {
    let data = unsafe { &*user_data };
    for _ in 0..200 {
        if data.calls.load(AtomicOrdering::SeqCst) >= expected {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!(
        "timed out waiting for {expected} callbacks, saw {}",
        data.calls.load(AtomicOrdering::SeqCst)
    );
}

// Send `acks` acks and `errors` errors, wait for all to land, tear down in
// the given mode, then assert only the pre-teardown callbacks fired and the
// task is gone. Shared by the bounded / unbounded fast-callback cases.
async fn teardown_after_drain_case(
    callback_max_wait_time_ms: Option<u64>,
    acks: &[i64],
    errors: &[(i64, &str)],
) {
    let (callback, user_data) = make_live_callback();
    let mut harness = CallbackHandlerHarness::spawn(callback);

    for &offset in acks {
        assert!(harness.send_ack(offset), "enqueue must succeed while live");
    }
    for &(offset, msg) in errors {
        assert!(
            harness.send_error(offset, msg),
            "enqueue must succeed while live"
        );
    }
    let expected = (acks.len() + errors.len()) as u64;
    wait_for_calls(user_data, expected).await;

    harness.teardown(callback_max_wait_time_ms).await;

    // Task gone: its receiver is dropped, so no further dispatch is possible.
    assert!(
        harness.is_task_gone(),
        "handler task must be gone after teardown"
    );
    assert!(
        !harness.send_ack(999),
        "enqueue must be rejected once task is gone"
    );
    assert!(!harness.send_error(1000, "late"));
    assert_eq!(
        unsafe { &*user_data }.calls.load(AtomicOrdering::SeqCst),
        expected,
        "only the pre-teardown callbacks fired"
    );

    // Safe to free now: a post-teardown callback would be a UAF ASan catches.
    drop(harness);
    unsafe {
        drop(Box::from_raw(user_data));
    }
}

// Bounded wait (`Some(ms)`): fast callbacks drain well within the budget.
#[tokio::test]
async fn test_ack_callback_teardown_drain_within_budget() {
    teardown_after_drain_case(Some(50), &[1, 2], &[(3, "boom")]).await;
}

// Unbounded wait (`None`): fast callbacks drain, no budget.
#[tokio::test]
async fn test_ack_callback_teardown_wait_indefinitely() {
    teardown_after_drain_case(None, &[10, 11], &[]).await;
}

// A callback still running when the bounded budget expires. The drain times
// out and aborts, but abort() only takes effect at an await — it can't preempt
// the synchronous callback body, so the callback runs to completion *after*
// `teardown()` returns. This is the lifetime hazard the contract warns about:
// `user_data` must outlive the callback, not merely `teardown()`. Freeing it
// as soon as `teardown()` returns would be a UAF (ASan catches it here).
//
// Multi-threaded runtime so the blocking callback on one worker doesn't stall
// the teardown timer on another.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_ack_callback_teardown_aborts_in_flight_callback() {
    // Callback blocks far longer than the teardown budget.
    let (callback, user_data) = make_live_callback_blocking(300);
    let harness = CallbackHandlerHarness::spawn(callback);
    let data = unsafe { &*user_data };

    harness.send_ack(1);

    // Wait until the callback is genuinely in-flight before tearing down, so
    // teardown races a running callback rather than an empty queue.
    for _ in 0..200 {
        if data.started.load(AtomicOrdering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    assert!(
        data.started.load(AtomicOrdering::SeqCst),
        "callback must be in-flight before teardown"
    );

    // Budget far below the callback's block: the drain times out and aborts.
    let mut harness = harness;
    harness.teardown(Some(20)).await;

    // teardown returned while the callback is still running: abort() couldn't
    // preempt the synchronous body. (is_task_gone() is deliberately not
    // asserted here — the aborted task's receiver only drops once the body
    // yields at the next await, so it races the in-flight callback.)
    assert!(
        !data.finished.load(AtomicOrdering::SeqCst),
        "callback should still be in-flight after a budget-bounded teardown"
    );

    // Freeing `user_data` now would be a UAF — the callback still dereferences
    // it. Wait for it to finish first, proving the callback outlived teardown.
    for _ in 0..200 {
        if data.finished.load(AtomicOrdering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(
        data.finished.load(AtomicOrdering::SeqCst),
        "in-flight callback must run to completion"
    );
    assert_eq!(data.calls.load(AtomicOrdering::SeqCst), 1);

    drop(harness);
    unsafe {
        drop(Box::from_raw(user_data));
    }
}

// Nothing sent: teardown still completes cleanly, user_data untouched. Both modes.
async fn teardown_no_messages_case(callback_max_wait_time_ms: Option<u64>) {
    let (callback, user_data) = make_live_callback();
    let mut harness = CallbackHandlerHarness::spawn(callback);

    harness.teardown(callback_max_wait_time_ms).await;

    assert!(
        harness.is_task_gone(),
        "handler task must be gone after teardown"
    );
    assert_eq!(
        unsafe { &*user_data }.calls.load(AtomicOrdering::SeqCst),
        0,
        "no callbacks should have fired"
    );
    drop(harness);
    unsafe {
        drop(Box::from_raw(user_data));
    }
}

#[tokio::test]
async fn test_ack_callback_teardown_no_messages_drain_then_abort() {
    teardown_no_messages_case(Some(50)).await;
}

#[tokio::test]
async fn test_ack_callback_teardown_no_messages_wait_indefinitely() {
    teardown_no_messages_case(None).await;
}

// Run under AddressSanitizer to catch a post-teardown UAF (from `rust/`):
//
//   RUSTFLAGS="-Zsanitizer=address" ASAN_OPTIONS=detect_leaks=0 \
//     cargo +nightly test -p zerobus-ffi \
//     --target x86_64-unknown-linux-gnu ack_callback_teardown
//
// `--target` keeps host build-scripts uninstrumented; `detect_leaks=0`
// silences LSan on the intentionally-persistent global tokio runtime. Miri
// can't run these (no multi-threaded tokio support).

// Ack callback lifetime on failed stream creation
// ========================================================================
//
// When `create_stream` fails, the registered `Arc<CallbackAckCallback>` must
// drop (with the builder), not leak to a background task. Observed via the
// `#[cfg(test)]` drop hook in `common.rs`. Hermetic failure trigger: JSON +
// empty table name registers the Arc in `build_stream_from_parts`, then fails
// in `build()` validation before any network I/O.
//
// The Arc is created internally, so these tests can't hold a `Weak` to
// confirm it was ever registered. A drop delta of 0 is therefore ambiguous:
// the Arc was registered but leaked to a task, OR it was never registered
// (e.g. the registration path or sentinel wiring drifted). The assert
// messages spell out both causes.

use crate::common::{ACK_CALLBACK_DROP_COUNT, ACK_DROP_SENTINEL_CREATE_FAIL_TESTS};
use crate::zerobus_sdk_create_stream_with_headers_provider;

// Global counter, so serialize this pair's before/after sampling window.
static ACK_DROP_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

// No-op ack/error callbacks; never invoked (create fails before any ack).
extern "C" fn noop_ack(_offset_id: i64, _user_data: *mut std::ffi::c_void) {}
extern "C" fn noop_error(
    _offset_id: i64,
    _error_message: *const c_char,
    _user_data: *mut std::ffi::c_void,
) {
}

// JSON config with both ack callbacks set, keyed to this test-only sentinel.
fn json_config_with_ack_callback() -> crate::CStreamConfigurationOptions {
    let mut config = zerobus_get_default_config();
    config.record_type = 2; // CRecordType::Json
    config.ack_on_ack = Some(noop_ack);
    config.ack_on_error = Some(noop_error);
    config.ack_user_data =
        (&ACK_DROP_SENTINEL_CREATE_FAIL_TESTS as *const u8) as *mut std::ffi::c_void;
    config
}

// Headers callback for the with-headers-provider path; never invoked (create fails first).
extern "C" fn empty_headers(_user_data: *mut std::ffi::c_void) -> CHeaders {
    CHeaders {
        headers: ptr::null_mut(),
        count: 0,
        error_message: ptr::null_mut(),
    }
}

#[test]
fn test_create_stream_releases_ack_arc_on_failure() {
    let _guard = ACK_DROP_TEST_LOCK.lock().unwrap();

    let (sdk, sdk_result) =
        build_via_c_builder("https://workspace.zerobus.databricks.com", "", None, None);
    assert!(sdk_result.success);
    assert!(!sdk.is_null());

    let empty_table = CString::new("").unwrap();
    let client_id = CString::new("client-id").unwrap();
    let client_secret = CString::new("client-secret").unwrap();
    let options = json_config_with_ack_callback();
    let mut result = presumed_success_result();

    // Delta across the single failing call.
    let before = ACK_CALLBACK_DROP_COUNT.load(AtomicOrdering::SeqCst);
    let stream = zerobus_sdk_create_stream(
        sdk,
        empty_table.as_ptr(),
        ptr::null(),
        0,
        client_id.as_ptr(),
        client_secret.as_ptr(),
        &options as *const crate::CStreamConfigurationOptions,
        &mut result as *mut CResult,
    );
    let after = ACK_CALLBACK_DROP_COUNT.load(AtomicOrdering::SeqCst);

    // Creation failed on the empty table (InvalidArgument in build()); the
    // only invalid field is the table name. Assert failure + a reported
    // message without pinning the exact wording.
    assert!(stream.is_null());
    let (success, _retryable, msg) = drain_result(&mut result);
    assert!(!success, "expected create_stream to fail on empty table");
    assert!(!msg.is_empty(), "expected a non-empty error message");

    // Ack callback Arc was released, not retained by a task.
    assert_eq!(
        after - before,
        1,
        "expected the ack callback Arc to be dropped exactly once on failed \
             create_stream (0 = leaked to a task OR never registered)"
    );

    zerobus_sdk_free(sdk);
}

#[test]
fn test_create_stream_with_headers_provider_releases_ack_arc_on_failure() {
    let _guard = ACK_DROP_TEST_LOCK.lock().unwrap();

    let (sdk, sdk_result) =
        build_via_c_builder("https://workspace.zerobus.databricks.com", "", None, None);
    assert!(sdk_result.success);
    assert!(!sdk.is_null());

    let empty_table = CString::new("").unwrap();
    let options = json_config_with_ack_callback();
    let mut result = presumed_success_result();

    let before = ACK_CALLBACK_DROP_COUNT.load(AtomicOrdering::SeqCst);
    let stream = zerobus_sdk_create_stream_with_headers_provider(
        sdk,
        empty_table.as_ptr(),
        ptr::null(),
        0,
        empty_headers,
        ptr::null_mut(),
        None,
        &options as *const crate::CStreamConfigurationOptions,
        &mut result as *mut CResult,
    );
    let after = ACK_CALLBACK_DROP_COUNT.load(AtomicOrdering::SeqCst);

    assert!(stream.is_null());
    let (success, _retryable, msg) = drain_result(&mut result);
    assert!(
        !success,
        "expected create_stream_with_headers_provider to fail on empty table"
    );
    assert!(!msg.is_empty(), "expected a non-empty error message");

    assert_eq!(
        after - before,
        1,
        "expected the ack callback Arc to be dropped exactly once on failed \
             create_stream_with_headers_provider (0 = leaked to a task OR never registered)"
    );

    zerobus_sdk_free(sdk);
}

// The provider owns `user_data`, so a failed create must still invoke
// `free_user_data` exactly once (the create-failure path of the free-on-
// every-path contract) — otherwise the wrapper's handle would leak.
#[test]
fn test_create_stream_with_headers_provider_frees_user_data_on_failure() {
    static FREE_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static FREE_SENTINEL: u8 = 0;
    extern "C" fn free_user_data(user_data: *mut std::ffi::c_void) {
        if std::ptr::eq(user_data as *const u8, &FREE_SENTINEL) {
            FREE_COUNT.fetch_add(1, AtomicOrdering::SeqCst);
        }
    }

    let (sdk, sdk_result) =
        build_via_c_builder("https://workspace.zerobus.databricks.com", "", None, None);
    assert!(sdk_result.success);
    assert!(!sdk.is_null());

    let empty_table = CString::new("").unwrap();
    let options = zerobus_get_default_config();
    let mut result = presumed_success_result();
    let user_data = (&FREE_SENTINEL as *const u8) as *mut std::ffi::c_void;

    let before = FREE_COUNT.load(AtomicOrdering::SeqCst);
    let stream = zerobus_sdk_create_stream_with_headers_provider(
        sdk,
        empty_table.as_ptr(),
        ptr::null(),
        0,
        empty_headers,
        user_data,
        Some(free_user_data),
        &options as *const crate::CStreamConfigurationOptions,
        &mut result as *mut CResult,
    );
    let after = FREE_COUNT.load(AtomicOrdering::SeqCst);

    assert!(stream.is_null());
    assert_eq!(
        after - before,
        1,
        "expected free_user_data to run exactly once on failed create"
    );

    zerobus_sdk_free(sdk);
}

// The async variant also owns `user_data`: a synchronous scheduling failure
// (null SDK, rejected before the task is spawned) must still invoke
// `free_user_data` exactly once before returning false — the sync-failure leg
// of the async free-on-every-path contract.
#[test]
fn test_create_stream_with_headers_provider_async_frees_user_data_on_sync_failure() {
    static FREE_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static FREE_SENTINEL: u8 = 0;
    extern "C" fn free_user_data(user_data: *mut std::ffi::c_void) {
        if std::ptr::eq(user_data as *const u8, &FREE_SENTINEL) {
            FREE_COUNT.fetch_add(1, AtomicOrdering::SeqCst);
        }
    }
    extern "C" fn stream_cb(
        _stream: *mut crate::CZerobusStream,
        _result: *const CResult,
        _user_data: *mut std::ffi::c_void,
    ) {
    }

    let table = CString::new("main.default.events").unwrap();
    let options = zerobus_get_default_config();
    let mut result = presumed_success_result();
    let user_data = (&FREE_SENTINEL as *const u8) as *mut std::ffi::c_void;

    let before = FREE_COUNT.load(AtomicOrdering::SeqCst);
    // Null SDK => rejected synchronously, before any task is spawned.
    let started = zerobus_sdk_create_stream_with_headers_provider_async(
        ptr::null_mut(),
        table.as_ptr(),
        ptr::null(),
        0,
        empty_headers,
        user_data,
        Some(free_user_data),
        &options as *const crate::CStreamConfigurationOptions,
        stream_cb,
        ptr::null_mut(),
        &mut result as *mut CResult,
    );
    let after = FREE_COUNT.load(AtomicOrdering::SeqCst);

    assert!(!started, "null SDK should be rejected synchronously");
    assert_eq!(
        after - before,
        1,
        "expected free_user_data to run exactly once on sync scheduling failure"
    );

    zerobus_free_error_message(result.error_message);
}

// ========================================================================
// Dynamic protobuf schema tests
// ========================================================================

use crate::{
    zerobus_free_proto_bytes, zerobus_proto_schema_descriptor_bytes,
    zerobus_proto_schema_encode_json, zerobus_proto_schema_free, zerobus_proto_schema_from_uc_json,
};
use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor};

// Minimal Unity Catalog table-metadata JSON, shaped like the body of
// GET /api/2.1/unity-catalog/tables/{name}.
fn sample_uc_table_json() -> CString {
    let json = r#"{
            "name": "events",
            "catalog_name": "main",
            "schema_name": "analytics",
            "columns": [
                {"name": "id", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0},
                {"name": "payload", "type_name": "STRING", "type_text": "string", "nullable": true, "position": 1},
                {"name": "ts", "type_name": "TIMESTAMP", "type_text": "timestamp", "nullable": true, "position": 2}
            ]
        }"#;
    CString::new(json).unwrap()
}

// A CResult to be written into by the function under test. Starts as a
// failure so a success-path test proves the call flipped it to success.
fn unwritten_result() -> CResult {
    CResult {
        success: false,
        error_message: ptr::null_mut(),
        is_retryable: false,
    }
}

// As above but starts successful, so an error-path test proves the call
// flipped it to failure.
fn presumed_success_result() -> CResult {
    CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
    }
}

// Rebuild a MessageDescriptor from the bare DescriptorProto bytes the handle
// exposes, so a test can decode encoded records back and assert field values
// — proving the descriptor given to the server and the encoder agree.
fn message_descriptor_from_bytes(descriptor_bytes: &[u8]) -> MessageDescriptor {
    let descriptor = prost_types::DescriptorProto::decode(descriptor_bytes).unwrap();
    let name = descriptor.name().to_string();
    let file = prost_types::FileDescriptorProto {
        name: Some("test.proto".to_string()),
        message_type: vec![descriptor],
        ..Default::default()
    };
    let mut pool = DescriptorPool::new();
    pool.add_file_descriptor_proto(file).unwrap();
    pool.get_message_by_name(&name).unwrap()
}

#[test]
fn test_proto_schema_from_uc_json_roundtrip() {
    let json = sample_uc_table_json();
    let mut result = unwritten_result();
    let schema = zerobus_proto_schema_from_uc_json(json.as_ptr(), &mut result as *mut CResult);
    assert!(!schema.is_null(), "schema build failed");
    assert!(result.success);

    // Descriptor bytes must decode to the bare DescriptorProto that the
    // server is given via zerobus_sdk_create_stream.
    let mut dlen: usize = 0;
    let dptr = zerobus_proto_schema_descriptor_bytes(schema, &mut dlen as *mut usize);
    assert!(!dptr.is_null());
    assert!(dlen > 0);
    let desc_bytes = unsafe { std::slice::from_raw_parts(dptr, dlen) };
    let descriptor = prost_types::DescriptorProto::decode(desc_bytes).unwrap();
    // schema_name + table_name, sanitized to PascalCase.
    assert_eq!(descriptor.name(), "AnalyticsEvents");
    assert_eq!(descriptor.field.len(), 3);

    // Encode a record; unknown keys are ignored, timestamps are integers.
    let record =
        CString::new(r#"{"id": 7, "payload": "hello", "ts": 1700000000000000, "extra": "x"}"#)
            .unwrap();
    let mut out_data: *mut u8 = ptr::null_mut();
    let mut out_len: usize = 0;
    let mut enc_result = unwritten_result();
    let ok = zerobus_proto_schema_encode_json(
        schema,
        record.as_ptr(),
        &mut out_data as *mut *mut u8,
        &mut out_len as *mut usize,
        &mut enc_result as *mut CResult,
    );
    assert!(ok, "encode failed");
    assert!(enc_result.success);
    assert!(!out_data.is_null());
    assert!(out_len > 0);

    // Decode the encoded bytes against the same descriptor and assert the
    // values round-trip: the encoding is correct, not merely non-empty.
    let encoded = unsafe { std::slice::from_raw_parts(out_data, out_len) };
    let msg_desc = message_descriptor_from_bytes(desc_bytes);
    let decoded = DynamicMessage::decode(msg_desc, encoded).unwrap();
    assert_eq!(decoded.get_field_by_name("id").unwrap().as_i64(), Some(7));
    assert_eq!(
        decoded.get_field_by_name("payload").unwrap().as_str(),
        Some("hello")
    );
    assert_eq!(
        decoded.get_field_by_name("ts").unwrap().as_i64(),
        Some(1700000000000000)
    );

    zerobus_free_proto_bytes(out_data, out_len);
    zerobus_proto_schema_free(schema);
}

#[test]
fn test_proto_schema_from_uc_json_invalid_json_errors() {
    let bad = CString::new("not json").unwrap();
    let mut result = presumed_success_result();
    let schema = zerobus_proto_schema_from_uc_json(bad.as_ptr(), &mut result as *mut CResult);
    assert!(schema.is_null());
    assert!(!result.success);
    // A parse failure is a caller error, not a transient one. Assert on the
    // error code rather than the message text, which is free to change.
    assert!(!result.is_retryable);
    assert!(!result.error_message.is_null());
    zerobus_free_error_message(result.error_message);
}

#[test]
fn test_proto_schema_from_uc_json_unsupported_type_errors() {
    // Parses cleanly into UcTableSchema but carries a column type the
    // descriptor builder rejects — exercises the schema-conversion error
    // path, distinct from a JSON parse failure.
    let json = CString::new(
            r#"{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {"name": "x", "type_name": "GEOGRAPHY", "type_text": "geography", "nullable": true, "position": 0}
                ]
            }"#,
        )
        .unwrap();
    let mut result = presumed_success_result();
    let schema = zerobus_proto_schema_from_uc_json(json.as_ptr(), &mut result as *mut CResult);
    assert!(schema.is_null());
    assert!(!result.success);
    assert!(!result.error_message.is_null());
    zerobus_free_error_message(result.error_message);
}

#[test]
fn test_proto_schema_from_uc_json_null_input_errors() {
    let mut result = presumed_success_result();
    let schema = zerobus_proto_schema_from_uc_json(ptr::null(), &mut result as *mut CResult);
    assert!(schema.is_null());
    assert!(!result.success);
    zerobus_free_error_message(result.error_message);
}

#[test]
fn test_proto_schema_descriptor_bytes_null_handle() {
    // A null handle must yield a null pointer and zero the out-length so the
    // caller never reads a stale length.
    let mut len: usize = 123;
    let dptr = zerobus_proto_schema_descriptor_bytes(ptr::null(), &mut len as *mut usize);
    assert!(dptr.is_null());
    assert_eq!(len, 0);
}

#[test]
fn test_proto_schema_descriptor_bytes_null_out_len() {
    // The descriptor bytes are not null-terminated, so a null out_len leaves
    // the caller no way to size them. A valid handle must still yield a null
    // pointer rather than a length-less buffer.
    let json = sample_uc_table_json();
    let mut build = unwritten_result();
    let schema = zerobus_proto_schema_from_uc_json(json.as_ptr(), &mut build as *mut CResult);
    assert!(!schema.is_null(), "schema build failed");

    let dptr = zerobus_proto_schema_descriptor_bytes(schema, ptr::null_mut());
    assert!(dptr.is_null());

    zerobus_proto_schema_free(schema);
}

#[test]
fn test_proto_schema_encode_null_schema_errors() {
    let record = CString::new(r#"{"id": 1}"#).unwrap();
    // Seed the outputs with non-null/non-zero sentinels: a failed call must
    // clear them so a caller that frees on error hits a no-op. The schema
    // check fails before any encoding, exercising the earliest failure path.
    let mut sentinel: u8 = 0;
    let mut out_data: *mut u8 = &mut sentinel as *mut u8;
    let mut out_len: usize = 999;
    let mut result = presumed_success_result();
    let ok = zerobus_proto_schema_encode_json(
        ptr::null(),
        record.as_ptr(),
        &mut out_data as *mut *mut u8,
        &mut out_len as *mut usize,
        &mut result as *mut CResult,
    );
    assert!(!ok);
    assert!(!result.success);
    assert!(out_data.is_null(), "outputs must be cleared on failure");
    assert_eq!(out_len, 0, "outputs must be cleared on failure");
    zerobus_free_error_message(result.error_message);
}

#[test]
fn test_proto_schema_encode_malformed_record_errors() {
    let json = sample_uc_table_json();
    let mut build = unwritten_result();
    let schema = zerobus_proto_schema_from_uc_json(json.as_ptr(), &mut build as *mut CResult);
    assert!(!schema.is_null());

    let bad_record = CString::new("{ not valid json").unwrap();
    let mut out_data: *mut u8 = ptr::null_mut();
    let mut out_len: usize = 0;
    let mut enc_result = presumed_success_result();
    let ok = zerobus_proto_schema_encode_json(
        schema,
        bad_record.as_ptr(),
        &mut out_data as *mut *mut u8,
        &mut out_len as *mut usize,
        &mut enc_result as *mut CResult,
    );
    assert!(!ok);
    assert!(!enc_result.success);
    assert!(!enc_result.error_message.is_null());
    assert!(out_data.is_null(), "no buffer should be allocated on error");
    assert_eq!(out_len, 0, "length must be cleared on error");
    zerobus_free_error_message(enc_result.error_message);
    zerobus_proto_schema_free(schema);
}

#[test]
fn test_proto_schema_encode_null_out_pointers_errors() {
    let json = sample_uc_table_json();
    let mut build = unwritten_result();
    let schema = zerobus_proto_schema_from_uc_json(json.as_ptr(), &mut build as *mut CResult);
    assert!(!schema.is_null());

    let record = CString::new(r#"{"id": 1}"#).unwrap();
    let mut enc_result = presumed_success_result();
    let ok = zerobus_proto_schema_encode_json(
        schema,
        record.as_ptr(),
        ptr::null_mut(),
        ptr::null_mut(),
        &mut enc_result as *mut CResult,
    );
    assert!(!ok);
    assert!(!enc_result.success);
    zerobus_free_error_message(enc_result.error_message);
    zerobus_proto_schema_free(schema);
}

#[test]
fn test_proto_schema_encode_missing_required_field_errors() {
    // `id` is non-nullable (proto2 `required`); a record omitting it must be
    // rejected rather than encoded.
    let json = sample_uc_table_json();
    let mut build = unwritten_result();
    let schema = zerobus_proto_schema_from_uc_json(json.as_ptr(), &mut build as *mut CResult);
    assert!(!schema.is_null());

    let record = CString::new(r#"{"payload": "hello"}"#).unwrap();
    let mut out_data: *mut u8 = ptr::null_mut();
    let mut out_len: usize = 0;
    let mut enc_result = presumed_success_result();
    let ok = zerobus_proto_schema_encode_json(
        schema,
        record.as_ptr(),
        &mut out_data as *mut *mut u8,
        &mut out_len as *mut usize,
        &mut enc_result as *mut CResult,
    );
    assert!(!ok);
    assert!(!enc_result.success);
    // A missing required field is a caller error, not a transient one. Assert
    // on the error code rather than the message text, which is free to change.
    assert!(!enc_result.is_retryable);
    assert!(!enc_result.error_message.is_null());
    assert!(out_data.is_null(), "no buffer should be allocated on error");
    assert_eq!(out_len, 0, "length must be cleared on error");
    zerobus_free_error_message(enc_result.error_message);
    zerobus_proto_schema_free(schema);
}

// UC table JSON for the type-contract tests: a required key plus one column
// of the type under test.
fn uc_table_json_with_column(col_name: &str, type_name: &str) -> CString {
    let json = format!(
        r#"{{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {{"name": "k", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0}},
                    {{"name": "{col_name}", "type_name": "{type_name}", "type_text": "{type_name}", "nullable": true, "position": 1}}
                ]
            }}"#
    );
    CString::new(json).unwrap()
}

// Build a schema + encode one record, returning the decoded message so a test
// can assert how a given JSON value lands on the wire.
fn encode_and_decode(table_json: &CString, record_json: &str) -> DynamicMessage {
    let mut build = unwritten_result();
    let schema = zerobus_proto_schema_from_uc_json(table_json.as_ptr(), &mut build as *mut CResult);
    assert!(!schema.is_null(), "schema build failed");

    let mut dlen: usize = 0;
    let dptr = zerobus_proto_schema_descriptor_bytes(schema, &mut dlen as *mut usize);
    let desc_bytes = unsafe { std::slice::from_raw_parts(dptr, dlen) };
    let msg_desc = message_descriptor_from_bytes(desc_bytes);

    let record = CString::new(record_json).unwrap();
    let mut out_data: *mut u8 = ptr::null_mut();
    let mut out_len: usize = 0;
    let mut enc_result = unwritten_result();
    let ok = zerobus_proto_schema_encode_json(
        schema,
        record.as_ptr(),
        &mut out_data as *mut *mut u8,
        &mut out_len as *mut usize,
        &mut enc_result as *mut CResult,
    );
    assert!(ok, "encode failed");
    let encoded = unsafe { std::slice::from_raw_parts(out_data, out_len) };
    let decoded = DynamicMessage::decode(msg_desc, encoded).unwrap();

    zerobus_free_proto_bytes(out_data, out_len);
    zerobus_proto_schema_free(schema);
    decoded
}

#[test]
fn test_proto_schema_encode_binary_is_base64_string() {
    // BINARY maps to proto `bytes`; prost-reflect's serde layer accepts it
    // only as a base64-encoded string (not a JSON array of byte values).
    let table = uc_table_json_with_column("blob", "BINARY");
    // "aGVsbG8=" is base64 for "hello".
    let decoded = encode_and_decode(&table, r#"{"k": 1, "blob": "aGVsbG8="}"#);
    assert_eq!(
        decoded
            .get_field_by_name("blob")
            .unwrap()
            .as_bytes()
            .map(|b| b.as_ref()),
        Some(b"hello".as_slice())
    );
}

#[test]
fn test_proto_schema_encode_decimal_is_string() {
    // DECIMAL maps to proto `string`; the value must be passed as a JSON
    // string to preserve precision and scale.
    let table = uc_table_json_with_column("price", "DECIMAL");
    let decoded = encode_and_decode(&table, r#"{"k": 1, "price": "123.45"}"#);
    assert_eq!(
        decoded.get_field_by_name("price").unwrap().as_str(),
        Some("123.45")
    );
}

#[test]
fn test_proto_schema_encode_large_int64_as_string_preserves_precision() {
    // int64 above 2^53 loses precision as a JSON number; passing it as a
    // string round-trips exactly.
    let table = uc_table_json_with_column("big", "BIGINT");
    let decoded = encode_and_decode(&table, r#"{"k": 1, "big": "9223372036854775807"}"#);
    assert_eq!(
        decoded.get_field_by_name("big").unwrap().as_i64(),
        Some(9223372036854775807)
    );
}

#[test]
fn test_proto_schema_encode_variant_is_json_encoded_string() {
    // VARIANT maps to proto `string`; the value is a JSON-encoded string
    // (a string whose contents are the variant's JSON).
    let table = uc_table_json_with_column("v", "VARIANT");
    let decoded = encode_and_decode(&table, r#"{"k": 1, "v": "{\"a\":1,\"b\":[2,3]}"}"#);
    assert_eq!(
        decoded.get_field_by_name("v").unwrap().as_str(),
        Some(r#"{"a":1,"b":[2,3]}"#)
    );
}

#[test]
fn test_proto_schema_encode_array_is_json_array() {
    // ARRAY<T> maps to `repeated T`; the value is a JSON array. Complex
    // columns carry their shape in `type_json`, so build the table directly.
    let table = CString::new(
            r#"{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {"name": "k", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0},
                    {"name": "tags", "type_name": "ARRAY", "type_text": "array<int>", "nullable": true, "position": 1,
                     "type_json": "{\"type\":\"array\",\"elementType\":\"integer\",\"containsNull\":false}"}
                ]
            }"#,
        )
        .unwrap();
    let decoded = encode_and_decode(&table, r#"{"k": 1, "tags": [10, 20, 30]}"#);
    let list = decoded.get_field_by_name("tags").unwrap();
    let values: Vec<i64> = list
        .as_list()
        .unwrap()
        .iter()
        .map(|v| v.as_i32().unwrap() as i64)
        .collect();
    assert_eq!(values, vec![10, 20, 30]);
}

#[test]
fn test_proto_schema_encode_map_roundtrip() {
    // MAP<K,V> maps to a synthetic map-entry message + `repeated`; the value
    // is a JSON object. Protobuf-JSON map keys are always strings on the wire.
    let table = CString::new(
            r#"{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {"name": "k", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0},
                    {"name": "attrs", "type_name": "MAP", "type_text": "map<string,int>", "nullable": true, "position": 1,
                     "type_json": "{\"type\":\"map\",\"keyType\":\"string\",\"valueType\":\"integer\",\"valueContainsNull\":false}"}
                ]
            }"#,
        )
        .unwrap();
    let decoded = encode_and_decode(&table, r#"{"k": 1, "attrs": {"a": 1, "b": 2}}"#);
    let field = decoded.get_field_by_name("attrs").unwrap();
    let map = field.as_map().unwrap();
    let mut pairs: Vec<(String, i32)> = map
        .iter()
        .map(|(k, v)| (k.as_str().unwrap().to_string(), v.as_i32().unwrap()))
        .collect();
    pairs.sort();
    assert_eq!(pairs, vec![("a".to_string(), 1), ("b".to_string(), 2)]);
}

#[test]
fn test_proto_schema_encode_struct_roundtrip() {
    // STRUCT<...> maps to a nested message; the value is a JSON object.
    let table = CString::new(
            r#"{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {"name": "k", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0},
                    {"name": "addr", "type_name": "STRUCT", "type_text": "struct<city:string,zip:int>", "nullable": true, "position": 1,
                     "type_json": "{\"type\":\"struct\",\"fields\":[{\"name\":\"city\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}},{\"name\":\"zip\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}"}
                ]
            }"#,
        )
        .unwrap();
    let decoded = encode_and_decode(&table, r#"{"k": 1, "addr": {"city": "NYC", "zip": 10001}}"#);
    let field = decoded.get_field_by_name("addr").unwrap();
    let addr = field.as_message().unwrap();
    assert_eq!(
        addr.get_field_by_name("city").unwrap().as_str(),
        Some("NYC")
    );
    assert_eq!(addr.get_field_by_name("zip").unwrap().as_i32(), Some(10001));
}

#[test]
fn test_proto_schema_encode_array_of_struct_roundtrip() {
    // ARRAY<STRUCT<...>> maps to `repeated <nested message>`; the value is a
    // JSON array of objects.
    let table = CString::new(
            r#"{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {"name": "k", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0},
                    {"name": "items", "type_name": "ARRAY", "type_text": "array<struct<id:int>>", "nullable": true, "position": 1,
                     "type_json": "{\"type\":\"array\",\"elementType\":{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]},\"containsNull\":false}"}
                ]
            }"#,
        )
        .unwrap();
    let decoded = encode_and_decode(&table, r#"{"k": 1, "items": [{"id": 1}, {"id": 2}]}"#);
    let field = decoded.get_field_by_name("items").unwrap();
    let ids: Vec<i32> = field
        .as_list()
        .unwrap()
        .iter()
        .map(|v| {
            v.as_message()
                .unwrap()
                .get_field_by_name("id")
                .unwrap()
                .as_i32()
                .unwrap()
        })
        .collect();
    assert_eq!(ids, vec![1, 2]);
}

#[test]
fn test_proto_schema_encode_date_is_days_since_epoch() {
    // DATE maps to proto `int32`; the value is days since the Unix epoch, an
    // integer (not an ISO-8601 string). 19000 days ≈ 2022-01-08.
    let table = uc_table_json_with_column("d", "DATE");
    let decoded = encode_and_decode(&table, r#"{"k": 1, "d": 19000}"#);
    assert_eq!(
        decoded.get_field_by_name("d").unwrap().as_i32(),
        Some(19000)
    );
}

#[test]
fn test_proto_schema_encode_timestamp_ntz_is_micros() {
    // TIMESTAMP_NTZ maps to proto `int64` (same wire shape as TIMESTAMP); the
    // value is microseconds since the epoch, an integer.
    let table = uc_table_json_with_column("tsn", "TIMESTAMP_NTZ");
    let decoded = encode_and_decode(&table, r#"{"k": 1, "tsn": 1700000000000000}"#);
    assert_eq!(
        decoded.get_field_by_name("tsn").unwrap().as_i64(),
        Some(1700000000000000)
    );
}

#[test]
fn test_free_proto_bytes_handles_empty_encoding() {
    // A record with no fields set encodes to zero bytes: out_len == 0 but
    // out_data is a non-null, zero-length boxed slice. Freeing it must
    // reclaim that allocation, not leak it.
    let table = CString::new(
            r#"{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {"name": "opt", "type_name": "INT", "type_text": "int", "nullable": true, "position": 0}
                ]
            }"#,
        )
        .unwrap();
    let mut build = unwritten_result();
    let schema = zerobus_proto_schema_from_uc_json(table.as_ptr(), &mut build as *mut CResult);
    assert!(!schema.is_null(), "schema build failed");

    let record = CString::new(r#"{}"#).unwrap();
    let mut out_data: *mut u8 = ptr::null_mut();
    let mut out_len: usize = 0;
    let mut enc_result = unwritten_result();
    let ok = zerobus_proto_schema_encode_json(
        schema,
        record.as_ptr(),
        &mut out_data as *mut *mut u8,
        &mut out_len as *mut usize,
        &mut enc_result as *mut CResult,
    );
    assert!(ok, "encode failed");
    assert_eq!(
        out_len, 0,
        "record with no fields set should encode to zero bytes"
    );
    assert!(
        !out_data.is_null(),
        "buffer pointer should be non-null even when empty"
    );

    // The assertion is the absence of a leak/crash on free.
    zerobus_free_proto_bytes(out_data, out_len);
    zerobus_proto_schema_free(schema);
}

#[test]
fn test_proto_schema_shared_across_threads() {
    // The handle may be shared by concurrent readers: many threads encode
    // through one handle at once. `free` is ordered after every worker has
    // joined, so it never races an in-flight encode.
    use std::thread;

    let json = sample_uc_table_json();
    let mut build = unwritten_result();
    let schema = zerobus_proto_schema_from_uc_json(json.as_ptr(), &mut build as *mut CResult);
    assert!(!schema.is_null(), "schema build failed");

    // Raw pointers aren't Send; pass the address as a usize and rebuild it
    // per thread. Safe: threads only read, and the handle outlives them.
    let handle_addr = schema as usize;
    let mut workers = Vec::new();
    for t in 0..8 {
        workers.push(thread::spawn(move || {
            let handle = handle_addr as *const crate::CZerobusProtoSchema;
            for i in 0..200 {
                let record = CString::new(format!(
                    r#"{{"id": {}, "payload": "p{}"}}"#,
                    t * 1000 + i,
                    i
                ))
                .unwrap();
                let mut out_data: *mut u8 = ptr::null_mut();
                let mut out_len: usize = 0;
                let mut enc = unwritten_result();
                let ok = zerobus_proto_schema_encode_json(
                    handle,
                    record.as_ptr(),
                    &mut out_data as *mut *mut u8,
                    &mut out_len as *mut usize,
                    &mut enc as *mut CResult,
                );
                assert!(ok, "concurrent encode failed");
                zerobus_free_proto_bytes(out_data, out_len);
            }
        }));
    }
    for w in workers {
        w.join().unwrap();
    }
    zerobus_proto_schema_free(schema);
}

// ========================================================================
// Panic guard (ffi_guard) tests
// ========================================================================
//
// `ffi_guard` is the shared wrapper each `#[no_mangle] extern "C"` entry
// point runs its body through: a panic inside the body must be caught and
// turned into (failure sentinel + populated CResult) instead of crossing the
// `extern "C"` boundary (which aborts the process). These cover each
// return-signature shape, the no-CResult path, and a panic driven through an
// `extern "C"` function built like the real entry points.

// Read a CResult, free its message, and return (success, is_retryable, msg).
fn drain_result(result: &mut CResult) -> (bool, bool, String) {
    let msg = if result.error_message.is_null() {
        String::new()
    } else {
        let s = unsafe { CStr::from_ptr(result.error_message) }
            .to_string_lossy()
            .into_owned();
        unsafe {
            let _ = CString::from_raw(result.error_message);
        }
        result.error_message = ptr::null_mut();
        s
    };
    (result.success, result.is_retryable, msg)
}

#[test]
fn test_ffi_guard_passes_value_through_on_success() {
    let mut result = unwritten_result();
    let rp = &mut result as *mut CResult;
    let out = ffi_guard(rp, -1, || {
        write_success_result(rp);
        42_i64
    });
    assert_eq!(out, 42);
    let (success, _, msg) = drain_result(&mut result);
    // The body's own success result is preserved; the guard does not touch
    // CResult on the happy path.
    assert!(success);
    assert!(msg.is_empty());
}

#[test]
fn test_ffi_guard_pointer_sentinel_on_panic() {
    let mut result = unwritten_result();
    let out: *mut u8 = ffi_guard(&mut result as *mut CResult, ptr::null_mut(), || {
        panic!("boom from a pointer-returning fn");
    });
    assert!(out.is_null());
    let (success, is_retryable, msg) = drain_result(&mut result);
    assert!(!success);
    // Panics are never automatically retryable.
    assert!(!is_retryable);
    assert!(msg.contains("Rust panic caught at FFI boundary"));
    assert!(msg.contains("boom from a pointer-returning fn"));
}

#[test]
fn test_ffi_guard_bool_sentinel_on_panic() {
    let mut result = unwritten_result();
    let out = ffi_guard(&mut result as *mut CResult, false, || -> bool {
        panic!("boom");
    });
    assert!(!out);
    let (success, is_retryable, msg) = drain_result(&mut result);
    assert!(!success);
    assert!(!is_retryable);
    assert!(msg.contains("Rust panic caught at FFI boundary"));
}

#[test]
fn test_ffi_guard_offset_sentinel_on_panic() {
    let mut result = unwritten_result();
    // Mirrors the i64 ingest functions: -1 is their error sentinel.
    let out = ffi_guard(&mut result as *mut CResult, -1_i64, || -> i64 {
        let v: Vec<u8> = Vec::new();
        // Index out of bounds: a panic from deep in library/std code, not an
        // explicit panic!.
        v[5] as i64
    });
    assert_eq!(out, -1);
    let (success, _, msg) = drain_result(&mut result);
    assert!(!success);
    assert!(msg.contains("Rust panic caught at FFI boundary"));
}

#[test]
fn test_ffi_guard_struct_sentinel_on_panic() {
    let mut result = unwritten_result();
    // Mirrors zerobus_stream_get_unacked_records: the sentinel is an empty
    // array struct, which must be returned (not unwound) on panic.
    let out = ffi_guard(
        &mut result as *mut CResult,
        CRecordArray {
            records: ptr::null_mut(),
            len: 0,
        },
        || -> CRecordArray {
            panic!("boom while building the record array");
        },
    );
    assert!(out.records.is_null());
    assert_eq!(out.len, 0);
    let (success, _, msg) = drain_result(&mut result);
    assert!(!success);
    assert!(msg.contains("Rust panic caught at FFI boundary"));
}

#[test]
fn test_ffi_guard_null_result_pointer_is_safe_on_panic() {
    // Functions without a CResult out-parameter pass a null result pointer;
    // a panic must still be swallowed and the sentinel returned (here the
    // is_closed-style `true`), never aborting.
    let out = ffi_guard(ptr::null_mut(), true, || -> bool {
        panic!("boom with nowhere to report");
    });
    assert!(out);
}

#[test]
fn test_ffi_guard_reports_string_payload_panic() {
    // A `panic!("{}", ..)` carries a String payload (vs. the &'static str of
    // a literal panic). Both must be surfaced in the CResult message; this
    // covers the String arm of panic_message.
    let mut result = unwritten_result();
    let detail = "dynamic detail 123".to_string();
    let out = ffi_guard(&mut result as *mut CResult, false, move || -> bool {
        panic!("formatted: {detail}");
    });
    assert!(!out);
    let (success, _, msg) = drain_result(&mut result);
    assert!(!success);
    assert!(msg.contains("formatted: dynamic detail 123"));
}

// A pointer-returning `extern "C"` entry point built exactly like the real
// ones: its whole body runs inside `ffi_guard`. Driving it into a panic
// exercises the guard across the actual C ABI, not just the helper in
// isolation.
extern "C" fn panicking_entry_point(result: *mut CResult) -> *mut u8 {
    ffi_guard(result, ptr::null_mut(), || {
        // Stand in for an unexpected panic from deep in a dependency.
        let v: Vec<u8> = Vec::new();
        ptr::null_mut::<u8>().wrapping_add(v[0] as usize)
    })
}

#[test]
fn test_ffi_guard_catches_panic_through_extern_c_entry_point() {
    let mut result = unwritten_result();
    // Invoke through the C ABI exactly as a C/Go/Java caller would.
    let entry: extern "C" fn(*mut CResult) -> *mut u8 = panicking_entry_point;
    let out = entry(&mut result as *mut CResult);
    assert!(out.is_null());
    let (success, is_retryable, msg) = drain_result(&mut result);
    assert!(!success);
    assert!(!is_retryable);
    assert!(msg.contains("Rust panic caught at FFI boundary"));
}

// Guard-coverage check: every `#[no_mangle] pub extern "C"` entry point must
// run its body through `ffi_guard`. Scanning the source (rather than the live
// symbols) is what lets this fail when a *new* entry point is added later
// without the guard — the regression the panic tests above can't catch on
// their own. A module gaining entry points must be added to `modules` below.
#[test]
fn test_every_extern_c_entry_point_is_guarded() {
    let modules = [
        ("sdk.rs", include_str!("sdk.rs")),
        ("stream.rs", include_str!("stream.rs")),
        ("multiplexed.rs", include_str!("multiplexed.rs")),
        ("builder.rs", include_str!("builder.rs")),
        ("proto_schema.rs", include_str!("proto_schema.rs")),
        ("arrow.rs", include_str!("arrow.rs")),
        ("common.rs", include_str!("common.rs")),
    ];
    // Entry points whose body builds a `#[repr(C)]` struct from compile-time
    // constants, does nothing, or is a pure allocator that only copies bytes
    // and allocates — no panic-capable operation, so the guard is
    // intentionally omitted (documented at each definition).
    let allowed_unguarded = [
        "zerobus_get_default_config",
        "zerobus_arrow_get_default_config",
        "zerobus_sdk_set_use_tls",
        "zerobus_alloc_header_array",
        "zerobus_alloc_cstring",
        "zerobus_alloc_retryable_error_message",
    ];

    let mut offenders = Vec::new();
    for (module, src) in modules {
        // Each chunk after the marker spans one entry point's text up to the
        // next one (or EOF), so a guard call cannot leak across functions.
        for chunk in src.split("pub extern \"C\" fn ").skip(1) {
            let name: String = chunk
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            if allowed_unguarded.contains(&name.as_str()) {
                continue;
            }
            if !chunk.contains("ffi_guard(") {
                offenders.push(format!("{module}::{name}"));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "these `extern \"C\"` entry points don't run their body through \
             ffi_guard (wrap them, or add to allowed_unguarded if intentionally \
             panic-free): {offenders:?}"
    );
}

// Encode `record_json` against `table_json`, asserting the encode fails
// cleanly (non-retryable, output pointers cleared) and returning the error.
fn encode_expecting_error(table_json: &CString, record_json: &str) -> String {
    let mut build = unwritten_result();
    let schema = zerobus_proto_schema_from_uc_json(table_json.as_ptr(), &mut build as *mut CResult);
    assert!(!schema.is_null(), "schema build failed");

    let record = CString::new(record_json).unwrap();
    let mut out_data: *mut u8 = ptr::null_mut();
    let mut out_len: usize = 0;
    let mut enc = presumed_success_result();
    let ok = zerobus_proto_schema_encode_json(
        schema,
        record.as_ptr(),
        &mut out_data as *mut *mut u8,
        &mut out_len as *mut usize,
        &mut enc as *mut CResult,
    );
    assert!(!ok, "expected encode to fail");
    assert!(!enc.success);
    assert!(
        !enc.is_retryable,
        "a missing required field is a caller error"
    );
    assert!(out_data.is_null(), "no buffer should be allocated on error");
    assert_eq!(out_len, 0, "length must be cleared on error");
    assert!(!enc.error_message.is_null());
    let msg = unsafe { CStr::from_ptr(enc.error_message) }
        .to_string_lossy()
        .into_owned();
    zerobus_free_error_message(enc.error_message);
    zerobus_proto_schema_free(schema);
    msg
}

#[test]
fn test_proto_schema_encode_missing_required_field_in_struct_errors() {
    // `addr.zip` is non-nullable; a record that supplies `addr` but omits
    // `zip` must fail locally rather than encode bytes the server rejects.
    let table = CString::new(
            r#"{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {"name": "k", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0},
                    {"name": "addr", "type_name": "STRUCT", "type_text": "struct", "nullable": false, "position": 1,
                     "type_json": "{\"type\":\"struct\",\"fields\":[{\"name\":\"zip\",\"type\":\"integer\",\"nullable\":false,\"metadata\":{}},{\"name\":\"city\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}"}
                ]
            }"#,
        )
        .unwrap();
    let msg = encode_expecting_error(&table, r#"{"k": 1, "addr": {"city": "boston"}}"#);
    assert!(
        msg.contains("addr.zip"),
        "error should name the nested path, got: {msg}"
    );
}

#[test]
fn test_proto_schema_encode_missing_required_field_in_array_struct_errors() {
    // Each ARRAY<STRUCT> element is validated independently: element [1]
    // omits the required `id` while element [0] is complete.
    let table = CString::new(
            r#"{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {"name": "k", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0},
                    {"name": "items", "type_name": "ARRAY", "type_text": "array", "nullable": true, "position": 1,
                     "type_json": "{\"type\":\"array\",\"elementType\":{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}},{\"name\":\"label\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]},\"containsNull\":false}"}
                ]
            }"#,
        )
        .unwrap();
    let msg = encode_expecting_error(&table, r#"{"k": 1, "items": [{"id": 5}, {"label": "x"}]}"#);
    assert!(
        msg.contains("items[1].id"),
        "error should name the element path, got: {msg}"
    );
}

#[test]
fn test_proto_schema_encode_missing_required_field_in_map_value_errors() {
    // MAP<K, STRUCT> values are validated: the value at key `work` omits the
    // required `v` while the value at `home` is complete.
    let table = CString::new(
            r#"{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {"name": "k", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0},
                    {"name": "lookup", "type_name": "MAP", "type_text": "map", "nullable": true, "position": 1,
                     "type_json": "{\"type\":\"map\",\"keyType\":\"string\",\"valueType\":{\"type\":\"struct\",\"fields\":[{\"name\":\"v\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}}]},\"valueContainsNull\":false}"}
                ]
            }"#,
        )
        .unwrap();
    let msg = encode_expecting_error(
        &table,
        r#"{"k": 1, "lookup": {"home": {"v": 2}, "work": {}}}"#,
    );
    assert!(
        msg.contains("lookup[work].v"),
        "error should name the map-value path, got: {msg}"
    );
}

#[test]
fn test_proto_schema_encode_nested_required_fields_present_succeeds() {
    // With all nested required fields present, the record is accepted and
    // the nested values round-trip.
    let table = CString::new(
            r#"{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {"name": "k", "type_name": "BIGINT", "type_text": "bigint", "nullable": false, "position": 0},
                    {"name": "addr", "type_name": "STRUCT", "type_text": "struct", "nullable": false, "position": 1,
                     "type_json": "{\"type\":\"struct\",\"fields\":[{\"name\":\"zip\",\"type\":\"integer\",\"nullable\":false,\"metadata\":{}}]}"},
                    {"name": "items", "type_name": "ARRAY", "type_text": "array", "nullable": true, "position": 2,
                     "type_json": "{\"type\":\"array\",\"elementType\":{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}}]},\"containsNull\":false}"},
                    {"name": "lookup", "type_name": "MAP", "type_text": "map", "nullable": true, "position": 3,
                     "type_json": "{\"type\":\"map\",\"keyType\":\"string\",\"valueType\":{\"type\":\"struct\",\"fields\":[{\"name\":\"v\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}}]},\"valueContainsNull\":false}"}
                ]
            }"#,
        )
        .unwrap();
    let decoded = encode_and_decode(
        &table,
        r#"{"k": 1, "addr": {"zip": 90210}, "items": [{"id": 7}], "lookup": {"home": {"v": 3}}}"#,
    );
    let addr = decoded.get_field_by_name("addr").unwrap();
    assert_eq!(
        addr.as_message()
            .unwrap()
            .get_field_by_name("zip")
            .unwrap()
            .as_i32(),
        Some(90210)
    );
}

#[test]
fn test_proto_schema_encode_missing_required_field_deeply_nested_errors() {
    // The walk recurses to arbitrary depth: a required field three levels
    // down (`addr.geo.lat`) and one through an array element's nested struct
    // (`items[0].inner.id`) must both be reported.
    let table = CString::new(
            r#"{
                "name": "t", "catalog_name": "c", "schema_name": "s",
                "columns": [
                    {"name": "addr", "type_name": "STRUCT", "type_text": "struct", "nullable": false, "position": 0,
                     "type_json": "{\"type\":\"struct\",\"fields\":[{\"name\":\"geo\",\"type\":{\"type\":\"struct\",\"fields\":[{\"name\":\"lat\",\"type\":\"double\",\"nullable\":false,\"metadata\":{}}]},\"nullable\":false,\"metadata\":{}}]}"},
                    {"name": "items", "type_name": "ARRAY", "type_text": "array", "nullable": true, "position": 1,
                     "type_json": "{\"type\":\"array\",\"elementType\":{\"type\":\"struct\",\"fields\":[{\"name\":\"inner\",\"type\":{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}}]},\"nullable\":false,\"metadata\":{}}]},\"containsNull\":false}"}
                ]
            }"#,
        )
        .unwrap();
    let msg = encode_expecting_error(&table, r#"{"addr": {"geo": {}}, "items": [{"inner": {}}]}"#);
    assert!(
        msg.contains("addr.geo.lat"),
        "should report the 3-level-deep path, got: {msg}"
    );
    assert!(
        msg.contains("items[0].inner.id"),
        "should report the path through an array element's nested struct, got: {msg}"
    );
}

#[test]
fn record_bytes_accepts_a_null_pointer_for_an_empty_record() {
    let empty = unsafe { crate::common::record_bytes(std::ptr::null(), 0) };
    assert!(empty.is_empty());
    let data = [1u8, 2, 3];
    let bytes = unsafe { crate::common::record_bytes(data.as_ptr(), data.len()) };
    assert_eq!(bytes, &data);
}

mod multiplexed_pat_auth {
    use super::*;
    use crate::{
        zerobus_sdk_create_multiplexed_stream, zerobus_sdk_create_multiplexed_stream_async,
        CStreamAuth, CStreamAuthKind, CZerobusMultiplexedStream,
    };
    use std::ffi::c_void;
    use std::sync::atomic::{AtomicUsize, Ordering};

    extern "C" fn outcome(
        mux: *mut CZerobusMultiplexedStream,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        let sender = unsafe { Box::from_raw(user_data as *mut mpsc::Sender<CreateStreamOutcome>) };
        let result = unsafe { &*result };
        let message = if result.error_message.is_null() {
            String::new()
        } else {
            unsafe { CStr::from_ptr(result.error_message) }
                .to_string_lossy()
                .into_owned()
        };
        let _ = sender.send((mux.is_null(), result.success, result.is_retryable, message));
    }

    extern "C" fn free_count(user_data: *mut c_void) {
        let count = unsafe { &*(user_data as *const AtomicUsize) };
        count.fetch_add(1, Ordering::SeqCst);
    }

    #[cfg(feature = "pat-auth")]
    extern "C" fn headers(_: *mut c_void) -> CHeaders {
        CHeaders {
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
        }
    }

    fn auth(token: *const std::os::raw::c_char, count: &AtomicUsize) -> CStreamAuth {
        CStreamAuth {
            struct_size: std::mem::size_of::<CStreamAuth>(),
            kind: CStreamAuthKind(3),
            headers_callback: None,
            user_data: count as *const _ as *mut c_void,
            free_user_data: Some(free_count),
            client_id: ptr::null(),
            client_secret: ptr::null(),
            token,
        }
    }

    // No workspace URL: PAT does not use one. The closed port provides a
    // bounded, retryable error when valid credentials reach the transport.
    fn sdk() -> *mut crate::CZerobusSdk {
        let endpoint = CString::new("http://127.0.0.1:1").unwrap();
        let builder = zerobus_sdk_builder_new();
        zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        zerobus_sdk_builder_disable_tls(builder);
        let mut result = unwritten_result();
        let sdk = zerobus_sdk_builder_build(builder, &mut result);
        assert!(result.success && !sdk.is_null());
        sdk
    }

    // Returns the sync error, or the scheduling/callback error for async.
    fn create(
        sdk: *mut crate::CZerobusSdk,
        auth: &CStreamAuth,
        asynchronous: bool,
    ) -> (bool, bool, String) {
        let table = CString::new("main.default.events").unwrap();
        let mut opts = zerobus_get_default_config();
        opts.record_type = 2;
        opts.recovery = false;
        opts.recovery_timeout_ms = 2_000;
        let mut result = unwritten_result();
        if !asynchronous {
            let mux = zerobus_sdk_create_multiplexed_stream(
                sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                auth,
                1,
                &opts,
                None,
                None,
                ptr::null_mut(),
                None,
                &mut result,
            );
            assert!(mux.is_null());
            return drain_result(&mut result);
        }
        let (sender, receiver) = mpsc::channel::<CreateStreamOutcome>();
        let data = Box::into_raw(Box::new(sender)) as *mut c_void;
        let started = zerobus_sdk_create_multiplexed_stream_async(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            auth,
            1,
            &opts,
            None,
            None,
            ptr::null_mut(),
            None,
            outcome,
            data,
            &mut result,
        );
        if !started {
            drop(unsafe { Box::from_raw(data as *mut mpsc::Sender<CreateStreamOutcome>) });
            return drain_result(&mut result);
        }
        assert!(result.success);
        let (null, success, retryable, message) = receiver
            .recv_timeout(Duration::from_secs(10))
            .expect("mux create callback");
        assert!(null);
        (success, retryable, message)
    }

    #[cfg(not(feature = "pat-auth"))]
    #[test]
    fn rejects_pat_without_feature() {
        let sdk = sdk();
        let token = CString::new("test-token").unwrap();
        let count = AtomicUsize::new(0);
        for asynchronous in [false, true] {
            let (success, retryable, message) =
                create(sdk, &auth(token.as_ptr(), &count), asynchronous);
            assert!(!success && !retryable);
            assert_eq!(
                message,
                "Invalid argument: CStreamAuthKind_PAT requires the pat-auth feature."
            );
        }
        assert_eq!(count.load(Ordering::SeqCst), 2);
        zerobus_sdk_free(sdk);
    }

    #[cfg(feature = "pat-auth")]
    #[test]
    fn pat_rejects_null_empty_and_unused_fields() {
        let sdk = sdk();
        let token = CString::new("test-token").unwrap();
        let count = AtomicUsize::new(0);
        for asynchronous in [false, true] {
            type Row = (&'static str, fn(&mut CStreamAuth), &'static str);
            let rows: [Row; 5] = [
                ("token=NULL", |a| a.token = ptr::null(), "Invalid argument: Null pointer passed."),
                ("token=empty", |a| a.token = c"".as_ptr(), "Invalid argument: personal access token must not be empty."),
                ("headers_callback", |a| a.headers_callback = Some(headers), "Invalid argument: CStreamAuth headers_callback, client_id and client_secret must be NULL for CStreamAuthKind_PAT."),
                ("client_id", |a| a.client_id = a.token, "Invalid argument: CStreamAuth headers_callback, client_id and client_secret must be NULL for CStreamAuthKind_PAT."),
                ("client_secret", |a| a.client_secret = a.token, "Invalid argument: CStreamAuth headers_callback, client_id and client_secret must be NULL for CStreamAuthKind_PAT."),
            ];
            for (field, edit, expected) in rows {
                let mut a = auth(token.as_ptr(), &count);
                edit(&mut a);
                let (success, retryable, message) = create(sdk, &a, asynchronous);
                assert!(!success && !retryable, "{field} {asynchronous}: {message}");
                assert_eq!(message, expected);
            }
        }
        assert_eq!(count.load(Ordering::SeqCst), 10);
        zerobus_sdk_free(sdk);
    }

    #[cfg(feature = "pat-auth")]
    #[test]
    fn pat_reaches_transport_without_workspace_url() {
        let sdk = sdk();
        let token = CString::new("test-token").unwrap();
        let count = AtomicUsize::new(0);
        for asynchronous in [false, true] {
            let (success, retryable, message) =
                create(sdk, &auth(token.as_ptr(), &count), asynchronous);
            assert!(!success && retryable, "{message}");
            assert!(!message.contains("test-token"));
        }
        assert_eq!(count.load(Ordering::SeqCst), 2);
        zerobus_sdk_free(sdk);
    }

    #[cfg(feature = "pat-auth")]
    #[test]
    fn copies_token_before_releasing_user_data() {
        struct OwnedToken {
            token: [u8; 11],
            frees: usize,
        }
        extern "C" fn spoil_token(user_data: *mut c_void) {
            let owned = unsafe { &mut *(user_data as *mut OwnedToken) };
            owned.token[0] = 0;
            owned.frees += 1;
        }
        // The core gets the token, although the free hook spoils the source.
        let count = AtomicUsize::new(0);
        let mut owned = OwnedToken {
            token: *b"test-token\0",
            frees: 0,
        };
        let mut a = auth(owned.token.as_ptr().cast(), &count);
        a.user_data = (&mut owned as *mut OwnedToken).cast();
        a.free_user_data = Some(spoil_token);
        match unsafe { crate::common::take_stream_auth(&a) } {
            Ok(crate::stream::StreamCreateAuth::PersonalAccessToken { token }) => {
                assert_eq!(token, "test-token")
            }
            _ => panic!("expected a personal access token"),
        }
        assert_eq!((owned.frees, owned.token[0]), (1, 0));

        let sdk = sdk();
        for asynchronous in [false, true] {
            let count = AtomicUsize::new(0);
            let mut owned = OwnedToken {
                token: *b"test-token\0",
                frees: 0,
            };
            let mut a = auth(owned.token.as_ptr().cast(), &count);
            a.user_data = (&mut owned as *mut OwnedToken).cast();
            a.free_user_data = Some(spoil_token);
            let (success, retryable, message) = create(sdk, &a, asynchronous);
            // Without a copy before the free callback, validation sees an empty token.
            assert!(!success && retryable, "{message}");
            assert_eq!(owned.frees, 1);
            assert_eq!(owned.token[0], 0);
        }
        zerobus_sdk_free(sdk);
    }
}

mod callback_scope_tests {
    use crate::common::{CallbackAckCallback, FfiCallbackScope, RUNTIME};
    use crate::federated::CallbackIdpTokenSupplier;
    use crate::multiplexed::invoke_create_mux_async_callback;
    use crate::stream::{
        invoke_bool_async_callback, invoke_create_stream_async_callback,
        invoke_offset_async_callback, invoke_record_array_async_callback,
    };
    use crate::*;
    use databricks_zerobus_ingest_sdk::{AckCallback, HeadersProvider};
    use std::ffi::{c_void, CStr};
    use std::ptr::{null, null_mut};
    use std::sync::atomic::{AtomicUsize, Ordering};

    const ERROR: &str = "Synchronous stream create calls and blocking multiplexed stream calls (ingest, wait_for_message_id, flush, close, get_unacked_records) cannot be called from an FFI callback: callbacks may run on runtime threads that must not block. Use the _async calls where they exist, or hand the work to another thread.";

    fn result() -> CResult {
        CResult {
            success: true,
            error_message: null_mut(),
            is_retryable: true,
        }
    }
    fn matches_error(r: &mut CResult) -> bool {
        let ok = !r.success
            && !r.is_retryable
            && !r.error_message.is_null()
            && unsafe { CStr::from_ptr(r.error_message) }.to_bytes() == ERROR.as_bytes();
        zerobus_free_error_message(r.error_message);
        ok
    }
    fn probe(data: *mut c_void) {
        let count = unsafe { &*(data as *const AtomicUsize) };
        let mut r = result();
        let p = zerobus_sdk_create_stream(
            null_mut(),
            null(),
            null(),
            0,
            null(),
            null(),
            null(),
            &mut r,
        );
        if p.is_null() && matches_error(&mut r) {
            count.fetch_add(1, Ordering::SeqCst);
        }
        let mut r = result();
        let ok = !zerobus_multiplexed_stream_flush(null_mut(), &mut r);
        if ok && matches_error(&mut r) {
            count.fetch_add(1, Ordering::SeqCst);
        }
    }
    extern "C" fn ack(_: i64, d: *mut c_void) {
        probe(d);
    }
    extern "C" fn ack_error(_: i64, _: *const std::ffi::c_char, d: *mut c_void) {
        probe(d);
    }
    extern "C" fn headers(d: *mut c_void) -> CHeaders {
        probe(d);
        CHeaders {
            headers: null_mut(),
            count: 0,
            error_message: null_mut(),
        }
    }
    extern "C" fn token(d: *mut c_void) -> CIdpToken {
        probe(d);
        CIdpToken {
            token: null_mut(),
            error_message: null_mut(),
            is_retryable: false,
        }
    }
    extern "C" fn free(d: *mut c_void) {
        unsafe { &*(d as *const AtomicUsize) }.fetch_add(1, Ordering::SeqCst);
    }
    extern "C" fn create(_: *mut CZerobusStream, _: *const CResult, d: *mut c_void) {
        probe(d);
    }
    extern "C" fn create_mux(_: *mut CZerobusMultiplexedStream, _: *const CResult, d: *mut c_void) {
        probe(d);
    }
    extern "C" fn offset(_: i64, _: *const CResult, d: *mut c_void) {
        probe(d);
    }
    extern "C" fn boolean(_: bool, _: *const CResult, d: *mut c_void) {
        probe(d);
    }
    extern "C" fn records(a: CRecordArray, _: *const CResult, d: *mut c_void) {
        zerobus_free_record_array(a);
        probe(d);
    }

    fn check_bridge(run: impl FnOnce(*mut c_void)) {
        let count = AtomicUsize::new(0);
        let d = &count as *const AtomicUsize as *mut c_void;
        RUNTIME.block_on(async { run(d) });
        assert_eq!(count.load(Ordering::SeqCst), 2);
        let mut r = result();
        zerobus_multiplexed_stream_flush(null_mut(), &mut r);
        assert!(!matches_error(&mut r), "scope must be restored");
    }

    #[test]
    fn ack_success_scope() {
        check_bridge(|d| CallbackAckCallback::new(Some(ack), None, d).on_ack(1));
    }
    #[test]
    fn ack_error_scope() {
        check_bridge(|d| CallbackAckCallback::new(None, Some(ack_error), d).on_error(1, "error"));
    }
    #[test]
    fn headers_scope() {
        let count = AtomicUsize::new(0);
        let d = &count as *const AtomicUsize as *mut c_void;
        let provider = CallbackHeadersProvider::new(headers, d, None);
        RUNTIME.block_on(provider.get_headers()).unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert!(!crate::common::blocking_call_in_ffi_callback(null_mut()));
    }

    fn check_unscoped(run: impl FnOnce(*mut c_void)) {
        let count = AtomicUsize::new(0);
        let d = &count as *const AtomicUsize as *mut c_void;
        RUNTIME.block_on(async { run(d) });
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(!crate::common::blocking_call_in_ffi_callback(null_mut()));
    }
    fn probe_unscoped(d: *mut c_void) {
        if !crate::common::blocking_call_in_ffi_callback(null_mut()) {
            unsafe { &*(d as *const AtomicUsize) }.fetch_add(1, Ordering::SeqCst);
        }
    }
    extern "C" fn unscoped_token(d: *mut c_void) -> CIdpToken {
        probe_unscoped(d);
        CIdpToken {
            token: null_mut(),
            error_message: null_mut(),
            is_retryable: false,
        }
    }
    #[test]
    fn federated_supplier_is_unscoped() {
        check_unscoped(|d| {
            let supplier = CallbackIdpTokenSupplier::new(unscoped_token, d, None);
            let _ = supplier.get_token();
        });
    }
    #[test]
    fn stream_create_completion_scope() {
        check_bridge(|d| invoke_create_stream_async_callback(create, null_mut(), result(), d));
    }
    #[test]
    fn mux_create_completion_scope() {
        check_bridge(|d| invoke_create_mux_async_callback(create_mux, null_mut(), result(), d));
    }
    #[test]
    fn offset_completion_scope() {
        check_bridge(|d| invoke_offset_async_callback(offset, 0, result(), d));
    }
    #[test]
    fn bool_completion_scope() {
        check_bridge(|d| invoke_bool_async_callback(boolean, false, result(), d));
    }
    #[test]
    fn records_completion_scope() {
        check_bridge(|d| {
            invoke_record_array_async_callback(
                records,
                CRecordArray {
                    records: null_mut(),
                    len: 0,
                },
                result(),
                d,
            );
        });
    }
    extern "C" fn unscoped_free(d: *mut c_void) {
        probe_unscoped(d);
    }
    #[test]
    fn user_data_free_is_unscoped() {
        check_unscoped(|d| crate::common::release_user_data(d, Some(unscoped_free), "test"));
    }
    #[test]
    fn federated_free_is_unscoped() {
        check_unscoped(|d| {
            drop(CallbackIdpTokenSupplier::new(
                unscoped_token,
                d,
                Some(unscoped_free),
            ))
        });
    }

    struct Scheduled {
        count: AtomicUsize,
        done: std::sync::mpsc::Sender<usize>,
    }
    fn scheduled_probe(d: *mut c_void) {
        let state = unsafe { Box::from_raw(d as *mut Scheduled) };
        probe((&state.count as *const AtomicUsize).cast_mut().cast());
        let _ = state.done.send(state.count.load(Ordering::SeqCst));
    }
    extern "C" fn scheduled_create(_: *mut CZerobusStream, _: *const CResult, d: *mut c_void) {
        scheduled_probe(d);
    }
    extern "C" fn scheduled_mux_create(
        _: *mut CZerobusMultiplexedStream,
        _: *const CResult,
        d: *mut c_void,
    ) {
        scheduled_probe(d);
    }
    #[test]
    fn scheduled_create_callbacks_reject_blocking_calls() {
        use std::ffi::CString;
        use std::time::Duration;
        let sdk = super::build_unreachable_sdk();
        let table = CString::new("catalog.schema.table").unwrap();
        let id = CString::new("id").unwrap();
        let secret = CString::new("secret").unwrap();
        for multiplexed in [false, true] {
            let (tx, rx) = std::sync::mpsc::channel();
            let d = Box::into_raw(Box::new(Scheduled {
                count: AtomicUsize::new(0),
                done: tx,
            }))
            .cast();
            let mut r = result();
            let started = if multiplexed {
                let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
                auth.struct_size = std::mem::size_of::<CStreamAuth>();
                auth.kind = CStreamAuthKind::OAUTH;
                auth.client_id = id.as_ptr();
                auth.client_secret = secret.as_ptr();
                zerobus_sdk_create_multiplexed_stream_async(
                    sdk,
                    table.as_ptr(),
                    null(),
                    0,
                    &auth,
                    0,
                    null(),
                    None,
                    None,
                    null_mut(),
                    None,
                    scheduled_mux_create,
                    d,
                    &mut r,
                )
            } else {
                zerobus_sdk_create_stream_async(
                    sdk,
                    table.as_ptr(),
                    null(),
                    0,
                    id.as_ptr(),
                    secret.as_ptr(),
                    null(),
                    scheduled_create,
                    d,
                    &mut r,
                )
            };
            assert!(started && r.success);
            assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 2);
        }
        zerobus_sdk_free(sdk);
    }

    #[test]
    fn synchronous_creates_reject_callback_and_free_owned_data() {
        let count = AtomicUsize::new(0);
        let d = &count as *const AtomicUsize as *mut c_void;
        let _scope = FfiCallbackScope::enter();
        macro_rules! check {
            ($call:expr) => {{
                let mut r = result();
                let p = $call(&mut r);
                assert!(p.is_null());
                assert!(matches_error(&mut r));
            }};
        }
        check!(|r| zerobus_sdk_create_stream(
            null_mut(),
            null(),
            null(),
            0,
            null(),
            null(),
            null(),
            r
        ));
        check!(|r| zerobus_sdk_recreate_stream(null_mut(), null_mut(), r));
        #[cfg(feature = "pat-auth")]
        check!(|r| zerobus_sdk_create_stream_with_pat(
            null_mut(),
            null(),
            null(),
            0,
            null(),
            null(),
            r
        ));
        check!(|r| zerobus_sdk_create_stream_with_headers_provider(
            null_mut(),
            null(),
            null(),
            0,
            headers,
            d,
            Some(free),
            null(),
            r
        ));
        check!(|r| zerobus_sdk_create_stream_with_federated_token(
            null_mut(),
            null(),
            null(),
            0,
            token,
            d,
            Some(free),
            null(),
            null(),
            null(),
            r
        ));
        check!(|r| zerobus_sdk_create_arrow_stream(
            null_mut(),
            null(),
            null(),
            0,
            null(),
            null(),
            null(),
            r
        ));
        check!(|r| zerobus_sdk_create_arrow_stream_with_headers_provider(
            null_mut(),
            null(),
            null(),
            0,
            headers,
            d,
            Some(free),
            null(),
            r
        ));
        check!(|r| zerobus_sdk_create_arrow_stream_with_federated_token(
            null_mut(),
            null(),
            null(),
            0,
            token,
            d,
            Some(free),
            null(),
            null(),
            null(),
            r
        ));
        assert_eq!(count.load(Ordering::SeqCst), 4);
        #[cfg(feature = "eos")]
        {
            check!(|r| zerobus_sdk_create_persistent_stream(
                null_mut(),
                null(),
                null(),
                0,
                null(),
                null(),
                null(),
                null(),
                r
            ));
            check!(
                |r| zerobus_sdk_create_persistent_stream_with_headers_provider(
                    null_mut(),
                    null(),
                    null(),
                    0,
                    headers,
                    d,
                    Some(free),
                    null(),
                    null(),
                    r
                )
            );
            assert_eq!(count.load(Ordering::SeqCst), 5);
        }
        // Each auth is valid, so the callback error is the one reported.
        let id = c"id";
        let kinds = [
            CStreamAuthKind::OAUTH,
            CStreamAuthKind::HEADERS_PROVIDER,
            #[cfg(feature = "pat-auth")]
            CStreamAuthKind(3),
        ];
        for kind in kinds {
            let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
            auth.struct_size = std::mem::size_of::<CStreamAuth>();
            auth.kind = kind;
            auth.user_data = d;
            auth.free_user_data = Some(free);
            match kind {
                CStreamAuthKind::OAUTH => {
                    auth.client_id = id.as_ptr();
                    auth.client_secret = id.as_ptr();
                }
                CStreamAuthKind::HEADERS_PROVIDER => auth.headers_callback = Some(headers),
                _ => auth.token = id.as_ptr(),
            }
            let before = count.load(Ordering::SeqCst);
            check!(|r| zerobus_sdk_create_multiplexed_stream(
                null_mut(),
                null(),
                null(),
                0,
                &auth,
                1,
                null(),
                None,
                None,
                d,
                Some(free),
                r
            ));
            assert_eq!(count.load(Ordering::SeqCst), before + 2);
        }
    }

    #[test]
    fn invalid_mux_auth_error_comes_before_callback_error() {
        let ack_count = AtomicUsize::new(0);
        let auth_count = AtomicUsize::new(0);
        let ack_data = &ack_count as *const AtomicUsize as *mut c_void;
        let auth_data = &auth_count as *const AtomicUsize as *mut c_void;
        let _scope = FfiCallbackScope::enter();
        for readable in [false, true] {
            let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
            if readable {
                auth.struct_size = std::mem::size_of::<CStreamAuth>();
                auth.kind = CStreamAuthKind::OAUTH;
                // client_id is NULL, so credential validation fails.
            }
            auth.user_data = auth_data;
            auth.free_user_data = Some(free);
            let mut r = result();
            let mux = zerobus_sdk_create_multiplexed_stream(
                null_mut(),
                null(),
                null(),
                0,
                &auth,
                1,
                null(),
                None,
                None,
                ack_data,
                Some(free),
                &mut r,
            );
            assert!(mux.is_null());
            assert!(!r.success && !r.is_retryable && !r.error_message.is_null());
            let message = unsafe { CStr::from_ptr(r.error_message) }
                .to_string_lossy()
                .into_owned();
            zerobus_free_error_message(r.error_message);
            let expected = if readable {
                "Null pointer passed"
            } else {
                "CStreamAuth struct_size is too small"
            };
            assert!(
                message.contains(expected),
                "unexpected auth error: {message}"
            );
            assert_ne!(message, ERROR);
            assert_eq!(
                ack_count.load(Ordering::SeqCst),
                if readable { 2 } else { 1 }
            );
            assert_eq!(auth_count.load(Ordering::SeqCst), usize::from(readable));
        }
    }

    #[test]
    fn nested_callback_scope_restores_previous_state() {
        use crate::common::blocking_call_in_ffi_callback;
        let outer = FfiCallbackScope::enter();
        {
            let _inner = FfiCallbackScope::enter();
            assert!(blocking_call_in_ffi_callback(null_mut()));
        }
        assert!(blocking_call_in_ffi_callback(null_mut()));
        drop(outer);
        assert!(!blocking_call_in_ffi_callback(null_mut()));
    }
}
