use crate::arrow::{
    c_stream_stat, default_arrow_stream_configuration_options, encode_off_runtime,
    invoke_batch_array_async_callback, read_arrow_stream_configuration_options, spawn_arrow,
    spawn_arrow_bool, spawn_arrow_offset, ArrowStreamHandle,
    ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE,
};
use crate::common::{
    default_stream_configuration_options, read_stream_configuration_options, CHEADERS_MIN_SIZE,
    STREAM_CONFIGURATION_OPTIONS_FIELDS_END, STREAM_CONFIGURATION_OPTIONS_MIN_SIZE,
};
use crate::{
    c_record_type, encoded_records_to_c_array, ffi_guard, intern_header_key,
    stream::spawn_arrow_create, validate_sdk_ptr, validate_stream_ptr, write_invalid_argument,
    write_success_result, zerobus_alloc_binary_header_value, zerobus_alloc_cstring,
    zerobus_alloc_retryable_error_message, zerobus_arrow_get_default_config,
    zerobus_arrow_stream_close_async, zerobus_arrow_stream_flush_async,
    zerobus_arrow_stream_ingest_batch_async, zerobus_arrow_stream_wait_for_offset_async,
    zerobus_ffi_abi_version, zerobus_ffi_features, zerobus_ffi_struct_size, zerobus_ffi_version,
    zerobus_free_error_message, zerobus_free_headers, zerobus_free_record_array,
    zerobus_get_default_config, zerobus_sdk_builder_application_name, zerobus_sdk_builder_build,
    zerobus_sdk_builder_connection_per_stream, zerobus_sdk_builder_disable_tls,
    zerobus_sdk_builder_endpoint, zerobus_sdk_builder_free, zerobus_sdk_builder_new,
    zerobus_sdk_builder_producer_id, zerobus_sdk_builder_sdk_identifier,
    zerobus_sdk_builder_token_cache_enabled, zerobus_sdk_builder_token_refresh_buffer_ms,
    zerobus_sdk_builder_unity_catalog_url, zerobus_sdk_create_arrow_stream,
    zerobus_sdk_create_arrow_stream_with_headers_provider, zerobus_sdk_create_stream,
    zerobus_sdk_create_stream_async, zerobus_sdk_create_stream_with_headers_provider_async,
    zerobus_sdk_free, zerobus_sdk_recreate_arrow_stream, zerobus_sdk_recreate_arrow_stream_async,
    zerobus_sdk_recreate_arrow_stream_with_copy, zerobus_sdk_recreate_arrow_stream_with_copy_async,
    zerobus_sdk_recreate_stream, zerobus_sdk_recreate_stream_async, zerobus_stream_close_async,
    zerobus_stream_flush_async, zerobus_stream_free, zerobus_stream_get_unacked_records_async,
    zerobus_stream_ingest_json_record_async, zerobus_stream_ingest_json_records_async,
    zerobus_stream_ingest_proto_record_async, zerobus_stream_ingest_proto_records_async,
    zerobus_stream_wait_for_offset_async, CArrowBatchArray, CArrowStream,
    CArrowStreamConfigurationOptions, CHeader, CHeaders, CIdpToken, CReconnectReason, CRecord,
    CRecordArray, CRecordType, CResult, CStreamAuth, CStreamConfigurationOptions, CStreamStat,
    CStreamStatCallback, CStreamStatKind, CZerobusToken, CallbackHeadersProvider, ZerobusError,
    ZEROBUS_ERROR_INVALID_ARGUMENT, ZEROBUS_ERROR_INVALID_POINTER, ZEROBUS_ERROR_INVALID_STATE,
    ZEROBUS_ERROR_PANIC, ZEROBUS_FEATURE_AVRO, ZEROBUS_FEATURE_EOS, ZEROBUS_FEATURE_PAT_AUTH,
    ZEROBUS_FFI_ABI_VERSION, ZEROBUS_STRUCT_ARROW_BATCH_ARRAY,
    ZEROBUS_STRUCT_ARROW_STREAM_CONFIGURATION_OPTIONS, ZEROBUS_STRUCT_HEADER,
    ZEROBUS_STRUCT_HEADERS, ZEROBUS_STRUCT_IDP_TOKEN, ZEROBUS_STRUCT_LOG_RECORD,
    ZEROBUS_STRUCT_RECORD, ZEROBUS_STRUCT_RECORD_ARRAY, ZEROBUS_STRUCT_RESULT,
    ZEROBUS_STRUCT_STREAM_AUTH, ZEROBUS_STRUCT_STREAM_CONFIGURATION_OPTIONS,
    ZEROBUS_STRUCT_STREAM_STAT, ZEROBUS_STRUCT_TOKEN,
};
use crate::{
    ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD, ZEROBUS_ARROW_COMPRESSION_LZ4_FRAME,
    ZEROBUS_ARROW_COMPRESSION_NONE, ZEROBUS_ARROW_COMPRESSION_ZSTD, ZEROBUS_ARROW_DICTIONARY_DELTA,
    ZEROBUS_ARROW_DICTIONARY_HYDRATE, ZEROBUS_ARROW_DICTIONARY_RESEND, ZEROBUS_RECORD_TYPE_JSON,
    ZEROBUS_RECORD_TYPE_PROTO,
};
use databricks_zerobus_ingest_sdk::{
    BatchStats, EncodedRecord, HeadersProvider, ReconnectReason, StreamStat, ZerobusArrowStream,
    ZerobusResult,
};
use std::ffi::{CStr, CString};
use std::ptr;
use std::sync::{mpsc, Arc};
use std::time::Duration;

#[test]
fn create_retries_defaults_and_zeroed_configs_are_unset() {
    let grpc = default_stream_configuration_options();
    let arrow = default_arrow_stream_configuration_options();
    assert!(!grpc.has_create_retries);
    assert!(!arrow.has_create_retries);
    // These C structs contain only zero-valid scalars, nullable pointers and callbacks.
    let zero_grpc: crate::CStreamConfigurationOptions = unsafe { std::mem::zeroed() };
    let zero_arrow: crate::CArrowStreamConfigurationOptions = unsafe { std::mem::zeroed() };
    assert_eq!(
        crate::common::optional_create_retries(
            zero_grpc.has_create_retries,
            zero_grpc.create_retries
        ),
        None
    );
    assert_eq!(
        crate::common::optional_create_retries(
            zero_arrow.has_create_retries,
            zero_arrow.create_retries
        ),
        None
    );
    for value in [0, 3] {
        assert_eq!(
            crate::common::optional_create_retries(true, value),
            Some(value)
        );
        assert_eq!(crate::common::optional_create_retries(false, value), None);
    }
}

// Bind before spawning the server so tests don't need a startup sleep.
fn start_ffi_mock_server() -> (
    Arc<zerobus_test_support::grpc::MockZerobusServer>,
    String,
    tokio::task::JoinHandle<()>,
) {
    use zerobus_test_support::databricks::zerobus::zerobus_server::ZerobusServer;
    use zerobus_test_support::grpc::MockZerobusServer;

    crate::common::RUNTIME.block_on(async {
        let server = Arc::new(MockZerobusServer::new());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let service = ZerobusServer::from_arc(Arc::clone(&server));
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        (server, url, task)
    })
}

#[test]
fn create_retries_reaches_grpc_builder() {
    use zerobus_test_support::grpc::MockResponse;
    let default_attempts = default_stream_configuration_options().recovery_retries as usize + 1;
    for (recovery, setting, expected_attempts) in [
        (true, None, default_attempts),
        (true, Some(0), 1),
        (true, Some(3), 4),
        (false, None, 1),
        (false, Some(3), 4),
    ] {
        let (server, url, server_task) = start_ffi_mock_server();
        crate::common::RUNTIME.block_on(
            server.inject_responses(
                "catalog.schema.table",
                (0..=expected_attempts)
                    .map(|_| MockResponse::Error {
                        status: tonic::Status::unavailable("refused open"),
                        delay_ms: 0,
                    })
                    .collect(),
            ),
        );
        let endpoint = CString::new(url).unwrap();
        let builder = zerobus_sdk_builder_new();
        zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        zerobus_sdk_builder_disable_tls(builder);
        let mut build_result = CResult::success();
        let sdk = zerobus_sdk_builder_build(builder, &mut build_result);
        assert!(build_result.success);
        let mut opts = default_stream_configuration_options();
        opts.record_type = 2;
        opts.recovery = recovery;
        opts.recovery_backoff_ms = 0;
        opts.has_create_retries = setting.is_some();
        opts.create_retries = setting.unwrap_or(0);
        let table = CString::new("catalog.schema.table").unwrap();
        let mut result = CResult::success();
        let stream = zerobus_sdk_create_stream_with_headers_provider(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            Some(empty_headers),
            ptr::null_mut(),
            None,
            &opts,
            &mut result,
        );
        assert!(stream.is_null());
        assert!(!result.success);
        zerobus_free_error_message(result.error_message);
        let attempts = crate::common::RUNTIME
            .block_on(server.get_create_requests())
            .len();
        zerobus_sdk_free(sdk);
        server_task.abort();
        assert_eq!(
            attempts, expected_attempts,
            "recovery {recovery}, setting {setting:?}"
        );
    }
}

#[test]
fn create_retries_reaches_headers_auth_grpc_builder() {
    use zerobus_test_support::grpc::MockResponse;

    let (server, url, server_task) = start_ffi_mock_server();
    crate::common::RUNTIME.block_on(
        server.inject_responses(
            "catalog.schema.table",
            (0..8)
                .map(|_| MockResponse::Error {
                    status: tonic::Status::unavailable("refused auth-based open"),
                    delay_ms: 0,
                })
                .collect(),
        ),
    );
    let endpoint = CString::new(url).unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
    zerobus_sdk_builder_disable_tls(builder);
    let mut result = CResult::success();
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(result.success && !sdk.is_null());

    let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
    auth.struct_size = std::mem::size_of::<CStreamAuth>();
    auth.kind = crate::CStreamAuthKind::HEADERS_PROVIDER;
    auth.headers_callback = Some(empty_headers);
    let mut options = default_stream_configuration_options();
    options.record_type = 2;
    options.recovery = false;
    options.recovery_backoff_ms = 0;
    options.has_create_retries = true;
    options.create_retries = 2;
    let table = CString::new("catalog.schema.table").unwrap();
    let stream = crate::zerobus_sdk_create_stream_with_auth(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        &auth,
        &options,
        &mut result,
    );
    assert!(stream.is_null() && !result.success);
    zerobus_free_error_message(result.error_message);
    let attempts = crate::common::RUNTIME
        .block_on(server.get_create_requests())
        .len();
    zerobus_sdk_free(sdk);
    server_task.abort();
    assert_eq!(attempts, 3);
}

#[test]
fn federated_create_retries_cover_legacy_and_auth_based_entry_points() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counts(AtomicUsize);
    extern "C" fn temporary_idp_error(user_data: *mut std::ffi::c_void, out: *mut CIdpToken) {
        let counts = unsafe { &*user_data.cast::<Counts>() };
        counts.0.fetch_add(1, Ordering::SeqCst);
        let message = b"temporary IdP failure";
        unsafe {
            out.write(CIdpToken {
                struct_size: std::mem::size_of::<CIdpToken>(),
                token: ptr::null_mut(),
                error_message: zerobus_alloc_retryable_error_message(
                    message.as_ptr(),
                    message.len(),
                ),
                is_retryable: true,
                reserved0: [0; 7],
            });
        }
    }

    for auth_based in [false, true] {
        let counts: &'static Counts = Box::leak(Box::new(Counts(AtomicUsize::new(0))));
        let endpoint = CString::new("http://127.0.0.1:1").unwrap();
        let builder = zerobus_sdk_builder_new();
        zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        zerobus_sdk_builder_disable_tls(builder);
        let mut result = CResult::success();
        let sdk = zerobus_sdk_builder_build(builder, &mut result);
        assert!(result.success && !sdk.is_null());
        let table = CString::new("catalog.schema.table").unwrap();
        let cache_identity = CString::new("test-federated-create-retries").unwrap();
        let mut options = default_stream_configuration_options();
        options.record_type = 2;
        options.recovery = false;
        options.recovery_backoff_ms = 0;
        options.has_create_retries = true;
        options.create_retries = 2;
        let user_data = (counts as *const Counts).cast_mut().cast();
        let stream = if auth_based {
            let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
            auth.struct_size = std::mem::size_of::<CStreamAuth>();
            auth.kind = crate::CStreamAuthKind::FEDERATED;
            auth.idp_token_callback = Some(temporary_idp_error);
            auth.user_data = user_data;
            auth.cache_identity = cache_identity.as_ptr();
            crate::zerobus_sdk_create_stream_with_auth(
                sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                &auth,
                &options,
                &mut result,
            )
        } else {
            crate::zerobus_sdk_create_stream_with_federated_token(
                sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                Some(temporary_idp_error),
                user_data,
                None,
                ptr::null(),
                cache_identity.as_ptr(),
                &options,
                &mut result,
            )
        };
        assert!(stream.is_null() && !result.success);
        assert!(result.is_retryable);
        zerobus_free_error_message(result.error_message);
        zerobus_sdk_free(sdk);
        assert_eq!(
            counts.0.load(Ordering::SeqCst),
            3,
            "auth_based={auth_based}"
        );
    }
}

/// Persistent `build()` and `resume()` forward `create_retries` to the core.
///
/// Requests are counted at the server: each persistent open RPC is one attempt.
#[cfg(feature = "eos")]
mod persistent_create_retries {
    use super::{default_config, empty_headers};
    use crate::{
        zerobus_free_error_message, zerobus_sdk_builder_build, zerobus_sdk_builder_disable_tls,
        zerobus_sdk_builder_endpoint, zerobus_sdk_builder_new,
        zerobus_sdk_create_persistent_stream_with_headers_provider, zerobus_sdk_free, CResult,
    };
    use std::ffi::CString;
    use std::pin::Pin;
    use std::ptr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio_stream::Stream;
    use tonic::{Request, Response, Status, Streaming};
    use zerobus_test_support::databricks::zerobus::zerobus_server::{Zerobus, ZerobusServer};
    use zerobus_test_support::databricks::zerobus::{
        EphemeralStreamRequest, EphemeralStreamResponse, InsertRecordsRequest,
        InsertRecordsResponse, PersistentStreamRequest, PersistentStreamResponse,
        RetireStreamRequest, RetireStreamResponse,
    };

    /// Counts persistent open RPCs and refuses each one with a retryable status.
    struct RefusingOpenServer {
        persistent_opens: AtomicUsize,
    }

    #[tonic::async_trait]
    impl Zerobus for RefusingOpenServer {
        type EphemeralStreamStream =
            Pin<Box<dyn Stream<Item = Result<EphemeralStreamResponse, Status>> + Send>>;
        type PersistentStreamStream =
            Pin<Box<dyn Stream<Item = Result<PersistentStreamResponse, Status>> + Send>>;

        async fn ephemeral_stream(
            &self,
            _request: Request<Streaming<EphemeralStreamRequest>>,
        ) -> Result<Response<Self::EphemeralStreamStream>, Status> {
            Err(Status::unimplemented(
                "not used by persistent create_retries tests",
            ))
        }

        async fn persistent_stream(
            &self,
            _request: Request<Streaming<PersistentStreamRequest>>,
        ) -> Result<Response<Self::PersistentStreamStream>, Status> {
            self.persistent_opens.fetch_add(1, Ordering::SeqCst);
            Err(Status::unavailable("refused persistent open"))
        }

        async fn retire_stream(
            &self,
            _request: Request<RetireStreamRequest>,
        ) -> Result<Response<RetireStreamResponse>, Status> {
            Err(Status::unimplemented(
                "not used by persistent create_retries tests",
            ))
        }

        async fn insert_records(
            &self,
            _request: Request<InsertRecordsRequest>,
        ) -> Result<Response<InsertRecordsResponse>, Status> {
            Err(Status::unimplemented(
                "not used by persistent create_retries tests",
            ))
        }
    }

    fn start_refusing_server() -> (Arc<RefusingOpenServer>, String, tokio::task::JoinHandle<()>) {
        crate::common::RUNTIME.block_on(async {
            let server = Arc::new(RefusingOpenServer {
                persistent_opens: AtomicUsize::new(0),
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let service = ZerobusServer::from_arc(Arc::clone(&server));
            let task = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(service)
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
            (server, url, task)
        })
    }

    /// Opens a persistent stream (or resumes one) against a refusing server and
    /// returns how many open requests reached it.
    fn persistent_open_attempts(create_retries: Option<u32>, resume: bool) -> usize {
        let (server, url, server_task) = start_refusing_server();
        let endpoint = CString::new(url).unwrap();
        let builder = zerobus_sdk_builder_new();
        zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        zerobus_sdk_builder_disable_tls(builder);
        let mut result = CResult::success();
        let sdk = zerobus_sdk_builder_build(builder, &mut result);
        assert!(result.success);

        let mut opts = default_config();
        assert!(opts.recovery);
        assert!(opts.recovery_retries > 0);
        opts.record_type = 2;
        opts.recovery_backoff_ms = 0;
        opts.has_create_retries = create_retries.is_some();
        opts.create_retries = create_retries.unwrap_or(0);
        let table = CString::new("catalog.schema.table").unwrap();
        let resume_id = CString::new("persistent_stream_to_resume").unwrap();
        let resume_ptr = if resume {
            resume_id.as_ptr()
        } else {
            ptr::null()
        };
        let mut result = CResult::success();
        let stream = zerobus_sdk_create_persistent_stream_with_headers_provider(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            Some(empty_headers),
            ptr::null_mut(),
            None,
            resume_ptr,
            &opts,
            &mut result,
        );
        assert!(stream.is_null());
        assert!(!result.success);
        zerobus_free_error_message(result.error_message);
        let attempts = server.persistent_opens.load(Ordering::SeqCst);
        zerobus_sdk_free(sdk);
        server_task.abort();
        attempts
    }

    #[test]
    fn persistent_build_and_resume_use_create_retries() {
        let default_attempts = super::default_config().recovery_retries as usize + 1;
        for (create_retries, expected_attempts) in
            [(None, default_attempts), (Some(0), 1), (Some(2), 3)]
        {
            for resume in [false, true] {
                assert_eq!(
                    persistent_open_attempts(create_retries, resume),
                    expected_attempts,
                    "resume {resume}, create_retries {create_retries:?}"
                );
            }
        }
    }

    fn persistent_auth_open_attempts(resume: bool) -> usize {
        let (server, url, server_task) = start_refusing_server();
        let endpoint = CString::new(url).unwrap();
        let builder = zerobus_sdk_builder_new();
        zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        zerobus_sdk_builder_disable_tls(builder);
        let mut result = CResult::success();
        let sdk = zerobus_sdk_builder_build(builder, &mut result);
        assert!(result.success && !sdk.is_null());

        let mut auth: crate::CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<crate::CStreamAuth>();
        auth.kind = crate::CStreamAuthKind::HEADERS_PROVIDER;
        auth.headers_callback = Some(empty_headers);
        let mut options = default_config();
        options.record_type = 2;
        options.recovery_backoff_ms = 0;
        options.has_create_retries = true;
        options.create_retries = 2;
        let table = CString::new("catalog.schema.table").unwrap();
        let resume_id = CString::new("persistent_stream_to_resume").unwrap();
        let resume_ptr = if resume {
            resume_id.as_ptr()
        } else {
            ptr::null()
        };
        let stream = crate::zerobus_sdk_create_persistent_stream_with_auth(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            &auth,
            resume_ptr,
            &options,
            &mut result,
        );
        assert!(stream.is_null() && !result.success);
        zerobus_free_error_message(result.error_message);
        let attempts = server.persistent_opens.load(Ordering::SeqCst);
        zerobus_sdk_free(sdk);
        server_task.abort();
        attempts
    }

    #[test]
    fn persistent_auth_create_and_resume_use_create_retries() {
        for resume in [false, true] {
            assert_eq!(persistent_auth_open_attempts(resume), 3, "resume {resume}");
        }
    }
}

#[test]
fn temporary_headers_provider_failures_use_first_open_retry_budget() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counts {
        calls: AtomicUsize,
        frees: AtomicUsize,
    }
    extern "C" fn temporary_error(user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        let counts = unsafe { &*user_data.cast::<Counts>() };
        counts.calls.fetch_add(1, Ordering::SeqCst);
        let message = b"temporary headers failure";
        unsafe {
            out.write(CHeaders {
                struct_size: std::mem::size_of::<CHeaders>(),
                headers: ptr::null_mut(),
                count: 0,
                error_message: zerobus_alloc_retryable_error_message(
                    message.as_ptr(),
                    message.len(),
                ),
            });
        }
    }
    extern "C" fn free_counts(user_data: *mut std::ffi::c_void) {
        let counts = unsafe { &*user_data.cast::<Counts>() };
        counts.frees.fetch_add(1, Ordering::SeqCst);
    }

    for (recovery, setting, expected_attempts) in [
        (true, None, 3),
        (true, Some(0), 1),
        (true, Some(1), 2),
        (false, None, 1),
        (false, Some(2), 3),
    ] {
        let (_server, url, server_task) = start_ffi_mock_server();
        let endpoint = CString::new(url).unwrap();
        let builder = zerobus_sdk_builder_new();
        zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        zerobus_sdk_builder_disable_tls(builder);
        let mut result = CResult::success();
        let sdk = zerobus_sdk_builder_build(builder, &mut result);
        assert!(result.success);
        // Leaked on purpose: the provider can be dropped on an SDK thread after
        // the create call returns, so the callbacks must never see freed memory.
        let counts: &'static Counts = Box::leak(Box::new(Counts {
            calls: AtomicUsize::new(0),
            frees: AtomicUsize::new(0),
        }));
        let mut opts = default_stream_configuration_options();
        opts.record_type = 2;
        opts.recovery = recovery;
        opts.recovery_retries = 2;
        opts.recovery_backoff_ms = 0;
        opts.has_create_retries = setting.is_some();
        opts.create_retries = setting.unwrap_or(0);
        let table = CString::new("catalog.schema.table").unwrap();
        let stream = zerobus_sdk_create_stream_with_headers_provider(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            Some(temporary_error),
            (counts as *const Counts).cast_mut().cast(),
            Some(free_counts),
            &opts,
            &mut result,
        );
        assert!(stream.is_null());
        assert!(!result.success);
        assert!(result.is_retryable);
        zerobus_free_error_message(result.error_message);
        zerobus_sdk_free(sdk);
        server_task.abort();
        assert_eq!(
            counts.calls.load(Ordering::SeqCst),
            expected_attempts,
            "recovery {recovery}, setting {setting:?}"
        );
        // `free_user_data` may run on an internal SDK thread once the last
        // holder of the provider goes away, so wait for it, with a deadline.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while counts.frees.load(Ordering::SeqCst) == 0 && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert_eq!(
            counts.frees.load(Ordering::SeqCst),
            1,
            "free_user_data must run exactly once (recovery {recovery}, setting {setting:?})"
        );
    }
}

// A headers callback still running at the attempt timeout fails the create
// with a retryable error. The retry waits for that callback instead of
// starting a second one, and `free_user_data` runs only after it returns.
#[test]
fn create_times_out_while_headers_callback_runs() {
    let (_server, url, server_task) = start_ffi_mock_server();
    let endpoint = CString::new(url).unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
    zerobus_sdk_builder_disable_tls(builder);
    let mut result = CResult::success();
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(result.success);

    let state = SlowHeadersCallback::leaked();
    let mut opts = default_stream_configuration_options();
    opts.record_type = 2;
    opts.recovery_timeout_ms = 200;
    opts.recovery_backoff_ms = 0;
    opts.has_create_retries = true;
    opts.create_retries = 1;
    let table = CString::new("catalog.schema.table").unwrap();
    let stream = zerobus_sdk_create_stream_with_headers_provider(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        Some(slow_headers_callback),
        state.user_data(),
        Some(count_slow_headers_free),
        &opts,
        &mut result,
    );
    assert!(stream.is_null());
    assert!(!result.success);
    assert!(result.is_retryable);
    assert_eq!(
        (result.error_code, result.grpc_code),
        (crate::ZEROBUS_ERROR_CREATE_STREAM, 4) // gRPC DEADLINE_EXCEEDED
    );
    zerobus_free_error_message(result.error_message);
    // The blocking pool may start the callback late on a loaded runner, so wait
    // for it. The held guard keeps a second call from starting before release.
    wait_for_slow_headers(&state.calls, 1);
    assert!(!state.overlapped.load(AtomicOrdering::SeqCst));
    assert_eq!(state.freed.load(AtomicOrdering::SeqCst), 0);

    state.release.store(true, AtomicOrdering::SeqCst);
    zerobus_sdk_free(sdk);
    server_task.abort();
    wait_for_slow_headers(&state.freed, 1);
    assert!(state.released_in_callback.load(AtomicOrdering::SeqCst));
}

#[test]
fn recreate_stream_uses_saved_create_retries() {
    use zerobus_test_support::grpc::MockResponse;

    let (server, url, server_task) = start_ffi_mock_server();
    let endpoint = CString::new(url).unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
    zerobus_sdk_builder_disable_tls(builder);
    let mut result = CResult::success();
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(result.success);
    assert!(!sdk.is_null());

    let mut opts = default_stream_configuration_options();
    assert!(opts.recovery);
    assert!(opts.recovery_retries > 0);
    opts.record_type = 2;
    opts.recovery_backoff_ms = 0;
    opts.has_create_retries = true;
    opts.create_retries = 0;
    let table = CString::new("catalog.schema.table").unwrap();
    let stream = zerobus_sdk_create_stream_with_headers_provider(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        Some(empty_headers),
        ptr::null_mut(),
        None,
        &opts,
        &mut result,
    );
    assert!(result.success);
    assert!(!stream.is_null());
    assert!(crate::zerobus_stream_close(stream, &mut result));
    assert!(result.success);

    let before = crate::common::RUNTIME
        .block_on(server.get_create_requests())
        .len();
    assert_eq!(before, 1);
    crate::common::RUNTIME.block_on(
        server.inject_responses(
            "catalog.schema.table",
            (0..=opts.recovery_retries + 1)
                .map(|_| MockResponse::Error {
                    status: tonic::Status::unavailable("refused reopen"),
                    delay_ms: 0,
                })
                .collect(),
        ),
    );
    let recreated = crate::zerobus_sdk_recreate_stream(sdk, stream, &mut result);
    assert!(recreated.is_null());
    assert!(!result.success);
    assert!(result.is_retryable);
    zerobus_free_error_message(result.error_message);
    let after = crate::common::RUNTIME
        .block_on(server.get_create_requests())
        .len();
    crate::zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    server_task.abort();
    assert_eq!(
        after - before,
        1,
        "recreate must use the saved zero retry limit"
    );
}

#[test]
fn recreate_stream_rejects_recreating_same_source_twice() {
    let (server, url, server_task) = start_ffi_mock_server();
    let endpoint = CString::new(url).unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
    zerobus_sdk_builder_disable_tls(builder);
    let mut result = CResult::success();
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(result.success);
    assert!(!sdk.is_null());

    let mut opts = default_stream_configuration_options();
    opts.record_type = 2;
    opts.recovery_backoff_ms = 0;
    let table = CString::new("catalog.schema.table").unwrap();
    let stream = zerobus_sdk_create_stream_with_headers_provider(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        Some(empty_headers),
        ptr::null_mut(),
        None,
        &opts,
        &mut result,
    );
    assert!(result.success);
    assert!(!stream.is_null());
    assert!(crate::zerobus_stream_close(stream, &mut result));
    assert!(result.success);

    let recreated = crate::zerobus_sdk_recreate_stream(sdk, stream, &mut result);
    assert!(!recreated.is_null());
    assert!(result.success);

    let second_recreated = crate::zerobus_sdk_recreate_stream(sdk, stream, &mut result);
    assert!(second_recreated.is_null());
    assert!(!result.success);
    assert_eq!(result.error_code, crate::ZEROBUS_ERROR_INVALID_STATE);
    assert!(!result.is_retryable);
    assert!(!result.error_message.is_null());
    let message = unsafe { CStr::from_ptr(result.error_message) }
        .to_string_lossy()
        .into_owned();
    assert!(message.contains("already recreated"), "{message}");
    zerobus_free_error_message(result.error_message);

    assert!(crate::zerobus_stream_close(recreated, &mut result));
    assert!(result.success);
    crate::zerobus_stream_free(recreated);
    crate::zerobus_stream_free(stream);
    zerobus_sdk_free(sdk);
    server_task.abort();
    let creates = crate::common::RUNTIME
        .block_on(server.get_create_requests())
        .len();
    assert_eq!(creates, 2, "the rejected recreate must not open a stream");
}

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
fn test_write_invalid_argument() {
    let mut result = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
    };

    write_invalid_argument(&mut result as *mut CResult, "Test error", true);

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
        ..unwritten_result()
    };

    write_success_result(&mut result as *mut CResult);

    assert!(result.success);
    assert!(result.error_message.is_null());
    assert!(!result.is_retryable);
}

#[test]
fn test_write_invalid_argument_with_null_pointer() {
    // Should not panic when result pointer is null
    write_invalid_argument(ptr::null_mut(), "Test error", false);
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

/// Returns the default stream options from `zerobus_get_default_config`.
pub(crate) fn default_config() -> CStreamConfigurationOptions {
    let mut config = CStreamConfigurationOptions {
        struct_size: std::mem::size_of::<CStreamConfigurationOptions>(),
        ..unsafe { std::mem::zeroed() }
    };
    assert!(zerobus_get_default_config(&mut config));
    config
}

/// IPC stream bytes for a one-field (`id: Int64`) schema, so an Arrow create
/// gets past schema parsing.
pub(crate) fn one_field_schema_ipc_bytes() -> Vec<u8> {
    let field = arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false);
    let schema = arrow_schema::Schema::new(vec![field]);
    let mut bytes = Vec::new();
    arrow_ipc::writer::StreamWriter::try_new(&mut bytes, &schema)
        .unwrap()
        .finish()
        .unwrap();
    bytes
}

fn invalid_argument_message(result: ZerobusResult<impl Sized>) -> String {
    match result {
        Err(ZerobusError::InvalidArgument(message)) => message,
        Err(other) => panic!("expected InvalidArgument, got {other:?}"),
        Ok(_) => panic!("expected InvalidArgument, got Ok"),
    }
}

#[test]
fn test_c_record_type_mapping() {
    assert_eq!(c_record_type(1).unwrap(), CRecordType::Proto);
    assert_eq!(c_record_type(2).unwrap(), CRecordType::Json);
    invalid_argument_message(c_record_type(0));
    invalid_argument_message(c_record_type(4));
}

#[test]
fn test_c_record_type_unknown_value_rejected() {
    let message = invalid_argument_message(c_record_type(999));
    assert!(message.contains("999"), "{message}");
    assert!(
        message.contains("ZEROBUS_RECORD_TYPE_PROTO (1)"),
        "{message}"
    );
    assert!(
        message.contains("ZEROBUS_RECORD_TYPE_JSON (2)"),
        "{message}"
    );
}

/// One byte past the 4096-byte `struct_size` cap. Every byte is initialized,
/// so no test reads struct padding.
const OPTIONS_BUFFER_SIZE: usize = 4097;

/// Initialized caller-side bytes for both configuration layouts and a larger tail.
#[repr(C, align(8))]
struct OptionsBuffer<T>([u8; OPTIONS_BUFFER_SIZE], std::marker::PhantomData<T>);

impl<T> OptionsBuffer<T> {
    fn new(struct_size: usize, fill: u8) -> Self {
        assert!(std::mem::size_of::<T>() + 16 <= OPTIONS_BUFFER_SIZE);
        assert!(std::mem::align_of::<T>() <= 8);
        assert!(struct_size <= OPTIONS_BUFFER_SIZE);
        let mut buf = OptionsBuffer([fill; OPTIONS_BUFFER_SIZE], std::marker::PhantomData);
        buf.0[..std::mem::size_of::<usize>()].copy_from_slice(&struct_size.to_ne_bytes());
        buf
    }

    fn set<V>(&mut self, offset: usize, value: V) {
        assert!(offset + std::mem::size_of::<V>() <= self.0.len());
        unsafe { ptr::write_unaligned(self.0.as_mut_ptr().add(offset).cast::<V>(), value) };
    }

    fn as_options(&mut self) -> *mut T {
        self.0.as_mut_ptr().cast()
    }
}

#[test]
fn test_stream_options_fields_end_is_full_size() {
    assert_eq!(
        STREAM_CONFIGURATION_OPTIONS_FIELDS_END,
        std::mem::size_of::<CStreamConfigurationOptions>()
    );
}

#[test]
fn test_read_stream_options_exact_size_accepted() {
    let mut options = default_config();
    options.max_inflight_requests = 42;
    options.record_type = ZEROBUS_RECORD_TYPE_JSON;
    options.has_max_ingest_payload_bytes = true;
    options.max_ingest_payload_bytes = 654_321;
    let read = unsafe { read_stream_configuration_options(&options) }
        .unwrap()
        .unwrap();
    assert_eq!(read.max_inflight_requests, 42);
    assert_eq!(read.record_type, ZEROBUS_RECORD_TYPE_JSON);
    assert!(read.has_max_ingest_payload_bytes);
    assert_eq!(read.max_ingest_payload_bytes, 654_321);
    assert!(!read.has_create_retries);
    assert_eq!(read.create_retries, 0);
}

#[test]
fn test_read_stream_options_older_header_defaults_create_retries() {
    let older_size = std::mem::offset_of!(CStreamConfigurationOptions, has_create_retries);
    let mut options = default_config();
    options.struct_size = older_size;
    options.has_offset_id_seed = true;
    options.offset_id_seed = 5;
    // Bytes beyond the caller's old sizeof must not override the defaults.
    options.has_create_retries = true;
    options.create_retries = 17;
    let read = unsafe { read_stream_configuration_options(&options) }
        .unwrap()
        .unwrap();
    assert_eq!(read.offset_id_seed(), Some(5));
    assert!(!read.has_create_retries);
    assert_eq!(read.create_retries, 0);
}

#[test]
fn test_read_stream_options_partial_create_retries_keeps_default_value() {
    let has = std::mem::offset_of!(CStreamConfigurationOptions, has_create_retries);
    let retries = std::mem::offset_of!(CStreamConfigurationOptions, create_retries);
    for size in (has + 1)..(retries + std::mem::size_of::<u32>()) {
        let mut buf = OptionsBuffer::<CStreamConfigurationOptions>::new(size, 0);
        buf.set(has, 1_u8);
        for offset in retries..size {
            buf.set(offset, 0xff_u8);
        }
        let read = unsafe { read_stream_configuration_options(buf.as_options()) }
            .unwrap()
            .unwrap();
        assert!(!read.has_create_retries, "size {size}");
        assert_eq!(read.create_retries, 0, "size {size}");
    }
}

#[test]
fn test_stream_create_retries_fields_append_without_tail_padding() {
    let previous_size = std::mem::offset_of!(CStreamConfigurationOptions, offset_id_seed)
        + std::mem::size_of::<i64>();
    assert_eq!(
        std::mem::offset_of!(CStreamConfigurationOptions, has_create_retries),
        previous_size
    );
    assert_eq!(
        std::mem::offset_of!(CStreamConfigurationOptions, create_retries),
        previous_size + 4
    );
    assert_eq!(
        STREAM_CONFIGURATION_OPTIONS_FIELDS_END,
        std::mem::size_of::<CStreamConfigurationOptions>()
    );
    #[cfg(target_pointer_width = "64")]
    assert_eq!(std::mem::size_of::<CStreamConfigurationOptions>(), 168);
}

#[test]
fn test_read_stream_options_min_size_gets_payload_defaults() {
    let mut buf =
        OptionsBuffer::<CStreamConfigurationOptions>::new(STREAM_CONFIGURATION_OPTIONS_MIN_SIZE, 0);
    buf.set(
        std::mem::offset_of!(CStreamConfigurationOptions, max_inflight_requests),
        7u64,
    );
    buf.set(
        std::mem::offset_of!(CStreamConfigurationOptions, has_max_ingest_payload_bytes),
        1u8,
    );
    buf.set(
        std::mem::offset_of!(CStreamConfigurationOptions, has_offset_id_seed),
        1u8,
    );
    let read = unsafe { read_stream_configuration_options(buf.as_options()) }
        .unwrap()
        .unwrap();
    assert_eq!(read.max_inflight_requests, 7);
    assert!(
        !read.has_max_ingest_payload_bytes,
        "a field past struct_size keeps the default"
    );
    assert_eq!(
        read.offset_id_seed(),
        None,
        "a seed flag past struct_size keeps the default"
    );
    assert_eq!(
        read.max_ingest_payload_bytes,
        databricks_zerobus_ingest_sdk::stream_options::defaults::MAX_INGEST_PAYLOAD_BYTES as u64
    );
    assert_eq!(
        read.max_ingest_payload_bytes_usize().unwrap(),
        None,
        "an unset limit must keep the core default"
    );
}

#[test]
fn test_read_sized_struct_does_not_validate_bool_at_size_boundary() {
    // Use u8 so the invalid byte cannot become a Rust bool.
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct Bytes {
        struct_size: usize,
        flag: u8,
    }

    let size = std::mem::offset_of!(Bytes, flag);
    let input = Bytes {
        struct_size: size,
        flag: 2,
    };
    let defaults = Bytes {
        struct_size: 0,
        flag: 0,
    };
    let read = unsafe {
        crate::common::read_sized_struct(&input, size, defaults, "Bytes", &[(size, "flag")])
    }
    .unwrap();
    assert_eq!(read.flag, 0);
}

#[test]
fn test_stream_max_ingest_payload_bytes_presence_uses_default_or_value() {
    let mut options = default_config();
    assert_eq!(options.max_ingest_payload_bytes_usize().unwrap(), None);
    options.has_max_ingest_payload_bytes = true;
    options.max_ingest_payload_bytes = 12_345;
    assert_eq!(
        options.max_ingest_payload_bytes_usize().unwrap(),
        Some(12_345)
    );
}

#[test]
fn test_stream_max_ingest_payload_bytes_zero_rejected() {
    let mut options = default_config();
    options.has_max_ingest_payload_bytes = true;
    options.max_ingest_payload_bytes = 0;
    let message = invalid_argument_message(options.max_ingest_payload_bytes_usize());
    assert!(
        message.contains("max_ingest_payload_bytes must be at least 1"),
        "{message}"
    );
    assert!(
        !ZerobusError::InvalidArgument(message).is_retryable(),
        "a zero payload limit must be permanent"
    );
}

#[test]
fn test_read_stream_options_null_means_defaults() {
    assert!(unsafe { read_stream_configuration_options(ptr::null()) }
        .unwrap()
        .is_none());
}

#[test]
fn test_read_stream_options_older_smaller_layout_rejected() {
    let size = STREAM_CONFIGURATION_OPTIONS_MIN_SIZE;
    for given in [0, std::mem::size_of::<usize>(), size - 8] {
        let mut options = default_config();
        options.struct_size = given;
        let message =
            invalid_argument_message(unsafe { read_stream_configuration_options(&options) });
        assert!(
            message.contains(&format!("struct_size is {given}; the minimum is {size}")),
            "{message}"
        );
    }
}

#[test]
fn test_read_stream_options_above_max_size_rejected() {
    let mut accepted = OptionsBuffer::new(4096, 0);
    assert!(unsafe { read_stream_configuration_options(accepted.as_options()) }.is_ok());

    let mut rejected = OptionsBuffer::new(4097, 0);
    let message = invalid_argument_message(unsafe {
        read_stream_configuration_options(rejected.as_options())
    });
    assert_eq!(
        message,
        "CStreamConfigurationOptions.struct_size is 4097; the maximum is 4096"
    );
}

#[test]
fn test_read_stream_options_larger_with_zero_tail_accepted() {
    let size = std::mem::size_of::<CStreamConfigurationOptions>();
    let mut buf = OptionsBuffer::<CStreamConfigurationOptions>::new(size + 16, 0);
    buf.set(
        std::mem::offset_of!(CStreamConfigurationOptions, max_inflight_requests),
        7u64,
    );
    let read = unsafe { read_stream_configuration_options(buf.as_options()) }
        .unwrap()
        .unwrap();
    assert_eq!(read.max_inflight_requests, 7);
}

#[test]
fn test_read_stream_options_larger_with_nonzero_tail_rejected() {
    let size = std::mem::size_of::<CStreamConfigurationOptions>();
    let mut buf = OptionsBuffer::<CStreamConfigurationOptions>::new(size + 16, 0);
    buf.0[size + 9] = 1;
    let message =
        invalid_argument_message(unsafe { read_stream_configuration_options(buf.as_options()) });
    assert!(
        message.contains(&format!("struct_size is {}", size + 16)),
        "{message}"
    );
    assert!(message.contains(&format!("{size} bytes")), "{message}");
}

#[test]
fn test_read_stream_options_bool_byte_above_one_rejected() {
    let size = std::mem::size_of::<CStreamConfigurationOptions>();
    for field in [
        "recovery",
        "has_stream_paused_max_wait_time_ms",
        "has_callback_max_wait_time_ms",
        "has_max_ingest_payload_bytes",
        "has_offset_id_seed",
        "has_create_retries",
    ] {
        let offset = match field {
            "recovery" => std::mem::offset_of!(CStreamConfigurationOptions, recovery),
            "has_stream_paused_max_wait_time_ms" => std::mem::offset_of!(
                CStreamConfigurationOptions,
                has_stream_paused_max_wait_time_ms
            ),
            "has_max_ingest_payload_bytes" => {
                std::mem::offset_of!(CStreamConfigurationOptions, has_max_ingest_payload_bytes)
            }
            "has_offset_id_seed" => {
                std::mem::offset_of!(CStreamConfigurationOptions, has_offset_id_seed)
            }
            "has_create_retries" => {
                std::mem::offset_of!(CStreamConfigurationOptions, has_create_retries)
            }
            _ => std::mem::offset_of!(CStreamConfigurationOptions, has_callback_max_wait_time_ms),
        };
        let mut buf = OptionsBuffer::<CStreamConfigurationOptions>::new(size, 0);
        buf.set(offset, 2u8);
        let message = invalid_argument_message(unsafe {
            read_stream_configuration_options(buf.as_options())
        });
        assert!(
            message.contains(&format!("CStreamConfigurationOptions.{field} is 2")),
            "{message}"
        );
        assert!(message.contains("expected 0 or 1"), "{message}");
    }
}

#[test]
fn test_create_stream_options_struct_size_zero_rejected() {
    extern "C" fn never_called(
        _stream: *mut crate::CZerobusStream,
        _result: *const CResult,
        _user_data: *mut std::ffi::c_void,
    ) {
        panic!("a rejected create must not schedule its callback");
    }

    let mut options = default_config();
    options.struct_size = 0;
    let table = CString::new("main.default.events").unwrap();
    let id = CString::new("client-id").unwrap();
    let sdk = build_unreachable_sdk();

    let mut sync_result = unwritten_result();
    let stream = zerobus_sdk_create_stream(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        id.as_ptr(),
        id.as_ptr(),
        &options,
        &mut sync_result,
    );
    assert!(stream.is_null());
    let mut async_result = unwritten_result();
    let scheduled = zerobus_sdk_create_stream_async(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        id.as_ptr(),
        id.as_ptr(),
        &options,
        Some(never_called),
        ptr::null_mut(),
        &mut async_result,
    );
    assert!(!scheduled);

    for result in [sync_result, async_result] {
        assert!(!result.success);
        assert!(!result.is_retryable);
        let message = unsafe { CStr::from_ptr(result.error_message) }
            .to_string_lossy()
            .into_owned();
        zerobus_free_error_message(result.error_message);
        assert!(
            message.contains("struct_size is 0; the minimum is"),
            "{message}"
        );
    }
    zerobus_sdk_free(sdk);
}

// A zero `max_inflight_requests` or `server_lack_of_ack_timeout_ms` can never
// work, so stream creation must fail with a non-retryable INVALID_ARGUMENT that
// names the field, before any connection.
#[test]
fn test_create_stream_rejects_zero_limits() {
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let id = CString::new("client-id").unwrap();
    for field in ["max_inflight_requests", "server_lack_of_ack_timeout_ms"] {
        let mut options = json_stream_config();
        match field {
            "max_inflight_requests" => options.max_inflight_requests = 0,
            _ => options.server_lack_of_ack_timeout_ms = 0,
        }
        let mut result = presumed_success_result();
        let stream = zerobus_sdk_create_stream(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            id.as_ptr(),
            id.as_ptr(),
            &options,
            &mut result,
        );
        assert!(stream.is_null(), "{field}");
        assert_eq!(
            result.error_code,
            crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
            "{field}"
        );
        let (success, retryable, message) = drain_result(&mut result);
        assert!(!success, "{field}");
        assert!(!retryable, "{message}");
        assert_eq!(
            message,
            format!("Invalid argument: {field} must be greater than 0."),
        );
    }
    zerobus_sdk_free(sdk);
}

// Arrow streams reject a zero `server_lack_of_ack_timeout_ms` the same way.
#[test]
fn test_create_arrow_stream_rejects_zero_ack_timeout() {
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let id = CString::new("client-id").unwrap();
    let schema_bytes = one_field_schema_ipc_bytes();
    let mut options = default_arrow_config();
    options.server_lack_of_ack_timeout_ms = 0;
    let mut result = presumed_success_result();
    let stream = zerobus_sdk_create_arrow_stream(
        sdk,
        table.as_ptr(),
        schema_bytes.as_ptr(),
        schema_bytes.len(),
        id.as_ptr(),
        id.as_ptr(),
        &options,
        &mut result,
    );
    assert!(stream.is_null());
    assert_eq!(result.error_code, crate::ZEROBUS_ERROR_INVALID_ARGUMENT);
    let (success, retryable, message) = drain_result(&mut result);
    assert!(!success);
    assert!(!retryable, "{message}");
    assert_eq!(
        message,
        "Invalid argument: server_lack_of_ack_timeout_ms must be greater than 0."
    );
    zerobus_sdk_free(sdk);
}

// A `max_inflight_requests` above the core crash bound must fail both create
// entry points with a non-retryable INVALID_ARGUMENT before any connection:
// a huge value panics the core (`Semaphore::new`) or exceeds what the landing
// zone can hold. The async entry point reports the same error through its
// callback.
#[test]
fn test_create_stream_rejects_max_inflight_requests_above_limit() {
    let limit: usize = databricks_zerobus_ingest_sdk::internal::MAX_INFLIGHT_REQUESTS_LIMIT;
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let id = CString::new("client-id").unwrap();
    let mut options = json_stream_config();
    options.max_inflight_requests = (limit + 1) as u64;
    let expected = format!(
        "Invalid argument: max_inflight_requests {} exceeds the maximum {limit}.",
        limit + 1
    );

    let mut sync_result = presumed_success_result();
    let stream = zerobus_sdk_create_stream(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        id.as_ptr(),
        id.as_ptr(),
        &options,
        &mut sync_result,
    );
    assert!(stream.is_null());
    assert_eq!(
        sync_result.error_code,
        crate::ZEROBUS_ERROR_INVALID_ARGUMENT
    );
    assert_eq!(sync_result.grpc_code, -1);
    let (success, retryable, message) = drain_result(&mut sync_result);
    assert!(!success);
    assert!(!retryable, "{message}");
    assert_eq!(message, expected, "{message}");

    let mut async_result = unwritten_result();
    let (user_data, receiver) = create_stream_outcome_channel();
    let started = zerobus_sdk_create_stream_async(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        id.as_ptr(),
        id.as_ptr(),
        &options,
        Some(send_create_stream_outcome),
        user_data,
        &mut async_result as *mut CResult,
    );
    assert_create_stream_scheduled(started, user_data, &async_result, "create_stream_async");
    let (stream_is_null, success, retryable, message, (_, error_code, grpc_code)) = receiver
        .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
        .expect("callback should be invoked");
    assert!(stream_is_null);
    assert!(!success);
    assert!(!retryable, "{message}");
    assert_eq!(error_code, crate::ZEROBUS_ERROR_INVALID_ARGUMENT);
    assert_eq!(grpc_code, -1);
    assert_eq!(message, expected, "{message}");

    zerobus_sdk_free(sdk);
}

// A panic inside the async create task must not leave the completion callback
// unsignaled: the panic guard catches it and reports a non-retryable
// ZEROBUS_ERROR_PANIC error result, so the callback runs exactly once. The
// create for the hook's table name panics inside the guarded future
// (`build_stream_from_parts`); no other test uses that name, so concurrent
// creates cannot trigger the hook. Covers the OAuth, `CStreamAuth`, personal
// access token, and headers-provider create entry points: each schedules its
// task through the same panic guard, and the headers-provider case also proves
// the FFI-owned provider is freed exactly once.
#[test]
fn test_create_stream_async_calls_back_on_task_panic() {
    fn assert_panic_outcome(outcome: CreateStreamOutcome, entry_point: &str) {
        let (stream_is_null, success, retryable, message, (_, error_code, grpc_code)) = outcome;
        assert!(stream_is_null, "{entry_point}");
        assert!(!success, "{entry_point}");
        assert!(!retryable, "{entry_point}");
        assert_eq!(error_code, crate::ZEROBUS_ERROR_PANIC, "{entry_point}");
        assert_eq!(grpc_code, -1, "{entry_point}");
        assert!(
            message.contains("test-injected async create panic"),
            "{entry_point}: {message}"
        );
    }

    // OAuth.
    {
        let sdk = build_unreachable_sdk();
        let table = CString::new("panic.test.create").unwrap();
        let id = CString::new("client-id").unwrap();
        let options = json_stream_config();
        let mut create_result = unwritten_result();
        let (user_data, receiver) = create_stream_outcome_channel();

        let started = zerobus_sdk_create_stream_async(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            id.as_ptr(),
            id.as_ptr(),
            &options,
            Some(send_create_stream_outcome),
            user_data,
            &mut create_result as *mut CResult,
        );
        assert_create_stream_scheduled(started, user_data, &create_result, "create_stream_async");

        assert_panic_outcome(
            receiver
                .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
                .expect("callback must run despite the create task panicking"),
            "create_stream_async",
        );

        zerobus_sdk_free(sdk);
    }

    // CStreamAuth (OAuth kind).
    {
        let sdk = build_unreachable_sdk();
        let table = CString::new("panic.test.create").unwrap();
        let id = CString::new("client-id").unwrap();
        let options = json_stream_config();
        let mut auth: crate::CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<crate::CStreamAuth>();
        auth.kind = crate::CStreamAuthKind::OAUTH;
        auth.client_id = id.as_ptr();
        auth.client_secret = id.as_ptr();
        let mut create_result = unwritten_result();
        let (user_data, receiver) = create_stream_outcome_channel();

        let started = crate::zerobus_sdk_create_stream_with_auth_async(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            &auth,
            &options,
            Some(send_create_stream_outcome),
            user_data,
            &mut create_result as *mut CResult,
        );
        assert_create_stream_scheduled(
            started,
            user_data,
            &create_result,
            "create_stream_with_auth_async",
        );

        assert_panic_outcome(
            receiver
                .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
                .expect("callback must run despite the create task panicking"),
            "create_stream_with_auth_async",
        );

        zerobus_sdk_free(sdk);
    }

    // Headers provider. The FFI owns the provider, so a panicked create must
    // still free it exactly once.
    {
        static FREE_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        extern "C" fn headers_callback(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
            unsafe {
                std::ptr::write(
                    out,
                    CHeaders {
                        struct_size: std::mem::size_of::<CHeaders>(),
                        headers: ptr::null_mut(),
                        count: 0,
                        error_message: ptr::null_mut(),
                    },
                )
            }
        }
        extern "C" fn free_user_data(_user_data: *mut std::ffi::c_void) {
            FREE_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }

        let sdk = build_unreachable_sdk();
        let table = CString::new("panic.test.create").unwrap();
        let options = json_stream_config();
        let mut create_result = unwritten_result();
        let (user_data, receiver) = create_stream_outcome_channel();

        let started = zerobus_sdk_create_stream_with_headers_provider_async(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            Some(headers_callback),
            ptr::null_mut(),
            Some(free_user_data),
            &options,
            Some(send_create_stream_outcome),
            user_data,
            &mut create_result as *mut CResult,
        );
        assert_create_stream_scheduled(
            started,
            user_data,
            &create_result,
            "create_stream_with_headers_provider_async",
        );

        assert_panic_outcome(
            receiver
                .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
                .expect("callback must run despite the create task panicking"),
            "create_stream_with_headers_provider_async",
        );
        assert_eq!(
            FREE_COUNT.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the FFI must free the headers provider exactly once despite the panic"
        );

        zerobus_sdk_free(sdk);
    }

    // Personal access token.
    #[cfg(feature = "pat-auth")]
    {
        use crate::zerobus_sdk_create_stream_with_pat_async;

        let sdk = build_unreachable_sdk();
        let table = CString::new("panic.test.create").unwrap();
        let token = CString::new("test-token").unwrap();
        let options = json_stream_config();
        let mut create_result = unwritten_result();
        let (user_data, receiver) = create_stream_outcome_channel();

        let started = zerobus_sdk_create_stream_with_pat_async(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            token.as_ptr(),
            &options,
            Some(send_create_stream_outcome),
            user_data,
            &mut create_result as *mut CResult,
        );
        assert_create_stream_scheduled(
            started,
            user_data,
            &create_result,
            "create_stream_with_pat_async",
        );

        assert_panic_outcome(
            receiver
                .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
                .expect("callback must run despite the create task panicking"),
            "create_stream_with_pat_async",
        );

        zerobus_sdk_free(sdk);
    }
}

#[test]
fn test_create_stream_classifies_the_failed_input() {
    extern "C" fn never_called(
        _stream: *mut crate::CZerobusStream,
        _result: *const CResult,
        _user_data: *mut std::ffi::c_void,
    ) {
        panic!("a rejected create must not schedule its callback");
    }

    let table = CString::new("main.default.events").unwrap();
    let bad_table = CString::from_vec_with_nul(b"\xff\0".to_vec()).unwrap();
    let id = CString::new("client-id").unwrap();
    let sdk = build_unreachable_sdk();

    // The table name fails first. The NULL secret must not change its code.
    let cases = [
        (
            &bad_table,
            crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
            "Invalid argument: Invalid UTF-8 string.",
            "Invalid UTF-8 string",
        ),
        (
            &table,
            crate::ZEROBUS_ERROR_INVALID_POINTER,
            "Invalid argument: Null pointer passed.",
            "Null pointer passed",
        ),
    ];
    for (table_name, code, sync_message, async_message) in cases {
        let mut sync_result = unwritten_result();
        let stream = zerobus_sdk_create_stream(
            sdk,
            table_name.as_ptr(),
            ptr::null(),
            0,
            id.as_ptr(),
            ptr::null(),
            ptr::null(),
            &mut sync_result,
        );
        assert!(stream.is_null());
        let mut async_result = unwritten_result();
        let scheduled = zerobus_sdk_create_stream_async(
            sdk,
            table_name.as_ptr(),
            ptr::null(),
            0,
            id.as_ptr(),
            ptr::null(),
            ptr::null(),
            Some(never_called),
            ptr::null_mut(),
            &mut async_result,
        );
        assert!(!scheduled);

        for (result, expected) in [(sync_result, sync_message), (async_result, async_message)] {
            assert!(!result.success);
            assert!(!result.is_retryable);
            assert_eq!((result.error_code, result.grpc_code), (code, -1));
            let message = unsafe { CStr::from_ptr(result.error_message) }
                .to_string_lossy()
                .into_owned();
            zerobus_free_error_message(result.error_message);
            assert_eq!(message, expected);
        }
    }
    zerobus_sdk_free(sdk);
}

#[test]
fn test_create_stream_zero_max_ingest_payload_bytes_rejected() {
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let credential = CString::new("credential").unwrap();
    let mut options = default_config();
    options.record_type = ZEROBUS_RECORD_TYPE_JSON;
    options.recovery = false;
    options.has_max_ingest_payload_bytes = true;
    options.max_ingest_payload_bytes = 0;
    let mut result = presumed_success_result();
    let stream = zerobus_sdk_create_stream(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        credential.as_ptr(),
        credential.as_ptr(),
        &options,
        &mut result,
    );
    assert!(stream.is_null());
    assert_create_invalid_argument(&mut result, "max_ingest_payload_bytes must be at least 1");
    zerobus_sdk_free(sdk);
}

#[test]
fn test_create_stream_offset_id_seed_rejected() {
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let credential = CString::new("credential").unwrap();
    let mut options = default_config();
    options.record_type = ZEROBUS_RECORD_TYPE_JSON;
    options.recovery = false;
    options.has_offset_id_seed = true;
    options.offset_id_seed = 5;
    let mut result = presumed_success_result();
    let stream = zerobus_sdk_create_stream(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        credential.as_ptr(),
        credential.as_ptr(),
        &options,
        &mut result,
    );
    assert!(stream.is_null());
    assert_create_invalid_argument(
        &mut result,
        "offset_id_seed applies only to persistent streams",
    );
    zerobus_sdk_free(sdk);
}

#[cfg(feature = "eos")]
#[test]
fn test_create_persistent_stream_offset_id_seed_out_of_range_rejected() {
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let credential = CString::new("credential").unwrap();
    for seed in [-1i64, (1i64 << 62) + 1] {
        let mut options = default_config();
        options.record_type = ZEROBUS_RECORD_TYPE_JSON;
        options.recovery = false;
        options.has_offset_id_seed = true;
        options.offset_id_seed = seed;
        let mut result = presumed_success_result();
        let stream = crate::zerobus_sdk_create_persistent_stream(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            credential.as_ptr(),
            credential.as_ptr(),
            ptr::null(),
            &options,
            &mut result,
        );
        assert!(stream.is_null());
        assert_create_invalid_argument(
            &mut result,
            &format!("offset_id_seed must be from 0 to 2^62, got {seed}"),
        );
    }
    zerobus_sdk_free(sdk);
}

#[cfg(feature = "eos")]
#[test]
fn test_create_persistent_stream_zero_max_ingest_payload_bytes_rejected() {
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let credential = CString::new("credential").unwrap();
    let mut options = default_config();
    options.record_type = ZEROBUS_RECORD_TYPE_JSON;
    options.recovery = false;
    options.has_max_ingest_payload_bytes = true;
    options.max_ingest_payload_bytes = 0;
    let mut result = presumed_success_result();
    let stream = crate::zerobus_sdk_create_persistent_stream(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        credential.as_ptr(),
        credential.as_ptr(),
        ptr::null(),
        &options,
        &mut result,
    );
    assert!(stream.is_null());
    assert_create_invalid_argument(&mut result, "max_ingest_payload_bytes must be at least 1");
    zerobus_sdk_free(sdk);
}

#[test]
fn test_get_default_config_writes_only_struct_size_bytes() {
    let size = std::mem::size_of::<CStreamConfigurationOptions>();
    let before_create_retries =
        std::mem::offset_of!(CStreamConfigurationOptions, has_create_retries);
    let defaults = default_stream_configuration_options();
    // The old ABI 5 size ends before the create_retries fields.
    for struct_size in [
        STREAM_CONFIGURATION_OPTIONS_MIN_SIZE,
        before_create_retries,
        size,
        size + 8,
        size + 16,
    ] {
        let mut buf = OptionsBuffer::<CStreamConfigurationOptions>::new(struct_size, 0xAA);
        let options = buf.as_options();
        assert!(zerobus_get_default_config(options));
        // Read field by field: past a MIN_SIZE struct the bool holds 0xAA, not a
        // valid bool, so no reference to the whole struct is made.
        unsafe {
            assert_eq!(
                ptr::addr_of!((*options).struct_size).read_unaligned(),
                struct_size
            );
            assert_eq!(
                ptr::addr_of!((*options).max_inflight_requests).read_unaligned(),
                defaults.max_inflight_requests
            );
            assert_eq!(
                ptr::addr_of!((*options).record_type).read_unaligned(),
                ZEROBUS_RECORD_TYPE_PROTO
            );
            assert_eq!(
                ptr::addr_of!((*options).ack_user_data).read_unaligned(),
                ptr::null_mut()
            );
        }
        if struct_size >= size {
            let written = unsafe { &*options };
            assert!(!written.has_max_ingest_payload_bytes);
            assert_eq!(
                written.max_ingest_payload_bytes,
                defaults.max_ingest_payload_bytes
            );
            assert_eq!(written.max_ingest_payload_bytes, 10_420_224);
            assert!(!written.has_create_retries);
            assert_eq!(written.create_retries, 0);
            assert!(
                buf.0[size..struct_size].iter().all(|b| *b == 0),
                "bytes past sizeof inside struct_size not zeroed"
            );
        }
        assert!(
            buf.0[struct_size..].iter().all(|b| *b == 0xAA),
            "bytes past struct_size changed"
        );
    }
}

#[test]
fn test_get_default_config_null_or_small_size_returns_false() {
    assert!(!zerobus_get_default_config(ptr::null_mut()));
    let size = STREAM_CONFIGURATION_OPTIONS_MIN_SIZE;
    for struct_size in [0, size - 8] {
        let mut buf = OptionsBuffer::<CStreamConfigurationOptions>::new(struct_size, 0xAA);
        let before = buf.0;
        assert!(!zerobus_get_default_config(buf.as_options()));
        assert_eq!(buf.0, before, "struct_size {struct_size} wrote bytes");
    }
}

#[test]
fn test_get_default_config_above_max_size_returns_false() {
    let mut accepted = OptionsBuffer::new(4096, 0xAA);
    assert!(zerobus_get_default_config(accepted.as_options()));
    assert_eq!(accepted.0[4095], 0);
    assert_eq!(accepted.0[4096], 0xAA);

    let mut rejected = OptionsBuffer::new(4097, 0xAA);
    let before = rejected.0;
    assert!(!zerobus_get_default_config(rejected.as_options()));
    assert_eq!(rejected.0, before, "struct_size 4097 wrote bytes");
}

fn default_arrow_config() -> CArrowStreamConfigurationOptions {
    let mut config = CArrowStreamConfigurationOptions {
        struct_size: std::mem::size_of::<CArrowStreamConfigurationOptions>(),
        ..unsafe { std::mem::zeroed() }
    };
    assert!(zerobus_arrow_get_default_config(&mut config));
    config
}

#[test]
fn test_arrow_options_min_size_ends_at_original_last_field() {
    assert_eq!(
        ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE,
        std::mem::offset_of!(
            CArrowStreamConfigurationOptions,
            stream_paused_max_wait_time_ms
        ) + std::mem::size_of::<u64>()
    );
    // The first appended field starts where the original layout ended.
    assert_eq!(
        ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE,
        std::mem::offset_of!(CArrowStreamConfigurationOptions, dictionary_handling)
    );
}

#[test]
fn test_read_arrow_options_exact_size_accepted() {
    let mut options = default_arrow_config();
    options.max_inflight_batches = 42;
    options.ipc_compression = ZEROBUS_ARROW_COMPRESSION_NONE;
    options.has_stream_paused_max_wait_time_ms = true;
    options.stream_paused_max_wait_time_ms = 321;
    options.dictionary_handling = ZEROBUS_ARROW_DICTIONARY_RESEND;
    options.has_create_retries = true;
    options.create_retries = 5;
    let read = unsafe { read_arrow_stream_configuration_options(&options) }
        .unwrap()
        .unwrap();
    assert_eq!(read.max_inflight_batches, 42);
    assert_eq!(read.ipc_compression, ZEROBUS_ARROW_COMPRESSION_NONE);
    assert_eq!(crate::arrow::c_to_stream_paused_ms(&read), Some(321));
    assert_eq!(read.dictionary_handling, ZEROBUS_ARROW_DICTIONARY_RESEND);
    assert!(read.has_create_retries);
    assert_eq!(read.create_retries, 5);
}

#[test]
fn test_read_arrow_options_older_header_defaults_create_retries() {
    let older_size = std::mem::offset_of!(CArrowStreamConfigurationOptions, has_create_retries);
    let mut options = default_arrow_config();
    options.struct_size = older_size;
    options.has_create_retries = true;
    options.create_retries = 17;
    let read = unsafe { read_arrow_stream_configuration_options(&options) }
        .unwrap()
        .unwrap();
    assert!(!read.has_create_retries);
    assert_eq!(read.create_retries, 0);
}

#[test]
fn test_read_arrow_options_partial_create_retries_keeps_default_value() {
    let has = std::mem::offset_of!(CArrowStreamConfigurationOptions, has_create_retries);
    let retries = std::mem::offset_of!(CArrowStreamConfigurationOptions, create_retries);
    for size in (has + 1)..(retries + std::mem::size_of::<u32>()) {
        let mut buf = OptionsBuffer::<CArrowStreamConfigurationOptions>::new(size, 0);
        buf.set(has, 1_u8);
        for offset in retries..size {
            buf.set(offset, 0xff_u8);
        }
        let read = unsafe { read_arrow_stream_configuration_options(buf.as_options()) }
            .unwrap()
            .unwrap();
        assert!(!read.has_create_retries, "size {size}");
        assert_eq!(read.create_retries, 0, "size {size}");
    }
}

#[test]
fn test_arrow_create_retries_fields_append_without_tail_padding() {
    let previous_size = std::mem::offset_of!(CArrowStreamConfigurationOptions, reserved0)
        + std::mem::size_of::<u32>();
    assert_eq!(
        std::mem::offset_of!(CArrowStreamConfigurationOptions, has_create_retries),
        previous_size
    );
    assert_eq!(
        std::mem::offset_of!(CArrowStreamConfigurationOptions, create_retries),
        previous_size + 4
    );
    let old_end = std::mem::offset_of!(CArrowStreamConfigurationOptions, create_retries)
        + std::mem::size_of::<u32>();
    assert!(std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_callback) >= old_end);
    #[cfg(target_pointer_width = "64")]
    assert_eq!(old_end, 104);
}

#[test]
fn test_read_arrow_options_nonzero_reserved0_rejected() {
    let mut options = default_arrow_config();
    options.reserved0 = 1;
    let message =
        invalid_argument_message(unsafe { read_arrow_stream_configuration_options(&options) });
    assert!(
        message.contains("CArrowStreamConfigurationOptions.reserved0 is 1; it must be 0"),
        "{message}"
    );
}

#[test]
fn test_read_arrow_options_partial_size_keeps_defaults() {
    let dictionary = std::mem::offset_of!(CArrowStreamConfigurationOptions, dictionary_handling);
    let reserved0 = std::mem::offset_of!(CArrowStreamConfigurationOptions, reserved0);
    for size in [
        ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE,
        ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE + 3,
    ] {
        let mut buf = OptionsBuffer::<CArrowStreamConfigurationOptions>::new(size, 0);
        buf.set(
            std::mem::offset_of!(CArrowStreamConfigurationOptions, max_inflight_batches),
            7_u64,
        );
        // Markers in the fields past struct_size; the reader must not see them.
        if dictionary >= size {
            buf.set(dictionary, ZEROBUS_ARROW_DICTIONARY_DELTA);
        }
        if reserved0 >= size {
            buf.set(reserved0, u32::MAX);
        }
        let read = unsafe { read_arrow_stream_configuration_options(buf.as_options()) }
            .unwrap()
            .unwrap();
        assert_eq!(read.max_inflight_batches, 7);
        assert_eq!(read.dictionary_handling, ZEROBUS_ARROW_DICTIONARY_HYDRATE);
        assert_eq!(read.reserved0, 0);
    }
}

#[test]
fn test_arrow_dictionary_handling_constants_map_to_core_values() {
    assert_eq!(
        crate::arrow::c_to_dictionary_handling(ZEROBUS_ARROW_DICTIONARY_HYDRATE).unwrap(),
        databricks_zerobus_ingest_sdk::ArrowDictionaryHandling::Hydrate
    );
    assert_eq!(
        crate::arrow::c_to_dictionary_handling(ZEROBUS_ARROW_DICTIONARY_RESEND).unwrap(),
        databricks_zerobus_ingest_sdk::ArrowDictionaryHandling::Resend
    );
    assert_eq!(
        crate::arrow::c_to_dictionary_handling(ZEROBUS_ARROW_DICTIONARY_DELTA).unwrap(),
        databricks_zerobus_ingest_sdk::ArrowDictionaryHandling::Delta
    );
}

#[test]
fn test_arrow_dictionary_handling_unknown_value_rejected() {
    let message = invalid_argument_message(crate::arrow::c_to_dictionary_handling(3));
    assert!(message.contains("3"), "{message}");
    assert!(
        message.contains("ZEROBUS_ARROW_DICTIONARY_HYDRATE (0)"),
        "{message}"
    );
    assert!(
        message.contains("ZEROBUS_ARROW_DICTIONARY_RESEND (1)"),
        "{message}"
    );
    assert!(
        message.contains("ZEROBUS_ARROW_DICTIONARY_DELTA (2)"),
        "{message}"
    );
    assert!(
        !ZerobusError::InvalidArgument(message).is_retryable(),
        "unknown dictionary_handling must be permanent"
    );
}

#[test]
fn test_read_arrow_options_smaller_layout_rejected() {
    let size = ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE;
    for given in [0, std::mem::size_of::<usize>(), size - 8] {
        let mut options = default_arrow_config();
        options.struct_size = given;
        let message =
            invalid_argument_message(unsafe { read_arrow_stream_configuration_options(&options) });
        assert!(
            message.contains(&format!(
                "struct_size is {given}; the minimum is {ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE}"
            )),
            "{message}"
        );
    }
}

#[test]
fn test_read_arrow_options_larger_with_zero_tail_accepted() {
    let size = std::mem::size_of::<CArrowStreamConfigurationOptions>();
    let mut buf = OptionsBuffer::<CArrowStreamConfigurationOptions>::new(size + 16, 0);
    buf.set(
        std::mem::offset_of!(CArrowStreamConfigurationOptions, max_inflight_batches),
        7_u64,
    );
    let read = unsafe { read_arrow_stream_configuration_options(buf.as_options()) }
        .unwrap()
        .unwrap();
    assert_eq!(read.max_inflight_batches, 7);
}

#[test]
fn test_read_arrow_options_larger_with_nonzero_tail_rejected() {
    let size = std::mem::size_of::<CArrowStreamConfigurationOptions>();
    let mut buf = OptionsBuffer::<CArrowStreamConfigurationOptions>::new(size + 16, 0);
    buf.0[size + 9] = 1;
    let message = invalid_argument_message(unsafe {
        read_arrow_stream_configuration_options(buf.as_options())
    });
    assert!(
        message.contains(&format!("struct_size is {}", size + 16)),
        "{message}"
    );
    assert!(message.contains(&format!("{size} bytes")), "{message}");
}

#[test]
fn test_read_arrow_options_bool_byte_above_one_rejected() {
    let size = std::mem::size_of::<CArrowStreamConfigurationOptions>();
    for (field, offset) in [
        (
            "recovery",
            std::mem::offset_of!(CArrowStreamConfigurationOptions, recovery),
        ),
        (
            "has_stream_paused_max_wait_time_ms",
            std::mem::offset_of!(
                CArrowStreamConfigurationOptions,
                has_stream_paused_max_wait_time_ms
            ),
        ),
        (
            "has_create_retries",
            std::mem::offset_of!(CArrowStreamConfigurationOptions, has_create_retries),
        ),
    ] {
        let mut buf = OptionsBuffer::<CArrowStreamConfigurationOptions>::new(size, 0);
        buf.set(offset, 2u8);
        let message = invalid_argument_message(unsafe {
            read_arrow_stream_configuration_options(buf.as_options())
        });
        assert!(
            message.contains(&format!("CArrowStreamConfigurationOptions.{field} is 2")),
            "{message}"
        );
        assert!(message.contains("expected 0 or 1"), "{message}");
    }
}

#[test]
fn test_create_arrow_stream_options_struct_size_zero_rejected() {
    let sdk = build_unreachable_sdk();
    let mut options = default_arrow_config();
    options.struct_size = 0;
    let mut result = unwritten_result();
    let stream = zerobus_sdk_create_arrow_stream(
        sdk,
        ptr::null(),
        ptr::null(),
        0,
        ptr::null(),
        ptr::null(),
        &options,
        &mut result,
    );
    assert!(stream.is_null());
    assert_zero_struct_size_rejected(&mut result);
    zerobus_sdk_free(sdk);
}

#[test]
fn test_create_arrow_stream_unknown_compression_rejected() {
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let client_id = CString::new("client-id").unwrap();
    let client_secret = CString::new("client-secret").unwrap();
    let schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "id",
        arrow_schema::DataType::Int64,
        false,
    )]);
    let mut schema_bytes = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut schema_bytes, &schema).unwrap();
    writer.finish().unwrap();
    drop(writer);
    let mut options = default_arrow_config();
    options.ipc_compression = 999;
    let mut result = unwritten_result();
    let stream = zerobus_sdk_create_arrow_stream(
        sdk,
        table.as_ptr(),
        schema_bytes.as_ptr(),
        schema_bytes.len(),
        client_id.as_ptr(),
        client_secret.as_ptr(),
        &options,
        &mut result,
    );
    assert!(stream.is_null());
    let (success, is_retryable, message) = drain_result(&mut result);
    assert!(!success);
    assert!(!is_retryable);
    assert!(message.contains("Unknown ipc_compression 999"), "{message}");
    zerobus_sdk_free(sdk);
}

#[test]
fn test_create_arrow_stream_unknown_dictionary_handling_rejected() {
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let credential = CString::new("credential").unwrap();
    let schema_bytes = one_field_schema_ipc_bytes();
    let mut options = default_arrow_config();
    options.recovery = false;
    options.dictionary_handling = 3;
    let mut result = presumed_success_result();
    let stream = zerobus_sdk_create_arrow_stream(
        sdk,
        table.as_ptr(),
        schema_bytes.as_ptr(),
        schema_bytes.len(),
        credential.as_ptr(),
        credential.as_ptr(),
        &options,
        &mut result,
    );
    assert!(stream.is_null());
    assert_create_invalid_argument(&mut result, "Unknown dictionary_handling 3");
    zerobus_sdk_free(sdk);
}

// ========================================================================
// Arrow stats callback tests
// ========================================================================

#[test]
fn test_c_stream_stat_maps_core_variants_and_zeroes_unused_fields() {
    let size = std::mem::size_of::<CStreamStat>();
    let fields = |stat: CStreamStat| {
        (
            stat.struct_size,
            stat.kind.0,
            stat.offset,
            stat.attempt,
            stat.reserved0,
            stat.records,
            stat.approximate_wire_bytes,
            stat.uncompressed_bytes,
            stat.reason.0,
        )
    };
    let sent_kind = CStreamStatKind::BATCH_SENT.0;
    let acked_kind = CStreamStatKind::BATCH_ACKED.0;
    let reconnect_kind = CStreamStatKind::RECONNECTED.0;
    let none = CReconnectReason::NONE.0;
    let transient_reason = CReconnectReason::TRANSIENT_FAILURE.0;
    let rotation_reason = CReconnectReason::SERVER_ROTATION.0;
    let sent = c_stream_stat(StreamStat::BatchSent {
        offset: 7,
        attempt: 2,
        stats: BatchStats::new(3, 11, 13),
    })
    .unwrap();
    assert_eq!(fields(sent), (size, sent_kind, 7, 2, 0, 3, 11, 13, none));
    let acked = c_stream_stat(StreamStat::BatchAcked { offset: 9 }).unwrap();
    assert_eq!(fields(acked), (size, acked_kind, 9, 0, 0, 0, 0, 0, none));
    let transient = c_stream_stat(StreamStat::Reconnected {
        reason: ReconnectReason::TransientFailure(ZerobusError::InvalidArgument("x".to_string())),
    })
    .unwrap();
    assert_eq!(
        fields(transient),
        (size, reconnect_kind, 0, 0, 0, 0, 0, 0, transient_reason)
    );
    let rotation = c_stream_stat(StreamStat::Reconnected {
        reason: ReconnectReason::ServerRotation,
    })
    .unwrap();
    assert_eq!(
        fields(rotation),
        (size, reconnect_kind, 0, 0, 0, 0, 0, 0, rotation_reason)
    );
}

#[test]
fn test_arrow_options_read_unaligned() {
    let mut buf = OptionsBuffer::<CArrowStreamConfigurationOptions>::new(0, 0);
    let size = std::mem::size_of::<CArrowStreamConfigurationOptions>();
    buf.0[1..1 + std::mem::size_of::<usize>()].copy_from_slice(&size.to_ne_bytes());
    let options = unsafe {
        buf.0
            .as_ptr()
            .add(1)
            .cast::<CArrowStreamConfigurationOptions>()
    };
    assert_ne!((options as usize) % std::mem::align_of::<usize>(), 0);
    let read = unsafe { read_arrow_stream_configuration_options(options) }
        .unwrap()
        .unwrap();
    assert_eq!(read.struct_size, size);
    assert!(read.stats_callback.is_none());
    assert!(read.stats_user_data.is_null());
}

#[test]
fn test_arrow_options_stats_size_rule_rejects_only_sizes_inside_pointer_fields() {
    let defaults = default_arrow_config();
    assert!(defaults.stats_callback.is_none());
    assert!(defaults.stats_user_data.is_null());

    let callback = std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_callback);
    let data = std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_user_data);
    let data_end = data + std::mem::size_of::<*mut std::ffi::c_void>();
    let full = std::mem::size_of::<CArrowStreamConfigurationOptions>();
    for size in ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE..=full {
        let inside_pointer = (callback < size && size < data) || (data < size && size < data_end);
        let mut buf = OptionsBuffer::<CArrowStreamConfigurationOptions>::new(size, 0);
        let read = unsafe { read_arrow_stream_configuration_options(buf.as_options()) };
        if inside_pointer {
            assert!(
                matches!(read, Err(ZerobusError::InvalidArgument(_))),
                "size {size}"
            );
        } else {
            let read = read.unwrap().unwrap();
            assert!(read.stats_callback.is_none(), "size {size} kept a callback");
            assert!(read.stats_user_data.is_null(), "size {size} kept user data");
        }
    }
}

#[test]
fn test_arrow_options_partial_size_reads_only_complete_stats_fields() {
    extern "C" fn stats_probe(_stat: *const CStreamStat, _user_data: *mut std::ffi::c_void) {}
    let probe: CStreamStatCallback = Some(stats_probe);
    let callback = std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_callback);
    let data = std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_user_data);
    let full = std::mem::size_of::<CArrowStreamConfigurationOptions>();

    static PROBE_USER_DATA: u8 = 0;
    let user_data = &PROBE_USER_DATA as *const u8 as *mut std::ffi::c_void;
    let read = |size| {
        let mut buf = OptionsBuffer::<CArrowStreamConfigurationOptions>::new(size, 0);
        buf.set(callback, probe);
        buf.set(data, user_data);
        buf.0[size..full].fill(0xAA);
        unsafe { read_arrow_stream_configuration_options(buf.as_options()) }
            .unwrap()
            .unwrap()
    };
    let read_callback = |size| {
        let options = read(size);
        (
            options.stats_callback.map(|f| f as usize),
            options.stats_user_data,
        )
    };
    assert_eq!(read_callback(callback), (None, ptr::null_mut()));
    assert_eq!(
        read_callback(data),
        (probe.map(|f| f as usize), ptr::null_mut())
    );
    assert_eq!(read_callback(full), (probe.map(|f| f as usize), user_data));
}

#[test]
fn test_create_arrow_stream_stats_size_inside_pointer_rejected() {
    let sdk = build_unreachable_sdk();
    let mut options = default_arrow_config();
    options.struct_size =
        std::mem::offset_of!(CArrowStreamConfigurationOptions, stats_callback) + 1;
    let mut result = unwritten_result();
    let stream = zerobus_sdk_create_arrow_stream(
        sdk,
        ptr::null(),
        ptr::null(),
        0,
        ptr::null(),
        ptr::null(),
        &options,
        &mut result,
    );
    assert!(stream.is_null());
    assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
    let (success, is_retryable, message) = drain_result(&mut result);
    assert!(!success);
    assert!(!is_retryable, "a struct_size error must be permanent");
    assert!(
        message.contains("ends inside a stats pointer field"),
        "unexpected message: {message}"
    );
    zerobus_sdk_free(sdk);
}

#[test]
fn test_get_default_arrow_config_writes_only_struct_size_bytes() {
    let size = std::mem::size_of::<CArrowStreamConfigurationOptions>();
    let before_create_retries =
        std::mem::offset_of!(CArrowStreamConfigurationOptions, has_create_retries);
    let defaults = default_arrow_stream_configuration_options();
    // The old ABI 5 sizeof ends before the create_retries fields.
    for struct_size in [
        ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE,
        before_create_retries,
        size,
        size + 16,
    ] {
        let mut buf = OptionsBuffer::<CArrowStreamConfigurationOptions>::new(struct_size, 0xAA);
        let options = buf.as_options();
        assert!(zerobus_arrow_get_default_config(options));
        unsafe {
            assert_eq!(
                ptr::addr_of!((*options).struct_size).read_unaligned(),
                struct_size
            );
            assert_eq!(
                ptr::addr_of!((*options).max_inflight_batches).read_unaligned(),
                defaults.max_inflight_batches
            );
            assert_eq!(
                ptr::addr_of!((*options).ipc_compression).read_unaligned(),
                ZEROBUS_ARROW_COMPRESSION_ZSTD
            );
            assert!(!ptr::addr_of!((*options).has_stream_paused_max_wait_time_ms).read_unaligned());
        }
        if struct_size >= size {
            let written = unsafe { &*options };
            assert!(!written.has_create_retries);
            assert_eq!(written.create_retries, 0);
            if struct_size > size {
                assert!(
                    buf.0[size..struct_size].iter().all(|b| *b == 0),
                    "bytes past sizeof inside struct_size {struct_size} not zeroed"
                );
            }
        }
        assert!(
            buf.0[struct_size..].iter().all(|b| *b == 0xAA),
            "bytes past struct_size {struct_size} changed"
        );
    }
}

#[cfg(feature = "pat-auth")]
mod pat_create_retries {
    use super::*;
    use crate::{zerobus_sdk_create_stream_with_pat, zerobus_sdk_create_stream_with_pat_async};

    // Upper bound on waiting for a create callback in `create_stream_with_pat_async_outcome`.
    const CREATE_CALLBACK_RECV_TIMEOUT: Duration = Duration::from_secs(10);

    // JSON keeps the descriptor check out of the way, so the token is what's validated.
    // Recovery is off and the 2 s `recovery_timeout_ms` cap is below the
    // async test callback deadline, so a create that reaches the closed port
    // always fails in time.
    fn json_stream_config() -> crate::CStreamConfigurationOptions {
        let mut opts = default_stream_configuration_options();
        opts.record_type = 2; // CRecordType::Json
        opts.recovery = false;
        opts.recovery_timeout_ms = 2_000;
        opts
    }

    #[test]
    fn pat_create_retries_apply_to_sync_and_async_and_rejected_pat_is_not_retried() {
        use zerobus_test_support::grpc::MockResponse;

        for asynchronous in [false, true] {
            for (recovery, retries, rejected_pat, expected_attempts) in [
                (
                    true,
                    None,
                    false,
                    default_stream_configuration_options().recovery_retries as usize + 1,
                ),
                (true, Some(0), false, 1),
                (true, Some(3), false, 4),
                (false, None, false, 1),
                (false, Some(3), false, 4),
                (true, Some(3), true, 1),
                (false, Some(3), true, 1),
            ] {
                let (server, url, server_task) = start_ffi_mock_server();
                let table = CString::new("catalog.schema.table").unwrap();
                let token = CString::new("test-pat").unwrap();
                let status = if rejected_pat {
                    tonic::Status::unauthenticated("rejected PAT")
                } else {
                    tonic::Status::unavailable("refused open")
                };
                crate::common::RUNTIME.block_on(
                    server.inject_responses(
                        "catalog.schema.table",
                        (0..6)
                            .map(|_| MockResponse::Error {
                                status: status.clone(),
                                delay_ms: 0,
                            })
                            .collect(),
                    ),
                );
                let endpoint = CString::new(url).unwrap();
                let builder = zerobus_sdk_builder_new();
                zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
                zerobus_sdk_builder_disable_tls(builder);
                let mut result = CResult::success();
                let sdk = zerobus_sdk_builder_build(builder, &mut result);
                assert!(result.success && !sdk.is_null());
                let mut opts = json_stream_config();
                opts.recovery = recovery;
                opts.recovery_backoff_ms = 0;
                opts.has_create_retries = retries.is_some();
                opts.create_retries = retries.unwrap_or(0);

                if asynchronous {
                    let (user_data, receiver) = create_stream_outcome_channel();
                    let started = zerobus_sdk_create_stream_with_pat_async(
                        sdk,
                        table.as_ptr(),
                        ptr::null(),
                        0,
                        token.as_ptr(),
                        &opts,
                        Some(send_create_stream_outcome),
                        user_data,
                        &mut result,
                    );
                    assert_create_stream_scheduled(started, user_data, &result, "PAT async");
                    let (stream_is_null, success, retryable, _, _) = receiver
                        .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
                        .expect("PAT create callback");
                    assert!(stream_is_null && !success);
                    assert_eq!(retryable, !rejected_pat);
                } else {
                    let stream = zerobus_sdk_create_stream_with_pat(
                        sdk,
                        table.as_ptr(),
                        ptr::null(),
                        0,
                        token.as_ptr(),
                        &opts,
                        &mut result,
                    );
                    assert!(stream.is_null() && !result.success);
                    assert_eq!(result.is_retryable, !rejected_pat);
                    zerobus_free_error_message(result.error_message);
                }
                let attempts = crate::common::RUNTIME
                    .block_on(server.get_create_requests())
                    .len();
                zerobus_sdk_free(sdk);
                server_task.abort();
                assert_eq!(attempts, expected_attempts,
                    "async={asynchronous}, recovery={recovery}, retries={retries:?}, rejected_pat={rejected_pat}");
            }
        }
    }

    #[test]
    fn auth_pat_create_retries_apply_and_auth_rejection_is_not_retried() {
        use zerobus_test_support::grpc::MockResponse;

        for asynchronous in [false, true] {
            for (status, expected_attempts, expected_retryable) in [
                (
                    tonic::Status::unavailable("temporary open failure"),
                    3,
                    true,
                ),
                (tonic::Status::unauthenticated("rejected PAT"), 1, false),
            ] {
                let (server, url, server_task) = start_ffi_mock_server();
                crate::common::RUNTIME.block_on(
                    server.inject_responses(
                        "catalog.schema.table",
                        (0..8)
                            .map(|_| MockResponse::Error {
                                status: status.clone(),
                                delay_ms: 0,
                            })
                            .collect(),
                    ),
                );
                let endpoint = CString::new(url).unwrap();
                let builder = zerobus_sdk_builder_new();
                zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
                zerobus_sdk_builder_disable_tls(builder);
                let mut result = CResult::success();
                let sdk = zerobus_sdk_builder_build(builder, &mut result);
                assert!(result.success && !sdk.is_null());

                let table = CString::new("catalog.schema.table").unwrap();
                let token = CString::new("test-pat").unwrap();
                let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
                auth.struct_size = std::mem::size_of::<CStreamAuth>();
                auth.kind = crate::CStreamAuthKind::PAT;
                auth.token = token.as_ptr();
                let mut options = json_stream_config();
                options.has_create_retries = true;
                options.create_retries = 2;
                options.recovery_backoff_ms = 0;
                if asynchronous {
                    let (user_data, receiver) = create_stream_outcome_channel();
                    let started = crate::zerobus_sdk_create_stream_with_auth_async(
                        sdk,
                        table.as_ptr(),
                        ptr::null(),
                        0,
                        &auth,
                        &options,
                        Some(send_create_stream_outcome),
                        user_data,
                        &mut result,
                    );
                    assert_create_stream_scheduled(started, user_data, &result, "auth PAT async");
                    let (stream_is_null, success, retryable, _, _) = receiver
                        .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
                        .expect("auth PAT create callback");
                    assert!(stream_is_null && !success);
                    assert_eq!(retryable, expected_retryable);
                } else {
                    let stream = crate::zerobus_sdk_create_stream_with_auth(
                        sdk,
                        table.as_ptr(),
                        ptr::null(),
                        0,
                        &auth,
                        &options,
                        &mut result,
                    );
                    assert!(stream.is_null() && !result.success);
                    assert_eq!(result.is_retryable, expected_retryable);
                    zerobus_free_error_message(result.error_message);
                }
                let attempts = crate::common::RUNTIME
                    .block_on(server.get_create_requests())
                    .len();
                zerobus_sdk_free(sdk);
                server_task.abort();
                assert_eq!(
                    attempts, expected_attempts,
                    "async {asynchronous}, status {status}"
                );
            }
        }
    }

    #[test]
    fn pat_recreate_reuses_create_retry_limit_for_sync_and_async() {
        use zerobus_test_support::grpc::MockResponse;

        for asynchronous in [false, true] {
            for retries in [0, 3] {
                let (server, url, server_task) = start_ffi_mock_server();
                let endpoint = CString::new(url).unwrap();
                let table = CString::new("catalog.schema.table").unwrap();
                let token = CString::new("test-pat").unwrap();
                let builder = zerobus_sdk_builder_new();
                zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
                zerobus_sdk_builder_disable_tls(builder);
                let mut result = CResult::success();
                let sdk = zerobus_sdk_builder_build(builder, &mut result);
                assert!(result.success && !sdk.is_null());
                let mut opts = json_stream_config();
                opts.recovery = false;
                opts.recovery_backoff_ms = 0;
                opts.has_create_retries = true;
                opts.create_retries = retries;
                let stream = zerobus_sdk_create_stream_with_pat(
                    sdk,
                    table.as_ptr(),
                    ptr::null(),
                    0,
                    token.as_ptr(),
                    &opts,
                    &mut result,
                );
                assert!(result.success && !stream.is_null());
                assert!(crate::zerobus_stream_close(stream, &mut result));
                assert!(result.success);
                let before = crate::common::RUNTIME
                    .block_on(server.get_create_requests())
                    .len();
                assert_eq!(before, 1);
                crate::common::RUNTIME.block_on(
                    server.inject_responses(
                        "catalog.schema.table",
                        (0..5)
                            .map(|_| MockResponse::Error {
                                status: tonic::Status::unavailable("refused reopen"),
                                delay_ms: 0,
                            })
                            .collect(),
                    ),
                );

                if asynchronous {
                    let (user_data, receiver) = create_stream_outcome_channel();
                    let started = zerobus_sdk_recreate_stream_async(
                        sdk,
                        stream,
                        Some(send_create_stream_outcome),
                        user_data,
                        &mut result,
                    );
                    assert_create_stream_scheduled(
                        started,
                        user_data,
                        &result,
                        "PAT recreate async",
                    );
                    let (stream_is_null, success, retryable, _, _) = receiver
                        .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
                        .expect("PAT recreate callback");
                    assert!(stream_is_null && !success && retryable);
                } else {
                    let recreated = crate::zerobus_sdk_recreate_stream(sdk, stream, &mut result);
                    assert!(recreated.is_null() && !result.success && result.is_retryable);
                    zerobus_free_error_message(result.error_message);
                }
                let after = crate::common::RUNTIME
                    .block_on(server.get_create_requests())
                    .len();
                zerobus_stream_free(stream);
                zerobus_sdk_free(sdk);
                server_task.abort();
                assert_eq!(
                    after - before,
                    retries as usize + 1,
                    "async={asynchronous}, retries={retries}"
                );
            }
        }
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
            "{msg}"
        );
    }
}

#[test]
fn test_get_default_arrow_config_null_or_small_size_returns_false() {
    assert!(!zerobus_arrow_get_default_config(ptr::null_mut()));
    let size = ARROW_STREAM_CONFIGURATION_OPTIONS_MIN_SIZE;
    for struct_size in [0, size - 8] {
        let mut buf = OptionsBuffer::<CArrowStreamConfigurationOptions>::new(struct_size, 0xAA);
        let before = buf.0;
        assert!(!zerobus_arrow_get_default_config(buf.as_options()));
        assert_eq!(buf.0, before, "struct_size {struct_size} wrote bytes");
    }
}

#[test]
fn test_arrow_compression_unknown_value_rejected() {
    assert_eq!(
        crate::arrow::c_to_compression(ZEROBUS_ARROW_COMPRESSION_NONE).unwrap(),
        databricks_zerobus_ingest_sdk::ArrowCompression::Uncompressed
    );
    assert_eq!(
        crate::arrow::c_to_compression(ZEROBUS_ARROW_COMPRESSION_LZ4_FRAME).unwrap(),
        databricks_zerobus_ingest_sdk::ArrowCompression::IpcLz4
    );
    assert_eq!(
        crate::arrow::c_to_compression(ZEROBUS_ARROW_COMPRESSION_ZSTD).unwrap(),
        databricks_zerobus_ingest_sdk::ArrowCompression::IpcZstd
    );
    assert_eq!(
        crate::arrow::c_to_compression(ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD).unwrap(),
        databricks_zerobus_ingest_sdk::ArrowCompression::GrpcZstd
    );
    let message = invalid_argument_message(crate::arrow::c_to_compression(999));
    assert!(message.contains("999"), "{message}");
    assert!(
        message.contains("ZEROBUS_ARROW_COMPRESSION_NONE"),
        "{message}"
    );
    assert!(
        message.contains("ZEROBUS_ARROW_COMPRESSION_LZ4_FRAME"),
        "{message}"
    );
    assert!(
        message.contains("ZEROBUS_ARROW_COMPRESSION_ZSTD"),
        "{message}"
    );
    assert!(
        message.contains("ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD"),
        "{message}"
    );
}

#[test]
fn test_arrow_pause_wait_presence_uses_default_or_value() {
    let mut options = default_arrow_config();
    assert_eq!(crate::arrow::c_to_stream_paused_ms(&options), None);
    options.has_stream_paused_max_wait_time_ms = true;
    options.stream_paused_max_wait_time_ms = 321;
    assert_eq!(crate::arrow::c_to_stream_paused_ms(&options), Some(321));
}

#[test]
fn test_max_inflight_requests_conversion_is_checked() {
    // The reader accepts the core crash bound and rejects anything above it:
    // a huge value panics `Semaphore::new` in the core or exceeds what the
    // landing zone can hold.
    let limit: u64 = databricks_zerobus_ingest_sdk::internal::MAX_INFLIGHT_REQUESTS_LIMIT as u64;
    let mut options = default_config();
    options.max_inflight_requests = limit;
    assert_eq!(
        options.max_inflight_requests_usize().unwrap(),
        limit as usize
    );
    options.max_inflight_requests = limit + 1;
    assert!(matches!(
        options.max_inflight_requests_usize(),
        Err(ZerobusError::InvalidArgument(message))
            if message == format!(
                "max_inflight_requests {} exceeds the maximum {limit}",
                limit + 1
            )
    ));
    // A value that cannot narrow to `usize` on this target is still above the
    // maximum, so the check rejects it before the cast.
    options.max_inflight_requests = u64::MAX;
    assert!(matches!(
        options.max_inflight_requests_usize(),
        Err(ZerobusError::InvalidArgument(message))
            if message == format!(
                "max_inflight_requests {} exceeds the maximum {limit}",
                u64::MAX
            )
    ));
}

#[test]
fn test_arrow_max_inflight_batches_conversion_is_checked() {
    // The reader accepts the core crash bound and rejects anything above it:
    // a huge bound panics the bounded channel and the semaphore in the core.
    let limit = databricks_zerobus_ingest_sdk::internal::MAX_INFLIGHT_BATCHES_LIMIT as u64;
    let mut options = default_arrow_config();
    options.max_inflight_batches = limit;
    assert_eq!(
        options.max_inflight_batches_usize().unwrap(),
        limit as usize
    );
    options.max_inflight_batches = limit + 1;
    assert!(matches!(
        options.max_inflight_batches_usize(),
        Err(ZerobusError::InvalidArgument(message))
            if message == format!(
                "max_inflight_batches {} exceeds the maximum {limit}",
                limit + 1
            )
    ));
    // A value that cannot narrow to `usize` on this target is still above the
    // maximum, so the check rejects it before the cast.
    options.max_inflight_batches = u64::MAX;
    assert!(matches!(
        options.max_inflight_batches_usize(),
        Err(ZerobusError::InvalidArgument(message))
            if message == format!(
                "max_inflight_batches {} exceeds the maximum {limit}",
                u64::MAX
            )
    ));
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
        ..unwritten_result()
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
fn test_builder_with_producer_id() {
    let endpoint_c = CString::new("https://workspace.zerobus.databricks.com").unwrap();
    let id_c = CString::new("team/app-1").unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint_c.as_ptr());
    zerobus_sdk_builder_producer_id(builder, id_c.as_ptr());

    let mut result = CResult::success();
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(result.success);
    assert!(!sdk.is_null());
    zerobus_sdk_free(sdk);
}

/// Builds with the given producer id values, set in order, and returns the
/// build error message and whether it is retryable. Panics if the build
/// succeeds.
fn producer_id_build_error(values: &[Option<&[u8]>]) -> (String, bool) {
    let endpoint_c = CString::new("https://workspace.zerobus.databricks.com").unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint_c.as_ptr());
    for value in values {
        match value {
            Some(v) => {
                let v_c = CString::new(*v).unwrap();
                zerobus_sdk_builder_producer_id(builder, v_c.as_ptr());
            }
            None => zerobus_sdk_builder_producer_id(builder, ptr::null()),
        }
    }

    let mut result = CResult::success();
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(sdk.is_null());
    assert!(!result.success);
    let msg = unsafe { CStr::from_ptr(result.error_message) }
        .to_string_lossy()
        .into_owned();
    zerobus_free_error_message(result.error_message);
    (msg, result.is_retryable)
}

#[test]
fn test_builder_invalid_producer_id_fails_build() {
    let (msg, is_retryable) = producer_id_build_error(&[Some(b"team a")]);
    assert!(!is_retryable);
    assert!(msg.contains("producer_id"), "unexpected message: {msg}");
}

#[test]
fn test_builder_invalid_utf8_producer_id_fails_build() {
    // Invalid UTF-8 must fail the build, not be dropped.
    let (msg, is_retryable) = producer_id_build_error(&[Some(b"team\xff")]);
    assert!(!is_retryable);
    assert!(msg.contains("producer_id"), "unexpected message: {msg}");
}

#[test]
fn test_builder_empty_producer_id_clears_earlier_value() {
    let endpoint_c = CString::new("https://workspace.zerobus.databricks.com").unwrap();
    let invalid_c = CString::new("team a").unwrap();
    let empty_c = CString::new("").unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint_c.as_ptr());
    zerobus_sdk_builder_producer_id(builder, invalid_c.as_ptr());
    zerobus_sdk_builder_producer_id(builder, empty_c.as_ptr());

    let mut result = CResult::success();
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(result.success);
    assert!(!sdk.is_null());
    zerobus_sdk_free(sdk);
}

#[test]
fn test_builder_null_producer_id_is_noop() {
    // Null keeps the earlier invalid value, so the build still fails on it.
    let (msg, _) = producer_id_build_error(&[Some(b"team a"), None]);
    assert!(msg.contains("producer_id"), "unexpected message: {msg}");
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
        ..unwritten_result()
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
    zerobus_sdk_builder_producer_id(ptr::null_mut(), s.as_ptr());
    zerobus_sdk_builder_connection_per_stream(ptr::null_mut(), false);
    zerobus_sdk_builder_disable_tls(ptr::null_mut());
    zerobus_sdk_builder_token_cache_enabled(ptr::null_mut(), false);
    zerobus_sdk_builder_token_refresh_buffer_ms(ptr::null_mut(), 0);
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
        ..unwritten_result()
    };
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(result.success);
    assert!(!sdk.is_null());
    zerobus_sdk_free(sdk);
}

fn new_tls_builder(endpoint: &str) -> *mut crate::CZerobusSdkBuilder {
    let endpoint = CString::new(endpoint).unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
    builder
}

/// Runs one TLS setter and checks that it succeeds.
fn tls_set(call: impl FnOnce(&mut CResult) -> bool) {
    let mut result = unwritten_result();
    assert!(call(&mut result));
    assert!(result.success);
}

/// Turns the system CA certificates off and checks the mock's `localhost` name.
fn tls_roots_off_localhost(builder: *mut crate::CZerobusSdkBuilder) {
    tls_set(|r| crate::zerobus_sdk_builder_tls_without_native_roots(builder, r));
    let domain = CString::new("localhost").unwrap();
    tls_set(|r| crate::zerobus_sdk_builder_tls_domain_name(builder, domain.as_ptr(), r));
}

/// Trusts only `ca_pem` for the mock's `localhost` certificate.
fn tls_trust_only(builder: *mut crate::CZerobusSdkBuilder, ca_pem: &[u8]) {
    tls_set(|r| {
        crate::zerobus_sdk_builder_tls_ca_certificate_pem(builder, ca_pem.as_ptr(), ca_pem.len(), r)
    });
    tls_roots_off_localhost(builder);
}

/// Builds the SDK and creates one JSON stream. Frees both and returns the
/// create result; the caller frees a failure message.
fn tls_connect(builder: *mut crate::CZerobusSdkBuilder) -> CResult {
    let mut result = unwritten_result();
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(result.success, "SDK build failed");
    assert!(!sdk.is_null());
    let table = CString::new("main.default.tls_test").unwrap();
    let mut options = default_config();
    options.record_type = ZEROBUS_RECORD_TYPE_JSON;
    options.recovery = false;
    options.has_create_retries = true;
    options.create_retries = 0;
    let mut result = unwritten_result();
    let stream = crate::zerobus_sdk_create_stream_with_headers_provider(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        Some(empty_headers),
        ptr::null_mut(),
        None,
        &options,
        &mut result,
    );
    assert_eq!(stream.is_null(), !result.success);
    if !stream.is_null() {
        zerobus_stream_free(stream);
    }
    zerobus_sdk_free(sdk);
    result
}

fn assert_tls_connects(builder: *mut crate::CZerobusSdkBuilder, why: &str) {
    assert!(tls_connect(builder).success, "{why}");
}

fn assert_tls_connect_fails(builder: *mut crate::CZerobusSdkBuilder, code: i32, retryable: bool) {
    let result = tls_connect(builder);
    assert!(!result.success);
    assert_eq!(result.error_code, code);
    assert_eq!(result.is_retryable, retryable);
    zerobus_free_error_message(result.error_message);
}

fn assert_tls_validation_error(result: &mut CResult, error_code: i32, expected_message: &str) {
    assert!(!result.success);
    assert!(!result.is_retryable);
    assert_eq!(result.error_code, error_code);
    let message = unsafe { CStr::from_ptr(result.error_message) }.to_bytes();
    assert_eq!(message, expected_message.as_bytes());
    zerobus_free_error_message(result.error_message);
    result.error_message = ptr::null_mut();
}

#[test]
fn test_tls_http_endpoint_stays_plaintext_with_ca_pem() {
    let (_server, endpoint, _task) = start_ffi_mock_server();
    let ca = rcgen::generate_simple_self_signed(vec!["ca".to_string()])
        .unwrap()
        .cert
        .pem();
    let builder = new_tls_builder(&endpoint);
    tls_trust_only(builder, ca.as_bytes());
    assert_tls_connects(
        builder,
        "an http:// endpoint stays plaintext with TLS settings",
    );
}

#[test]
fn test_tls_http_endpoint_rejects_missing_ca_file() {
    let (_server, endpoint, _task) = start_ffi_mock_server();
    let missing = CString::new("/nonexistent/ca.pem").unwrap();
    let builder = new_tls_builder(&endpoint);
    tls_set(|r| crate::zerobus_sdk_builder_tls_ca_certificate_file(builder, missing.as_ptr(), r));
    assert_tls_connect_fails(builder, crate::ZEROBUS_ERROR_INVALID_ARGUMENT, false);
}

struct TlsTempFile(std::path::PathBuf);

impl TlsTempFile {
    fn new(label: &str, contents: &[u8]) -> Self {
        static NEXT_FILE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "zerobus-ffi-tls-{}-{}-{label}.pem",
            std::process::id(),
            NEXT_FILE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::write(&path, contents).unwrap();
        Self(path)
    }

    fn c_path(&self) -> CString {
        CString::new(self.0.to_str().unwrap()).unwrap()
    }
}

impl Drop for TlsTempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn test_tls_builder_setters_reject_null_builder() {
    let bytes = [1u8];
    let text = CString::new("x").unwrap();
    let cases: [(&str, Box<dyn Fn(&mut CResult) -> bool + '_>); 6] = [
        (
            "CA PEM",
            Box::new(|result| {
                crate::zerobus_sdk_builder_tls_ca_certificate_pem(
                    ptr::null_mut(),
                    bytes.as_ptr(),
                    bytes.len(),
                    result,
                )
            }),
        ),
        (
            "CA file",
            Box::new(|result| {
                crate::zerobus_sdk_builder_tls_ca_certificate_file(
                    ptr::null_mut(),
                    text.as_ptr(),
                    result,
                )
            }),
        ),
        (
            "client identity PEM",
            Box::new(|result| {
                crate::zerobus_sdk_builder_tls_client_identity_pem(
                    ptr::null_mut(),
                    bytes.as_ptr(),
                    bytes.len(),
                    bytes.as_ptr(),
                    bytes.len(),
                    result,
                )
            }),
        ),
        (
            "client identity files",
            Box::new(|result| {
                crate::zerobus_sdk_builder_tls_client_identity_files(
                    ptr::null_mut(),
                    text.as_ptr(),
                    text.as_ptr(),
                    result,
                )
            }),
        ),
        (
            "domain name",
            Box::new(|result| {
                crate::zerobus_sdk_builder_tls_domain_name(ptr::null_mut(), text.as_ptr(), result)
            }),
        ),
        (
            "native roots",
            Box::new(|result| {
                crate::zerobus_sdk_builder_tls_without_native_roots(ptr::null_mut(), result)
            }),
        ),
    ];
    for (name, call) in cases {
        let mut result = presumed_success_result();
        assert!(!call(&mut result), "{name} accepted a null builder");
        assert_tls_validation_error(
            &mut result,
            crate::ZEROBUS_ERROR_INVALID_POINTER,
            "Builder pointer is null",
        );
    }
}

#[test]
fn test_tls_builder_validation_errors_keep_prior_settings() {
    type BytesSetter = fn(*mut crate::CZerobusSdkBuilder, *const u8, usize, &mut CResult) -> bool;
    type StrSetter = fn(*mut crate::CZerobusSdkBuilder, *const c_char, &mut CResult) -> bool;
    let client = rcgen::generate_simple_self_signed(vec!["ffi-client".to_string()]).unwrap();
    let (cert, key) = (client.cert.pem(), client.key_pair.serialize_pem());
    let (_server, endpoint, ca_pem) = crate::common::RUNTIME
        .block_on(zerobus_test_support::grpc::start_mock_mtls_server(
            cert.as_bytes(),
        ))
        .unwrap();
    let builder = new_tls_builder(&endpoint);
    tls_trust_only(builder, &ca_pem);
    tls_set(|r| {
        crate::zerobus_sdk_builder_tls_client_identity_pem(
            builder,
            cert.as_ptr(),
            cert.len(),
            key.as_ptr(),
            key.len(),
            r,
        )
    });
    let check = |call: &dyn Fn(&mut CResult) -> bool, code, message: &str| {
        let mut result = presumed_success_result();
        assert!(!call(&mut result), "accepted: {message}");
        assert_tls_validation_error(&mut result, code, message);
    };
    let pointer = crate::ZEROBUS_ERROR_INVALID_POINTER;
    let invalid = crate::ZEROBUS_ERROR_INVALID_ARGUMENT;

    // PEM inputs: a NULL pointer, then zero length. The other PEM argument of
    // the identity call is valid.
    let pem = [0u8];
    let bytes_setters: [(BytesSetter, &str, &str); 3] = [
        (
            |b, p, n, r| crate::zerobus_sdk_builder_tls_ca_certificate_pem(b, p, n, r),
            "TLS CA certificate PEM must not be empty",
            "Invalid argument: TLS CA certificate PEM pointer is null.",
        ),
        (
            |b, p, n, r| {
                crate::zerobus_sdk_builder_tls_client_identity_pem(b, p, n, [0u8].as_ptr(), 1, r)
            },
            "TLS client certificate PEM must not be empty",
            "Invalid argument: TLS client certificate PEM pointer is null.",
        ),
        (
            |b, p, n, r| {
                crate::zerobus_sdk_builder_tls_client_identity_pem(b, [0u8].as_ptr(), 1, p, n, r)
            },
            "TLS client key PEM must not be empty",
            "Invalid argument: TLS client key PEM pointer is null.",
        ),
    ];
    for (set, empty_message, null_message) in bytes_setters {
        check(&|r| set(builder, ptr::null(), 1, r), pointer, null_message);
        check(
            &|r| set(builder, pem.as_ptr(), 0, r),
            invalid,
            empty_message,
        );
    }

    // String inputs: NULL, empty and non-UTF-8. The other path of the identity
    // call is valid.
    let empty = CString::new("").unwrap();
    let bad_utf8 = CString::from_vec_with_nul(vec![0xff, 0]).unwrap();
    let str_setters: [(StrSetter, &str, &str, &str); 4] = [
        (
            |b, p, r| crate::zerobus_sdk_builder_tls_ca_certificate_file(b, p, r),
            "TLS CA certificate path must not be empty",
            "Invalid argument: TLS CA certificate path pointer is null.",
            "Invalid argument: TLS CA certificate path is not valid UTF-8.",
        ),
        (
            |b, p, r| crate::zerobus_sdk_builder_tls_client_identity_files(b, p, c"x".as_ptr(), r),
            "TLS client certificate path must not be empty",
            "Invalid argument: TLS client certificate path pointer is null.",
            "Invalid argument: TLS client certificate path is not valid UTF-8.",
        ),
        (
            |b, p, r| crate::zerobus_sdk_builder_tls_client_identity_files(b, c"x".as_ptr(), p, r),
            "TLS client key path must not be empty",
            "Invalid argument: TLS client key path pointer is null.",
            "Invalid argument: TLS client key path is not valid UTF-8.",
        ),
        (
            |b, p, r| crate::zerobus_sdk_builder_tls_domain_name(b, p, r),
            "TLS domain name must not be empty",
            "Invalid argument: TLS domain name pointer is null.",
            "Invalid argument: TLS domain name is not valid UTF-8.",
        ),
    ];
    for (set, empty_message, null_message, utf8_message) in str_setters {
        check(&|r| set(builder, ptr::null(), r), pointer, null_message);
        check(&|r| set(builder, empty.as_ptr(), r), invalid, empty_message);
        check(
            &|r| set(builder, bad_utf8.as_ptr(), r),
            invalid,
            utf8_message,
        );
    }
    let url = CString::new("https://localhost:443").unwrap();
    check(
        &|r| crate::zerobus_sdk_builder_tls_domain_name(builder, url.as_ptr(), r),
        invalid,
        "TLS domain name \"https://localhost:443\" is not a DNS name or an IP address: invalid dns name",
    );

    // A rejected setter must not change the CA, the roots, the domain name or
    // the identity: any stored value would make this connect fail.
    assert_tls_connects(builder, "a rejected TLS setter changed the builder");
}

#[test]
fn test_tls_ca_pem_appends_and_system_roots_do_not_trust_mock_cert() {
    let (_server, endpoint, ca_pem) = crate::common::RUNTIME
        .block_on(zerobus_test_support::grpc::start_mock_tls_server())
        .unwrap();
    let other_ca = rcgen::generate_simple_self_signed(vec!["other".to_string()])
        .unwrap()
        .cert
        .pem();
    let no_cert = b"not a PEM certificate";
    let builder = new_tls_builder(&endpoint);
    tls_trust_only(builder, &ca_pem);
    // A later CA adds to the first one, and CA data with no certificate is
    // ignored while another CA is usable.
    for pem in [other_ca.as_bytes(), no_cert.as_slice()] {
        tls_set(|r| {
            crate::zerobus_sdk_builder_tls_ca_certificate_pem(builder, pem.as_ptr(), pem.len(), r)
        });
    }
    assert_tls_connects(builder, "the first CA should stay trusted");

    assert_tls_connect_fails(
        new_tls_builder(&endpoint),
        crate::ZEROBUS_ERROR_CREATE_STREAM,
        true,
    );
}

#[test]
fn test_tls_ca_file_trusts_the_mock_certificate() {
    let (_server, endpoint, ca_pem) = crate::common::RUNTIME
        .block_on(zerobus_test_support::grpc::start_mock_tls_server())
        .unwrap();
    let ca_file = TlsTempFile::new("ca", &ca_pem);
    let ca_path = ca_file.c_path();
    let builder = new_tls_builder(&endpoint);
    tls_set(|r| crate::zerobus_sdk_builder_tls_ca_certificate_file(builder, ca_path.as_ptr(), r));
    // No domain name override: the endpoint host is checked.
    tls_set(|r| crate::zerobus_sdk_builder_tls_without_native_roots(builder, r));
    assert_tls_connects(builder, "the CA file should trust the mock certificate");
}

#[test]
fn test_tls_mtls_identity_pem_files_and_missing_identity() {
    let client = rcgen::generate_simple_self_signed(vec!["ffi-client".to_string()]).unwrap();
    let client_cert = client.cert.pem();
    let client_key = client.key_pair.serialize_pem();
    let (_server, endpoint, server_ca) = crate::common::RUNTIME
        .block_on(zerobus_test_support::grpc::start_mock_mtls_server(
            client_cert.as_bytes(),
        ))
        .unwrap();

    let builder = new_tls_builder(&endpoint);
    tls_trust_only(builder, &server_ca);
    assert_tls_connect_fails(builder, crate::ZEROBUS_ERROR_CREATE_STREAM, true);

    let builder = new_tls_builder(&endpoint);
    tls_trust_only(builder, &server_ca);
    tls_set(|r| {
        crate::zerobus_sdk_builder_tls_client_identity_pem(
            builder,
            client_cert.as_ptr(),
            client_cert.len(),
            client_key.as_ptr(),
            client_key.len(),
            r,
        )
    });
    assert_tls_connects(builder, "the identity PEM should satisfy the mock server");

    let cert_file = TlsTempFile::new("client-cert", client_cert.as_bytes());
    let key_file = TlsTempFile::new("client-key", client_key.as_bytes());
    let (cert_path, key_path) = (cert_file.c_path(), key_file.c_path());
    let builder = new_tls_builder(&endpoint);
    tls_trust_only(builder, &server_ca);
    tls_set(|r| {
        crate::zerobus_sdk_builder_tls_client_identity_files(
            builder,
            cert_path.as_ptr(),
            key_path.as_ptr(),
            r,
        )
    });
    assert_tls_connects(builder, "the identity files should satisfy the mock server");
}

#[test]
fn test_tls_domain_name_replaces_and_must_match_mock_certificate() {
    let (_server, endpoint, ca_pem) = crate::common::RUNTIME
        .block_on(zerobus_test_support::grpc::start_mock_tls_server())
        .unwrap();
    let wrong = CString::new("wrong.example").unwrap();
    let builder = new_tls_builder(&endpoint);
    // `localhost` matches the mock; the later wrong name replaces it.
    tls_trust_only(builder, &ca_pem);
    tls_set(|r| crate::zerobus_sdk_builder_tls_domain_name(builder, wrong.as_ptr(), r));
    assert_tls_connect_fails(builder, crate::ZEROBUS_ERROR_CREATE_STREAM, true);
}

#[test]
fn test_tls_connect_errors_follow_the_core_classes() {
    let (_server, endpoint, _ca_pem) = crate::common::RUNTIME
        .block_on(zerobus_test_support::grpc::start_mock_tls_server())
        .unwrap();
    let bad_pem = b"not a PEM certificate";

    // System roots off and no CA at all.
    let builder = new_tls_builder(&endpoint);
    tls_set(|r| crate::zerobus_sdk_builder_tls_without_native_roots(builder, r));
    assert_tls_connect_fails(builder, crate::ZEROBUS_ERROR_INVALID_ARGUMENT, false);

    // CA PEM data with no certificate leaves no trusted CA.
    let builder = new_tls_builder(&endpoint);
    tls_set(|r| {
        crate::zerobus_sdk_builder_tls_ca_certificate_pem(
            builder,
            bad_pem.as_ptr(),
            bad_pem.len(),
            r,
        )
    });
    tls_set(|r| crate::zerobus_sdk_builder_tls_without_native_roots(builder, r));
    assert_tls_connect_fails(builder, crate::ZEROBUS_ERROR_INVALID_ARGUMENT, false);

    // The same content from a file is retryable: a rotation may be in progress.
    let bad_file = TlsTempFile::new("bad-ca", bad_pem);
    let bad_path = bad_file.c_path();
    let builder = new_tls_builder(&endpoint);
    tls_set(|r| crate::zerobus_sdk_builder_tls_ca_certificate_file(builder, bad_path.as_ptr(), r));
    tls_set(|r| crate::zerobus_sdk_builder_tls_without_native_roots(builder, r));
    assert_tls_connect_fails(builder, crate::ZEROBUS_ERROR_CHANNEL_CREATION, true);
}

#[test]
fn test_tls_setters_and_disable_tls_use_last_call() {
    let (_server, endpoint, ca_pem) = crate::common::RUNTIME
        .block_on(zerobus_test_support::grpc::start_mock_tls_server())
        .unwrap();
    let client = rcgen::generate_simple_self_signed(vec!["ffi-client".to_string()]).unwrap();
    let client_cert = client.cert.pem();
    let client_key = client.key_pair.serialize_pem();
    let ca_file = TlsTempFile::new("ca", &ca_pem);
    let cert_file = TlsTempFile::new("client-cert", client_cert.as_bytes());
    let key_file = TlsTempFile::new("client-key", client_key.as_bytes());
    let (ca_path, cert_path, key_path) = (ca_file.c_path(), cert_file.c_path(), key_file.c_path());
    let domain = CString::new("localhost").unwrap();

    // disable_tls after the TLS setters: a plaintext channel cannot reach the
    // TLS mock.
    let builder = new_tls_builder(&endpoint);
    tls_trust_only(builder, &ca_pem);
    zerobus_sdk_builder_disable_tls(builder);
    let result = tls_connect(builder);
    assert!(!result.success, "disable_tls after a TLS setter should win");
    zerobus_free_error_message(result.error_message);

    // Each TLS setter after disable_tls turns TLS on again with the earlier
    // settings. The values repeat or add to what tls_trust_only set.
    type Setter<'a> = Box<dyn Fn(*mut crate::CZerobusSdkBuilder, &mut CResult) -> bool + 'a>;
    let setters: [(&str, Setter); 6] = [
        (
            "CA PEM",
            Box::new(|b, r| {
                crate::zerobus_sdk_builder_tls_ca_certificate_pem(
                    b,
                    ca_pem.as_ptr(),
                    ca_pem.len(),
                    r,
                )
            }),
        ),
        (
            "CA file",
            Box::new(|b, r| {
                crate::zerobus_sdk_builder_tls_ca_certificate_file(b, ca_path.as_ptr(), r)
            }),
        ),
        (
            "identity PEM",
            Box::new(|b, r| {
                crate::zerobus_sdk_builder_tls_client_identity_pem(
                    b,
                    client_cert.as_ptr(),
                    client_cert.len(),
                    client_key.as_ptr(),
                    client_key.len(),
                    r,
                )
            }),
        ),
        (
            "identity files",
            Box::new(|b, r| {
                crate::zerobus_sdk_builder_tls_client_identity_files(
                    b,
                    cert_path.as_ptr(),
                    key_path.as_ptr(),
                    r,
                )
            }),
        ),
        (
            "domain name",
            Box::new(|b, r| crate::zerobus_sdk_builder_tls_domain_name(b, domain.as_ptr(), r)),
        ),
        (
            "without native roots",
            Box::new(|b, r| crate::zerobus_sdk_builder_tls_without_native_roots(b, r)),
        ),
    ];
    for (name, set) in setters {
        let builder = new_tls_builder(&endpoint);
        tls_trust_only(builder, &ca_pem);
        zerobus_sdk_builder_disable_tls(builder);
        tls_set(|r| set(builder, r));
        assert_tls_connects(builder, name);
    }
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
        ..unwritten_result()
    };
    let sdk = zerobus_sdk_builder_build(builder, &mut build_result as *mut CResult);
    assert!(build_result.success, "SDK build should succeed");
    assert!(!sdk.is_null(), "SDK pointer should be non-null");

    let table = CString::new("main.default.events").unwrap();
    let client_id = CString::new("client-id").unwrap();
    let client_secret = CString::new("client-secret").unwrap();
    let mut opts = default_config();
    opts.record_type = 2; // JSON stream: no proto descriptor required.

    let mut create_result = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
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

// A clone taken at create entry keeps the SDK alive when the caller frees
// its handle; the free drops only the caller's reference.
#[test]
fn test_sdk_arc_survives_handle_free() {
    let sdk = build_unreachable_sdk();
    let sdk_arc = unsafe { crate::stream::clone_sdk_arc(sdk) };
    assert_eq!(std::sync::Arc::strong_count(&sdk_arc), 2);
    zerobus_sdk_free(sdk);
    assert_eq!(std::sync::Arc::strong_count(&sdk_arc), 1);
    assert_eq!(sdk_arc.zerobus_endpoint, "http://127.0.0.1:1");
}

// The caller frees the SDK right after scheduling. The task must still run on
// the SDK it cloned and call back exactly once.
#[test]
fn test_async_creates_call_back_after_sdk_free() {
    extern "C" fn headers_callback(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        unsafe {
            *out = CHeaders {
                struct_size: std::mem::size_of::<CHeaders>(),
                headers: ptr::null_mut(),
                count: 0,
                error_message: ptr::null_mut(),
            };
        }
    }

    for entry in ["oauth", "headers", "stream_auth"] {
        let sdk = build_unreachable_sdk();
        let table = CString::new("main.default.events").unwrap();
        let client_id = CString::new("client-id").unwrap();
        let client_secret = CString::new("client-secret").unwrap();
        let opts = json_stream_config();
        let mut create_result = unwritten_result();
        let (user_data, receiver) = create_stream_outcome_channel();
        let (started, entry_point) = if entry == "stream_auth" {
            let mut auth: crate::CStreamAuth = unsafe { std::mem::zeroed() };
            auth.struct_size = std::mem::size_of::<crate::CStreamAuth>();
            auth.kind = crate::CStreamAuthKind::OAUTH;
            auth.client_id = client_id.as_ptr();
            auth.client_secret = client_secret.as_ptr();
            (
                crate::zerobus_sdk_create_stream_with_auth_async(
                    sdk,
                    table.as_ptr(),
                    ptr::null(),
                    0,
                    &auth as *const _,
                    &opts as *const _,
                    Some(send_create_stream_outcome),
                    user_data,
                    &mut create_result as *mut CResult,
                ),
                "create_stream_with_auth_async",
            )
        } else if entry == "headers" {
            (
                zerobus_sdk_create_stream_with_headers_provider_async(
                    sdk,
                    table.as_ptr(),
                    ptr::null(),
                    0,
                    Some(headers_callback),
                    ptr::null_mut(),
                    None,
                    &opts as *const _,
                    Some(send_create_stream_outcome),
                    user_data,
                    &mut create_result as *mut CResult,
                ),
                "create_stream_with_headers_provider_async",
            )
        } else {
            (
                zerobus_sdk_create_stream_async(
                    sdk,
                    table.as_ptr(),
                    ptr::null(),
                    0,
                    client_id.as_ptr(),
                    client_secret.as_ptr(),
                    &opts as *const _,
                    Some(send_create_stream_outcome),
                    user_data,
                    &mut create_result as *mut CResult,
                ),
                "create_stream_async",
            )
        };
        assert_create_stream_scheduled(started, user_data, &create_result, entry_point);
        zerobus_sdk_free(sdk);

        let outcome = receiver
            .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
            .expect("callback should run after SDK free");
        let (stream_is_null, callback_success, callback_retryable) =
            (outcome.0, outcome.1, outcome.2);
        assert!(
            stream_is_null,
            "{entry_point}: callback should receive a null stream on failure"
        );
        assert!(
            !callback_success,
            "{entry_point}: callback result should indicate failure"
        );
        assert!(
            callback_retryable,
            "{entry_point}: a connection failure should be reported as retryable"
        );
        assert!(
            matches!(
                receiver.recv_timeout(Duration::from_secs(1)),
                Err(mpsc::RecvTimeoutError::Disconnected)
            ),
            "{entry_point}: callback should run only once"
        );
    }
}

// The blocking Arrow create runs on the SDK it cloned and reports the
// network failure as retryable.
#[test]
fn test_create_arrow_stream_unreachable_reports_retryable_error() {
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let client_id = CString::new("client-id").unwrap();
    let client_secret = CString::new("client-secret").unwrap();
    let schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "id",
        arrow_schema::DataType::Int64,
        false,
    )]);
    let mut schema_bytes = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut schema_bytes, &schema).unwrap();
    writer.finish().unwrap();
    drop(writer);
    let mut opts = default_arrow_config();
    opts.recovery = false;
    opts.recovery_timeout_ms = 2_000;
    let mut create_result = presumed_success_result();
    let probe = unsafe { crate::stream::clone_sdk_arc(sdk) };

    let stream = zerobus_sdk_create_arrow_stream(
        sdk,
        table.as_ptr(),
        schema_bytes.as_ptr(),
        schema_bytes.len(),
        client_id.as_ptr(),
        client_secret.as_ptr(),
        &opts as *const _,
        &mut create_result as *mut CResult,
    );

    assert!(stream.is_null(), "create_arrow_stream should fail");
    assert!(!create_result.success, "result should indicate failure");
    assert!(
        create_result.is_retryable,
        "retryable create failures must set is_retryable=true"
    );
    assert_eq!(
        std::sync::Arc::strong_count(&probe),
        2,
        "create should drop its SDK clone"
    );

    drop(probe);
    zerobus_free_error_message(create_result.error_message);
    zerobus_sdk_free(sdk);
}

// Sync recreate clones the SDK before it checks the stream, so a null stream
// must fail cleanly and leave the caller's handle valid to free.
#[test]
fn test_recreate_stream_null_stream_is_non_retryable_error() {
    let sdk = build_unreachable_sdk();
    let mut r = presumed_success_result();
    let probe = unsafe { crate::stream::clone_sdk_arc(sdk) };

    let stream = zerobus_sdk_recreate_stream(sdk, ptr::null_mut(), &mut r as *mut CResult);

    assert!(stream.is_null(), "a null stream must not be recreated");
    assert!(!r.success, "result should indicate failure");
    assert!(!r.is_retryable, "a null stream is a caller error");
    assert_eq!(
        std::sync::Arc::strong_count(&probe),
        2,
        "recreate should drop its SDK clone"
    );

    drop(probe);
    zerobus_free_error_message(r.error_message);
    zerobus_sdk_free(sdk);
}

// Async recreate also clones the SDK before it checks the stream. A null
// stream must fail before any spawn and drop that clone.
#[test]
fn test_recreate_stream_async_null_stream_is_non_retryable_error() {
    extern "C" fn unscheduled_callback(
        _stream: *mut crate::CZerobusStream,
        _result: *const CResult,
        _user_data: *mut std::ffi::c_void,
    ) {
    }

    let sdk = build_unreachable_sdk();
    let mut r = CResult {
        is_retryable: true,
        ..presumed_success_result()
    };
    let probe = unsafe { crate::stream::clone_sdk_arc(sdk) };

    let started = zerobus_sdk_recreate_stream_async(
        sdk,
        ptr::null_mut(),
        Some(unscheduled_callback),
        ptr::null_mut(),
        &mut r as *mut CResult,
    );

    assert!(!started, "a null stream must not be scheduled");
    assert!(!r.success, "result should indicate failure");
    assert!(!r.is_retryable, "a null stream is a caller error");
    assert_eq!(
        std::sync::Arc::strong_count(&probe),
        2,
        "recreate should drop its SDK clone"
    );

    drop(probe);
    zerobus_free_error_message(r.error_message);
    zerobus_sdk_free(sdk);
}

#[test]
fn test_create_arrow_stream_failure_preserves_typed_error() {
    let table = CString::new("main.default.events").unwrap();
    let credential = CString::new("credential").unwrap();
    let schema_bytes = one_field_schema_ipc_bytes();
    let mut options = default_arrow_config();
    options.recovery = false;
    options.recovery_timeout_ms = 2_000;
    let mut auth: crate::CStreamAuth = unsafe { std::mem::zeroed() };
    auth.struct_size = std::mem::size_of::<crate::CStreamAuth>();
    auth.kind = crate::CStreamAuthKind::OAUTH;
    auth.client_id = credential.as_ptr();
    auth.client_secret = credential.as_ptr();

    // The plain create and the auth-based OAuth create keep the same typed error.
    for with_auth in [false, true] {
        // The token endpoint answers 500 at once, so the fetch fails with
        // TokenFetchError well before the attempt deadline. A closed port is not
        // enough: Windows takes about 2 s to refuse a loopback connect. It
        // answers once, so each create gets its own endpoint and SDK.
        let token_url = crate::token::token_tests::serve_once("500 Internal Server Error", "{}");
        let endpoint_c = CString::new("http://127.0.0.1:1").unwrap();
        let uc_c = CString::new(token_url).unwrap();
        let builder = zerobus_sdk_builder_new();
        zerobus_sdk_builder_endpoint(builder, endpoint_c.as_ptr());
        zerobus_sdk_builder_unity_catalog_url(builder, uc_c.as_ptr());
        zerobus_sdk_builder_disable_tls(builder);
        let mut build_result = unwritten_result();
        let sdk = zerobus_sdk_builder_build(builder, &mut build_result);
        assert!(
            build_result.success && !sdk.is_null(),
            "SDK build should succeed"
        );
        let mut result = presumed_success_result();
        let stream = if with_auth {
            crate::zerobus_sdk_create_arrow_stream_with_auth(
                sdk,
                table.as_ptr(),
                schema_bytes.as_ptr(),
                schema_bytes.len(),
                &auth,
                &options,
                &mut result,
            )
        } else {
            zerobus_sdk_create_arrow_stream(
                sdk,
                table.as_ptr(),
                schema_bytes.as_ptr(),
                schema_bytes.len(),
                credential.as_ptr(),
                credential.as_ptr(),
                &options,
                &mut result,
            )
        };
        let what = format!("with_auth: {with_auth}");
        assert!(stream.is_null(), "{what}");
        assert!(!result.success, "{what}");
        assert_eq!(
            result.error_code,
            crate::ZEROBUS_ERROR_TOKEN_FETCH,
            "{what}"
        );
        let fetch_is_retryable = ZerobusError::TokenFetchError(String::new()).is_retryable();
        assert_eq!(result.is_retryable, fetch_is_retryable, "{what}");
        assert_eq!(result.grpc_code, -1, "{what}");
        zerobus_free_error_message(result.error_message);
        zerobus_sdk_free(sdk);
    }
}

#[test]
fn test_arrow_create_empty_schema_is_non_retryable() {
    extern "C" fn empty_headers(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        unsafe {
            std::ptr::write(
                out,
                CHeaders {
                    struct_size: std::mem::size_of::<CHeaders>(),
                    headers: ptr::null_mut(),
                    count: 0,
                    error_message: ptr::null_mut(),
                },
            )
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
                Some(empty_headers),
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
        Some(send_create_stream_outcome),
        user_data,
        &mut create_result as *mut CResult,
    );
    assert_create_stream_scheduled(started, user_data, &create_result, "create_stream_async");

    let (stream_is_null, callback_success, callback_retryable, callback_message, fields) = receiver
        .recv_timeout(Duration::from_secs(2))
        .expect("callback should be invoked");
    // Async callbacks get the library's own size: the end of its last field.
    let end = crate::common::CRESULT_FIELDS_END;
    assert_eq!(fields, (end, crate::ZEROBUS_ERROR_INVALID_ARGUMENT, -1));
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
    extern "C" fn headers_callback(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        unsafe {
            std::ptr::write(
                out,
                CHeaders {
                    struct_size: std::mem::size_of::<CHeaders>(),
                    headers: ptr::null_mut(),
                    count: 0,
                    error_message: ptr::null_mut(),
                },
            )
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
        Some(headers_callback),
        ptr::null_mut(),
        None,
        ptr::null(),
        Some(send_create_stream_outcome),
        user_data,
        &mut create_result as *mut CResult,
    );
    assert_create_stream_scheduled(
        started,
        user_data,
        &create_result,
        "create_stream_with_headers_provider_async",
    );

    let (stream_is_null, callback_success, callback_retryable, callback_message, _) = receiver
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

pub(crate) type ArrowCreateOutcome = (bool, bool, bool, i32, i32);

pub(crate) struct ArrowCreateCompletions {
    calls: AtomicUsize,
    sender: mpsc::Sender<ArrowCreateOutcome>,
}

impl ArrowCreateCompletions {
    pub(crate) fn new() -> (&'static Self, mpsc::Receiver<ArrowCreateOutcome>) {
        let (sender, receiver) = mpsc::channel();
        // A late callback after a failed assert must not touch freed memory.
        let completions = Box::leak(Box::new(Self {
            calls: AtomicUsize::new(0),
            sender,
        }));
        (completions, receiver)
    }

    pub(crate) fn user_data(&self) -> *mut std::ffi::c_void {
        (self as *const Self).cast_mut().cast()
    }

    pub(crate) fn assert_no_more(
        &self,
        receiver: &mpsc::Receiver<ArrowCreateOutcome>,
        expected: usize,
    ) {
        assert!(receiver.recv_timeout(Duration::from_millis(100)).is_err());
        assert_eq!(self.calls.load(Ordering::SeqCst), expected);
    }
}

pub(crate) extern "C" fn record_arrow_create(
    stream: *mut CArrowStream,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
) {
    let completions = unsafe { &*(user_data as *const ArrowCreateCompletions) };
    let result = unsafe { &*result };
    completions.calls.fetch_add(1, Ordering::SeqCst);
    let _ = completions.sender.send((
        stream.is_null(),
        result.success,
        result.is_retryable,
        result.error_code,
        result.grpc_code,
    ));
}

// (stream_is_null, success, is_retryable, error_message, (struct_size, error_code, grpc_code))
// as the create callback saw them.
type CreateStreamOutcome = (bool, bool, bool, String, (usize, i32, i32));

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
        (
            result_ref.struct_size,
            result_ref.error_code,
            result_ref.grpc_code,
        ),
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

// Upper bound on waiting for a create callback.
const CREATE_CALLBACK_RECV_TIMEOUT: Duration = Duration::from_secs(10);

// JSON keeps the descriptor check out of the way, so a create reaches the
// network. Recovery is off and the 2 s `recovery_timeout_ms` cap is well below
// `CREATE_CALLBACK_RECV_TIMEOUT`, so a create that reaches the closed port
// always fails in time.
fn json_stream_config() -> crate::CStreamConfigurationOptions {
    let mut opts = default_config();
    opts.record_type = 2; // CRecordType::Json
    opts.recovery = false;
    opts.recovery_timeout_ms = 2_000;
    opts
}

#[cfg(feature = "pat-auth")]
mod pat_auth {
    use super::*;
    use crate::{zerobus_sdk_create_stream_with_pat, zerobus_sdk_create_stream_with_pat_async};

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
            Some(send_create_stream_outcome),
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
        let opts = json_stream_config();

        for token in ["", " ", "\t\r\n"] {
            let token_c = CString::new(token).unwrap();
            let mut create_result = presumed_success_result();

            let stream = zerobus_sdk_create_stream_with_pat(
                sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                token_c.as_ptr(),
                &opts as *const _,
                &mut create_result as *mut CResult,
            );

            assert!(
                stream.is_null(),
                "{token:?}: an empty token must not create a stream"
            );
            assert_eq!(
                create_result.error_code,
                crate::ZEROBUS_ERROR_INVALID_ARGUMENT
            );
            assert_eq!(create_result.grpc_code, -1);
            let (success, retryable, msg) = drain_result(&mut create_result);
            assert!(!success, "{token:?}: result should indicate failure");
            assert!(
                !retryable,
                "{token:?}: an empty token is a caller error and must not be retryable"
            );
            assert!(
                msg.contains("personal access token must not be empty"),
                "{token:?}: unexpected error message: {msg}"
            );
        }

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
        for token in ["", " ", "\t\r\n"] {
            let token = CString::new(token).unwrap();
            let (stream_is_null, callback_success, callback_retryable, callback_message, codes) =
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
            assert_eq!(
                (codes.1, codes.2),
                (crate::ZEROBUS_ERROR_INVALID_ARGUMENT, -1)
            );
            assert!(
                callback_message.contains("personal access token must not be empty"),
                "unexpected callback error message: {callback_message}"
            );
        }

        zerobus_sdk_free(sdk);
    }

    #[test]
    fn test_create_stream_with_pat_async_reports_retryable_error_via_callback() {
        // A non-empty token passes local validation, so the create reaches the
        // network and the closed port's failure arrives through the callback.
        let sdk = build_unreachable_sdk();
        let token = CString::new("dapi-test-token").unwrap();

        let (stream_is_null, callback_success, callback_retryable, callback_message, _) =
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

    // As `test_async_creates_call_back_after_sdk_free`, for the PAT entry point.
    // Inline, because `create_stream_with_pat_async_outcome` waits before the free.
    #[test]
    fn test_create_stream_with_pat_async_calls_back_after_sdk_free() {
        let sdk = build_unreachable_sdk();
        let table = CString::new("main.default.events").unwrap();
        let token = CString::new("dapi-test").unwrap();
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
            Some(send_create_stream_outcome),
            user_data,
            &mut create_result as *mut CResult,
        );
        assert_create_stream_scheduled(
            started,
            user_data,
            &create_result,
            "create_stream_with_pat_async",
        );
        zerobus_sdk_free(sdk);

        let outcome = receiver
            .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
            .expect("callback should run after SDK free");
        let (stream_is_null, callback_success, callback_retryable) =
            (outcome.0, outcome.1, outcome.2);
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
            matches!(
                receiver.recv_timeout(Duration::from_secs(1)),
                Err(mpsc::RecvTimeoutError::Disconnected)
            ),
            "callback should run only once"
        );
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
            Some(unscheduled_callback),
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

    #[test]
    fn test_create_stream_with_pat_rejects_zero_struct_size() {
        extern "C" fn unscheduled_callback(
            _stream: *mut crate::CZerobusStream,
            _result: *const CResult,
            _user_data: *mut std::ffi::c_void,
        ) {
            panic!("a rejected create must not schedule its callback");
        }

        let sdk = build_unreachable_sdk();
        let table = CString::new("main.default.events").unwrap();
        let token = CString::new("dapi-test-token").unwrap();
        let mut opts = json_stream_config();
        opts.struct_size = 0;

        let mut sync_result = presumed_success_result();
        let stream = zerobus_sdk_create_stream_with_pat(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            token.as_ptr(),
            &opts as *const _,
            &mut sync_result as *mut CResult,
        );
        assert!(
            stream.is_null(),
            "a zero struct_size must not create a stream"
        );
        let (success, retryable, msg) = drain_result(&mut sync_result);
        assert!(!success, "a zero struct_size should fail");
        assert!(!retryable, "a zero struct_size must not be retryable");
        assert!(
            msg.contains("struct_size is 0; the minimum is"),
            "unexpected error message: {msg}"
        );

        let mut async_result = presumed_success_result();
        let started = zerobus_sdk_create_stream_with_pat_async(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            token.as_ptr(),
            &opts as *const _,
            Some(unscheduled_callback),
            ptr::null_mut(),
            &mut async_result as *mut CResult,
        );
        assert!(!started, "a zero struct_size must fail before scheduling");
        let (success, retryable, msg) = drain_result(&mut async_result);
        assert!(!success, "a zero struct_size should fail");
        assert!(!retryable, "a zero struct_size must not be retryable");
        assert!(
            msg.contains("struct_size is 0; the minimum is"),
            "unexpected error message: {msg}"
        );

        zerobus_sdk_free(sdk);
    }
}

#[test]
fn test_async_functions_reject_null_callbacks() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    extern "C" fn headers(_user_data: *mut std::ffi::c_void, _out: *mut CHeaders) {}

    extern "C" fn free_user_data(user_data: *mut std::ffi::c_void) {
        unsafe { &*(user_data as *const AtomicUsize) }.fetch_add(1, Ordering::SeqCst);
    }

    macro_rules! rejects_null_callback {
        ($function:ident($($arg:expr),* $(,)?)) => {{
            let mut result = CResult {
                is_retryable: true,
                grpc_code: 42,
                ..presumed_success_result()
            };
            assert!(!$function($($arg,)* None, ptr::null_mut(), &mut result),
                "{} must fail immediately", stringify!($function));
            assert!(!result.success, "{}", stringify!($function));
            assert!(!result.is_retryable, "{}", stringify!($function));
            assert_eq!(result.error_code, crate::ZEROBUS_ERROR_INVALID_POINTER,
                "{}", stringify!($function));
            assert_eq!(result.grpc_code, -1, "{}", stringify!($function));
            assert!(!result.error_message.is_null());
            assert_eq!(unsafe { CStr::from_ptr(result.error_message) }.to_bytes(),
                b"Callback must not be NULL", "{}", stringify!($function));
            zerobus_free_error_message(result.error_message);
        }};
    }

    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let credential = CString::new("credential").unwrap();
    let json = CString::new("{}").unwrap();
    let records = [json.as_ptr()];
    let bytes = [1_u8];
    let proto_records = [bytes.as_ptr()];
    let lengths = [bytes.len()];
    let stream = ptr::null_mut();
    let free_count = AtomicUsize::new(0);
    let provider_data = &free_count as *const AtomicUsize as *mut std::ffi::c_void;

    rejects_null_callback!(zerobus_sdk_create_stream_async(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        credential.as_ptr(),
        credential.as_ptr(),
        ptr::null()
    ));
    #[cfg(feature = "pat-auth")]
    {
        use crate::zerobus_sdk_create_stream_with_pat_async;
        rejects_null_callback!(zerobus_sdk_create_stream_with_pat_async(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            credential.as_ptr(),
            ptr::null()
        ));
    }
    rejects_null_callback!(zerobus_sdk_create_stream_with_headers_provider_async(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        Some(headers),
        provider_data,
        Some(free_user_data),
        ptr::null()
    ));
    assert_eq!(free_count.load(Ordering::SeqCst), 1);
    rejects_null_callback!(zerobus_sdk_recreate_stream_async(sdk, stream));
    rejects_null_callback!(zerobus_stream_ingest_proto_record_async(
        stream,
        bytes.as_ptr(),
        bytes.len()
    ));
    rejects_null_callback!(zerobus_stream_ingest_json_record_async(
        stream,
        json.as_ptr()
    ));
    for count in [0, 1] {
        rejects_null_callback!(zerobus_stream_ingest_proto_records_async(
            stream,
            proto_records.as_ptr(),
            lengths.as_ptr(),
            count
        ));
        rejects_null_callback!(zerobus_stream_ingest_json_records_async(
            stream,
            records.as_ptr(),
            count
        ));
    }
    rejects_null_callback!(zerobus_stream_wait_for_offset_async(stream, 1));
    rejects_null_callback!(zerobus_stream_flush_async(stream));
    rejects_null_callback!(zerobus_stream_get_unacked_records_async(stream));
    rejects_null_callback!(zerobus_stream_close_async(stream));

    // Rejecting the callback still frees the CStreamAuth user data.
    use crate::zerobus_sdk_create_stream_with_auth_async;
    let mut stream_auth: CStreamAuth = unsafe { std::mem::zeroed() };
    stream_auth.struct_size = std::mem::size_of::<CStreamAuth>();
    stream_auth.kind = crate::CStreamAuthKind::HEADERS_PROVIDER;
    stream_auth.headers_callback = Some(headers);
    stream_auth.user_data = provider_data;
    stream_auth.free_user_data = Some(free_user_data);
    rejects_null_callback!(zerobus_sdk_create_stream_with_auth_async(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        &stream_auth,
        ptr::null()
    ));
    assert_eq!(free_count.load(Ordering::SeqCst), 2);

    let arrow_stream: *mut CArrowStream = ptr::null_mut();
    rejects_null_callback!(zerobus_sdk_recreate_arrow_stream_async(sdk, arrow_stream));
    rejects_null_callback!(zerobus_arrow_stream_ingest_batch_async(
        arrow_stream,
        bytes.as_ptr(),
        bytes.len()
    ));
    rejects_null_callback!(zerobus_arrow_stream_wait_for_offset_async(arrow_stream, 1));
    rejects_null_callback!(zerobus_arrow_stream_flush_async(arrow_stream));
    rejects_null_callback!(zerobus_arrow_stream_close_async(arrow_stream));
    use crate::{
        zerobus_arrow_stream_get_unacked_batches_async,
        zerobus_sdk_create_arrow_stream_with_auth_async,
    };
    rejects_null_callback!(zerobus_arrow_stream_get_unacked_batches_async(arrow_stream));
    // Rejecting the callback still frees the CStreamAuth user data.
    let schema_bytes = one_field_schema_ipc_bytes();
    rejects_null_callback!(zerobus_sdk_create_arrow_stream_with_auth_async(
        sdk,
        table.as_ptr(),
        schema_bytes.as_ptr(),
        schema_bytes.len(),
        &stream_auth,
        ptr::null()
    ));
    assert_eq!(free_count.load(Ordering::SeqCst), 3);

    #[cfg(feature = "avro")]
    {
        use crate::{
            zerobus_sdk_create_avro_stream_with_auth_async,
            zerobus_stream_ingest_avro_record_async, zerobus_stream_ingest_avro_records_async,
        };

        let schema = avro_schema();
        rejects_null_callback!(zerobus_sdk_create_avro_stream_with_auth_async(
            sdk,
            table.as_ptr(),
            schema.as_ptr(),
            ptr::null(),
            ptr::null()
        ));
        let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<CStreamAuth>();
        auth.kind = crate::CStreamAuthKind::HEADERS_PROVIDER;
        auth.headers_callback = Some(headers);
        auth.user_data = provider_data;
        auth.free_user_data = Some(free_user_data);
        rejects_null_callback!(zerobus_sdk_create_avro_stream_with_auth_async(
            sdk,
            table.as_ptr(),
            schema.as_ptr(),
            &auth,
            ptr::null()
        ));
        assert_eq!(free_count.load(Ordering::SeqCst), 4);
        rejects_null_callback!(zerobus_stream_ingest_avro_record_async(
            stream,
            bytes.as_ptr(),
            bytes.len()
        ));
        for count in [0, 1] {
            rejects_null_callback!(zerobus_stream_ingest_avro_records_async(
                stream,
                proto_records.as_ptr(),
                lengths.as_ptr(),
                count
            ));
        }
    }

    zerobus_sdk_free(sdk);
}

#[test]
fn arrow_get_unacked_batches_async_rejects_null_stream_without_callback() {
    let (completions, receiver) = ArrowBatchArrayCompletions::new();
    let mut result = unwritten_result();
    assert!(!crate::zerobus_arrow_stream_get_unacked_batches_async(
        ptr::null_mut(),
        Some(record_arrow_batch_array),
        completions.user_data(),
        &mut result,
    ));
    assert_eq!(
        (result.success, result.is_retryable, result.error_code),
        (false, false, crate::ZEROBUS_ERROR_INVALID_POINTER)
    );
    assert!(!result.error_message.is_null());
    assert_eq!(
        unsafe { CStr::from_ptr(result.error_message) }.to_bytes(),
        b"Arrow stream pointer is null"
    );
    zerobus_free_error_message(result.error_message);
    assert!(receiver.recv_timeout(Duration::from_millis(100)).is_err());
    assert_eq!(completions.calls.load(Ordering::SeqCst), 0);
}

struct ArrowBatchArrayCompletions {
    calls: AtomicUsize,
    sender: mpsc::Sender<usize>,
}

impl ArrowBatchArrayCompletions {
    fn new() -> (&'static Self, mpsc::Receiver<usize>) {
        let (sender, receiver) = mpsc::channel();
        // A late callback after a failed assert must not touch freed memory.
        let completions = Box::leak(Box::new(Self {
            calls: AtomicUsize::new(0),
            sender,
        }));
        (completions, receiver)
    }

    fn user_data(&self) -> *mut std::ffi::c_void {
        (self as *const Self).cast_mut().cast()
    }
}

extern "C" fn record_arrow_batch_array(
    batches: CArrowBatchArray,
    _result: *const CResult,
    user_data: *mut std::ffi::c_void,
) {
    let completions = unsafe { &*(user_data as *const ArrowBatchArrayCompletions) };
    completions.calls.fetch_add(1, Ordering::SeqCst);
    let _ = completions.sender.send(batches.count);
    crate::zerobus_arrow_free_batch_array(batches);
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

    extern "C" fn headers_cb(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        unsafe {
            std::ptr::write(
                out,
                CHeaders {
                    struct_size: std::mem::size_of::<CHeaders>(),
                    headers: ptr::null_mut(),
                    count: 0,
                    error_message: ptr::null_mut(),
                },
            )
        }
    }

    let mut r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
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
        Some(stream_cb),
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
            ..presumed_success_result()
        };
        assert!(!crate::zerobus_sdk_create_stream_with_pat_async(
            ptr::null_mut(),
            table.as_ptr(),
            ptr::null(),
            0,
            token.as_ptr(),
            ptr::null(),
            Some(stream_cb),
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
        ..presumed_success_result()
    };
    assert!(!zerobus_sdk_create_stream_with_headers_provider_async(
        ptr::null_mut(),
        table.as_ptr(),
        ptr::null(),
        0,
        Some(headers_cb),
        ptr::null_mut(),
        None,
        ptr::null(),
        Some(stream_cb),
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
    };
    assert!(!zerobus_sdk_recreate_stream_async(
        ptr::null_mut(),
        ptr::null_mut(),
        Some(stream_cb),
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
    };
    assert!(!zerobus_stream_ingest_proto_record_async(
        ptr::null_mut(),
        ptr::null(),
        0,
        Some(offset_cb),
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
    };
    assert!(!zerobus_stream_ingest_json_record_async(
        ptr::null_mut(),
        json.as_ptr(),
        Some(offset_cb),
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
    };
    assert!(!zerobus_stream_ingest_proto_records_async(
        ptr::null_mut(),
        ptr::null(),
        ptr::null(),
        1,
        Some(offset_cb),
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
    };
    assert!(!zerobus_stream_ingest_json_records_async(
        ptr::null_mut(),
        ptr::null(),
        1,
        Some(offset_cb),
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
    };
    assert!(!zerobus_stream_wait_for_offset_async(
        ptr::null_mut(),
        1,
        Some(bool_cb),
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
    };
    assert!(!zerobus_stream_flush_async(
        ptr::null_mut(),
        Some(bool_cb),
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
    };
    assert!(!zerobus_stream_get_unacked_records_async(
        ptr::null_mut(),
        Some(records_cb),
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    r = CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..presumed_success_result()
    };
    assert!(!zerobus_stream_close_async(
        ptr::null_mut(),
        Some(bool_cb),
        ptr::null_mut(),
        &mut r as *mut CResult,
    ));
    assert!(!r.success);
    zerobus_free_error_message(r.error_message);

    // The Arrow async ops fail fast on a null stream with INVALID_POINTER and
    // never schedule a callback. Ingest's argument checks run first, so the
    // byte and length errors have their own codes.
    let one_byte = [0u8; 1];
    fn wait_async_null(r: &mut CResult) -> bool {
        zerobus_arrow_stream_wait_for_offset_async(
            ptr::null_mut(),
            0,
            Some(unused_bool_callback),
            ptr::null_mut(),
            r,
        )
    }
    fn flush_async_null(r: &mut CResult) -> bool {
        zerobus_arrow_stream_flush_async(
            ptr::null_mut(),
            Some(unused_bool_callback),
            ptr::null_mut(),
            r,
        )
    }
    fn close_async_null(r: &mut CResult) -> bool {
        zerobus_arrow_stream_close_async(
            ptr::null_mut(),
            Some(unused_bool_callback),
            ptr::null_mut(),
            r,
        )
    }
    fn ingest_async_null(bytes: *const u8, len: usize, r: &mut CResult) -> bool {
        zerobus_arrow_stream_ingest_batch_async(
            ptr::null_mut(),
            bytes,
            len,
            Some(unused_offset_callback),
            ptr::null_mut(),
            r,
        )
    }
    let cases: [(&str, i32, &dyn Fn(&mut CResult) -> bool); 6] = [
        (
            "wait_for_offset_async",
            ZEROBUS_ERROR_INVALID_POINTER,
            &wait_async_null,
        ),
        (
            "flush_async",
            ZEROBUS_ERROR_INVALID_POINTER,
            &flush_async_null,
        ),
        (
            "close_async",
            ZEROBUS_ERROR_INVALID_POINTER,
            &close_async_null,
        ),
        ("ingest null bytes", ZEROBUS_ERROR_INVALID_POINTER, &|r| {
            ingest_async_null(ptr::null(), 10, r)
        }),
        ("ingest zero length", ZEROBUS_ERROR_INVALID_ARGUMENT, &|r| {
            ingest_async_null(one_byte.as_ptr(), 0, r)
        }),
        ("ingest null stream", ZEROBUS_ERROR_INVALID_POINTER, &|r| {
            ingest_async_null(one_byte.as_ptr(), 1, r)
        }),
    ];
    for (name, error_code, call) in cases {
        let mut r = presumed_success_result();
        assert!(!call(&mut r), "{name} must fail fast and not schedule");
        assert_eq!(r.error_code, error_code, "{name}");
        zerobus_free_error_message(r.error_message);
    }
    // Validation precedes any spawn, so no callback can have run.
    assert_eq!(ASYNC_CALLBACK_CALLS.load(Ordering::SeqCst), 0);
}

// ========================================================================
// Arrow async operation tests
// ========================================================================

use std::sync::atomic::{AtomicUsize, Ordering};

// These callbacks only run from spawned tasks. The null-stream and
// invalid arguments return before any spawn, so a nonzero count would mean a
// callback ran without a valid schedule.
static ASYNC_CALLBACK_CALLS: AtomicUsize = AtomicUsize::new(0);

extern "C" fn unused_offset_callback(
    _offset: i64,
    _result: *const CResult,
    _user_data: *mut std::ffi::c_void,
) {
    ASYNC_CALLBACK_CALLS.fetch_add(1, Ordering::SeqCst);
}

extern "C" fn unused_bool_callback(
    _value: bool,
    _result: *const CResult,
    _user_data: *mut std::ffi::c_void,
) {
    ASYNC_CALLBACK_CALLS.fetch_add(1, Ordering::SeqCst);
}

// A panicking future for the offset wrapper: it never returns a value.
async fn panicking_offset_future() -> ZerobusResult<i64> {
    panic!("arrow async offset task boom");
}

async fn panicking_bool_future() -> ZerobusResult<()> {
    panic!("arrow async bool task boom");
}

async fn panicking_create_future() -> ZerobusResult<ArrowStreamHandle> {
    panic!("arrow async create task boom");
}

// One-shot outcome for an async task panic.
#[derive(Debug)]
struct PanicOutcome {
    int_value: i64,
    bool_value: bool,
    success: bool,
    error_code: i32,
    grpc_code: i32,
    is_retryable: bool,
    message: String,
}

struct PanicRecorder {
    sender: mpsc::Sender<PanicOutcome>,
}

fn panic_recorder() -> (*mut std::ffi::c_void, mpsc::Receiver<PanicOutcome>) {
    let (sender, receiver) = mpsc::channel();
    (
        Box::into_raw(Box::new(PanicRecorder { sender })).cast(),
        receiver,
    )
}

fn record_panic_outcome(
    user_data: *mut std::ffi::c_void,
    int_value: i64,
    bool_value: bool,
    result: *const CResult,
) {
    let recorder = unsafe { Box::from_raw(user_data as *mut PanicRecorder) };
    // Send through a clone: once the test sees the value it frees the box,
    // which can happen while send is still running.
    let sender = recorder.sender.clone();
    // Ownership returns to the caller (the test's final drop).
    std::mem::forget(recorder);
    let result = unsafe { &*result };
    let _ = sender.send(PanicOutcome {
        int_value,
        bool_value,
        success: result.success,
        error_code: result.error_code,
        grpc_code: result.grpc_code,
        is_retryable: result.is_retryable,
        message: if result.error_message.is_null() {
            String::new()
        } else {
            unsafe { CStr::from_ptr(result.error_message) }
                .to_string_lossy()
                .into_owned()
        },
    });
}

extern "C" fn record_offset_panic(
    offset: i64,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
) {
    record_panic_outcome(user_data, offset, false, result);
}

extern "C" fn record_bool_panic(
    value: bool,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
) {
    record_panic_outcome(user_data, -1, value, result);
}

// Records a null stream as -1, so `assert_panic_outcome` checks it.
extern "C" fn record_create_panic(
    stream: *mut CArrowStream,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
) {
    record_panic_outcome(
        user_data,
        if stream.is_null() { -1 } else { 0 },
        false,
        result,
    );
}

// Records an empty array as -1, so `assert_panic_outcome` checks it.
extern "C" fn record_batch_array_panic(
    batches: CArrowBatchArray,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
) {
    let is_empty = batches.batches.is_null() && batches.lengths.is_null() && batches.count == 0;
    record_panic_outcome(
        user_data,
        if is_empty { -1 } else { batches.count as i64 },
        false,
        result,
    );
}

#[allow(clippy::result_large_err)]
fn panicking_ipc_encoder(
    _batches: Vec<databricks_zerobus_ingest_sdk::RecordBatch>,
) -> ZerobusResult<Vec<Box<[u8]>>> {
    panic!("arrow async ipc encode boom");
}

fn assert_panic_outcome(outcome: &PanicOutcome, payload: &str) {
    assert_eq!(outcome.int_value, -1);
    assert!(!outcome.bool_value);
    assert!(!outcome.success);
    assert_eq!(outcome.error_code, ZEROBUS_ERROR_PANIC);
    assert_eq!(outcome.grpc_code, -1);
    assert!(!outcome.is_retryable);
    assert_eq!(
        outcome.message,
        format!("Rust panic caught at FFI boundary: {payload}"),
        "the callback must carry panic_message's text"
    );
}

#[test]
fn test_arrow_async_spawn_wrappers_report_panic_in_callback() {
    let (user_data, receiver) = panic_recorder();
    spawn_arrow_offset(panicking_offset_future(), record_offset_panic, user_data);
    let outcome = receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("a panicking task must still invoke the offset callback");
    assert_panic_outcome(&outcome, "arrow async offset task boom");
    std::thread::sleep(Duration::from_millis(100));
    assert!(receiver.try_recv().is_err(), "callback must run only once");
    drop(unsafe { Box::from_raw(user_data as *mut PanicRecorder) });

    let (user_data, receiver) = panic_recorder();
    spawn_arrow_bool(panicking_bool_future(), record_bool_panic, user_data);
    let outcome = receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("a panicking task must still invoke the bool callback");
    assert_panic_outcome(&outcome, "arrow async bool task boom");
    std::thread::sleep(Duration::from_millis(100));
    assert!(receiver.try_recv().is_err(), "callback must run only once");
    drop(unsafe { Box::from_raw(user_data as *mut PanicRecorder) });

    let (user_data, receiver) = panic_recorder();
    spawn_arrow_create(panicking_create_future(), record_create_panic, user_data);
    let outcome = receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("a panicking task must still invoke the create callback");
    assert_panic_outcome(&outcome, "arrow async create task boom");
    std::thread::sleep(Duration::from_millis(100));
    assert!(receiver.try_recv().is_err(), "callback must run only once");
    drop(unsafe { Box::from_raw(user_data as *mut PanicRecorder) });

    // The unacked read encodes on a blocking thread; its panic must reach the
    // task, so the callback gets PANIC and an empty array.
    let (user_data, receiver) = panic_recorder();
    let callback: extern "C" fn(CArrowBatchArray, *const CResult, *mut std::ffi::c_void) =
        record_batch_array_panic;
    spawn_arrow(
        encode_off_runtime(Vec::new(), panicking_ipc_encoder),
        callback,
        user_data,
        Vec::new(),
        invoke_batch_array_async_callback,
    );
    let outcome = receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("a panicking encoder must still invoke the batch array callback");
    assert_panic_outcome(&outcome, "arrow async ipc encode boom");
    std::thread::sleep(Duration::from_millis(100));
    assert!(receiver.try_recv().is_err(), "callback must run only once");
    drop(unsafe { Box::from_raw(user_data as *mut PanicRecorder) });
}

// Every blocking stream call checks for a null handle before it clones the
// stream `Arc`, so a null handle is a non-retryable error, never a crash.
#[test]
fn test_blocking_stream_calls_reject_null_stream() {
    use crate::{
        zerobus_sdk_recreate_stream, zerobus_stream_flush, zerobus_stream_get_unacked_records,
        zerobus_stream_ingest_json_record, zerobus_stream_ingest_json_records,
        zerobus_stream_ingest_proto_record, zerobus_stream_ingest_proto_records,
        zerobus_stream_is_closed, zerobus_stream_wait_for_offset,
    };

    // Starts retryable so the non-retryable assert proves the call wrote it.
    fn retryable_success_result() -> CResult {
        CResult {
            is_retryable: true,
            ..presumed_success_result()
        }
    }
    fn assert_rejected(r: &CResult, call: &str) {
        assert!(!r.success, "{call} should fail");
        assert!(!r.is_retryable, "{call} should be non-retryable");
        zerobus_free_error_message(r.error_message);
    }

    let proto: [u8; 1] = [0];
    let proto_ptrs = [proto.as_ptr()];
    let proto_lens = [proto.len()];
    let json = CString::new("{}").unwrap();
    let json_ptrs = [json.as_ptr()];

    let mut r = retryable_success_result();
    let offset =
        zerobus_stream_ingest_proto_record(ptr::null_mut(), proto.as_ptr(), proto.len(), &mut r);
    assert_eq!(offset, -1);
    assert_rejected(&r, "ingest_proto_record");

    r = retryable_success_result();
    assert_eq!(
        zerobus_stream_ingest_json_record(ptr::null_mut(), json.as_ptr(), &mut r),
        -1
    );
    assert_rejected(&r, "ingest_json_record");

    r = retryable_success_result();
    let offset = zerobus_stream_ingest_proto_records(
        ptr::null_mut(),
        proto_ptrs.as_ptr(),
        proto_lens.as_ptr(),
        1,
        &mut r,
    );
    assert_eq!(offset, -1);
    assert_rejected(&r, "ingest_proto_records");

    r = retryable_success_result();
    assert_eq!(
        zerobus_stream_ingest_json_records(ptr::null_mut(), json_ptrs.as_ptr(), 1, &mut r),
        -1
    );
    assert_rejected(&r, "ingest_json_records");

    r = retryable_success_result();
    assert!(!zerobus_stream_wait_for_offset(ptr::null_mut(), 0, &mut r));
    assert_rejected(&r, "wait_for_offset");

    r = retryable_success_result();
    assert!(!zerobus_stream_flush(ptr::null_mut(), &mut r));
    assert_rejected(&r, "flush");

    r = retryable_success_result();
    let records = zerobus_stream_get_unacked_records(ptr::null_mut(), &mut r);
    assert!(records.records.is_null());
    assert_eq!(records.len, 0);
    assert_rejected(&r, "get_unacked_records");

    assert!(zerobus_stream_is_closed(ptr::null_mut()));

    // A valid SDK reaches the stream check of recreate.
    let sdk = build_unreachable_sdk();

    r = retryable_success_result();
    assert!(zerobus_sdk_recreate_stream(sdk, ptr::null_mut(), &mut r).is_null());
    assert_rejected(&r, "recreate_stream");

    zerobus_sdk_free(sdk);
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

#[test]
fn test_alloc_binary_header_value_null_input() {
    assert!(zerobus_alloc_binary_header_value(ptr::null(), 1).is_null());
}

// Both lengths fail the size checks before the helper reads `data`, so a 1-byte
// buffer is enough.
#[test]
fn test_alloc_binary_header_value_rejects_overflowing_length() {
    let byte = [0u8];
    // The encoded length overflows usize.
    assert!(zerobus_alloc_binary_header_value(byte.as_ptr(), usize::MAX).is_null());
    // The encoded length fits, but the reserve fails.
    assert!(zerobus_alloc_binary_header_value(byte.as_ptr(), isize::MAX as usize).is_null());
}

#[test]
fn test_alloc_binary_header_value_encodes_and_frees() {
    use base64::Engine as _;
    let bytes = [0x00, 0x01, 0x02, 0xff];
    for (data, len, expected) in [
        (ptr::null(), 0, ""),
        (bytes.as_ptr(), 0, ""),
        (bytes.as_ptr(), 1, "AA=="),
        (bytes.as_ptr(), 2, "AAE="),
        (bytes.as_ptr(), 3, "AAEC"),
        (bytes.as_ptr(), 4, "AAEC/w=="),
    ] {
        let value = zerobus_alloc_binary_header_value(data, len);
        assert!(!value.is_null());
        let encoded = unsafe { CStr::from_ptr(value) }.to_bytes();
        assert_eq!(encoded, expected.as_bytes());
        let input: &[u8] = if len == 0 { &[] } else { &bytes[..len] };
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .unwrap(),
            input
        );
        let headers = crate::zerobus_alloc_header_array(1);
        assert!(!headers.is_null());
        unsafe {
            headers.write(CHeader {
                key: zerobus_alloc_cstring(b"x-test-bin".as_ptr(), 10),
                value,
            });
        }
        let mut out = CHeaders {
            struct_size: std::mem::size_of::<CHeaders>(),
            headers,
            count: 1,
            error_message: ptr::null_mut(),
        };
        zerobus_free_headers(&mut out);
    }
}

#[test]
fn stats_seam_epoch_ms_and_owned_message() {
    use crate::common::{epoch_ms, owned_error_message};
    use std::time::{Duration, UNIX_EPOCH};
    assert_eq!(epoch_ms(UNIX_EPOCH), 0);
    assert_eq!(
        epoch_ms(UNIX_EPOCH + Duration::from_micros(1_500_900)),
        1500
    );
    let before_epoch = UNIX_EPOCH.checked_sub(Duration::from_secs(1)).unwrap();
    assert_eq!(epoch_ms(before_epoch), 0);

    // An interior NUL becomes U+FFFD; the bytes after it are kept.
    let message = owned_error_message("a\0b");
    let text = unsafe { CStr::from_ptr(message) }.to_str().unwrap();
    assert_eq!(text, "a\u{fffd}b");
    zerobus_free_error_message(message);

    let empty = owned_error_message("");
    assert!(!empty.is_null());
    assert_eq!(unsafe { CStr::from_ptr(empty) }.to_bytes(), b"");
    zerobus_free_error_message(empty);
}

// ========================================================================
// Thread Safety Tests
// ========================================================================

#[test]
fn test_callback_headers_provider_sequential() {
    extern "C" fn test_callback(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        unsafe {
            std::ptr::write(
                out,
                CHeaders {
                    struct_size: std::mem::size_of::<CHeaders>(),
                    headers: ptr::null_mut(),
                    count: 0,
                    error_message: ptr::null_mut(),
                },
            )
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
    extern "C" fn test_callback(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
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

        unsafe {
            std::ptr::write(
                out,
                CHeaders {
                    struct_size: std::mem::size_of::<CHeaders>(),
                    headers,
                    count: 1,
                    error_message: ptr::null_mut(),
                },
            )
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

/// State for `slow_headers_callback`, leaked so a callback that outlives its
/// caller never reads freed memory.
#[derive(Default)]
struct SlowHeadersCallback {
    calls: AtomicUsize,
    active: AtomicUsize,
    overlapped: AtomicBool,
    release: AtomicBool,
    released_in_callback: AtomicBool,
    freed: AtomicUsize,
}

impl SlowHeadersCallback {
    fn leaked() -> &'static Self {
        Box::leak(Box::default())
    }

    fn user_data(&'static self) -> *mut std::ffi::c_void {
        (self as *const Self).cast_mut().cast()
    }
}

/// Waits for `release`, bounded so a callback that blocks the thread its
/// releaser needs fails the test instead of hanging it.
extern "C" fn slow_headers_callback(user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
    let state = unsafe { &*(user_data as *const SlowHeadersCallback) };
    if state.active.fetch_add(1, AtomicOrdering::SeqCst) > 0 {
        state.overlapped.store(true, AtomicOrdering::SeqCst);
    }
    state.calls.fetch_add(1, AtomicOrdering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !state.release.load(AtomicOrdering::SeqCst) && std::time::Instant::now() < deadline {
        std::thread::yield_now();
    }
    state.released_in_callback.store(
        state.release.load(AtomicOrdering::SeqCst),
        AtomicOrdering::SeqCst,
    );
    state.active.fetch_sub(1, AtomicOrdering::SeqCst);
    unsafe {
        std::ptr::write(
            out,
            CHeaders {
                struct_size: std::mem::size_of::<CHeaders>(),
                headers: ptr::null_mut(),
                count: 0,
                error_message: ptr::null_mut(),
            },
        )
    }
}

extern "C" fn count_slow_headers_free(user_data: *mut std::ffi::c_void) {
    let state = unsafe { &*(user_data as *const SlowHeadersCallback) };
    state.freed.fetch_add(1, AtomicOrdering::SeqCst);
}

fn wait_for_slow_headers(counter: &AtomicUsize, expected: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while counter.load(AtomicOrdering::SeqCst) != expected {
        assert!(
            std::time::Instant::now() < deadline,
            "counter never reached {expected}"
        );
        std::thread::yield_now();
    }
}

// On a runtime with one thread, another task must still run while the
// callback waits: the callback must not run on the runtime's thread. The
// releaser waits until the callback has started, so a callback that runs
// inline or in a task on that thread never sees the release.
#[test]
fn test_headers_provider_callback_does_not_block_runtime_thread() {
    let state = SlowHeadersCallback::leaked();
    let provider = CallbackHeadersProvider::new(slow_headers_callback, state.user_data(), None);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();

    let result = runtime.block_on(async {
        tokio::spawn(async {
            while state.calls.load(AtomicOrdering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            state.release.store(true, AtomicOrdering::SeqCst);
        });
        provider.get_headers().await
    });

    assert!(result.is_ok(), "get_headers failed: {result:?}");
    assert!(
        state.released_in_callback.load(AtomicOrdering::SeqCst),
        "the callback blocked the runtime's only thread"
    );
}

// A call that starts while an earlier callback still runs, after a timeout
// stopped waiting for it, waits for that callback instead of overlapping it.
#[test]
fn test_headers_provider_call_after_timeout_waits_for_running_callback() {
    let state = SlowHeadersCallback::leaked();
    let provider = CallbackHeadersProvider::new(slow_headers_callback, state.user_data(), None);
    let runtime = tokio::runtime::Runtime::new().unwrap();

    runtime.block_on(async {
        let first = tokio::time::timeout(Duration::from_millis(50), provider.get_headers()).await;
        assert!(first.is_err(), "the first call must time out");
        wait_for_slow_headers(&state.calls, 1);

        let mut second = provider.get_headers();
        let waited = tokio::time::timeout(Duration::from_millis(100), &mut second).await;
        assert!(
            waited.is_err(),
            "the second call must wait for the first callback"
        );
        assert_eq!(state.calls.load(AtomicOrdering::SeqCst), 1);

        state.release.store(true, AtomicOrdering::SeqCst);
        let second = tokio::time::timeout(Duration::from_secs(10), second)
            .await
            .expect("the second call must finish once the first callback returns");
        assert!(second.is_ok(), "second call failed: {second:?}");
    });
    assert_eq!(state.calls.load(AtomicOrdering::SeqCst), 2);
    assert!(!state.overlapped.load(AtomicOrdering::SeqCst));
}

// A callback whose caller stopped waiting keeps `user_data` alive: dropping
// the provider frees it only after that callback returns.
#[test]
fn test_headers_provider_free_waits_for_timed_out_callback() {
    let state = SlowHeadersCallback::leaked();
    let provider = CallbackHeadersProvider::new(
        slow_headers_callback,
        state.user_data(),
        Some(count_slow_headers_free),
    );
    let runtime = tokio::runtime::Runtime::new().unwrap();

    runtime.block_on(async {
        let call = tokio::time::timeout(Duration::from_millis(50), provider.get_headers()).await;
        assert!(call.is_err(), "the call must time out");
    });
    wait_for_slow_headers(&state.calls, 1);
    drop(provider);
    assert_eq!(
        state.freed.load(AtomicOrdering::SeqCst),
        0,
        "free must not run while the callback runs"
    );

    state.release.store(true, AtomicOrdering::SeqCst);
    wait_for_slow_headers(&state.freed, 1);
}

// The provider owns `user_data`: dropping it must invoke `free_user_data`
// exactly once. This is the mechanism that closes the recovery-vs-teardown
// UAF — the destroy fires from Drop, i.e. after every task that could call
// get_headers is gone, not when the wrapper's close() returns.
#[test]
fn test_headers_provider_free_user_data_called_on_drop() {
    static FREE_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static FREE_SENTINEL: u8 = 0;

    extern "C" fn callback(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        unsafe {
            std::ptr::write(
                out,
                CHeaders {
                    struct_size: std::mem::size_of::<CHeaders>(),
                    headers: ptr::null_mut(),
                    count: 0,
                    error_message: ptr::null_mut(),
                },
            )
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

// A null free_user_data opts out of ownership: Drop must not call anything.
#[test]
fn test_headers_provider_no_free_callback_is_noop_on_drop() {
    extern "C" fn callback(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        unsafe {
            std::ptr::write(
                out,
                CHeaders {
                    struct_size: std::mem::size_of::<CHeaders>(),
                    headers: ptr::null_mut(),
                    count: 0,
                    error_message: ptr::null_mut(),
                },
            )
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

extern "C" fn headers_error_callback(user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
    let input = unsafe { &*(user_data as *const HeadersErrorCallbackInput) };
    let error_message = if input.retryable {
        zerobus_alloc_retryable_error_message(input.data, input.len)
    } else {
        zerobus_alloc_cstring(input.data, input.len)
    };
    input
        .returned_non_null
        .store(!error_message.is_null(), AtomicOrdering::SeqCst);
    unsafe {
        std::ptr::write(
            out,
            CHeaders {
                struct_size: std::mem::size_of::<CHeaders>(),
                headers: ptr::null_mut(),
                count: 0,
                error_message,
            },
        )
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
    extern "C" fn malformed(user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        // The case index selects the malformed shape, in the order of cases below.
        let case = unsafe { *(user_data as *const usize) };
        if case == 0 {
            return unsafe {
                std::ptr::write(
                    out,
                    CHeaders {
                        struct_size: std::mem::size_of::<CHeaders>(),
                        headers: ptr::null_mut(),
                        count: 2,
                        error_message: ptr::null_mut(),
                    },
                )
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
            return unsafe {
                std::ptr::write(
                    out,
                    CHeaders {
                        struct_size: std::mem::size_of::<CHeaders>(),
                        headers,
                        count: 2,
                        error_message: ptr::null_mut(),
                    },
                )
            };
        }
        let headers = crate::zerobus_alloc_header_array(1);
        unsafe {
            *headers = crate::CHeader {
                key: zerobus_alloc_cstring(b"key".as_ptr(), 3),
                value: ptr::null_mut(),
            };
        }
        unsafe {
            std::ptr::write(
                out,
                CHeaders {
                    struct_size: std::mem::size_of::<CHeaders>(),
                    headers,
                    count: 1,
                    error_message: ptr::null_mut(),
                },
            )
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

// The callback reports the size in `*user_data` as `struct_size`, with one
// valid header.
extern "C" fn headers_with_reported_size(user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
    let size = unsafe { *(user_data as *const usize) };
    let headers = crate::zerobus_alloc_header_array(1);
    unsafe {
        *headers = CHeader {
            key: zerobus_alloc_cstring(b"key".as_ptr(), 3),
            value: zerobus_alloc_cstring(b"value".as_ptr(), 5),
        };
        std::ptr::write(
            out,
            CHeaders {
                struct_size: size,
                headers,
                count: 1,
                error_message: ptr::null_mut(),
            },
        )
    }
}

#[test]
fn test_headers_provider_invalid_struct_size_is_rejected() {
    let sizes = [
        0,
        CHEADERS_MIN_SIZE - 1,
        std::mem::size_of::<CHeaders>() + 1,
        usize::MAX,
    ];
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for size in sizes {
        let provider = CallbackHeadersProvider::new(
            headers_with_reported_size,
            (&size as *const usize).cast_mut().cast(),
            None,
        );
        let error = runtime
            .block_on(provider.get_headers())
            .expect_err(&format!("struct_size {size} must be rejected"));
        assert!(
            !error.is_retryable(),
            "struct_size {size} must be permanent"
        );
        assert!(
            matches!(error, ZerobusError::InvalidArgument(_)),
            "wrong error variant for struct_size {size}: {error:?}"
        );
    }
}

// The callback reports an invalid struct_size and a retryable error message;
// the size gate must win. `get_headers` frees the message itself before
// returning the error.
extern "C" fn headers_with_invalid_size_and_retryable_error(
    user_data: *mut std::ffi::c_void,
    out: *mut CHeaders,
) {
    let size = unsafe { *(user_data as *const usize) };
    unsafe {
        std::ptr::write(
            out,
            CHeaders {
                struct_size: size,
                headers: ptr::null_mut(),
                count: 0,
                error_message: zerobus_alloc_retryable_error_message(ptr::null(), 0),
            },
        )
    }
}

#[test]
fn test_headers_provider_invalid_struct_size_is_checked_before_error_message() {
    let size = std::mem::size_of::<CHeaders>() + 1;
    let provider = CallbackHeadersProvider::new(
        headers_with_invalid_size_and_retryable_error,
        (&size as *const usize).cast_mut().cast(),
        None,
    );
    let error = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(provider.get_headers())
        .expect_err("an invalid struct_size must be rejected even with an error message");
    assert!(
        !error.is_retryable(),
        "an invalid struct_size must be permanent even with a retryable message: {error:?}"
    );
    match error {
        ZerobusError::InvalidArgument(message) => assert!(
            message.contains(&format!(
                "CHeaders.struct_size is {size}; expected {CHEADERS_MIN_SIZE}..={}",
                std::mem::size_of::<CHeaders>()
            )),
            "{message}"
        ),
        other => panic!("expected InvalidArgument, got {other:?}"),
    }
}

// The callback leaves `struct_size` as the SDK set it and writes only the
// fields. A `-bin` value is base64 text and must pass through as given.
#[test]
fn test_headers_provider_unchanged_struct_size_reads_all_fields() {
    extern "C" fn fields_only(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        let headers = crate::zerobus_alloc_header_array(2);
        unsafe {
            *headers = CHeader {
                key: zerobus_alloc_cstring(b"authorization".as_ptr(), 13),
                value: zerobus_alloc_cstring(b"Bearer token".as_ptr(), 12),
            };
            *headers.add(1) = CHeader {
                key: zerobus_alloc_cstring(b"x-trace-bin".as_ptr(), 11),
                value: zerobus_alloc_cstring(b"AAEC/w==".as_ptr(), 8),
            };
            (*out).headers = headers;
            (*out).count = 2;
        }
    }
    let provider = CallbackHeadersProvider::new(fields_only, ptr::null_mut(), None);
    let headers = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(provider.get_headers())
        .expect("a callback that keeps struct_size must be accepted");
    assert_eq!(headers.len(), 2);
    assert_eq!(headers["authorization"], "Bearer token");
    assert_eq!(headers["x-trace-bin"], "AAEC/w==");
}

#[test]
fn test_idp_token_callback_struct_size_contract() {
    use crate::federated::{CallbackIdpTokenSupplier, CIDP_TOKEN_MIN_SIZE};
    use std::ffi::c_void;

    struct CallbackState {
        size: usize,
        initial_size: usize,
        fields_zeroed: bool,
    }
    extern "C" fn with_size(user_data: *mut c_void, out: *mut CIdpToken) {
        let state = unsafe { &mut *user_data.cast::<CallbackState>() };
        let size = state.size;
        unsafe {
            state.initial_size = (*out).struct_size;
            let header = std::mem::size_of::<usize>();
            if (header..=std::mem::size_of::<CIdpToken>()).contains(&state.initial_size) {
                let bytes = std::slice::from_raw_parts(
                    out.cast::<u8>().add(header),
                    state.initial_size - header,
                );
                state.fields_zeroed = bytes.iter().all(|byte| *byte == 0);
            }
            if size
                >= std::mem::offset_of!(CIdpToken, token)
                    + std::mem::size_of::<*mut std::ffi::c_char>()
            {
                (*out).token = zerobus_alloc_cstring(b"token".as_ptr(), 5);
            }
            (*out).struct_size = size;
        }
    }
    let full = std::mem::size_of::<CIdpToken>();
    for size in [
        0,
        CIDP_TOKEN_MIN_SIZE - 1,
        full + 1,
        4096,
        4097,
        usize::MAX,
        CIDP_TOKEN_MIN_SIZE,
        full,
    ] {
        let mut state = CallbackState {
            size,
            initial_size: 0,
            fields_zeroed: false,
        };
        let owner = CallbackIdpTokenSupplier::new(with_size, (&raw mut state).cast(), None);
        let result = owner.get_token();
        assert_eq!(state.initial_size, full);
        assert!(state.fields_zeroed);
        if (CIDP_TOKEN_MIN_SIZE..=full).contains(&size) {
            assert_eq!(result.unwrap(), "token");
        } else {
            let error = result.unwrap_err();
            assert!(!error.is_retryable());
            assert!(error.to_string().contains(&format!(
                "CIdpToken.struct_size is {size}; expected {CIDP_TOKEN_MIN_SIZE}..={full}"
            )));
        }
    }
}

#[test]
fn test_idp_token_invalid_size_ignores_uncovered_pointers() {
    use crate::federated::CallbackIdpTokenSupplier;
    use std::ffi::c_void;

    extern "C" fn uncovered(user_data: *mut c_void, out: *mut CIdpToken) {
        let size = unsafe { *(user_data as *const usize) };
        unsafe {
            if size
                < std::mem::offset_of!(CIdpToken, token)
                    + std::mem::size_of::<*mut std::ffi::c_char>()
            {
                (*out).token = 8usize as *mut std::ffi::c_char;
            } else {
                (*out).error_message = 8usize as *mut std::ffi::c_char;
            }
            (*out).struct_size = size;
        }
    }
    for size in [
        std::mem::offset_of!(CIdpToken, token) + std::mem::size_of::<*mut std::ffi::c_char>() - 1,
        std::mem::offset_of!(CIdpToken, error_message)
            + std::mem::size_of::<*mut std::ffi::c_char>()
            - 1,
    ] {
        let owner = CallbackIdpTokenSupplier::new(
            uncovered,
            (&size as *const usize).cast_mut().cast(),
            None,
        );
        let error = owner.get_token().unwrap_err();
        assert!(!error.is_retryable());
    }
}

#[test]
fn test_idp_token_callback_unchanged_size_and_invalid_bool() {
    use crate::federated::CallbackIdpTokenSupplier;
    use std::ffi::c_void;

    extern "C" fn token(_: *mut c_void, out: *mut CIdpToken) {
        unsafe { (*out).token = zerobus_alloc_cstring(b"token".as_ptr(), 5) };
    }
    let owner = CallbackIdpTokenSupplier::new(token, ptr::null_mut(), None);
    assert_eq!(owner.get_token().unwrap(), "token");

    extern "C" fn invalid_bool(_: *mut c_void, out: *mut CIdpToken) {
        unsafe {
            (*out).error_message = zerobus_alloc_cstring(b"error".as_ptr(), 5);
            out.cast::<u8>()
                .add(std::mem::offset_of!(CIdpToken, is_retryable))
                .write(2);
        }
    }
    let owner = CallbackIdpTokenSupplier::new(invalid_bool, ptr::null_mut(), None);
    let error = owner.get_token().unwrap_err();
    assert!(!error.is_retryable());
    assert!(error
        .to_string()
        .contains("CIdpToken.is_retryable is 2; expected 0 or 1"));
}

#[test]
fn test_idp_token_callback_rejects_nonzero_reserved0_it_covers() {
    use crate::federated::{CallbackIdpTokenSupplier, CIDP_TOKEN_MIN_SIZE};
    use std::ffi::c_void;

    // Sets a token and a non-zero last reserved byte; `user_data` holds the
    // struct_size to return.
    extern "C" fn dirty_reserved(user_data: *mut c_void, out: *mut CIdpToken) {
        unsafe {
            (*out).token = zerobus_alloc_cstring(b"token".as_ptr(), 5);
            (*out).reserved0[6] = 1;
            (*out).struct_size = user_data as usize;
        }
    }
    let full = std::mem::size_of::<CIdpToken>();
    let owner = CallbackIdpTokenSupplier::new(dirty_reserved, full as *mut c_void, None);
    let error = owner.get_token().unwrap_err();
    assert!(!error.is_retryable());
    assert!(error
        .to_string()
        .contains("CIdpToken.reserved0 is not zero; leave it 0"));

    // A returned size that ends before the dirty byte does not cover it.
    let owner = CallbackIdpTokenSupplier::new(dirty_reserved, (full - 1) as *mut c_void, None);
    assert_eq!(owner.get_token().unwrap(), "token");
    let owner =
        CallbackIdpTokenSupplier::new(dirty_reserved, CIDP_TOKEN_MIN_SIZE as *mut c_void, None);
    assert_eq!(owner.get_token().unwrap(), "token");
}

// ========================================================================
// zerobus_free_headers tests
// ========================================================================

// Dangling but non-null: freeing or reading it would crash the test run.
const UNTOUCHED_PTR: usize = 0x8;

#[test]
fn test_free_headers_null_is_noop() {
    zerobus_free_headers(ptr::null_mut());
}

// Only a leak checker sees a missing free; a wrong free crashes here.
#[test]
fn test_free_headers_accepts_covered_and_oversize_struct_size() {
    for struct_size in [std::mem::size_of::<CHeaders>(), usize::MAX] {
        let headers = crate::zerobus_alloc_header_array(1);
        unsafe {
            *headers = CHeader {
                key: zerobus_alloc_cstring(b"key".as_ptr(), 3),
                value: zerobus_alloc_cstring(b"value".as_ptr(), 5),
            };
        }
        let mut c_headers = CHeaders {
            struct_size,
            headers,
            count: 1,
            error_message: zerobus_alloc_cstring(b"boom".as_ptr(), 4),
        };
        zerobus_free_headers(&mut c_headers);
    }
}

#[test]
fn test_free_headers_does_not_touch_fields_past_struct_size() {
    let headers_offset = std::mem::offset_of!(CHeaders, headers);
    let count_offset = std::mem::offset_of!(CHeaders, count);
    // (struct_size, frees the array) for sizes that cover less than the whole struct.
    for (struct_size, frees_array) in [(headers_offset, false), (count_offset, true)] {
        // A zeroed element, so a read of the uncovered `count` would loop out of bounds.
        let array = crate::zerobus_alloc_header_array(1);
        let mut c_headers = CHeaders {
            struct_size,
            headers: if frees_array {
                array
            } else {
                UNTOUCHED_PTR as *mut CHeader
            },
            count: usize::MAX / std::mem::size_of::<CHeader>(),
            error_message: UNTOUCHED_PTR as *mut std::ffi::c_char,
        };
        zerobus_free_headers(&mut c_headers);
        if !frees_array {
            unsafe { libc::free(array.cast()) };
        }
        assert_eq!(
            c_headers.error_message as usize, UNTOUCHED_PTR,
            "error_message below CHEADERS_MIN_SIZE must not be freed"
        );
    }
}

// A size covering the count but not `error_message` frees the counted array;
// the message gate is CHEADERS_MIN_SIZE, not the end of `count`. Freeing the
// `UNTOUCHED_PTR` message would crash, so the test proves the gate.
#[test]
fn test_free_headers_size_covers_count_but_not_error_message() {
    let count_end = std::mem::offset_of!(CHeaders, count) + std::mem::size_of::<usize>();
    let array = crate::zerobus_alloc_header_array(1);
    unsafe {
        *array = CHeader {
            key: zerobus_alloc_cstring(b"key".as_ptr(), 3),
            value: zerobus_alloc_cstring(b"value".as_ptr(), 5),
        };
    }
    let mut c_headers = CHeaders {
        struct_size: count_end,
        headers: array,
        count: 1,
        error_message: UNTOUCHED_PTR as *mut std::ffi::c_char,
    };
    zerobus_free_headers(&mut c_headers);
    assert_eq!(
        c_headers.error_message as usize, UNTOUCHED_PTR,
        "error_message below CHEADERS_MIN_SIZE must not be freed"
    );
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

extern "C" fn count_gate_ack(_offset: i64, user_data: *mut std::ffi::c_void) {
    let count = unsafe { &*(user_data as *const std::sync::atomic::AtomicUsize) };
    count.fetch_add(1, AtomicOrdering::SeqCst);
}

extern "C" fn count_gate_error(
    _offset: i64,
    _message: *const c_char,
    user_data: *mut std::ffi::c_void,
) {
    count_gate_ack(0, user_data);
}

#[test]
fn test_ack_gate_skips_callbacks_after_last_handle_is_released() {
    let count = std::sync::atomic::AtomicUsize::new(0);
    let cb = CallbackAckCallback::new(
        Some(count_gate_ack),
        Some(count_gate_error),
        (&count as *const std::sync::atomic::AtomicUsize)
            .cast_mut()
            .cast(),
    );
    cb.on_ack(0);
    assert_eq!(count.load(AtomicOrdering::SeqCst), 1);
    cb.gate().release_handle();
    cb.on_ack(1);
    cb.on_error(1, "error");
    assert_eq!(count.load(AtomicOrdering::SeqCst), 1);
}

#[test]
fn test_ack_gate_reentrant_release_waits_for_other_threads() {
    struct Context {
        gate: std::sync::OnceLock<std::sync::Arc<crate::common::AckGate>>,
        entered: mpsc::Sender<()>,
        release_other: std::sync::Mutex<mpsc::Receiver<()>>,
        releasing: mpsc::Sender<()>,
        returned: mpsc::Sender<()>,
    }

    extern "C" fn on_ack(offset: i64, user_data: *mut std::ffi::c_void) {
        let context = unsafe { &*(user_data as *const Context) };
        if offset == 1 {
            let _ = context.entered.send(());
            let _ = context
                .release_other
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10));
        } else {
            let _ = context.releasing.send(());
            let gate = context.gate.get().unwrap();
            gate.release_handle();
            gate.release_handle();
            let _ = context.returned.send(());
        }
    }

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (releasing_tx, releasing_rx) = mpsc::channel();
    let (returned_tx, returned_rx) = mpsc::channel();
    let context = Box::into_raw(Box::new(Context {
        gate: std::sync::OnceLock::new(),
        entered: entered_tx,
        release_other: std::sync::Mutex::new(release_rx),
        releasing: releasing_tx,
        returned: returned_tx,
    }));
    let callback =
        std::sync::Arc::new(CallbackAckCallback::new(Some(on_ack), None, context.cast()));
    assert!(unsafe { &*context }
        .gate
        .set(std::sync::Arc::clone(callback.gate()))
        .is_ok());
    callback.gate().acquire_handle();

    let other = std::sync::Arc::clone(&callback);
    let other_thread = std::thread::spawn(move || other.on_ack(1));
    entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let releasing = std::sync::Arc::clone(&callback);
    let releasing_thread = std::thread::spawn(move || releasing.on_ack(2));
    releasing_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let returned_early = returned_rx.recv_timeout(Duration::from_millis(200)).is_ok();
    release_tx.send(()).unwrap();
    if !returned_early {
        returned_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    }
    other_thread.join().unwrap();
    releasing_thread.join().unwrap();
    drop(callback);
    drop(unsafe { Box::from_raw(context) });
    assert!(
        !returned_early,
        "reentrant release returned while another callback was running"
    );
}

#[test]
fn test_default_config_has_no_ack_callback() {
    let config = default_config();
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
// empty table name registers the Arc in `apply_c_stream_options`, then fails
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
    let mut config = default_config();
    config.record_type = 2; // CRecordType::Json
    config.ack_on_ack = Some(noop_ack);
    config.ack_on_error = Some(noop_error);
    config.ack_user_data =
        (&ACK_DROP_SENTINEL_CREATE_FAIL_TESTS as *const u8) as *mut std::ffi::c_void;
    config
}

// Headers callback for the with-headers-provider path; never invoked (create fails first).
extern "C" fn empty_headers(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
    unsafe {
        std::ptr::write(
            out,
            CHeaders {
                struct_size: std::mem::size_of::<CHeaders>(),
                headers: ptr::null_mut(),
                count: 0,
                error_message: ptr::null_mut(),
            },
        )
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
        Some(empty_headers),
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
    let options = default_config();
    let mut result = presumed_success_result();
    let user_data = (&FREE_SENTINEL as *const u8) as *mut std::ffi::c_void;

    let before = FREE_COUNT.load(AtomicOrdering::SeqCst);
    let stream = zerobus_sdk_create_stream_with_headers_provider(
        sdk,
        empty_table.as_ptr(),
        ptr::null(),
        0,
        Some(empty_headers),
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
    let options = default_config();
    let mut result = presumed_success_result();
    let user_data = (&FREE_SENTINEL as *const u8) as *mut std::ffi::c_void;

    let before = FREE_COUNT.load(AtomicOrdering::SeqCst);
    // Null SDK => rejected synchronously, before any task is spawned.
    let started = zerobus_sdk_create_stream_with_headers_provider_async(
        ptr::null_mut(),
        table.as_ptr(),
        ptr::null(),
        0,
        Some(empty_headers),
        user_data,
        Some(free_user_data),
        &options as *const crate::CStreamConfigurationOptions,
        Some(stream_cb),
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

// A zero `struct_size` is rejected before any network work on both the sync
// and the async headers-provider entry points. The call owns `user_data`
// before the options read, so `free_user_data` must run exactly once per call
// even on the rejection path.
#[test]
fn test_create_stream_with_headers_provider_rejects_zero_struct_size() {
    static FREE_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static FREE_SENTINEL: u8 = 0;
    extern "C" fn free_user_data(user_data: *mut std::ffi::c_void) {
        if std::ptr::eq(user_data as *const u8, &FREE_SENTINEL) {
            FREE_COUNT.fetch_add(1, AtomicOrdering::SeqCst);
        }
    }
    extern "C" fn never_called(
        _stream: *mut crate::CZerobusStream,
        _result: *const CResult,
        _user_data: *mut std::ffi::c_void,
    ) {
        panic!("a rejected create must not schedule its callback");
    }

    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let mut options = default_config();
    options.struct_size = 0;
    let user_data = (&FREE_SENTINEL as *const u8) as *mut std::ffi::c_void;

    let mut sync_result = presumed_success_result();
    let before = FREE_COUNT.load(AtomicOrdering::SeqCst);
    let stream = zerobus_sdk_create_stream_with_headers_provider(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        Some(empty_headers),
        user_data,
        Some(free_user_data),
        &options,
        &mut sync_result,
    );
    let after = FREE_COUNT.load(AtomicOrdering::SeqCst);
    assert!(
        stream.is_null(),
        "a zero struct_size must not create a stream"
    );
    assert_eq!(
        after - before,
        1,
        "expected free_user_data to run exactly once on the sync rejection"
    );
    let (success, retryable, message) = drain_result(&mut sync_result);
    assert!(!success && !retryable);
    assert!(
        message.contains("struct_size is 0; the minimum is"),
        "{message}"
    );

    let mut async_result = presumed_success_result();
    let before = FREE_COUNT.load(AtomicOrdering::SeqCst);
    let scheduled = zerobus_sdk_create_stream_with_headers_provider_async(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        Some(empty_headers),
        user_data,
        Some(free_user_data),
        &options,
        Some(never_called),
        ptr::null_mut(),
        &mut async_result,
    );
    let after = FREE_COUNT.load(AtomicOrdering::SeqCst);
    assert!(
        !scheduled,
        "a zero struct_size must be rejected before scheduling"
    );
    assert_eq!(
        after - before,
        1,
        "expected free_user_data to run exactly once on the async rejection"
    );
    let (success, retryable, message) = drain_result(&mut async_result);
    assert!(!success && !retryable);
    assert!(
        message.contains("struct_size is 0; the minimum is"),
        "{message}"
    );

    zerobus_sdk_free(sdk);
}

// Same rule for the Arrow headers-provider entry point. It owns `user_data`
// before the options read, so `free_user_data` must run exactly once even on
// the rejection path.
#[test]
fn test_create_arrow_stream_with_headers_provider_rejects_zero_struct_size() {
    static FREE_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static FREE_SENTINEL: u8 = 0;
    extern "C" fn free_user_data(user_data: *mut std::ffi::c_void) {
        if std::ptr::eq(user_data as *const u8, &FREE_SENTINEL) {
            FREE_COUNT.fetch_add(1, AtomicOrdering::SeqCst);
        }
    }

    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let mut options = default_arrow_config();
    options.struct_size = 0;
    let user_data = (&FREE_SENTINEL as *const u8) as *mut std::ffi::c_void;

    let mut result = presumed_success_result();
    let before = FREE_COUNT.load(AtomicOrdering::SeqCst);
    let stream = zerobus_sdk_create_arrow_stream_with_headers_provider(
        sdk,
        table.as_ptr(),
        ptr::null(),
        0,
        Some(empty_headers),
        user_data,
        Some(free_user_data),
        &options,
        &mut result,
    );
    let after = FREE_COUNT.load(AtomicOrdering::SeqCst);
    assert!(
        stream.is_null(),
        "a zero struct_size must not create a stream"
    );
    assert_eq!(
        after - before,
        1,
        "expected free_user_data to run exactly once on the rejection"
    );
    assert_zero_struct_size_rejected(&mut result);

    zerobus_sdk_free(sdk);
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
        ..CResult::success()
    }
}

// As above but starts successful, so an error-path test proves the call
// flipped it to failure.
fn presumed_success_result() -> CResult {
    CResult {
        success: true,
        error_message: ptr::null_mut(),
        is_retryable: false,
        ..CResult::success()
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

fn assert_create_invalid_argument(result: &mut CResult, expected: &str) {
    assert_eq!(result.error_code, crate::ZEROBUS_ERROR_INVALID_ARGUMENT);
    let (success, is_retryable, message) = drain_result(result);
    assert!(!success);
    assert!(!is_retryable);
    assert!(
        message.contains(expected),
        "unexpected error message: {message}"
    );
}

// Asserts a create call rejected zero-`struct_size` options: failed,
// non-retryable, and named by the shared sized-struct message.
fn assert_zero_struct_size_rejected(result: &mut CResult) {
    let (success, is_retryable, message) = drain_result(result);
    assert!(!success, "a zero struct_size should fail");
    assert!(!is_retryable, "a zero struct_size must not be retryable");
    assert!(
        message.contains("struct_size is 0; the minimum is"),
        "unexpected error message: {message}"
    );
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
        ("builder.rs", include_str!("builder.rs")),
        ("proto_schema.rs", include_str!("proto_schema.rs")),
        ("arrow.rs", include_str!("arrow.rs")),
        ("common.rs", include_str!("common.rs")),
        ("token.rs", include_str!("token.rs")),
        ("avro.rs", include_str!("avro.rs")),
        #[cfg(feature = "eos")]
        ("persistent_stream.rs", include_str!("persistent_stream.rs")),
        ("version.rs", include_str!("version.rs")),
        ("logging.rs", include_str!("logging.rs")),
    ];
    // Entry points whose body builds a `#[repr(C)]` struct from compile-time
    // constants, returns static data, does nothing, or is a pure allocator that only copies bytes
    // and allocates — no panic-capable operation, so the guard is
    // intentionally omitted (documented at each definition).
    let allowed_unguarded = [
        "zerobus_ffi_version",
        "zerobus_ffi_abi_version",
        "zerobus_ffi_features",
        "zerobus_ffi_struct_size",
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

// ========================================================================
// Version / ABI / Feature / Struct Size Tests
// ========================================================================

#[test]
fn ffi_version_matches_the_package_version_and_is_nul_terminated() {
    let version = unsafe { CStr::from_ptr(zerobus_ffi_version()) }
        .to_str()
        .expect("version string must be valid UTF-8");
    assert_eq!(version, env!("CARGO_PKG_VERSION"));
}

#[test]
fn ffi_abi_version_is_five() {
    assert_eq!(zerobus_ffi_abi_version(), 5);
    assert_eq!(zerobus_ffi_abi_version(), ZEROBUS_FFI_ABI_VERSION);
}

#[test]
fn ffi_features_bits_match_the_compiled_features() {
    let expected = (if cfg!(feature = "pat-auth") {
        ZEROBUS_FEATURE_PAT_AUTH
    } else {
        0
    }) | (if cfg!(feature = "eos") {
        ZEROBUS_FEATURE_EOS
    } else {
        0
    }) | (if cfg!(feature = "avro") {
        ZEROBUS_FEATURE_AVRO
    } else {
        0
    });
    assert_eq!(zerobus_ffi_features(), expected);
}

#[test]
fn ffi_struct_size_matches_each_public_struct() {
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_RESULT),
        std::mem::size_of::<CResult>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_STREAM_CONFIGURATION_OPTIONS),
        std::mem::size_of::<CStreamConfigurationOptions>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_RECORD),
        std::mem::size_of::<CRecord>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_RECORD_ARRAY),
        std::mem::size_of::<CRecordArray>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_HEADER),
        std::mem::size_of::<CHeader>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_HEADERS),
        std::mem::size_of::<CHeaders>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_ARROW_STREAM_CONFIGURATION_OPTIONS),
        std::mem::size_of::<CArrowStreamConfigurationOptions>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_ARROW_BATCH_ARRAY),
        std::mem::size_of::<CArrowBatchArray>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_TOKEN),
        std::mem::size_of::<CZerobusToken>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_IDP_TOKEN),
        std::mem::size_of::<CIdpToken>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_STREAM_AUTH),
        std::mem::size_of::<CStreamAuth>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_LOG_RECORD),
        std::mem::size_of::<crate::logging::CLogRecord>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(crate::ZEROBUS_STRUCT_SCHEMA_FETCH_OPTIONS),
        std::mem::size_of::<crate::proto_schema::CSchemaFetchOptions>()
    );
    assert_eq!(
        zerobus_ffi_struct_size(ZEROBUS_STRUCT_STREAM_STAT),
        std::mem::size_of::<CStreamStat>()
    );
    assert_eq!(
        crate::zerobus_ffi_struct_size(crate::ZEROBUS_STRUCT_STREAM_STATS),
        std::mem::size_of::<crate::CStreamStats>()
    );
}

#[test]
fn ffi_struct_size_returns_zero_for_unknown_kinds() {
    assert_eq!(zerobus_ffi_struct_size(0), 0);
    assert_eq!(zerobus_ffi_struct_size(-1), 0);
    assert_eq!(zerobus_ffi_struct_size(9999), 0);
}

#[test]
fn result_error_codes_are_stable() {
    assert_eq!(crate::ZEROBUS_ERROR_NONE, 0);
    assert_eq!(crate::ZEROBUS_ERROR_CHANNEL_CREATION, 1);
    assert_eq!(crate::ZEROBUS_ERROR_CREATE_STREAM, 2);
    assert_eq!(crate::ZEROBUS_ERROR_TLS_CONNECTION, 3);
    assert_eq!(crate::ZEROBUS_ERROR_INVALID_ZEROBUS_ENDPOINT, 4);
    assert_eq!(crate::ZEROBUS_ERROR_INVALID_TABLE_NAME, 5);
    assert_eq!(crate::ZEROBUS_ERROR_INVALID_UC_ENDPOINT, 6);
    assert_eq!(crate::ZEROBUS_ERROR_INVALID_UC_TOKEN, 7);
    assert_eq!(crate::ZEROBUS_ERROR_STREAM_CLOSED, 8);
    assert_eq!(crate::ZEROBUS_ERROR_INVALID_ARGUMENT, 9);
    assert_eq!(crate::ZEROBUS_ERROR_INVALID_SCHEMA, 10);
    assert_eq!(crate::ZEROBUS_ERROR_UNEXPECTED_STREAM_RESPONSE, 11);
    assert_eq!(crate::ZEROBUS_ERROR_INVALID_STATE, 12);
    assert_eq!(crate::ZEROBUS_ERROR_CONNECTION_TIMEOUT, 13);
    assert_eq!(crate::ZEROBUS_ERROR_TOKEN_FETCH, 14);
    assert_eq!(crate::ZEROBUS_ERROR_TOKEN_TEMPORARILY_UNAVAILABLE, 15);
    assert_eq!(crate::ZEROBUS_ERROR_SCHEMA_FETCH, 16);
    assert_eq!(crate::ZEROBUS_ERROR_UNARY_INGEST, 17);
    assert_eq!(crate::ZEROBUS_ERROR_INVALID_POINTER, 18);
    assert_eq!(crate::ZEROBUS_ERROR_PANIC, 19);
    assert_eq!(crate::ZEROBUS_ERROR_CONCURRENT_HEADERS_CALLBACK, 20);
    assert_eq!(crate::ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK, 21);
    assert_eq!(crate::ZEROBUS_ERROR_UNKNOWN, 22);
}

#[test]
fn result_maps_status_and_ffi_errors() {
    use crate::*;
    use databricks_zerobus_ingest_sdk::{GrpcCode, GrpcStatus};
    use ZerobusError::*;
    let s = |code| GrpcStatus::new(code, "x");
    let check = |error: ZerobusError, code: i32, grpc: i32| {
        let retryable = error.is_retryable();
        let result = CResult::error(error);
        assert!(!result.success);
        assert_eq!(result.error_code, code);
        assert_eq!(result.grpc_code, grpc);
        assert_eq!(result.is_retryable, retryable);
        zerobus_free_error_message(result.error_message);
    };
    // Codes are the pinned ZEROBUS_ERROR_* values (see result_error_codes_are_stable).
    for (error, code, grpc) in [
        (ChannelCreationError("bad".into()), 1, -1),
        (FailedToEstablishTlsConnectionError, 3, -1),
        (InvalidZerobusEndpointError("bad".into()), 4, -1),
        (InvalidTableName("bad".into()), 5, -1),
        (InvalidUCEndpointError("bad".into()), 6, -1),
        (InvalidUCTokenError("bad".into()), 7, -1),
        (StreamClosedError(s(GrpcCode::PermissionDenied)), 8, 7),
        (InvalidArgument("bad".into()), 9, -1),
        (UnexpectedStreamResponseError("x".into()), 11, -1),
        (InvalidStateError("bad".into()), 12, -1),
        (ConnectionTimeout("timeout".into()), 13, -1),
        (TokenFetchError("bad".into()), 14, -1),
        (UnaryIngestError(s(GrpcCode::PermissionDenied)), 17, 7),
        (CreateStreamError(s(GrpcCode::Ok)), 2, 0),
        (CreateStreamError(s(GrpcCode::Cancelled)), 2, 1),
        (CreateStreamError(s(GrpcCode::Unknown)), 2, 2),
        (CreateStreamError(s(GrpcCode::InvalidArgument)), 2, 3),
        (CreateStreamError(s(GrpcCode::DeadlineExceeded)), 2, 4),
        (CreateStreamError(s(GrpcCode::NotFound)), 2, 5),
        (CreateStreamError(s(GrpcCode::AlreadyExists)), 2, 6),
        (CreateStreamError(s(GrpcCode::PermissionDenied)), 2, 7),
        (CreateStreamError(s(GrpcCode::ResourceExhausted)), 2, 8),
        (CreateStreamError(s(GrpcCode::FailedPrecondition)), 2, 9),
        (CreateStreamError(s(GrpcCode::Aborted)), 2, 10),
        (CreateStreamError(s(GrpcCode::OutOfRange)), 2, 11),
        (CreateStreamError(s(GrpcCode::Unimplemented)), 2, 12),
        (CreateStreamError(s(GrpcCode::Internal)), 2, 13),
        (CreateStreamError(s(GrpcCode::Unavailable)), 2, 14),
        (CreateStreamError(s(GrpcCode::DataLoss)), 2, 15),
        (CreateStreamError(s(GrpcCode::Unauthenticated)), 2, 16),
    ] {
        check(error, code, grpc);
    }

    let mut result = unwritten_result();
    assert!(!crate::zerobus_stream_flush(ptr::null_mut(), &mut result));
    assert_eq!(result.error_code, crate::ZEROBUS_ERROR_INVALID_POINTER);
    assert_eq!(result.grpc_code, -1);
    zerobus_free_error_message(result.error_message);
    let mut result = unwritten_result();
    ffi_guard(&mut result, (), || panic!("failure"));
    assert_eq!(result.error_code, crate::ZEROBUS_ERROR_PANIC);
    zerobus_free_error_message(result.error_message);
}

#[test]
fn result_size_bounds_writes() {
    use crate::common::{CRESULT_MIN_SIZE, MAX_STRUCT_SIZE};
    let size = std::mem::size_of::<CResult>();
    // The word array gives the buffer the alignment of CResult.
    let mut words = [usize::MAX; 16];
    let bytes = unsafe { words.as_mut_slice().align_to_mut::<u8>().1 };
    for given in [0, CRESULT_MIN_SIZE - 1, MAX_STRUCT_SIZE + 1] {
        bytes.fill(0xaa);
        bytes[..std::mem::size_of::<usize>()].copy_from_slice(&given.to_ne_bytes());
        let before = bytes.to_vec();
        let out = bytes.as_mut_ptr().cast::<CResult>();
        assert!(!crate::zerobus_stream_flush(ptr::null_mut(), out));
        assert_eq!(bytes, before);
        // The call body never runs for an out-of-range size.
        assert!(!ffi_guard(out, false, || true));
        assert_eq!(bytes, before);
    }
    for given in [CRESULT_MIN_SIZE, size, size + 8] {
        bytes.fill(0xaa);
        bytes[..std::mem::size_of::<usize>()].copy_from_slice(&given.to_ne_bytes());
        let out = bytes.as_mut_ptr().cast::<CResult>();
        let (record, len): (*const u8, usize) = (ptr::null(), 0);
        assert_eq!(
            crate::zerobus_stream_ingest_proto_records(ptr::null_mut(), &record, &len, 0, out,),
            -2
        );
        assert!(unsafe { (*out).success });
        assert_eq!(unsafe { (*out).struct_size }, given);
        if given > size {
            assert!(bytes[size..given].iter().all(|&b| b == 0));
        }
        assert!(bytes[given..].iter().all(|&b| b == 0xaa));
    }
}

#[test]
fn bad_result_size_still_resets_out_params() {
    // A struct_size of 0 (e.g. a migrated `CResult r = {0}`) makes ffi_guard
    // return before the body; the outputs must still be reset, and the result
    // left untouched.
    let mut words = [0usize; 16];
    let bytes = unsafe { words.as_mut_slice().align_to_mut::<u8>().1 };
    bytes.fill(0xaa);
    bytes[..std::mem::size_of::<usize>()].fill(0);
    let before = bytes.to_vec();
    let out = bytes.as_mut_ptr().cast::<CResult>();
    let stale = ptr::NonNull::<u8>::dangling().as_ptr();

    let (mut data, mut len) = (stale, 7usize);
    assert!(!crate::zerobus_proto_schema_encode_json(
        ptr::null(),
        ptr::null(),
        &mut data,
        &mut len,
        out,
    ));
    assert!(data.is_null());
    assert_eq!(len, 0);

    let mut token = CZerobusToken {
        access_token: stale.cast(),
        expires_at_unix_ms: 42,
    };
    assert!(!crate::zerobus_get_token(
        ptr::null(),
        ptr::null(),
        ptr::null(),
        ptr::null(),
        ptr::null(),
        &mut token,
        out,
    ));
    assert!(token.access_token.is_null());
    assert_eq!(token.expires_at_unix_ms, 0);
    assert_eq!(bytes, before);
}

#[test]
fn bad_result_size_still_releases_callback_user_data() {
    #[cfg(feature = "eos")]
    use crate::zerobus_sdk_create_persistent_stream_with_auth as persistent_with_auth;
    #[cfg(feature = "eos")]
    use crate::zerobus_sdk_create_persistent_stream_with_headers_provider as persistent;
    use crate::{
        zerobus_sdk_create_arrow_stream_with_auth as arrow_with_auth,
        zerobus_sdk_create_arrow_stream_with_federated_token as arrow_federated,
        zerobus_sdk_create_arrow_stream_with_headers_provider as arrow_headers,
        zerobus_sdk_create_stream_with_auth as with_auth,
        zerobus_sdk_create_stream_with_auth_async as with_auth_async,
        zerobus_sdk_create_stream_with_federated_token as federated,
        zerobus_sdk_create_stream_with_headers_provider as headers,
        zerobus_sdk_create_stream_with_headers_provider_async as headers_async, CStreamAuth,
        CStreamAuthKind,
    };
    use std::ffi::c_void;
    use std::sync::atomic::{AtomicUsize, Ordering};
    static FREED: AtomicUsize = AtomicUsize::new(0);
    extern "C" fn free(_: *mut c_void) {
        FREED.fetch_add(1, Ordering::SeqCst);
    }
    extern "C" fn no_token(_: *mut c_void, _: *mut crate::CIdpToken) {
        unreachable!()
    }
    extern "C" fn no_stream(_: *mut crate::CZerobusStream, _: *const CResult, _: *mut c_void) {}
    let (s, t, d, u) = (ptr::null_mut(), ptr::null(), ptr::null(), ptr::null_mut());
    let (o, h, f) = (ptr::null(), empty_headers, Some(free as _));
    // A stream auth the reader accepts: its free hook still fires even though
    // the too-small result means the body never runs.
    let mut stream_auth: CStreamAuth = unsafe { std::mem::zeroed() };
    stream_auth.struct_size = std::mem::size_of::<CStreamAuth>();
    stream_auth.kind = CStreamAuthKind::HEADERS_PROVIDER;
    stream_auth.headers_callback = Some(empty_headers);
    stream_auth.free_user_data = Some(free);
    for entry in 0..10 {
        let mut result = unwritten_result();
        result.struct_size = 0;
        let r = &mut result;
        let failed = match entry {
            0 => headers(s, t, d, 0, Some(h), u, f, o, r).is_null(),
            1 => !headers_async(s, t, d, 0, Some(h), u, f, o, Some(no_stream), u, r),
            2 => federated(s, t, d, 0, Some(no_token), u, f, t, t, o, r).is_null(),
            3 => arrow_headers(s, t, d, 0, Some(h), u, f, ptr::null(), r).is_null(),
            4 => arrow_federated(s, t, d, 0, Some(no_token), u, f, t, t, ptr::null(), r).is_null(),
            #[cfg(feature = "eos")]
            5 => persistent(s, t, d, 0, Some(h), u, f, t, o, r).is_null(),
            6 => with_auth(s, t, d, 0, &stream_auth, o, r).is_null(),
            7 => !with_auth_async(s, t, d, 0, &stream_auth, o, Some(no_stream), u, r),
            8 => arrow_with_auth(s, t, d, 0, &stream_auth, ptr::null(), r).is_null(),
            #[cfg(feature = "eos")]
            9 => persistent_with_auth(s, t, d, 0, &stream_auth, t, o, r).is_null(),
            // The eos-only entries; every listed entry must have an arm, so a
            // missed one panics here instead of silently continuing.
            #[cfg(not(feature = "eos"))]
            5 | 9 => continue,
            _ => unreachable!("entry {entry} has no arm"),
        };
        assert!(failed, "entry {entry}");
        assert_eq!(FREED.swap(0, Ordering::SeqCst), 1, "entry {entry}");
        assert_eq!(result.struct_size, 0, "entry {entry}");
    }
}

// A NULL headers or IdP token callback must fail the create, not crash a
// runtime thread later. The SDK pointer is NULL too, so a callback check that
// ran after the SDK check would surface as the SDK error instead.
#[test]
fn null_auth_callback_fails_create_and_releases_user_data() {
    #[cfg(feature = "eos")]
    use crate::zerobus_sdk_create_persistent_stream_with_headers_provider as persistent;
    use crate::{
        zerobus_sdk_create_arrow_stream_with_federated_token as arrow_federated,
        zerobus_sdk_create_arrow_stream_with_headers_provider as arrow_headers,
        zerobus_sdk_create_stream_with_federated_token as federated,
        zerobus_sdk_create_stream_with_headers_provider as headers,
        zerobus_sdk_create_stream_with_headers_provider_async as headers_async,
    };
    use std::ffi::c_void;
    use std::sync::atomic::{AtomicUsize, Ordering};
    static FREED: AtomicUsize = AtomicUsize::new(0);
    static FREED_POINTER: AtomicUsize = AtomicUsize::new(0);
    static COMPLETED: AtomicUsize = AtomicUsize::new(0);
    extern "C" fn free(user_data: *mut c_void) {
        FREED.fetch_add(1, Ordering::SeqCst);
        FREED_POINTER.store(user_data as usize, Ordering::SeqCst);
    }
    extern "C" fn no_stream(_: *mut crate::CZerobusStream, _: *const CResult, _: *mut c_void) {
        COMPLETED.fetch_add(1, Ordering::SeqCst);
    }
    // Never dereferenced: it only shows that `free_user_data` gets `user_data`.
    const SENTINEL: usize = 0x5e17;
    let (s, t, d) = (ptr::null_mut(), ptr::null(), ptr::null());
    let u = SENTINEL as *mut c_void;
    let (o, f) = (ptr::null(), Some(free as _));
    let headers_error = "headers_callback must not be NULL";
    let idp_error = "idp_token_callback must not be NULL";
    for entry in 0..6 {
        let mut result = presumed_success_result();
        let r = &mut result;
        let (failed, expected) = match entry {
            0 => (
                headers(s, t, d, 0, None, u, f, o, r).is_null(),
                headers_error,
            ),
            1 => (
                !headers_async(s, t, d, 0, None, u, f, o, Some(no_stream), u, r),
                headers_error,
            ),
            2 => (
                federated(s, t, d, 0, None, u, f, t, t, o, r).is_null(),
                idp_error,
            ),
            3 => (
                arrow_headers(s, t, d, 0, None, u, f, ptr::null(), r).is_null(),
                headers_error,
            ),
            4 => (
                arrow_federated(s, t, d, 0, None, u, f, t, t, ptr::null(), r).is_null(),
                idp_error,
            ),
            #[cfg(feature = "eos")]
            5 => (
                persistent(s, t, d, 0, None, u, f, t, o, r).is_null(),
                headers_error,
            ),
            #[cfg(not(feature = "eos"))]
            5 => continue,
            _ => unreachable!("entry {entry} has no arm"),
        };
        assert!(failed, "entry {entry}");
        assert_eq!(
            result.error_code, ZEROBUS_ERROR_INVALID_POINTER,
            "entry {entry}"
        );
        assert_eq!(
            drain_result(&mut result),
            (false, false, expected.to_string()),
            "entry {entry}"
        );
        assert_eq!(FREED.swap(0, Ordering::SeqCst), 1, "entry {entry}");
        assert_eq!(
            FREED_POINTER.swap(0, Ordering::SeqCst),
            SENTINEL,
            "entry {entry}"
        );
        assert_eq!(COMPLETED.load(Ordering::SeqCst), 0, "entry {entry}");
    }
}

#[test]
fn arrow_recreate_rejects_null_pointers_before_scheduling() {
    let sdk = build_unreachable_sdk();
    let (completions, receiver) = ArrowCreateCompletions::new();
    // Each row pins its own message. The null-SDK row also passes a null stream,
    // so a missing SDK check would surface as the stream message instead.
    for (sdk, expected) in [
        (ptr::null_mut(), "SDK pointer is null"),
        (sdk, "Arrow stream pointer is null"),
    ] {
        let mut result = unwritten_result();
        assert!(zerobus_sdk_recreate_arrow_stream(sdk, ptr::null_mut(), &mut result).is_null());
        assert_eq!(
            (result.success, result.is_retryable, result.error_code),
            (false, false, crate::ZEROBUS_ERROR_INVALID_POINTER)
        );
        assert!(!result.error_message.is_null());
        let message = unsafe { CStr::from_ptr(result.error_message) }
            .to_str()
            .unwrap();
        assert_eq!(message, expected, "sync recreate message");
        zerobus_free_error_message(result.error_message);
        let mut result = unwritten_result();
        assert!(!zerobus_sdk_recreate_arrow_stream_async(
            sdk,
            ptr::null_mut(),
            Some(record_arrow_create),
            completions.user_data(),
            &mut result,
        ));
        assert_eq!(
            (result.success, result.is_retryable, result.error_code),
            (false, false, crate::ZEROBUS_ERROR_INVALID_POINTER)
        );
        assert!(!result.error_message.is_null());
        let message = unsafe { CStr::from_ptr(result.error_message) }
            .to_str()
            .unwrap();
        assert_eq!(message, expected, "async recreate message");
        zerobus_free_error_message(result.error_message);
    }
    completions.assert_no_more(&receiver, 0);
    zerobus_sdk_free(sdk);
}

/// What an async copy recreate with an injected copy function reported.
struct InjectedCopyOutcome {
    stream_is_null: bool,
    success: bool,
    is_retryable: bool,
    error_code: i32,
    copy_pending: bool,
    connections: (u64, u64),
    batches: (u64, u64),
}

// A copy that panics must still release the copy guard. If it did not, free
// would wait for the copy forever. The source has one acknowledged batch and
// one unacknowledged batch, so the copy step runs and panics.
#[test]
fn arrow_recreate_with_copy_panic_releases_copy_guard_so_free_returns() {
    fn panicking_copy(
        _stream: &ZerobusArrowStream,
        _batch: &databricks_zerobus_ingest_sdk::RecordBatch,
    ) -> ZerobusResult<databricks_zerobus_ingest_sdk::RecordBatch> {
        panic!("arrow copy boom");
    }

    let outcome = recreate_with_injected_copy(panicking_copy);
    assert!(outcome.stream_is_null && !outcome.success && !outcome.is_retryable);
    assert_eq!(outcome.error_code, ZEROBUS_ERROR_PANIC);
    assert!(
        !outcome.copy_pending,
        "the copy guard must be released after the panic"
    );
}

// A copy that fails stops the recreate before it opens a stream or sends a batch.
#[test]
fn arrow_recreate_with_copy_failure_sends_nothing() {
    fn failing_copy(
        _stream: &ZerobusArrowStream,
        _batch: &databricks_zerobus_ingest_sdk::RecordBatch,
    ) -> ZerobusResult<databricks_zerobus_ingest_sdk::RecordBatch> {
        Err(ZerobusError::InvalidArgument(
            "arrow copy failed".to_string(),
        ))
    }

    let outcome = recreate_with_injected_copy(failing_copy);
    assert!(outcome.stream_is_null && !outcome.success && !outcome.is_retryable);
    assert_eq!(outcome.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
    assert!(!outcome.copy_pending, "the copy guard must be released");
    assert_eq!(
        outcome.connections.0, outcome.connections.1,
        "no new connection"
    );
    assert_eq!(outcome.batches.0, outcome.batches.1, "no batch sent");
}

/// Builds a C Data source with one unacknowledged batch. Batch 0 is acknowledged and
/// batch 1 stays unacknowledged after the failed flush. The stream is marked as C Data,
/// so a recreate must reject it or copy batch 1 first.
fn c_data_source_with_unacked_batch() -> (
    zerobus_test_support::flight::scripted::MockFlightServer,
    *mut crate::CZerobusSdk,
    *mut CArrowStream,
) {
    use databricks_zerobus_ingest_sdk::internal::mark_arrow_stream_c_data_ingested;
    use zerobus_test_support::flight::scripted::{start_mock_flight_server, MockFlightResponse};

    extern "C" fn no_headers(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        unsafe {
            std::ptr::write(
                out,
                CHeaders {
                    struct_size: std::mem::size_of::<CHeaders>(),
                    headers: ptr::null_mut(),
                    count: 0,
                    error_message: ptr::null_mut(),
                },
            )
        }
    }

    fn ipc_bytes(batch: &arrow_array::RecordBatch) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut bytes, &batch.schema()).unwrap();
        writer.write(batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        bytes
    }

    let table = "catalog.schema.table";
    let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "id",
        arrow_schema::DataType::Int64,
        false,
    )]));
    let batch = |id: i64| {
        arrow_array::RecordBatch::try_new(
            std::sync::Arc::clone(&schema),
            vec![std::sync::Arc::new(arrow_array::Int64Array::from(vec![id]))],
        )
        .unwrap()
    };

    let (server, url) = crate::common::RUNTIME
        .block_on(start_mock_flight_server())
        .unwrap();
    crate::common::RUNTIME.block_on(server.inject_responses(
        table,
        vec![
            MockFlightResponse::BatchAck {
                ack_up_to_offset: 0,
                delay_ms: 0,
                ack_up_to_records: 1,
            },
            MockFlightResponse::Error {
                status: tonic::Status::invalid_argument("terminal copy panic test failure"),
                delay_ms: 0,
            },
        ],
    ));

    let endpoint = CString::new(url).unwrap();
    let builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
    zerobus_sdk_builder_disable_tls(builder);
    let mut result = unwritten_result();
    let sdk = zerobus_sdk_builder_build(builder, &mut result);
    assert!(result.success && !sdk.is_null(), "SDK build should succeed");

    let table_c = CString::new(table).unwrap();
    let schema_bytes = one_field_schema_ipc_bytes();
    let mut opts = default_arrow_config();
    opts.recovery = false;
    let mut result = unwritten_result();
    let stream = crate::zerobus_sdk_create_arrow_stream_with_headers_provider(
        sdk,
        table_c.as_ptr(),
        schema_bytes.as_ptr(),
        schema_bytes.len(),
        Some(no_headers),
        ptr::null_mut(),
        None,
        &opts,
        &mut result,
    );
    assert!(!stream.is_null(), "stream create should succeed");

    // Batch 0 is acknowledged; batch 1 stays unacknowledged after the failed flush.
    for (id, expect_flush_ok) in [(0, true), (1, false)] {
        let bytes = ipc_bytes(&batch(id));
        let mut result = unwritten_result();
        let offset = crate::zerobus_arrow_stream_ingest_batch(
            stream,
            bytes.as_ptr(),
            bytes.len(),
            &mut result,
        );
        assert_eq!(offset, id, "ingest offset");
        let mut result = unwritten_result();
        assert_eq!(
            crate::zerobus_arrow_stream_flush(stream, &mut result),
            expect_flush_ok
        );
        zerobus_free_error_message(result.error_message);
    }
    let mut result = unwritten_result();
    assert!(!crate::zerobus_arrow_stream_close(stream, &mut result));
    zerobus_free_error_message(result.error_message);

    // Mark the source as C Data so the copy step runs for its one unacknowledged batch.
    let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
    mark_arrow_stream_c_data_ingested(stream_ref);

    (server, sdk, stream)
}

// A rejected recreate must leave the C Data source recreatable. The copy recreate
// that follows succeeds, and only then does a further recreate fail.
#[test]
fn arrow_recreate_rejected_c_data_leaves_source_recreatable() {
    let (_server, sdk, stream) = c_data_source_with_unacked_batch();

    let mut result = unwritten_result();
    assert!(zerobus_sdk_recreate_arrow_stream(sdk, stream, &mut result).is_null());
    assert_eq!(
        (result.success, result.is_retryable, result.error_code),
        (false, false, ZEROBUS_ERROR_INVALID_ARGUMENT)
    );
    zerobus_free_error_message(result.error_message);

    let mut result = unwritten_result();
    let copied = zerobus_sdk_recreate_arrow_stream_with_copy(sdk, stream, &mut result);
    assert!(!copied.is_null(), "the copy recreate must open a stream");
    assert!(result.success, "the copy recreate must succeed");

    let mut result = unwritten_result();
    assert!(zerobus_sdk_recreate_arrow_stream(sdk, stream, &mut result).is_null());
    assert_eq!(
        (result.success, result.is_retryable, result.error_code),
        (false, false, ZEROBUS_ERROR_INVALID_STATE)
    );
    zerobus_free_error_message(result.error_message);

    crate::zerobus_arrow_stream_free(copied);
    crate::zerobus_arrow_stream_free(stream);
    zerobus_sdk_free(sdk);
}

/// Runs an async copy recreate of a C Data source with one unacknowledged batch,
/// with `copy` in place of the real copy, then checks that free returns.
fn recreate_with_injected_copy(copy: crate::stream::CopyBatchFn) -> InjectedCopyOutcome {
    use crate::arrow::{c_data_copy_pending, clone_arrow_stream_arc, StatsOwner};
    use crate::stream::{clone_sdk_arc, schedule_arrow_recreate_with_copy_async};

    let (server, sdk, stream) = c_data_source_with_unacked_batch();
    let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };

    let connections_before = server.connection_count();
    let batches_before = crate::common::RUNTIME.block_on(server.get_batch_count());
    let (completions, receiver) = ArrowCreateCompletions::new();
    let source = unsafe { clone_arrow_stream_arc(stream) };
    let sdk_arc = unsafe { clone_sdk_arc(sdk) };
    let pending = unsafe { StatsOwner::share(stream) };
    schedule_arrow_recreate_with_copy_async(
        sdk_arc,
        source,
        pending,
        record_arrow_create,
        completions.user_data(),
        copy,
    );
    // Hang guard only: the callback runs once the copy result reaches the task.
    let (stream_is_null, success, is_retryable, error_code, _grpc_code) = receiver
        .recv_timeout(Duration::from_secs(60))
        .expect("the copy result must reach the completion callback");
    let outcome = InjectedCopyOutcome {
        stream_is_null,
        success,
        is_retryable,
        error_code,
        copy_pending: c_data_copy_pending(stream_ref),
        connections: (connections_before, server.connection_count()),
        batches: (
            batches_before,
            crate::common::RUNTIME.block_on(server.get_batch_count()),
        ),
    };

    // Free must return. The hang guard fails the test instead of blocking it.
    let stream_addr = stream as usize;
    let (done_tx, done_rx) = mpsc::channel();
    std::thread::spawn(move || {
        crate::zerobus_arrow_stream_free(stream_addr as *mut CArrowStream);
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(Duration::from_secs(60))
        .expect("free must return after the copy");
    zerobus_sdk_free(sdk);
    outcome
}

#[test]
fn arrow_recreate_with_copy_rejects_null_arguments() {
    #[derive(Clone, Copy)]
    enum BadArgument {
        SyncNullSdk,
        SyncNullStream,
        AsyncNullSdk,
        AsyncNullStream,
        AsyncNullCallback,
    }

    let sdk = build_unreachable_sdk();
    let (completions, receiver) = ArrowCreateCompletions::new();
    let cases = [
        (BadArgument::SyncNullSdk, "SDK pointer is null"),
        (BadArgument::SyncNullStream, "Arrow stream pointer is null"),
        (BadArgument::AsyncNullSdk, "SDK pointer is null"),
        (BadArgument::AsyncNullStream, "Arrow stream pointer is null"),
        (BadArgument::AsyncNullCallback, "Callback must not be NULL"),
    ];

    for (case, expected) in cases {
        let mut result = unwritten_result();
        match case {
            BadArgument::SyncNullSdk => {
                assert!(zerobus_sdk_recreate_arrow_stream_with_copy(
                    ptr::null_mut(),
                    ptr::null_mut(),
                    &mut result,
                )
                .is_null());
            }
            BadArgument::SyncNullStream => {
                assert!(zerobus_sdk_recreate_arrow_stream_with_copy(
                    sdk,
                    ptr::null_mut(),
                    &mut result,
                )
                .is_null());
            }
            BadArgument::AsyncNullSdk
            | BadArgument::AsyncNullStream
            | BadArgument::AsyncNullCallback => {
                let (sdk_ptr, callback): (
                    *mut crate::CZerobusSdk,
                    crate::stream::CreateArrowStreamAsyncCallback,
                ) = match case {
                    BadArgument::AsyncNullSdk => (ptr::null_mut(), Some(record_arrow_create)),
                    BadArgument::AsyncNullStream => (sdk, Some(record_arrow_create)),
                    BadArgument::AsyncNullCallback => (sdk, None),
                    _ => unreachable!(),
                };
                assert!(!zerobus_sdk_recreate_arrow_stream_with_copy_async(
                    sdk_ptr,
                    ptr::null_mut(),
                    callback,
                    completions.user_data(),
                    &mut result,
                ));
            }
        }
        assert_eq!(
            (result.success, result.is_retryable, result.error_code),
            (false, false, crate::ZEROBUS_ERROR_INVALID_POINTER)
        );
        assert!(!result.error_message.is_null());
        let message = unsafe { CStr::from_ptr(result.error_message) }
            .to_str()
            .unwrap();
        assert_eq!(message, expected);
        zerobus_free_error_message(result.error_message);
    }

    assert_eq!(
        completions.calls.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert!(receiver.try_recv().is_err());
    zerobus_sdk_free(sdk);
}

mod stream_auth {
    use super::*;
    use crate::common::{
        read_stream_auth, C_STREAM_AUTH_MIN_SIZE, MAX_STRUCT_SIZE, NULL_STREAM_AUTH,
        STREAM_AUTH_TOO_LARGE, STREAM_AUTH_TOO_SMALL, STREAM_AUTH_UNKNOWN_FIELDS,
    };
    #[cfg(feature = "eos")]
    use crate::zerobus_sdk_create_persistent_stream_with_auth;
    use crate::{
        zerobus_sdk_create_stream_with_auth, zerobus_sdk_create_stream_with_auth_async,
        CStreamAuth, CStreamAuthKind as Kind, CStreamConfigurationOptions, CZerobusSdk,
    };
    use std::ffi::{c_char, c_void};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    macro_rules! end_of {
        ($field:ident) => {
            std::mem::offset_of!(CStreamAuth, $field) + std::mem::size_of_val(&full_auth().$field)
        };
    }

    fn full_auth() -> CStreamAuth {
        let mut auth = base_auth(
            Kind::OAUTH,
            std::ptr::NonNull::<u8>::dangling().cast().as_ptr(),
        );
        auth.headers_callback = Some(empty_headers);
        auth.token = c"token".as_ptr();
        auth.idp_token_callback = Some(no_token_supplier);
        auth.cache_identity = c"identity".as_ptr();
        auth
    }

    fn auth_bytes(mut auth: CStreamAuth, struct_size: usize, tail: u8) -> Vec<u8> {
        auth.struct_size = struct_size;
        let mut bytes = vec![tail; struct_size.max(std::mem::size_of::<CStreamAuth>())];
        unsafe { ptr::write_unaligned(bytes.as_mut_ptr().cast::<CStreamAuth>(), auth) };
        bytes
    }

    #[test]
    fn read_stream_auth_accepts_full_size_and_zero_tail() {
        let auth = full_auth();
        let known = std::mem::size_of::<CStreamAuth>();
        let rows = [
            (C_STREAM_AUTH_MIN_SIZE, "the minimum accepted size"),
            (known, "the current size"),
            (known + 16, "the current size plus a zero tail"),
            (4096, "the maximum size"),
        ];
        for (struct_size, name) in rows {
            let bytes = auth_bytes(auth, struct_size, 0);
            let read = unsafe { read_stream_auth(bytes.as_ptr().cast()) }
                .unwrap_or_else(|e| panic!("{name}: unexpected reject: {e}"));
            assert_eq!(read.struct_size, struct_size, "{name}");
            assert_eq!(read.kind.0, auth.kind.0, "{name}: kind");
            assert!(read.headers_callback.is_some(), "{name}: headers_callback");
            assert!(!read.user_data.is_null(), "{name}: user_data");
            assert!(read.free_user_data.is_some(), "{name}: free_user_data");
            let later_fields = [
                (
                    "client_id",
                    !read.client_id.is_null(),
                    end_of!(client_secret),
                ),
                (
                    "client_secret",
                    !read.client_secret.is_null(),
                    end_of!(client_secret),
                ),
                ("token", !read.token.is_null(), end_of!(token)),
                (
                    "idp_token_callback",
                    read.idp_token_callback.is_some(),
                    end_of!(idp_token_callback),
                ),
                (
                    "cache_identity",
                    !read.cache_identity.is_null(),
                    end_of!(cache_identity),
                ),
            ];
            for (field, kept, first_size) in later_fields {
                assert_eq!(kept, struct_size >= first_size, "{name}: {field}");
            }
        }
    }

    #[test]
    fn read_stream_auth_rejects_null_and_bad_sizes() {
        let auth = full_auth();
        assert_eq!(
            unsafe { read_stream_auth(ptr::null()) }.err().unwrap(),
            NULL_STREAM_AUTH
        );
        let known = std::mem::size_of::<CStreamAuth>();
        // Wrappers surface these texts, so pin each one.
        assert_eq!(NULL_STREAM_AUTH, "CStreamAuth pointer is null");
        assert_eq!(
            STREAM_AUTH_TOO_SMALL,
            "CStreamAuth struct_size is not the size of a known CStreamAuth version; \
             set it to sizeof(CStreamAuth)"
        );
        assert_eq!(
            STREAM_AUTH_TOO_LARGE,
            "CStreamAuth struct_size is too large; set it to sizeof(CStreamAuth)"
        );
        assert_eq!(
            STREAM_AUTH_UNKNOWN_FIELDS,
            "CStreamAuth sets fields this library does not support; zero them or use a newer library"
        );
        let rows: [(usize, Option<(usize, u8)>, &str); 8] = [
            (0, None, STREAM_AUTH_TOO_SMALL),
            (end_of!(free_user_data), None, STREAM_AUTH_TOO_SMALL),
            (end_of!(client_secret), None, STREAM_AUTH_TOO_SMALL),
            (end_of!(token), None, STREAM_AUTH_TOO_SMALL),
            (C_STREAM_AUTH_MIN_SIZE - 1, None, STREAM_AUTH_TOO_SMALL),
            (4097, None, STREAM_AUTH_TOO_LARGE),
            (known + 16, Some((known + 9, 1)), STREAM_AUTH_UNKNOWN_FIELDS),
            (4096, Some((4095, 1)), STREAM_AUTH_UNKNOWN_FIELDS),
        ];
        for (struct_size, poke, expected) in rows {
            let mut bytes = auth_bytes(auth, struct_size, 0);
            if let Some((offset, value)) = poke {
                bytes[offset] = value;
            }
            let error = unsafe { read_stream_auth(bytes.as_ptr().cast()) }
                .err()
                .unwrap();
            assert_eq!(error, expected, "struct_size {struct_size}");
        }
    }

    fn counted_user_data() -> (*mut c_void, Arc<AtomicUsize>) {
        let counter = Arc::new(AtomicUsize::new(0));
        let user_data = Arc::into_raw(Arc::clone(&counter)) as *mut AtomicUsize as *mut c_void;
        (user_data, counter)
    }

    extern "C" fn free_counter_hook(user_data: *mut c_void) {
        let counter = unsafe { Arc::from_raw(user_data as *const AtomicUsize) };
        counter.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn count_completions(
        _stream: *mut crate::CZerobusStream,
        _result: *const CResult,
        user_data: *mut c_void,
    ) {
        let counter = unsafe { &*(user_data as *const AtomicUsize) };
        counter.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn no_token_supplier(_user_data: *mut c_void, _out: *mut crate::CIdpToken) {
        unreachable!("this row must fail before the supplier runs")
    }

    fn wait_for_count(counter: &AtomicUsize, expected: usize, what: String) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while counter.load(Ordering::SeqCst) < expected && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(counter.load(Ordering::SeqCst), expected, "{what}");
    }

    const BAD_DESCRIPTOR: [u8; 3] = [0xff; 3];

    /// Which create entry point a case drives.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Entry {
        Sync,
        Async,
        /// The persistent create exists only with the `eos` feature.
        #[cfg(feature = "eos")]
        Persistent,
    }

    /// Every create entry point in this build, with a name for messages.
    fn all_entries() -> Vec<(Entry, &'static str)> {
        vec![
            (Entry::Sync, "sync"),
            (Entry::Async, "async"),
            #[cfg(feature = "eos")]
            (Entry::Persistent, "persistent"),
        ]
    }

    #[derive(Clone, Copy)]
    struct Args {
        sdk: *mut CZerobusSdk,
        table: *const c_char,
        descriptor: &'static [u8],
        options: *const CStreamConfigurationOptions,
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum BadArg {
        Valid,
        NullSdk,
        NullTable,
        BadDescriptor,
        ZeroOptions,
    }

    struct Fixture {
        sdk: *mut CZerobusSdk,
        table: CString,
        options: CStreamConfigurationOptions,
        zero_options: CStreamConfigurationOptions,
    }

    impl Fixture {
        fn new() -> Self {
            let mut options = default_config();
            options.record_type = ZEROBUS_RECORD_TYPE_JSON;
            options.recovery = false;
            let mut zero_options = options;
            zero_options.struct_size = 0;
            Self {
                sdk: build_unreachable_sdk(),
                table: CString::new("main.default.events").unwrap(),
                options,
                zero_options,
            }
        }

        fn args(&self, bad: BadArg) -> Args {
            let mut args = Args {
                sdk: self.sdk,
                table: self.table.as_ptr(),
                descriptor: &[],
                options: &self.options,
            };
            match bad {
                BadArg::Valid => {}
                BadArg::NullSdk => args.sdk = ptr::null_mut(),
                BadArg::NullTable => args.table = ptr::null(),
                BadArg::BadDescriptor => args.descriptor = &BAD_DESCRIPTOR,
                BadArg::ZeroOptions => args.options = &self.zero_options,
            }
            args
        }
    }

    fn create_fails(
        args: Args,
        auth: *const CStreamAuth,
        entry: Entry,
        result: *mut CResult,
        what: &str,
    ) {
        let (descriptor, descriptor_len) = (args.descriptor.as_ptr(), args.descriptor.len());
        match entry {
            Entry::Sync => {
                let stream = zerobus_sdk_create_stream_with_auth(
                    args.sdk,
                    args.table,
                    descriptor,
                    descriptor_len,
                    auth,
                    args.options,
                    result,
                );
                assert!(stream.is_null(), "{what}: must not create a stream");
            }
            Entry::Async => {
                let (completions, counter) = counted_user_data();
                let started = zerobus_sdk_create_stream_with_auth_async(
                    args.sdk,
                    args.table,
                    descriptor,
                    descriptor_len,
                    auth,
                    args.options,
                    Some(count_completions),
                    completions,
                    result,
                );
                assert!(!started, "{what}: must not schedule the callback");
                assert_eq!(counter.load(Ordering::SeqCst), 0, "{what}: no completion");
                drop(unsafe { Arc::from_raw(completions as *const AtomicUsize) });
            }
            #[cfg(feature = "eos")]
            Entry::Persistent => {
                let stream = zerobus_sdk_create_persistent_stream_with_auth(
                    args.sdk,
                    args.table,
                    descriptor,
                    descriptor_len,
                    auth,
                    ptr::null(),
                    args.options,
                    result,
                );
                assert!(stream.is_null(), "{what}: must not create a stream");
            }
        }
    }

    fn base_auth(kind: Kind, user_data: *mut c_void) -> CStreamAuth {
        let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<CStreamAuth>();
        auth.kind = kind;
        auth.user_data = user_data;
        auth.free_user_data = Some(free_counter_hook);
        match kind {
            Kind::HEADERS_PROVIDER => auth.headers_callback = Some(empty_headers),
            Kind::OAUTH => {
                auth.client_id = c"client-id".as_ptr();
                auth.client_secret = c"client-secret".as_ptr();
            }
            #[cfg(feature = "pat-auth")]
            Kind::PAT => auth.token = c"test-token".as_ptr(),
            Kind::FEDERATED => {
                auth.idp_token_callback = Some(no_token_supplier);
                auth.cache_identity = c"go:abc".as_ptr();
            }
            _ => {}
        }
        auth
    }

    #[test]
    fn create_with_auth_rejects_bad_kind_and_fields() {
        let invalid = crate::ZEROBUS_ERROR_INVALID_ARGUMENT;
        let null = crate::ZEROBUS_ERROR_INVALID_POINTER;
        type Edit = fn(&mut CStreamAuth);
        let rows: &[(Kind, i32, &[Edit])] = &[
            (Kind(0), invalid, &[|_| {}]),
            (Kind::OAUTH, invalid, &[|a| a.client_id = c"\xff".as_ptr()]),
            (
                Kind::FEDERATED,
                invalid,
                &[
                    |a| a.headers_callback = Some(empty_headers),
                    |a| a.client_secret = c"secret".as_ptr(),
                    |a| a.token = c"token".as_ptr(),
                    |a| a.cache_identity = c" ".as_ptr(),
                ],
            ),
            (
                Kind::HEADERS_PROVIDER,
                null,
                &[|a| a.headers_callback = None],
            ),
            (
                Kind::OAUTH,
                null,
                &[
                    |a| a.client_id = ptr::null(),
                    |a| a.client_secret = ptr::null(),
                ],
            ),
            (
                Kind::FEDERATED,
                null,
                &[
                    |a| a.idp_token_callback = None,
                    |a| a.cache_identity = ptr::null(),
                ],
            ),
            #[cfg(feature = "pat-auth")]
            (
                Kind::PAT,
                invalid,
                &[
                    |a| a.headers_callback = Some(empty_headers),
                    |a| a.client_id = c"id".as_ptr(),
                    |a| a.client_secret = c"secret".as_ptr(),
                    |a| a.idp_token_callback = Some(no_token_supplier),
                    |a| a.cache_identity = c"identity".as_ptr(),
                ],
            ),
            #[cfg(feature = "pat-auth")]
            (Kind::PAT, null, &[|a| a.token = ptr::null()]),
        ];
        let fixture = Fixture::new();
        for &(kind, code, edits) in rows {
            for (index, edit) in edits.iter().enumerate() {
                for (entry, asynchronous) in [(Entry::Sync, false), (Entry::Async, true)] {
                    let what = format!(
                        "kind {}, code {code}, edit {index}, async: {asynchronous}",
                        kind.0
                    );
                    let (user_data, frees) = counted_user_data();
                    let mut auth = base_auth(kind, user_data);
                    edit(&mut auth);
                    let mut result = presumed_success_result();
                    create_fails(
                        fixture.args(BadArg::Valid),
                        &auth,
                        entry,
                        &mut result,
                        &what,
                    );
                    assert_eq!(result.error_code, code, "{what}");
                    let (success, retryable, message) = drain_result(&mut result);
                    assert_eq!((success, retryable), (false, false), "{what}");
                    if kind.0 == 3 && code == crate::ZEROBUS_ERROR_INVALID_ARGUMENT {
                        assert_eq!(
                            message,
                            "Invalid argument: CStreamAuth headers_callback, client_id, client_secret, idp_token_callback and cache_identity must be NULL for CStreamAuthKind_PAT.",
                            "{what}"
                        );
                    }
                    assert_eq!(frees.load(Ordering::SeqCst), 1, "{what}: free_user_data");
                }
            }
        }
        zerobus_sdk_free(fixture.sdk);
    }

    #[derive(Clone, Copy, Debug)]
    enum AuthArg {
        Null,
        SizeZero,
        KindZero,
    }

    #[test]
    fn create_with_auth_checks_auth_first_and_a_rejected_read_keeps_user_data() {
        let rows = [
            (AuthArg::Null, BadArg::BadDescriptor),
            (AuthArg::Null, BadArg::Valid),
            (AuthArg::SizeZero, BadArg::NullSdk),
            (AuthArg::SizeZero, BadArg::NullTable),
            (AuthArg::SizeZero, BadArg::ZeroOptions),
            (AuthArg::SizeZero, BadArg::BadDescriptor),
            // A known size takes ownership even when the auth kind is invalid.
            (AuthArg::KindZero, BadArg::NullSdk),
        ];
        let fixture = Fixture::new();
        for (auth_arg, bad) in rows {
            let (code, message, expected_frees) = match auth_arg {
                AuthArg::Null => (
                    crate::ZEROBUS_ERROR_INVALID_POINTER,
                    Some(NULL_STREAM_AUTH),
                    None,
                ),
                AuthArg::SizeZero => (
                    crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
                    Some(STREAM_AUTH_TOO_SMALL),
                    Some(0),
                ),
                AuthArg::KindZero => (crate::ZEROBUS_ERROR_INVALID_ARGUMENT, None, Some(1)),
            };
            for (entry, entry_name) in all_entries() {
                let what = format!("{auth_arg:?} auth, {bad:?}, entry: {entry_name}");
                let (user_data, frees) = counted_user_data();
                let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
                auth.struct_size = std::mem::size_of::<CStreamAuth>();
                auth.user_data = user_data;
                auth.free_user_data = Some(free_counter_hook);
                let auth_ptr: *const CStreamAuth = match auth_arg {
                    AuthArg::Null => ptr::null(),
                    AuthArg::SizeZero => {
                        auth.struct_size = 0;
                        &auth
                    }
                    AuthArg::KindZero => {
                        auth.kind = Kind(0);
                        &auth
                    }
                };
                let mut result = presumed_success_result();
                create_fails(fixture.args(bad), auth_ptr, entry, &mut result, &what);
                assert_eq!(result.error_code, code, "{what}");
                let (success, retryable, actual_message) = drain_result(&mut result);
                assert_eq!((success, retryable), (false, false), "{what}");
                if let Some(expected) = message {
                    assert_eq!(actual_message, expected, "{what}");
                }
                if let Some(expected) = expected_frees {
                    assert_eq!(
                        frees.load(Ordering::SeqCst),
                        expected,
                        "{what}: free_user_data"
                    );
                }
                if expected_frees != Some(1) {
                    drop(unsafe { Arc::from_raw(user_data as *const AtomicUsize) });
                }
            }
        }

        let all_null = Args {
            sdk: ptr::null_mut(),
            table: ptr::null(),
            descriptor: &[],
            options: ptr::null(),
        };
        let mut zero_auth: CStreamAuth = unsafe { std::mem::zeroed() };
        zero_auth.struct_size = 0;
        for auth_ptr in [ptr::null(), &zero_auth as *const CStreamAuth] {
            for (entry, entry_name) in all_entries() {
                let what = format!(
                    "too-small CResult, auth null: {}, entry: {entry_name}",
                    auth_ptr.is_null()
                );
                let mut words = [usize::MAX; 16];
                let bytes = unsafe { words.as_mut_slice().align_to_mut::<u8>().1 };
                bytes[..std::mem::size_of::<usize>()].copy_from_slice(&0usize.to_ne_bytes());
                let before = bytes.to_vec();
                create_fails(all_null, auth_ptr, entry, bytes.as_mut_ptr().cast(), &what);
                assert_eq!(bytes, before, "{what}: the result must be untouched");
            }
        }
        zerobus_sdk_free(fixture.sdk);
    }

    #[test]
    fn begin_stream_auth_rejects_kind_before_preparing_and_frees_user_data() {
        let (user_data, frees) = counted_user_data();
        let mut auth = base_auth(Kind::OAUTH, user_data);
        auth.client_id = ptr::null();
        let mut result = presumed_success_result();
        let owner = unsafe { crate::stream::StreamAuthOwner::read(&auth) };
        let prepared = unsafe {
            crate::stream::begin_stream_auth(owner, false, &mut result, |auth| {
                assert_eq!(auth.kind.0, Kind::OAUTH.0);
                Some("kind is not supported here")
            })
        };
        assert!(prepared.is_none());
        assert_eq!(result.error_code, crate::ZEROBUS_ERROR_INVALID_ARGUMENT);
        let (success, retryable, message) = drain_result(&mut result);
        assert_eq!((success, retryable), (false, false));
        assert_eq!(message, "kind is not supported here");
        assert_eq!(frees.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn create_with_auth_frees_user_data_only_for_sizes_in_range() {
        let fixture = Fixture::new();
        let known_size = std::mem::size_of::<CStreamAuth>();
        let rows = [
            (end_of!(free_user_data), None, 0, "before user_data"),
            (
                C_STREAM_AUTH_MIN_SIZE - 1,
                None,
                0,
                "one byte below minimum",
            ),
            (known_size + 16, Some(known_size + 9), 1, "nonzero tail"),
            (MAX_STRUCT_SIZE + 1, None, 0, "above cap"),
        ];
        for (struct_size, poke, expected_frees, name) in rows {
            for (entry, entry_name) in all_entries() {
                let what = format!("{name}, entry: {entry_name}");
                let (user_data, frees) = counted_user_data();
                let auth = base_auth(Kind::OAUTH, user_data);
                let mut bytes = auth_bytes(auth, struct_size, 0);
                if let Some(offset) = poke {
                    bytes[offset] = 1;
                }
                let mut result = presumed_success_result();
                create_fails(
                    fixture.args(BadArg::Valid),
                    bytes.as_ptr().cast(),
                    entry,
                    &mut result,
                    &what,
                );
                assert_eq!(
                    result.error_code,
                    crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
                    "{what}"
                );
                let (success, retryable, message) = drain_result(&mut result);
                assert_eq!((success, retryable), (false, false), "{what}");
                if struct_size == C_STREAM_AUTH_MIN_SIZE - 1 {
                    assert_eq!(message, STREAM_AUTH_TOO_SMALL, "{what}");
                }
                assert_eq!(frees.load(Ordering::SeqCst), expected_frees, "{what}");
                if expected_frees == 0 {
                    drop(unsafe { Arc::from_raw(user_data as *const AtomicUsize) });
                }
            }
        }
        zerobus_sdk_free(fixture.sdk);
    }

    struct PoisonTableName {
        bytes: *mut u8,
        len: usize,
    }

    extern "C" fn poison_table_name(user_data: *mut c_void) {
        let table = unsafe { &*(user_data as *const PoisonTableName) };
        unsafe { ptr::write_bytes(table.bytes, 0xff, table.len) };
    }

    #[test]
    fn create_with_auth_copies_inputs_before_freeing_user_data() {
        let fixture = Fixture::new();
        for asynchronous in [false, true] {
            let mut table_name = b"main.default.events\0".to_vec();
            let table_ptr = table_name.as_mut_ptr();
            let poison = PoisonTableName {
                bytes: table_ptr,
                len: table_name.len() - 1,
            };
            let mut auth = base_auth(
                Kind::OAUTH,
                (&poison as *const PoisonTableName).cast_mut().cast(),
            );
            auth.free_user_data = Some(poison_table_name);
            let mut args = fixture.args(BadArg::Valid);
            args.table = table_ptr.cast_const().cast();
            let mut result = presumed_success_result();

            if asynchronous {
                let (callback_user_data, receiver) = create_stream_outcome_channel();
                let started = zerobus_sdk_create_stream_with_auth_async(
                    args.sdk,
                    args.table,
                    args.descriptor.as_ptr(),
                    args.descriptor.len(),
                    &auth,
                    args.options,
                    Some(send_create_stream_outcome),
                    callback_user_data,
                    &mut result,
                );
                assert_create_stream_scheduled(
                    started,
                    callback_user_data,
                    &result,
                    "create_stream_with_auth_async",
                );
                let (stream_is_null, success, retryable, _, _) = receiver
                    .recv_timeout(Duration::from_secs(10))
                    .expect("create callback should report the connection failure");
                assert!(stream_is_null);
                assert!(!success);
                assert!(
                    retryable,
                    "the copied table name should reach stream creation"
                );
            } else {
                let stream = zerobus_sdk_create_stream_with_auth(
                    args.sdk,
                    args.table,
                    args.descriptor.as_ptr(),
                    args.descriptor.len(),
                    &auth,
                    args.options,
                    &mut result,
                );
                assert!(stream.is_null());
                assert!(!result.success);
                assert!(
                    result.is_retryable,
                    "the copied table name should reach stream creation"
                );
                assert_ne!(result.error_code, crate::ZEROBUS_ERROR_INVALID_ARGUMENT);
                drain_result(&mut result);
            }

            assert_eq!(table_name[..poison.len], vec![0xff; poison.len]);
        }

        let schema_bytes = one_field_schema_ipc_bytes();
        let mut arrow_options = default_arrow_stream_configuration_options();
        arrow_options.recovery = false;
        for entry in ["arrow", "persistent"] {
            #[cfg(not(feature = "eos"))]
            if entry == "persistent" {
                continue;
            }
            let mut table_name = b"main.default.events\0".to_vec();
            let table_ptr = table_name.as_mut_ptr();
            let poison = PoisonTableName {
                bytes: table_ptr,
                len: table_name.len() - 1,
            };
            let mut auth = base_auth(
                Kind::OAUTH,
                (&poison as *const PoisonTableName).cast_mut().cast(),
            );
            auth.free_user_data = Some(poison_table_name);
            let mut result = presumed_success_result();
            if entry == "arrow" {
                let stream = crate::zerobus_sdk_create_arrow_stream_with_auth(
                    fixture.sdk,
                    table_ptr.cast_const().cast(),
                    schema_bytes.as_ptr(),
                    schema_bytes.len(),
                    &auth,
                    &arrow_options,
                    &mut result,
                );
                assert!(stream.is_null(), "{entry}");
            } else {
                #[cfg(feature = "eos")]
                {
                    let mut args = fixture.args(BadArg::Valid);
                    args.table = table_ptr.cast_const().cast();
                    create_fails(args, &auth, Entry::Persistent, &mut result, entry);
                }
            }
            assert!(!result.success, "{entry}");
            assert!(
                result.error_code != crate::ZEROBUS_ERROR_INVALID_ARGUMENT
                    && result.error_code != crate::ZEROBUS_ERROR_INVALID_POINTER,
                "{entry}: the copied table name should reach stream creation"
            );
            drain_result(&mut result);
            assert_eq!(table_name[..poison.len], vec![0xff; poison.len], "{entry}");
        }
        zerobus_sdk_free(fixture.sdk);
    }

    #[test]
    fn create_with_auth_frees_accepted_user_data_once_on_every_failure_path() {
        let fixture = Fixture::new();
        let kinds = [
            (Kind::HEADERS_PROVIDER, "headers_provider"),
            (Kind::OAUTH, "oauth"),
            (Kind::FEDERATED, "federated"),
        ];
        let bad_args = [
            BadArg::NullSdk,
            BadArg::NullTable,
            BadArg::BadDescriptor,
            BadArg::ZeroOptions,
            BadArg::Valid,
        ];
        let modes = all_entries();
        for (kind, kind_name) in kinds {
            for bad in bad_args {
                for (entry, entry_name) in &modes {
                    // Persistent rejects FEDERATED before the inputs; its own
                    // test covers that.
                    if kind == Kind::FEDERATED
                        && (bad == BadArg::Valid || entry_name == &"persistent")
                    {
                        continue;
                    }
                    let asynchronous = *entry == Entry::Async;
                    let what = format!("{kind_name}, {bad:?}, entry: {entry_name}");
                    let (user_data, frees) = counted_user_data();
                    let auth = base_auth(kind, user_data);
                    let args = fixture.args(bad);
                    let mut result = presumed_success_result();
                    if asynchronous && bad == BadArg::Valid {
                        result.success = false;
                        let (callback_user_data, receiver) = create_stream_outcome_channel();
                        let started = zerobus_sdk_create_stream_with_auth_async(
                            args.sdk,
                            args.table,
                            args.descriptor.as_ptr(),
                            args.descriptor.len(),
                            &auth,
                            args.options,
                            Some(send_create_stream_outcome),
                            callback_user_data,
                            &mut result,
                        );
                        assert_create_stream_scheduled(
                            started,
                            callback_user_data,
                            &result,
                            "create_stream_with_auth_async",
                        );
                        let (stream_is_null, success, retryable, _message, _) = receiver
                            .recv_timeout(Duration::from_secs(10))
                            .unwrap_or_else(|_| panic!("{what}: callback should be invoked"));
                        assert!(stream_is_null, "{what}");
                        assert!(!success, "{what}");
                        assert!(retryable, "{what}: a connection failure is retryable");
                    } else {
                        create_fails(args, &auth, *entry, &mut result, &what);
                        let code = match bad {
                            BadArg::NullSdk | BadArg::NullTable => {
                                Some(crate::ZEROBUS_ERROR_INVALID_POINTER)
                            }
                            BadArg::BadDescriptor | BadArg::ZeroOptions => {
                                Some(crate::ZEROBUS_ERROR_INVALID_ARGUMENT)
                            }
                            BadArg::Valid => None,
                        };
                        if let Some(code) = code {
                            assert_eq!(result.error_code, code, "{what}");
                        }
                        let (_, retryable, _) = drain_result(&mut result);
                        if code.is_some() {
                            assert!(!retryable, "{what}");
                        } else {
                            // Valid arguments reach the connect, which fails.
                            assert!(retryable, "{what}: a connection failure is retryable");
                        }
                    }
                    // Runtime tasks can release the provider just after the call.
                    wait_for_count(&frees, 1, format!("{what}: free_user_data once"));
                }
            }
        }
        zerobus_sdk_free(fixture.sdk);
    }

    #[cfg(feature = "pat-auth")]
    #[test]
    fn arrow_create_with_auth_rejects_pat_as_invalid_argument() {
        use crate::zerobus_sdk_create_arrow_stream_with_auth;
        let sdk = build_unreachable_sdk();
        let table = CString::new("main.default.events").unwrap();
        let schema_bytes = one_field_schema_ipc_bytes();
        for valid in [true, false] {
            let (user_data, frees) = counted_user_data();
            let mut auth = base_auth(Kind::PAT, user_data);
            if !valid {
                auth.token = ptr::null();
            }
            let mut result = presumed_success_result();
            let stream = zerobus_sdk_create_arrow_stream_with_auth(
                if valid { sdk } else { ptr::null_mut() },
                table.as_ptr(),
                schema_bytes.as_ptr(),
                schema_bytes.len(),
                &auth,
                ptr::null(),
                &mut result,
            );
            assert!(stream.is_null(), "a PAT must not create an Arrow stream");
            assert_eq!(result.error_code, crate::ZEROBUS_ERROR_INVALID_ARGUMENT);
            let (success, retryable, message) = drain_result(&mut result);
            assert_eq!((success, retryable), (false, false));
            assert_eq!(
                message,
                "CStreamAuthKind_PAT is not supported for Arrow streams"
            );
            assert_eq!(frees.load(Ordering::SeqCst), 1, "free_user_data");
        }
        zerobus_sdk_free(sdk);
    }

    #[test]
    fn arrow_create_with_auth_checks_auth_first_and_frees_user_data_on_failure() {
        use crate::zerobus_sdk_create_arrow_stream_with_auth;

        // Per-test counts: `frees` from the free hook, `callbacks` from the
        // headers callback, both behind one `user_data`.
        struct ArrowCounts {
            frees: AtomicUsize,
            callbacks: AtomicUsize,
        }

        extern "C" fn free_counts(user_data: *mut c_void) {
            let counts = unsafe { &*(user_data as *const ArrowCounts) };
            counts.frees.fetch_add(1, Ordering::SeqCst);
        }

        extern "C" fn counting_empty_headers(user_data: *mut c_void, out: *mut CHeaders) {
            let counts = unsafe { &*(user_data as *const ArrowCounts) };
            counts.callbacks.fetch_add(1, Ordering::SeqCst);
            empty_headers(user_data, out);
        }

        fn accepted_headers_auth(counts: &'static ArrowCounts) -> CStreamAuth {
            let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
            auth.struct_size = std::mem::size_of::<CStreamAuth>();
            auth.kind = Kind::HEADERS_PROVIDER;
            auth.user_data = counts as *const ArrowCounts as *mut c_void;
            auth.free_user_data = Some(free_counts);
            auth.headers_callback = Some(counting_empty_headers);
            auth
        }

        let fixture = Fixture::new();
        let schema_bytes = one_field_schema_ipc_bytes();
        let empty_table = CString::new("").unwrap();

        // A rejected auth is checked first: even with a null SDK, a null table,
        // a zero-size options struct and an empty schema, its error wins.
        let mut zero_arrow_options = default_arrow_stream_configuration_options();
        zero_arrow_options.struct_size = 0;
        for (auth_arg, code, message, expected_frees) in [
            (
                AuthArg::Null,
                crate::ZEROBUS_ERROR_INVALID_POINTER,
                Some(NULL_STREAM_AUTH),
                0,
            ),
            (
                AuthArg::SizeZero,
                crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
                Some(STREAM_AUTH_TOO_SMALL),
                0,
            ),
            // A known size takes ownership even when the auth kind is invalid.
            (
                AuthArg::KindZero,
                crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
                None,
                1,
            ),
        ] {
            let what = format!("{auth_arg:?} auth");
            let (user_data, frees) = counted_user_data();
            let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
            auth.struct_size = std::mem::size_of::<CStreamAuth>();
            auth.user_data = user_data;
            auth.free_user_data = Some(free_counter_hook);
            let auth_ptr: *const CStreamAuth = match auth_arg {
                AuthArg::Null => ptr::null(),
                AuthArg::SizeZero => {
                    auth.struct_size = 0;
                    &auth
                }
                AuthArg::KindZero => {
                    auth.kind = Kind(0);
                    &auth
                }
            };
            let mut result = presumed_success_result();
            let stream = zerobus_sdk_create_arrow_stream_with_auth(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                auth_ptr,
                &zero_arrow_options,
                &mut result,
            );
            assert!(stream.is_null(), "{what}");
            assert_eq!(result.error_code, code, "{what}");
            let (success, retryable, actual_message) = drain_result(&mut result);
            assert_eq!((success, retryable), (false, false), "{what}");
            if let Some(expected) = message {
                assert_eq!(actual_message, expected, "{what}");
            }
            if expected_frees == 1 {
                wait_for_count(&frees, 1, format!("{what}: free_user_data once"));
            } else {
                // Not taken: release the counter Arc here.
                assert_eq!(frees.load(Ordering::SeqCst), 0, "{what}: no free");
                drop(unsafe { Arc::from_raw(user_data as *const AtomicUsize) });
            }
        }

        // An accepted auth frees its user_data once on every later failure,
        // and none of these failures reaches the headers callback.
        let mut bad_compression_options = default_arrow_stream_configuration_options();
        bad_compression_options.ipc_compression = 999;
        #[derive(Debug)]
        enum ArrowBad {
            NullSdk,
            NullTable,
            EmptyTable,
            NullSchema,
            EmptySchema,
            BadIpcBytes,
            ZeroOptions,
            BadCompression,
        }
        let rows = [
            (ArrowBad::NullSdk, crate::ZEROBUS_ERROR_INVALID_POINTER),
            (ArrowBad::NullTable, crate::ZEROBUS_ERROR_INVALID_POINTER),
            (ArrowBad::EmptyTable, crate::ZEROBUS_ERROR_INVALID_ARGUMENT),
            (ArrowBad::NullSchema, crate::ZEROBUS_ERROR_INVALID_POINTER),
            (ArrowBad::EmptySchema, crate::ZEROBUS_ERROR_INVALID_ARGUMENT),
            (ArrowBad::BadIpcBytes, crate::ZEROBUS_ERROR_INVALID_ARGUMENT),
            (ArrowBad::ZeroOptions, crate::ZEROBUS_ERROR_INVALID_ARGUMENT),
            (
                ArrowBad::BadCompression,
                crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
            ),
        ];
        for (bad, code) in rows {
            let what = format!("{bad:?}");
            // Leaked, so a late or extra free hook never writes freed memory.
            let counts: &'static ArrowCounts = Box::leak(Box::new(ArrowCounts {
                frees: AtomicUsize::new(0),
                callbacks: AtomicUsize::new(0),
            }));
            let auth = accepted_headers_auth(counts);
            let mut zero_arrow_options = default_arrow_stream_configuration_options();
            zero_arrow_options.struct_size = 0;
            let (options, schema_ptr, schema_len) = match bad {
                ArrowBad::ZeroOptions => (
                    &zero_arrow_options as *const crate::CArrowStreamConfigurationOptions,
                    schema_bytes.as_ptr(),
                    schema_bytes.len(),
                ),
                ArrowBad::BadCompression => (
                    &bad_compression_options as *const crate::CArrowStreamConfigurationOptions,
                    schema_bytes.as_ptr(),
                    schema_bytes.len(),
                ),
                ArrowBad::NullSchema => (ptr::null(), ptr::null(), schema_bytes.len()),
                ArrowBad::EmptySchema => (ptr::null(), schema_bytes.as_ptr(), 0),
                ArrowBad::BadIpcBytes => (ptr::null(), BAD_DESCRIPTOR.as_ptr(), 3),
                ArrowBad::NullSdk | ArrowBad::NullTable | ArrowBad::EmptyTable => {
                    (ptr::null(), schema_bytes.as_ptr(), schema_bytes.len())
                }
            };
            let (sdk, table) = match bad {
                ArrowBad::NullSdk => (ptr::null_mut(), fixture.table.as_ptr()),
                ArrowBad::NullTable => (fixture.sdk, ptr::null()),
                ArrowBad::EmptyTable => (fixture.sdk, empty_table.as_ptr()),
                _ => (fixture.sdk, fixture.table.as_ptr()),
            };
            let mut result = presumed_success_result();
            let stream = zerobus_sdk_create_arrow_stream_with_auth(
                sdk,
                table,
                schema_ptr,
                schema_len,
                &auth,
                options,
                &mut result,
            );
            assert!(stream.is_null(), "{what}");
            assert_eq!(result.error_code, code, "{what}");
            let (success, retryable, message) = drain_result(&mut result);
            assert_eq!((success, retryable), (false, false), "{what}");
            if matches!(bad, ArrowBad::EmptyTable) {
                assert_eq!(
                    message, "Invalid argument: table name is required: call .table().",
                    "{what}"
                );
            }
            assert_eq!(
                counts.callbacks.load(Ordering::SeqCst),
                0,
                "{what}: the headers callback must not run"
            );
            wait_for_count(&counts.frees, 1, format!("{what}: free_user_data once"));
        }
        zerobus_sdk_free(fixture.sdk);
    }

    #[test]
    fn arrow_create_with_auth_async_checks_inputs_before_scheduling() {
        use crate::zerobus_sdk_create_arrow_stream_with_auth_async;

        #[derive(Debug)]
        enum Case {
            NullAuth,
            #[cfg(feature = "pat-auth")]
            Pat,
            NullSdk,
            NullTable,
            EmptyTable,
            NullSchema,
            EmptySchema,
            BadIpcBytes,
            ZeroOptions,
        }

        let fixture = Fixture::new();
        let schema_bytes = one_field_schema_ipc_bytes();
        let empty_table = CString::new("").unwrap();
        let mut zero_options = default_arrow_stream_configuration_options();
        zero_options.struct_size = 0;
        let rows = [
            (Case::NullAuth, crate::ZEROBUS_ERROR_INVALID_POINTER, 0),
            #[cfg(feature = "pat-auth")]
            (Case::Pat, crate::ZEROBUS_ERROR_INVALID_ARGUMENT, 1),
            (Case::NullSdk, crate::ZEROBUS_ERROR_INVALID_POINTER, 1),
            (Case::NullTable, crate::ZEROBUS_ERROR_INVALID_POINTER, 1),
            (Case::EmptyTable, crate::ZEROBUS_ERROR_INVALID_ARGUMENT, 1),
            (Case::NullSchema, crate::ZEROBUS_ERROR_INVALID_POINTER, 1),
            (Case::EmptySchema, crate::ZEROBUS_ERROR_INVALID_ARGUMENT, 1),
            (Case::BadIpcBytes, crate::ZEROBUS_ERROR_INVALID_ARGUMENT, 1),
            (Case::ZeroOptions, crate::ZEROBUS_ERROR_INVALID_ARGUMENT, 1),
        ];
        let (completions, receiver) = ArrowCreateCompletions::new();
        for (bad, code, expected_frees) in rows {
            let what = format!("{bad:?}");
            let (user_data, frees) = counted_user_data();
            #[cfg(feature = "pat-auth")]
            let kind = if matches!(bad, Case::Pat) {
                Kind::PAT
            } else {
                Kind::HEADERS_PROVIDER
            };
            #[cfg(not(feature = "pat-auth"))]
            let kind = Kind::HEADERS_PROVIDER;
            let auth = base_auth(kind, user_data);
            let auth_ptr: *const CStreamAuth = match bad {
                Case::NullAuth => ptr::null(),
                _ => &auth,
            };
            let (sdk, table) = match bad {
                Case::NullSdk => (ptr::null_mut(), fixture.table.as_ptr()),
                Case::NullTable => (fixture.sdk, ptr::null()),
                Case::EmptyTable => (fixture.sdk, empty_table.as_ptr()),
                _ => (fixture.sdk, fixture.table.as_ptr()),
            };
            let (schema_ptr, schema_len) = match bad {
                Case::NullSchema => (ptr::null(), schema_bytes.len()),
                Case::EmptySchema => (schema_bytes.as_ptr(), 0),
                Case::BadIpcBytes => (BAD_DESCRIPTOR.as_ptr(), BAD_DESCRIPTOR.len()),
                _ => (schema_bytes.as_ptr(), schema_bytes.len()),
            };
            let options: *const crate::CArrowStreamConfigurationOptions = match bad {
                Case::ZeroOptions => &zero_options,
                _ => ptr::null(),
            };
            let mut result = presumed_success_result();
            assert!(
                !zerobus_sdk_create_arrow_stream_with_auth_async(
                    sdk,
                    table,
                    schema_ptr,
                    schema_len,
                    auth_ptr,
                    options,
                    Some(record_arrow_create),
                    completions.user_data(),
                    &mut result,
                ),
                "{what}"
            );
            assert_eq!(result.error_code, code, "{what}");
            let (success, retryable, message) = drain_result(&mut result);
            assert_eq!((success, retryable), (false, false), "{what}");
            #[cfg(feature = "pat-auth")]
            if matches!(bad, Case::Pat) {
                assert_eq!(
                    message, "CStreamAuthKind_PAT is not supported for Arrow streams",
                    "{what}"
                );
            }
            if matches!(bad, Case::EmptyTable) {
                assert_eq!(
                    message, "Invalid argument: table name is required: call .table().",
                    "{what}"
                );
            }
            let _ = message;
            if expected_frees == 1 {
                wait_for_count(&frees, 1, format!("{what}: free_user_data once"));
            } else {
                // Not taken: release the counter Arc here.
                assert_eq!(frees.load(Ordering::SeqCst), 0, "{what}: no free");
                drop(unsafe { Arc::from_raw(user_data as *const AtomicUsize) });
            }
        }
        completions.assert_no_more(&receiver, 0);
        zerobus_sdk_free(fixture.sdk);
    }

    // Errors found after scheduling, including a panic in the create task,
    // reach the callback exactly once and free the auth user data once.
    #[test]
    fn arrow_create_with_auth_async_reports_task_errors_and_panics_in_callback() {
        use crate::zerobus_sdk_create_arrow_stream_with_auth_async;

        let fixture = Fixture::new();
        let schema_bytes = one_field_schema_ipc_bytes();
        let panic_table = CString::new("panic.test.create").unwrap();
        let mut bad_compression = default_arrow_stream_configuration_options();
        bad_compression.ipc_compression = 999;
        let mut huge_inflight = default_arrow_stream_configuration_options();
        huge_inflight.max_inflight_batches = u64::MAX;
        for (what, table, options, code) in [
            (
                "bad compression",
                fixture.table.as_ptr(),
                &bad_compression,
                crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
            ),
            (
                "max_inflight_batches above the maximum",
                fixture.table.as_ptr(),
                &huge_inflight,
                crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
            ),
            (
                "task panic",
                panic_table.as_ptr(),
                &default_arrow_stream_configuration_options(),
                crate::ZEROBUS_ERROR_PANIC,
            ),
        ] {
            let (user_data, frees) = counted_user_data();
            let auth = base_auth(Kind::HEADERS_PROVIDER, user_data);
            let (completions, receiver) = ArrowCreateCompletions::new();
            let mut result = unwritten_result();
            assert!(
                zerobus_sdk_create_arrow_stream_with_auth_async(
                    fixture.sdk,
                    table,
                    schema_bytes.as_ptr(),
                    schema_bytes.len(),
                    &auth,
                    options,
                    Some(record_arrow_create),
                    completions.user_data(),
                    &mut result,
                ),
                "{what}"
            );
            assert!(result.success, "{what}: scheduling writes success");
            assert_eq!(result.error_code, crate::ZEROBUS_ERROR_NONE, "{what}");
            let outcome = receiver
                .recv_timeout(Duration::from_secs(10))
                .unwrap_or_else(|_| panic!("{what}: callback should be invoked"));
            assert_eq!(outcome, (true, false, false, code, -1), "{what}");
            completions.assert_no_more(&receiver, 1);
            wait_for_count(&frees, 1, format!("{what}: free_user_data once"));
        }
        zerobus_sdk_free(fixture.sdk);
    }

    #[cfg(feature = "eos")]
    #[test]
    fn create_persistent_stream_with_auth_rejects_federated_auth() {
        let fixture = Fixture::new();
        // The last row has no IdP callback: the kind is rejected before the fields.
        for (bad, null_callback) in [
            (BadArg::Valid, false),
            (BadArg::NullSdk, false),
            (BadArg::Valid, true),
        ] {
            let what = format!("{bad:?}, null idp_token_callback: {null_callback}");
            let (user_data, frees) = counted_user_data();
            let mut auth = base_auth(Kind::FEDERATED, user_data);
            if null_callback {
                auth.idp_token_callback = None;
            }
            let mut result = presumed_success_result();
            create_fails(
                fixture.args(bad),
                &auth,
                Entry::Persistent,
                &mut result,
                &what,
            );
            assert_eq!(
                result.error_code,
                crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
                "{what}"
            );
            let (success, retryable, message) = drain_result(&mut result);
            assert_eq!((success, retryable), (false, false), "{what}");
            assert_eq!(
                message, "federated auth is not supported for persistent streams",
                "{what}"
            );
            assert_eq!(frees.load(Ordering::SeqCst), 1, "{what}: free_user_data");
        }
        zerobus_sdk_free(fixture.sdk);
    }
}

mod log_callback {
    use super::*;
    use crate::logging::{
        take_drop_report, zerobus_set_log_callback, CLogCallback, CLogLevel, CLogRecord,
        LOG_QUEUE_CAPACITY,
    };
    use crate::{ZEROBUS_ERROR_INVALID_ARGUMENT, ZEROBUS_ERROR_NONE};
    use std::ffi::{c_char, c_void};
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    use std::thread;
    use std::time::Instant;

    const LEVEL_ERROR: i32 = 1;
    const LEVEL_WARN: i32 = 2;
    const LEVEL_DEBUG: i32 = 4;
    const WAIT: Duration = Duration::from_secs(5);

    // The callback registration is process-wide, so these tests run one at a time.
    static LOG_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[derive(Clone, Debug)]
    struct LogRec {
        level: i32,
        target: String,
        message: String,
        struct_size: usize,
        thread: String,
    }

    // Runs on the forwarder thread after each record is stored.
    type Hook = Box<dyn Fn(&str) + Send + Sync>;

    struct Inner {
        records: Mutex<Vec<LogRec>>,
        arrived: Condvar,
        hook: Option<Hook>,
        free_calls: Arc<AtomicUsize>,
    }

    // Owns the recorder that a registration points at. Drop clears the global
    // callback first, so drop a sink only at the end of its test.
    struct LogSink(Box<Inner>);

    impl LogSink {
        fn new(hook: Option<Hook>) -> Self {
            Self::with_free_calls(hook, Arc::new(AtomicUsize::new(0)))
        }
        fn with_free_calls(hook: Option<Hook>, free_calls: Arc<AtomicUsize>) -> Self {
            Self(Box::new(Inner {
                records: Mutex::new(Vec::new()),
                arrived: Condvar::new(),
                hook,
                free_calls,
            }))
        }
        fn ptr(&self) -> *mut c_void {
            &*self.0 as *const Inner as *mut c_void
        }
        // Waits up to 5 s until `done` holds, then returns the records so far.
        fn wait_until(&self, done: impl Fn(&[LogRec]) -> bool) -> Vec<LogRec> {
            let guard = self.0.records.lock().unwrap_or_else(|e| e.into_inner());
            let (guard, timeout) = self
                .0
                .arrived
                .wait_timeout_while(guard, WAIT, |recs: &mut Vec<LogRec>| !done(recs.as_slice()))
                .unwrap_or_else(|e| e.into_inner());
            assert!(!timeout.timed_out(), "timed out waiting for log records");
            guard.clone()
        }
        fn wait_for(&self, pred: impl Fn(&LogRec) -> bool) -> LogRec {
            let recs = self.wait_until(|recs| recs.iter().any(&pred));
            recs.into_iter().find(|r| pred(r)).expect("matched record")
        }
        fn count(&self, text: &str) -> usize {
            self.0
                .records
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .filter(|r| r.message == text)
                .count()
        }
        // Emits an ERROR sentinel on this thread. Once it arrives, every record
        // queued before it has been delivered.
        fn sync(&self, tag: &str) {
            let text = format!("{tag}-sync");
            tracing::error!(target: "zerobus_ffi::test", "{text}");
            self.wait_for(|r| r.message == text);
        }
    }

    impl Drop for LogSink {
        fn drop(&mut self) {
            set_log(None, LEVEL_WARN, ptr::null_mut(), None);
        }
    }

    struct SetOutcome {
        ok: bool,
        success: bool,
        error_code: i32,
        is_retryable: bool,
        message: String,
    }

    fn set_log(
        callback: CLogCallback,
        level: i32,
        user_data: *mut c_void,
        free_user_data: Option<extern "C" fn(*mut c_void)>,
    ) -> SetOutcome {
        let mut result = CResult::zeroed();
        let ok = zerobus_set_log_callback(
            callback,
            CLogLevel(level),
            user_data,
            free_user_data,
            &mut result,
        );
        let message = if result.error_message.is_null() {
            String::new()
        } else {
            let text = unsafe { CStr::from_ptr(result.error_message) }
                .to_string_lossy()
                .into_owned();
            zerobus_free_error_message(result.error_message);
            text
        };
        SetOutcome {
            ok,
            success: result.success,
            error_code: result.error_code,
            is_retryable: result.is_retryable,
            message,
        }
    }

    fn assert_ok(outcome: &SetOutcome) {
        assert!(
            outcome.ok && outcome.success && outcome.error_code == ZEROBUS_ERROR_NONE,
            "set failed: {}",
            outcome.message
        );
    }

    fn register(sink: &LogSink, level: i32) {
        assert_ok(&set_log(Some(record_log), level, sink.ptr(), None));
    }

    fn register_with_free(sink: &LogSink, level: i32) {
        assert_ok(&set_log(
            Some(record_log),
            level,
            sink.ptr(),
            Some(free_log_user_data),
        ));
    }

    extern "C" fn free_log_user_data(user_data: *mut c_void) {
        let sink = unsafe { &*(user_data as *const Inner) };
        sink.free_calls.fetch_add(1, Ordering::SeqCst);
    }

    // The recorder never asserts or panics: it runs on the forwarder thread.
    extern "C" fn record_log(record: *const CLogRecord, user_data: *mut c_void) {
        let sink = unsafe { &*(user_data as *const Inner) };
        let record = unsafe { &*record };
        let text = |p: *const c_char| unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned();
        let rec = LogRec {
            level: record.level.0,
            target: text(record.target),
            message: text(record.message),
            struct_size: record.struct_size,
            thread: thread::current().name().unwrap_or("").to_owned(),
        };
        let message = rec.message.clone();
        sink.records
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(rec);
        sink.arrived.notify_all();
        if let Some(hook) = &sink.hook {
            hook(&message);
        }
    }

    // Blocks the callback until the test opens it. Waits are bounded, so a
    // failed test cannot hang.
    #[derive(Default)]
    struct Gate {
        // (entered, open, timed_out)
        state: Mutex<(bool, bool, bool)>,
        changed: Condvar,
    }

    impl Gate {
        fn pass(&self) {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.0 = true;
            self.changed.notify_all();
            let (mut state, timeout) = self
                .changed
                .wait_timeout_while(state, WAIT, |s| !s.1)
                .unwrap_or_else(|e| e.into_inner());
            state.2 = timeout.timed_out();
        }
        fn wait_entered(&self) {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let (state, timeout) = self
                .changed
                .wait_timeout_while(state, WAIT, |s| !s.0)
                .unwrap_or_else(|e| e.into_inner());
            assert!(
                !timeout.timed_out() && state.0,
                "callback never reached the gate"
            );
        }
        fn open(&self) {
            self.state.lock().unwrap_or_else(|e| e.into_inner()).1 = true;
            self.changed.notify_all();
        }
        fn timed_out(&self) -> bool {
            self.state.lock().unwrap_or_else(|e| e.into_inner()).2
        }
    }

    // One callsite for every debug event in the level-change test.
    fn emit_debug(text: &str) {
        tracing::debug!(target: "zerobus_ffi::test", "{text}");
    }

    #[test]
    fn log_callback_receives_ffi_event_with_fields() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let sink = LogSink::new(None);
        register(&sink, LEVEL_ERROR);
        // A real event of this crate, with a field. No base FFI path logs one
        // without a panicking C callback, and that aborts.
        tracing::error!(panic = %"l2-field", "FFI event with a field");
        let rec = sink.wait_for(|r| r.message.contains("l2-field"));
        assert_eq!(rec.level, LEVEL_ERROR);
        assert_eq!(rec.target, "zerobus_ffi::tests::log_callback");
        assert_eq!(rec.message, "FFI event with a field panic=l2-field");
    }

    #[test]
    fn log_callback_level_change_takes_effect_both_ways() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let sink = LogSink::new(None);
        register(&sink, LEVEL_WARN);
        emit_debug("l3-m1");
        sink.sync("l3a");
        assert_eq!(sink.count("l3-m1"), 0);
        register(&sink, LEVEL_DEBUG);
        emit_debug("l3-m2");
        assert_eq!(sink.wait_for(|r| r.message == "l3-m2").level, LEVEL_DEBUG);
        register(&sink, LEVEL_WARN);
        emit_debug("l3-m3");
        sink.sync("l3b");
        assert_eq!(sink.count("l3-m3"), 0);
    }

    #[test]
    fn log_callback_set_from_other_thread_waits_for_running_call() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        #[derive(Default)]
        struct State {
            gate: Gate,
            in_call: AtomicUsize,
            returned: AtomicBool,
            after_return: AtomicUsize,
        }
        let state = Arc::new(State::default());
        let hook: Hook = {
            let state = state.clone();
            Box::new(move |message: &str| {
                state.in_call.fetch_add(1, Ordering::SeqCst);
                if state.returned.load(Ordering::SeqCst) {
                    state.after_return.fetch_add(1, Ordering::SeqCst);
                }
                if message == "l4-m1" {
                    state.gate.pass();
                }
                state.in_call.fetch_sub(1, Ordering::SeqCst);
            })
        };
        let a = LogSink::new(Some(hook));
        register(&a, LEVEL_WARN);
        tracing::warn!(target: "zerobus_ffi::test", "l4-m1");
        state.gate.wait_entered();
        for m in ["l4-m2", "l4-m3", "l4-m4"] {
            tracing::warn!(target: "zerobus_ffi::test", "{m}");
        }
        let (calling_tx, calling_rx) = mpsc::channel();
        let setter = thread::spawn({
            let state = state.clone();
            move || {
                let _ = calling_tx.send(());
                let outcome = set_log(None, LEVEL_WARN, ptr::null_mut(), None);
                let in_call_at_return = state.in_call.load(Ordering::SeqCst);
                state.returned.store(true, Ordering::SeqCst);
                (outcome, in_call_at_return)
            }
        });
        calling_rx
            .recv_timeout(WAIT)
            .expect("setter thread started");
        // No observable "blocked in set" state: give the setter time to reach
        // the lock, then check that it is still waiting for the callback.
        thread::sleep(Duration::from_millis(200));
        assert!(!setter.is_finished(), "set returned while a callback ran");
        state.gate.open();
        let (outcome, in_call_at_return) = setter.join().expect("setter thread");
        assert_ok(&outcome);
        assert_eq!(in_call_at_return, 0, "set returned during a callback");
        assert_eq!(
            state.after_return.load(Ordering::SeqCst),
            0,
            "callback ran after set"
        );
        tracing::warn!(target: "zerobus_ffi::test", "l4-m5");
        let b = LogSink::new(None);
        register(&b, LEVEL_WARN);
        b.sync("l4");
        assert_eq!(b.count("l4-m5"), 0);
        assert_eq!(a.count("l4-m5"), 0);
        assert_eq!(a.count("l4-m1"), 1);
    }

    #[test]
    fn log_callback_clear_frees_user_data_once() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let a = LogSink::new(None);
        let b = LogSink::new(None);
        register_with_free(&a, LEVEL_WARN);
        assert_eq!(a.0.free_calls.load(Ordering::SeqCst), 0);
        assert_ok(&set_log(
            None,
            LEVEL_WARN,
            b.ptr(),
            Some(free_log_user_data),
        ));
        assert_eq!(a.0.free_calls.load(Ordering::SeqCst), 1);
        assert_eq!(b.0.free_calls.load(Ordering::SeqCst), 1);
        assert_ok(&set_log(None, LEVEL_WARN, ptr::null_mut(), None));
        assert_eq!(a.0.free_calls.load(Ordering::SeqCst), 1);
        assert_eq!(b.0.free_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn log_callback_reregistering_same_user_data_keeps_it() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let a = LogSink::new(None);
        register_with_free(&a, LEVEL_WARN);
        register_with_free(&a, LEVEL_DEBUG);
        assert_eq!(a.0.free_calls.load(Ordering::SeqCst), 0);
        emit_debug("l20-m1");
        a.wait_for(|r| r.message == "l20-m1");
        let failed = set_log(Some(record_log), 0, a.ptr(), Some(free_log_user_data));
        assert_eq!(failed.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
        assert_eq!(a.0.free_calls.load(Ordering::SeqCst), 0);
        emit_debug("l20-m2");
        a.wait_for(|r| r.message == "l20-m2");
        assert_ok(&set_log(
            None,
            LEVEL_WARN,
            a.ptr(),
            Some(free_log_user_data),
        ));
        assert_eq!(a.0.free_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn log_callback_replacement_frees_after_last_delivery() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let gate = Arc::new(Gate::default());
        let hook: Hook = {
            let gate = gate.clone();
            Box::new(move |message: &str| {
                if message == "l14-running" {
                    gate.pass();
                }
            })
        };
        let a = LogSink::new(Some(hook));
        let b = LogSink::new(None);
        register_with_free(&a, LEVEL_WARN);
        tracing::warn!(target: "zerobus_ffi::test", "l14-running");
        gate.wait_entered();

        let b_ptr = b.ptr() as usize;
        let setter = thread::spawn(move || {
            set_log(Some(record_log), LEVEL_WARN, b_ptr as *mut c_void, None)
        });
        thread::sleep(Duration::from_millis(200));
        assert!(
            !setter.is_finished(),
            "replacement returned during a callback"
        );
        assert_eq!(a.0.free_calls.load(Ordering::SeqCst), 0);

        gate.open();
        assert_ok(&setter.join().expect("setter thread"));
        assert_eq!(a.0.free_calls.load(Ordering::SeqCst), 1);
        tracing::warn!(target: "zerobus_ffi::test", "l14-new-registration");
        b.wait_for(|r| r.message == "l14-new-registration");
        assert_eq!(a.count("l14-new-registration"), 0);
    }

    #[test]
    fn log_callback_set_from_inside_callback_routes_queued_records() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let gate = Arc::new(Gate::default());
        let finish_gate = Arc::new(Gate::default());
        let free_calls = Arc::new(AtomicUsize::new(0));
        let b = LogSink::new(None);
        let b_ptr = b.ptr() as usize;
        let (tx, rx) = mpsc::channel();
        let hook: Hook = {
            let gate = gate.clone();
            let finish_gate = finish_gate.clone();
            let free_calls = free_calls.clone();
            Box::new(move |message: &str| {
                if message == "l6-m1" {
                    gate.pass();
                    let outcome =
                        set_log(Some(record_log), LEVEL_ERROR, b_ptr as *mut c_void, None);
                    let result = (
                        outcome.ok && outcome.success,
                        free_calls.load(Ordering::SeqCst),
                    );
                    let _ = tx.send(result);
                    finish_gate.pass();
                }
            })
        };
        let a = LogSink::with_free_calls(Some(hook), free_calls.clone());
        register_with_free(&a, LEVEL_WARN);
        tracing::warn!(target: "zerobus_ffi::test", "l6-m1");
        gate.wait_entered();
        tracing::warn!(target: "zerobus_ffi::test", "l6-m2");
        tracing::error!(target: "zerobus_ffi::test", "l6-m3");
        gate.open();
        let (set_succeeded, free_calls_before_callback_return) =
            rx.recv_timeout(WAIT).expect("set must return");
        assert!(set_succeeded);
        assert_eq!(free_calls_before_callback_return, 0);
        finish_gate.wait_entered();
        assert_eq!(free_calls.load(Ordering::SeqCst), 0);
        finish_gate.open();
        b.sync("l6");
        assert_eq!(free_calls.load(Ordering::SeqCst), 1);
        assert_eq!(b.count("l6-m3"), 1);
        assert_eq!(b.count("l6-m2"), 0);
        assert_eq!(a.count("l6-m1"), 1);
        assert_eq!(a.count("l6-m2") + a.count("l6-m3"), 0);
    }

    #[test]
    fn log_callback_nested_event_from_callback_does_not_recurse() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let (tx, rx) = mpsc::channel();
        let hook: Hook = Box::new(move |message: &str| {
            if message == "l7-m1" {
                tracing::warn!(target: "zerobus_ffi::test", "l7-inner");
                let _ = tx.send(());
            }
        });
        let a = LogSink::new(Some(hook));
        register(&a, LEVEL_WARN);
        tracing::warn!(target: "zerobus_ffi::test", "l7-m1");
        rx.recv_timeout(WAIT).expect("callback must finish");
        a.sync("l7");
        assert_eq!(a.count("l7-m1"), 1);
        assert_eq!(a.count("l7-inner"), 0);
    }

    #[test]
    fn log_callback_invalid_level_is_rejected_and_keeps_registration() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let a = LogSink::new(None);
        register(&a, LEVEL_WARN);
        let b = LogSink::new(None);
        let zero = set_log(Some(record_log), 0, b.ptr(), Some(free_log_user_data));
        assert_eq!(zero.message, "min_level must be ERROR through TRACE");
        assert_eq!(b.0.free_calls.load(Ordering::SeqCst), 1);
        for outcome in [
            zero,
            set_log(Some(record_log), 6, b.ptr(), None),
            set_log(Some(record_log), -1, b.ptr(), None),
        ] {
            assert!(
                !outcome.ok
                    && !outcome.success
                    && outcome.error_code == ZEROBUS_ERROR_INVALID_ARGUMENT
                    && !outcome.is_retryable,
                "{}",
                outcome.message
            );
        }
        tracing::warn!(target: "zerobus_ffi::test", "l8-m1");
        a.sync("l8");
        assert_eq!(a.count("l8-m1"), 1);
        assert_eq!(b.count("l8-m1"), 0);
        // A clear ignores the level.
        assert_ok(&set_log(None, 0, ptr::null_mut(), None));
    }

    #[test]
    fn log_callback_invalid_result_size_frees_data_and_keeps_registration() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous = LogSink::new(None);
        let incoming = LogSink::new(None);
        register(&previous, LEVEL_WARN);
        let message = CString::new("untouched").unwrap();
        let mut result = CResult {
            struct_size: 0,
            success: true,
            error_message: message.as_ptr().cast_mut(),
            is_retryable: true,
            error_code: 123,
            grpc_code: 456,
        };
        assert!(!zerobus_set_log_callback(
            Some(record_log),
            CLogLevel(LEVEL_WARN),
            incoming.ptr(),
            Some(free_log_user_data),
            &mut result,
        ));
        assert_eq!(incoming.0.free_calls.load(Ordering::SeqCst), 1);
        assert_eq!(result.struct_size, 0);
        assert!(result.success);
        assert_eq!(result.error_message, message.as_ptr().cast_mut());
        assert!(result.is_retryable);
        assert_eq!(result.error_code, 123);
        assert_eq!(result.grpc_code, 456);
        tracing::warn!(target: "zerobus_ffi::test", "invalid-result-size");
        previous.sync("invalid-result-size");
        assert_eq!(previous.count("invalid-result-size"), 1);
        assert_eq!(incoming.count("invalid-result-size"), 0);
    }

    #[test]
    fn log_callback_clear_and_same_user_data_from_callback_keeps_it() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let data = Arc::new(AtomicUsize::new(0));
        let (tx, rx) = mpsc::channel();
        let hook: Hook = {
            let data = data.clone();
            Box::new(move |message: &str| {
                if message == "l31-m1" {
                    let data = data.load(Ordering::SeqCst) as *mut c_void;
                    let cleared = set_log(None, LEVEL_WARN, ptr::null_mut(), None);
                    let set = set_log(Some(record_log), LEVEL_WARN, data, Some(free_log_user_data));
                    let _ = tx.send(cleared.ok && set.ok);
                }
            })
        };
        let a = LogSink::new(Some(hook));
        data.store(a.ptr() as usize, Ordering::SeqCst);
        register_with_free(&a, LEVEL_WARN);
        tracing::warn!(target: "zerobus_ffi::test", "l31-m1");
        assert!(rx.recv_timeout(WAIT).expect("callback must finish"));
        // The delivery that held the old registration has ended.
        a.sync("l31");
        assert_eq!(a.0.free_calls.load(Ordering::SeqCst), 0);
        assert_ok(&set_log(None, LEVEL_WARN, ptr::null_mut(), None));
        assert_eq!(a.0.free_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn log_callback_absent_or_cleared_prints_events_to_stderr() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let printed = |text: &str| {
            let captured = crate::logging::test_stderr::CAPTURED
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            String::from_utf8_lossy(&captured).contains(text)
        };
        // No callback is set; this clear only installs the subscriber.
        assert_ok(&set_log(None, LEVEL_WARN, ptr::null_mut(), None));
        if !tracing::enabled!(target: "zerobus_ffi::test", tracing::Level::ERROR) {
            return; // RUST_LOG filters out this target.
        }
        tracing::error!(target: "zerobus_ffi::test", "l32-unset");
        assert!(printed("l32-unset"));
        let a = LogSink::new(None);
        register(&a, LEVEL_WARN);
        a.sync("l32");
        assert!(!printed("l32-sync"));
        assert_ok(&set_log(None, LEVEL_WARN, ptr::null_mut(), None));
        tracing::error!(target: "zerobus_ffi::test", "l32-cleared");
        assert!(printed("l32-cleared"));
        assert_eq!(a.count("l32-cleared"), 0);
    }

    // Counts forwarded flood events and the dropped events in drop reports.
    fn flood_totals(recs: &[LogRec], prefix: &str) -> (u64, u64) {
        let mut totals = (0, 0);
        for rec in recs {
            if rec.message.starts_with(prefix) {
                totals.0 += 1;
            } else if rec.target == "zerobus_ffi" && rec.level == LEVEL_WARN {
                totals.1 += rec
                    .message
                    .strip_prefix("dropped ")
                    .and_then(|s| s.split(' ').next())
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0);
            }
        }
        totals
    }

    fn run_log_flood(level: i32, tag: &str) {
        const FLOOD: u64 = LOG_QUEUE_CAPACITY as u64 + 100;
        let gate = Arc::new(Gate::default());
        let gate_message = format!("{tag}-gate");
        let hook: Hook = {
            let gate = gate.clone();
            Box::new(move |message: &str| {
                if message == gate_message {
                    gate.pass();
                }
            })
        };
        let a = LogSink::new(Some(hook));
        register(&a, level);
        if level == LEVEL_ERROR {
            tracing::error!(target: "zerobus_ffi::test", "{tag}-gate");
        } else {
            tracing::warn!(target: "zerobus_ffi::test", "{tag}-gate");
        }
        gate.wait_entered();
        // The forwarder is blocked, so the queue fills and the rest is dropped.
        for i in 0..FLOOD {
            if level == LEVEL_ERROR {
                tracing::error!(target: "zerobus_ffi::test", "{tag}-flood-{i}");
            } else {
                tracing::warn!(target: "zerobus_ffi::test", "{tag}-flood-{i}");
            }
        }
        assert!(
            !gate.timed_out(),
            "the flood loop blocked until the callback gate timed out"
        );
        gate.open();
        let prefix = format!("{tag}-flood-");
        let recs = a.wait_until(|recs| {
            let (delivered, dropped) = flood_totals(recs, &prefix);
            dropped >= 100 && delivered + dropped >= FLOOD
        });
        let (delivered, dropped) = flood_totals(&recs, &prefix);
        assert!(dropped >= 100, "expected a drop report, got {dropped}");
        assert!(delivered + dropped >= FLOOD);
        // The drop report comes from the forwarder, not from the flooding thread.
        assert!(recs
            .iter()
            .filter(|r| r.message.starts_with("dropped "))
            .all(|r| r.thread == "zerobus-ffi-log"));
    }

    #[test]
    fn log_callback_full_queue_drops_without_blocking_and_reports_count() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        run_log_flood(LEVEL_WARN, "l9-warn");
        run_log_flood(LEVEL_ERROR, "l9-error");
    }

    #[test]
    fn log_callback_drop_report_is_rate_limited() {
        let dropped = AtomicU64::new(5);
        let base = Instant::now();
        let mut last = base;
        let half_second = base + Duration::from_millis(500);
        assert!(take_drop_report(&dropped, &mut last, half_second).is_none());
        assert_eq!(dropped.load(Ordering::SeqCst), 5);
        let one_second = base + Duration::from_secs(1);
        assert_eq!(
            take_drop_report(&dropped, &mut last, one_second),
            Some((5, one_second))
        );
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        assert_eq!(last, one_second);
        let later = one_second + Duration::from_secs(2);
        assert!(take_drop_report(&dropped, &mut last, later).is_none());
    }

    #[test]
    fn log_callback_log_crate_records_pass_bridge_and_level() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let a = LogSink::new(None);
        register(&a, LEVEL_WARN);
        log::warn!(target: "zerobus_ffi::test", "l11-m1");
        let m1 = a.wait_for(|r| r.message == "l11-m1");
        assert_eq!(m1.level, LEVEL_WARN);
        assert_eq!(m1.target, "zerobus_ffi::test");
        log::warn!(target: "rustls::test", "l11-m2");
        log::debug!(target: "zerobus_ffi::test", "l11-m3");
        a.sync("l11");
        assert_eq!(a.count("l11-m2") + a.count("l11-m3"), 0);
        register(&a, LEVEL_DEBUG);
        log::debug!(target: "zerobus_ffi::test", "l11-m4");
        assert_eq!(a.wait_for(|r| r.message == "l11-m4").level, LEVEL_DEBUG);
    }

    #[test]
    fn log_callback_target_allowlist_matches_path_boundary() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let a = LogSink::new(None);
        register(&a, LEVEL_WARN);
        tracing::warn!(target: "h2", "l12-h2");
        tracing::warn!(target: "tonic::transport", "l12-tonic");
        tracing::warn!(target: "zerobus_ffi_x", "l12-ffi-x");
        tracing::warn!(target: "databricks_zerobus_ingest_sdkx::a", "l12-sdkx");
        a.sync("l12");
        for text in ["l12-h2", "l12-tonic", "l12-ffi-x", "l12-sdkx"] {
            assert_eq!(a.count(text), 0, "{text} must not be forwarded");
        }
        tracing::warn!(target: "zerobus_ffi", "l12-ffi");
        tracing::warn!(target: "databricks_zerobus_ingest_sdk::stream", "l12-sdk");
        let ffi = a.wait_for(|r| r.message == "l12-ffi");
        assert_eq!(ffi.target, "zerobus_ffi");
        assert_eq!(ffi.struct_size, std::mem::size_of::<CLogRecord>());
        assert_eq!(ffi.thread, "zerobus-ffi-log");
        let sdk = a.wait_for(|r| r.message == "l12-sdk");
        assert_eq!(sdk.target, "databricks_zerobus_ingest_sdk::stream");
    }

    #[test]
    fn log_callback_replaces_nul_in_target_and_message() {
        let _lock = LOG_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let a = LogSink::new(None);
        register(&a, LEVEL_WARN);
        tracing::warn!(target: "zerobus_ffi::a\0b", k = "v", n = 7, "a\0b l13");
        let rec = a.wait_for(|r| r.message.starts_with("a\u{fffd}b l13"));
        assert_eq!(rec.target, "zerobus_ffi::a\u{fffd}b");
        assert_eq!(rec.message, "a\u{fffd}b l13 k=\"v\" n=7");
    }
}

#[derive(Debug)]
struct SchemaFetchOutcome {
    schema: usize,
    success: bool,
    code: i32,
    retryable: bool,
    message: String,
}

extern "C" fn schema_fetch_callback(
    schema: *mut crate::CZerobusProtoSchema,
    result: *const CResult,
    user_data: *mut std::ffi::c_void,
) {
    let sender = unsafe { Box::from_raw(user_data.cast::<mpsc::Sender<SchemaFetchOutcome>>()) };
    let result = unsafe { &*result };
    let message = if result.error_message.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(result.error_message) }
            .to_string_lossy()
            .into_owned()
    };
    sender
        .send(SchemaFetchOutcome {
            schema: schema as usize,
            success: result.success,
            code: result.error_code,
            retryable: result.is_retryable,
            message,
        })
        .unwrap();
}

// Set by schema_fetch_never_called. A panic there would be contained and only
// logged, so the test reads this flag instead.
static SCHEMA_FETCH_REJECTED_CALLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

extern "C" fn schema_fetch_never_called(
    _: *mut crate::CZerobusProtoSchema,
    _: *const CResult,
    _: *mut std::ffi::c_void,
) {
    SCHEMA_FETCH_REJECTED_CALLED.store(true, std::sync::atomic::Ordering::SeqCst);
}

fn schema_fetch_options(timeout_ms: u32) -> crate::CSchemaFetchOptions {
    crate::CSchemaFetchOptions {
        struct_size: std::mem::size_of::<crate::CSchemaFetchOptions>(),
        timeout_ms,
        reserved0: 0,
    }
}

#[repr(C)]
struct LargerSchemaFetchOptions {
    options: crate::CSchemaFetchOptions,
    extra: u64,
}

fn larger_schema_fetch_options(timeout_ms: u32, extra: u64) -> LargerSchemaFetchOptions {
    let mut options = schema_fetch_options(timeout_ms);
    options.struct_size = std::mem::size_of::<LargerSchemaFetchOptions>();
    LargerSchemaFetchOptions { options, extra }
}

#[test]
fn test_proto_schema_fetch_rejects_inputs() {
    let good = CString::new("value").unwrap();
    let bad = CString::from_vec_with_nul(b"\xff\0".to_vec()).unwrap();
    let inputs = [good.as_ptr(); 4];
    let mut result = unwritten_result();
    assert!(!crate::zerobus_proto_schema_fetch_async(
        inputs[0],
        inputs[1],
        inputs[2],
        inputs[3],
        ptr::null(),
        None,
        ptr::null_mut(),
        &mut result
    ));
    assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_POINTER);
    assert!(!result.is_retryable);
    assert_eq!(
        unsafe { CStr::from_ptr(result.error_message) }
            .to_str()
            .unwrap(),
        "Callback must not be NULL"
    );
    zerobus_free_error_message(result.error_message);

    for index in 0..4 {
        for (value, code) in [
            (ptr::null(), ZEROBUS_ERROR_INVALID_POINTER),
            (bad.as_ptr(), ZEROBUS_ERROR_INVALID_ARGUMENT),
        ] {
            let mut args = inputs;
            args[index] = value;
            let mut result = unwritten_result();
            assert!(!crate::zerobus_proto_schema_fetch_async(
                args[0],
                args[1],
                args[2],
                args[3],
                ptr::null(),
                Some(schema_fetch_never_called),
                ptr::null_mut(),
                &mut result
            ));
            assert!(!result.success);
            assert_eq!(result.error_code, code);
            assert!(!result.is_retryable);
            zerobus_free_error_message(result.error_message);
        }
    }
    // A struct_size below the end of timeout_ms, a non-zero reserved0, and a
    // larger struct with a non-zero unknown byte, are rejected before
    // scheduling.
    let mut too_small = schema_fetch_options(0);
    too_small.struct_size = std::mem::size_of::<usize>();
    let mut reserved = schema_fetch_options(0);
    reserved.reserved0 = 7;
    let larger = larger_schema_fetch_options(0, 1);
    for (options, expected) in [
        (
            &too_small as *const crate::CSchemaFetchOptions,
            format!(
                "CSchemaFetchOptions.struct_size is {}; the minimum is {}",
                std::mem::size_of::<usize>(),
                std::mem::offset_of!(crate::CSchemaFetchOptions, timeout_ms)
                    + std::mem::size_of::<u32>()
            ),
        ),
        (
            &reserved as *const crate::CSchemaFetchOptions,
            "CSchemaFetchOptions.reserved0 is 7; it must be 0".to_string(),
        ),
        (
            &larger.options as *const crate::CSchemaFetchOptions,
            "extra bytes are not zero".to_string(),
        ),
    ] {
        let mut result = unwritten_result();
        assert!(!crate::zerobus_proto_schema_fetch_async(
            inputs[0],
            inputs[1],
            inputs[2],
            inputs[3],
            options,
            Some(schema_fetch_never_called),
            ptr::null_mut(),
            &mut result
        ));
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
        assert!(!result.is_retryable);
        let message = unsafe { CStr::from_ptr(result.error_message) }
            .to_str()
            .unwrap()
            .to_owned();
        assert!(message.contains(&expected), "{message}");
        zerobus_free_error_message(result.error_message);
    }
    assert!(!SCHEMA_FETCH_REJECTED_CALLED.load(std::sync::atomic::Ordering::SeqCst));
}

fn run_schema_fetch(
    workspace: &str,
    table: &str,
    options: Option<crate::CSchemaFetchOptions>,
) -> SchemaFetchOutcome {
    let workspace = CString::new(workspace).unwrap();
    let table = CString::new(table).unwrap();
    let client = CString::new("fetch-client").unwrap();
    let secret = CString::new("fetch-secret").unwrap();
    let (sender, receiver) = mpsc::channel();
    let user_data = Box::into_raw(Box::new(sender)).cast();
    let mut result = unwritten_result();
    assert!(crate::zerobus_proto_schema_fetch_async(
        workspace.as_ptr(),
        table.as_ptr(),
        client.as_ptr(),
        secret.as_ptr(),
        options
            .as_ref()
            .map_or(ptr::null(), |options| options as *const _),
        Some(schema_fetch_callback),
        user_data,
        &mut result
    ));
    assert!(result.success);
    let outcome = receiver.recv_timeout(Duration::from_secs(30)).unwrap();
    assert!(matches!(
        receiver.recv_timeout(Duration::from_secs(30)),
        Err(mpsc::RecvTimeoutError::Disconnected)
    ));
    outcome
}

#[test]
fn test_proto_schema_fetch_invalid_table() {
    let outcome = run_schema_fetch("http://127.0.0.1:1", "bad", None);
    assert_eq!(outcome.schema, 0);
    assert!(!outcome.success);
    assert_eq!(outcome.code, crate::ZEROBUS_ERROR_INVALID_TABLE_NAME);
    assert!(!outcome.retryable);
    assert_eq!(outcome.message, "Specified UC table name is invalid: Table name must have exactly 3 parts (catalog.schema.table), found 1 parts.");
}

#[test]
fn test_proto_schema_fetch_unreachable() {
    let outcome = run_schema_fetch(
        "http://127.0.0.1:1",
        "main.analytics.events",
        Some(schema_fetch_options(u32::MAX)),
    );
    assert_eq!(outcome.schema, 0);
    assert!(!outcome.success);
    assert_eq!(outcome.code, crate::ZEROBUS_ERROR_TOKEN_FETCH);
    assert!(outcome.retryable);
}

#[test]
fn test_proto_schema_fetch_non_https_endpoint() {
    let outcome = run_schema_fetch("http://example.com", "main.analytics.events", None);
    assert_eq!(outcome.schema, 0);
    assert!(!outcome.success);
    assert_eq!(outcome.code, crate::ZEROBUS_ERROR_INVALID_UC_ENDPOINT);
    assert!(!outcome.retryable);
}

#[test]
fn schema_fetch_options_map_the_timeout() {
    let default = Duration::from_secs(30);
    let timeout = |options: Option<crate::CSchemaFetchOptions>| {
        let ptr = options
            .as_ref()
            .map_or(ptr::null(), |options| options as *const _);
        match unsafe { crate::proto_schema::schema_fetch_options(ptr) } {
            Ok(options) => options.timeout,
            Err(_) => panic!("options rejected"),
        }
    };
    assert_eq!(timeout(None), default);
    assert_eq!(timeout(Some(schema_fetch_options(0))), default);
    assert_eq!(
        timeout(Some(schema_fetch_options(100))),
        Duration::from_millis(100)
    );
    assert_eq!(
        timeout(Some(schema_fetch_options(u32::MAX))),
        Duration::from_millis(u64::from(u32::MAX))
    );
    // The smallest struct_size ends after timeout_ms; reserved0 is not read.
    let mut smallest = schema_fetch_options(100);
    smallest.struct_size =
        std::mem::offset_of!(crate::CSchemaFetchOptions, timeout_ms) + std::mem::size_of::<u32>();
    smallest.reserved0 = 7;
    assert_eq!(timeout(Some(smallest)), Duration::from_millis(100));
    // A larger struct with a zero tail is accepted.
    let larger = larger_schema_fetch_options(100, 0);
    match unsafe { crate::proto_schema::schema_fetch_options(&larger.options) } {
        Ok(options) => assert_eq!(options.timeout, Duration::from_millis(100)),
        Err(_) => panic!("options rejected"),
    }
}

// The core schema fetch tests use a loopback TCP listener for HTTP responses.
fn schema_fetch_server(
    schema_status: u16,
    schema_body: String,
) -> (String, std::thread::JoinHandle<Vec<String>>) {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for (status, body) in [
            (200, r#"{"access_token":"read-token"}"#.to_string()),
            (schema_status, schema_body),
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(30)))
                .unwrap();
            let mut request = Vec::new();
            let mut buf = [0; 4096];
            loop {
                let count = stream.read(&mut buf).unwrap();
                if count == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..count]);
                if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&request[..end]).to_ascii_lowercase();
                    let length = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .and_then(|s| s.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if request.len() >= end + 4 + length {
                        break;
                    }
                }
            }
            requests.push(String::from_utf8(request).unwrap());
            write!(
                stream,
                "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
        requests
    });
    (url, server)
}

#[test]
fn test_proto_schema_fetch_success() {
    let (url, server) =
        schema_fetch_server(200, sample_uc_table_json().to_str().unwrap().to_owned());
    let outcome = run_schema_fetch(&url, "main.analytics.events", None);
    assert!(outcome.success, "{}", outcome.message);
    assert_eq!(outcome.code, crate::ZEROBUS_ERROR_NONE);
    assert!(!outcome.retryable);
    let schema = outcome.schema as *mut crate::CZerobusProtoSchema;
    assert!(!schema.is_null());
    let mut len = 0;
    let bytes = zerobus_proto_schema_descriptor_bytes(schema, &mut len);
    assert!(!bytes.is_null());
    let descriptor =
        message_descriptor_from_bytes(unsafe { std::slice::from_raw_parts(bytes, len) });
    let json = CString::new(r#"{"id":"42"}"#).unwrap();
    let (mut data, mut size) = (ptr::null_mut(), 0);
    let mut result = unwritten_result();
    assert!(zerobus_proto_schema_encode_json(
        schema,
        json.as_ptr(),
        &mut data,
        &mut size,
        &mut result
    ));
    let decoded = DynamicMessage::decode(descriptor, unsafe {
        std::slice::from_raw_parts(data, size)
    })
    .unwrap();
    assert_eq!(
        decoded.get_field_by_name("id").unwrap().as_ref(),
        &prost_reflect::Value::I64(42)
    );
    zerobus_free_proto_bytes(data, size);
    zerobus_proto_schema_free(schema);
    let requests = server.join().unwrap();
    assert!(requests[0].starts_with("POST /oidc/v1/token "));
    // Basic base64("fetch-client:fetch-secret").
    assert!(
        requests[0].contains("Basic ZmV0Y2gtY2xpZW50OmZldGNoLXNlY3JldA=="),
        "{}",
        requests[0]
    );
    assert!(requests[1].starts_with("GET /api/2.1/unity-catalog/tables/main.analytics.events "));
    assert!(requests[1]
        .to_ascii_lowercase()
        .contains("authorization: bearer read-token"));
}

#[test]
fn test_proto_schema_fetch_unsupported_column_type() {
    let body = r#"{"name": "t", "catalog_name": "c", "schema_name": "s",
        "columns": [{"name": "x", "type_name": "GEOGRAPHY", "type_text": "geography",
        "nullable": true, "position": 0}]}"#;
    let (url, server) = schema_fetch_server(200, body.into());
    let outcome = run_schema_fetch(&url, "main.analytics.events", None);
    assert_eq!(outcome.schema, 0);
    assert!(!outcome.success);
    assert_eq!(outcome.code, ZEROBUS_ERROR_INVALID_ARGUMENT);
    assert!(!outcome.retryable);
    assert!(
        outcome.message.to_ascii_lowercase().contains("geography"),
        "{}",
        outcome.message
    );
    server.join().unwrap();
}

#[test]
fn test_proto_schema_fetch_schema_error() {
    let (url, server) = schema_fetch_server(503, "unavailable".into());
    let outcome = run_schema_fetch(&url, "main.analytics.events", None);
    assert_eq!(outcome.schema, 0);
    assert!(!outcome.success);
    assert_eq!(outcome.code, crate::ZEROBUS_ERROR_SCHEMA_FETCH);
    assert!(outcome.retryable);
    assert!(outcome.message.contains("503"));
    server.join().unwrap();
}

// Every stats getter, in one table; the eos-only persistent getter is added under its feature.
fn stats_getters() -> Vec<fn(*mut crate::CStreamStats, *mut CResult) -> bool> {
    use crate::*;
    // `mut` is needed only when the eos feature pushes the persistent getter below.
    #[allow(unused_mut)]
    let mut getters: Vec<fn(*mut CStreamStats, *mut CResult) -> bool> = vec![
        |out, result| zerobus_stream_get_stats(ptr::null_mut(), out, result),
        |out, result| zerobus_arrow_stream_get_stats(ptr::null_mut(), out, result),
    ];
    #[cfg(feature = "eos")]
    getters.push(|out, result| zerobus_persistent_stream_get_stats(ptr::null_mut(), out, result));
    getters
}

#[test]
fn stats_getters_reject_null_arguments() {
    use crate::common::write_stream_stats;
    use crate::CStreamStats;
    let size = std::mem::size_of::<CStreamStats>();
    // The word array gives the buffer the alignment of CStreamStats.
    let mut words = [usize::MAX; 16];
    let bytes = unsafe { words.as_mut_slice().align_to_mut::<u8>().1 };
    for getter in stats_getters() {
        // (a) NULL stream, a valid struct_size: no write, the invalid-pointer code.
        bytes.fill(0xaa);
        bytes[..std::mem::size_of::<usize>()].copy_from_slice(&size.to_ne_bytes());
        let before = bytes.to_vec();
        let out = bytes.as_mut_ptr().cast::<CStreamStats>();
        let mut result = unwritten_result();
        assert!(!getter(out, &mut result));
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_POINTER);
        assert!(!result.is_retryable);
        assert_eq!(result.grpc_code, -1);
        assert_eq!(bytes, before);
        zerobus_free_error_message(result.error_message);

        // (c) NULL stream and NULL result: false, and no crash.
        assert!(!getter(ptr::null_mut(), ptr::null_mut()));
    }

    // (b) NULL out, and sizes below the minimum or above the 4096-byte cap. The
    // getters check the stream first, so these cases reach the shared writer
    // directly. Its snapshot must not run, so each closure panics if it does.
    let mut result = unwritten_result();
    assert!(!write_stream_stats(
        ptr::null_mut(),
        &mut result,
        || unreachable!("snapshot must not run for a NULL out")
    ));
    assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_POINTER);
    assert!(!result.is_retryable);
    assert_eq!(result.grpc_code, -1);
    zerobus_free_error_message(result.error_message);

    let min = crate::common::STREAM_STATS_MIN_SIZE;
    for given in [0, min - 1, 4097] {
        bytes.fill(0xaa);
        bytes[..std::mem::size_of::<usize>()].copy_from_slice(&given.to_ne_bytes());
        let before = bytes.to_vec();
        let out = bytes.as_mut_ptr().cast::<CStreamStats>();
        let mut result = unwritten_result();
        assert!(!write_stream_stats(out, &mut result, || unreachable!(
            "snapshot must not run for an invalid size"
        )));
        assert_eq!(
            result.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT,
            "size {given}"
        );
        assert!(!result.is_retryable);
        assert_eq!(bytes, before, "size {given}");
        zerobus_free_error_message(result.error_message);
    }
}

// ========================================================================
// Avro record format tests (Beta; run when the FFI is built with `avro`)
// ========================================================================

// A valid minimal Avro writer schema for the error-path tests.
#[cfg(feature = "avro")]
fn avro_schema() -> CString {
    CString::new(r#"{"type":"record","name":"event","fields":[{"name":"id","type":"long"}]}"#)
        .unwrap()
}

#[cfg(feature = "avro")]
mod avro {
    use super::*;
    use crate::{
        zerobus_sdk_create_avro_stream_with_auth, zerobus_sdk_create_avro_stream_with_auth_async,
        zerobus_stream_ingest_avro_record, zerobus_stream_ingest_avro_record_async,
        zerobus_stream_ingest_avro_records, zerobus_stream_ingest_avro_records_async,
    };

    fn oauth_auth(client_id: &CString, client_secret: &CString) -> crate::CStreamAuth {
        let mut auth: crate::CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<crate::CStreamAuth>();
        auth.kind = crate::CStreamAuthKind::OAUTH;
        auth.client_id = client_id.as_ptr();
        auth.client_secret = client_secret.as_ptr();
        auth
    }

    // Avro create options: schema parse happens before the connection opens,
    // so an unreachable endpoint isolates the connection error.
    fn avro_stream_config() -> crate::CStreamConfigurationOptions {
        let mut opts = default_config();
        opts.recovery = false;
        opts.recovery_timeout_ms = 2_000;
        opts
    }

    #[test]
    fn test_create_avro_stream_invalid_schema_is_non_retryable() {
        let sdk = build_unreachable_sdk();
        let table = CString::new("main.default.events").unwrap();
        let schema = CString::new("not avro json").unwrap();
        let client_id = CString::new("client-id").unwrap();
        let client_secret = CString::new("client-secret").unwrap();
        let opts = avro_stream_config();

        let mut create_result = presumed_success_result();
        let stream = zerobus_sdk_create_avro_stream_with_auth(
            sdk,
            table.as_ptr(),
            schema.as_ptr(),
            &oauth_auth(&client_id, &client_secret),
            &opts as *const _,
            &mut create_result as *mut CResult,
        );

        assert!(
            stream.is_null(),
            "a malformed schema must not create a stream"
        );
        assert_eq!(
            create_result.error_code,
            crate::ZEROBUS_ERROR_INVALID_SCHEMA
        );
        let (success, retryable, msg) = drain_result(&mut create_result);
        assert!(!success);
        assert!(
            !retryable,
            "a schema parse failure is a caller error: {msg}"
        );
        assert!(
            msg.contains("Avro schema parse failed"),
            "unexpected error message: {msg}"
        );
        zerobus_sdk_free(sdk);
    }

    #[test]
    fn test_create_avro_stream_reports_the_first_invalid_string() {
        let sdk = build_unreachable_sdk();
        let client_id = CString::new("client-id").unwrap();
        let client_secret = CString::new("client-secret").unwrap();
        let opts = avro_stream_config();

        let valid_table = CString::new("main.default.events").unwrap();
        let invalid_table = CString::new([0xff]).unwrap();
        for (table, code, expected_message) in [
            (
                &valid_table,
                crate::ZEROBUS_ERROR_INVALID_POINTER,
                "Null pointer passed",
            ),
            (
                &invalid_table,
                crate::ZEROBUS_ERROR_INVALID_ARGUMENT,
                "Invalid UTF-8 string",
            ),
        ] {
            let mut result = presumed_success_result();
            let stream = zerobus_sdk_create_avro_stream_with_auth(
                sdk,
                table.as_ptr(),
                ptr::null(),
                &oauth_auth(&client_id, &client_secret),
                &opts,
                &mut result,
            );
            assert!(stream.is_null());
            assert_eq!(result.error_code, code);
            let (success, retryable, message) = drain_result(&mut result);
            assert!(!success);
            assert!(!retryable);
            assert!(message.contains(expected_message), "{message}");

            let (user_data, _) = create_stream_outcome_channel();
            let mut result = presumed_success_result();
            let scheduled = zerobus_sdk_create_avro_stream_with_auth_async(
                sdk,
                table.as_ptr(),
                ptr::null(),
                &oauth_auth(&client_id, &client_secret),
                &opts,
                Some(send_create_stream_outcome),
                user_data,
                &mut result,
            );
            assert!(!scheduled);
            // The scheduler did not take the sender or start a callback.
            drop(unsafe { Box::from_raw(user_data as *mut mpsc::Sender<CreateStreamOutcome>) });
            assert_eq!(result.error_code, code);
            let (success, retryable, message) = drain_result(&mut result);
            assert!(!success);
            assert!(!retryable);
            assert!(message.contains(expected_message), "{message}");
        }
        zerobus_sdk_free(sdk);
    }

    #[test]
    fn test_create_avro_stream_valid_schema_reaches_the_network() {
        // The schema parses before any connection opens, so with a valid
        // schema the failure on an unreachable endpoint is the retryable
        // connection error, not a schema error.
        let sdk = build_unreachable_sdk();
        let table = CString::new("main.default.events").unwrap();
        let schema = avro_schema();
        let client_id = CString::new("client-id").unwrap();
        let client_secret = CString::new("client-secret").unwrap();
        let opts = avro_stream_config();

        let mut create_result = presumed_success_result();
        let stream = zerobus_sdk_create_avro_stream_with_auth(
            sdk,
            table.as_ptr(),
            schema.as_ptr(),
            &oauth_auth(&client_id, &client_secret),
            &opts as *const _,
            &mut create_result as *mut CResult,
        );

        assert!(stream.is_null());
        let (success, retryable, msg) = drain_result(&mut create_result);
        assert!(!success);
        assert!(retryable, "a connection failure must stay retryable: {msg}");
        assert!(
            !msg.contains("Avro schema parse failed"),
            "the valid schema must parse: {msg}"
        );
        zerobus_sdk_free(sdk);
    }

    #[test]
    fn test_create_avro_stream_async_invalid_schema_reports_non_retryable() {
        let sdk = build_unreachable_sdk();
        let table = CString::new("main.default.events").unwrap();
        let schema = CString::new("{not json").unwrap();
        let client_id = CString::new("client-id").unwrap();
        let client_secret = CString::new("client-secret").unwrap();
        let opts = avro_stream_config();

        let mut create_result = unwritten_result();
        let (user_data, receiver) = create_stream_outcome_channel();
        let started = zerobus_sdk_create_avro_stream_with_auth_async(
            sdk,
            table.as_ptr(),
            schema.as_ptr(),
            &oauth_auth(&client_id, &client_secret),
            &opts as *const _,
            Some(send_create_stream_outcome),
            user_data,
            &mut create_result as *mut CResult,
        );
        assert_create_stream_scheduled(
            started,
            user_data,
            &create_result,
            "create_avro_stream_async",
        );

        let (stream_is_null, success, retryable, msg, (_, code, _)) = receiver
            .recv_timeout(Duration::from_secs(10))
            .expect("callback should be invoked");
        assert!(stream_is_null);
        assert_eq!(code, crate::ZEROBUS_ERROR_INVALID_SCHEMA);
        assert!(!success);
        assert!(!retryable, "schema errors must not be retryable: {msg}");
        assert!(
            msg.contains("Avro schema parse failed"),
            "unexpected error message: {msg}"
        );
        zerobus_sdk_free(sdk);
    }

    // A live stream is needed to reach the core's record-type check, so this
    // runs against the mock server; see avro_ffi_tests.rs in the workspace
    // `tests` crate for the native ingest paths.

    #[test]
    fn test_ingest_avro_record_rejects_null_data_pointer() {
        let mut r = presumed_success_result();
        let offset = zerobus_stream_ingest_avro_record(ptr::null_mut(), ptr::null(), 0, &mut r);
        assert_eq!(offset, -1);
        let (success, retryable, msg) = drain_result(&mut r);
        assert!(!success);
        assert!(!retryable);
        assert_eq!(msg, "Invalid data pointer");
    }

    #[test]
    fn test_ingest_avro_record_async_rejects_null_data_pointer() {
        extern "C" fn offset_cb(
            _offset: i64,
            _result: *const CResult,
            _user_data: *mut std::ffi::c_void,
        ) {
        }
        let mut r = presumed_success_result();
        let started = zerobus_stream_ingest_avro_record_async(
            ptr::null_mut(),
            ptr::null(),
            0,
            Some(offset_cb),
            ptr::null_mut(),
            &mut r as *mut CResult,
        );
        assert!(
            !started,
            "a null data pointer must be rejected synchronously"
        );
        let (success, retryable, msg) = drain_result(&mut r);
        assert!(!success);
        assert!(!retryable);
        assert_eq!(msg, "Invalid data pointer");
    }

    #[test]
    fn test_ingest_avro_records_rejects_null_array_pointers() {
        let data = [1u8];
        let lens = [data.len()];

        for (records, lens, label) in [
            (ptr::null(), lens.as_ptr(), "records"),
            (
                data.as_ptr() as *const *const u8,
                ptr::null(),
                "record_lens",
            ),
        ] {
            let mut r = presumed_success_result();
            let offset =
                zerobus_stream_ingest_avro_records(ptr::null_mut(), records, lens, 1, &mut r);
            assert_eq!(offset, -1, "{label}");
            let (success, retryable, msg) = drain_result(&mut r);
            assert!(!success, "{label}");
            assert!(!retryable, "{label}");
            assert_eq!(msg, "Invalid records pointer", "{label}");
        }
    }

    #[test]
    fn test_ingest_avro_records_empty_batch_returns_minus_two() {
        // num_records == 0 is answered before the stream pointer is
        // validated, as the proto batch does.
        let data = [1u8];
        let records = [data.as_ptr()];
        let lens = [data.len()];
        let mut r = presumed_success_result();
        let offset = zerobus_stream_ingest_avro_records(
            ptr::null_mut(),
            records.as_ptr(),
            lens.as_ptr(),
            0,
            &mut r,
        );
        assert_eq!(offset, -2);
        assert!(r.success);

        // Same for the async variant: the callback reports offset -2. The
        // boxed sender is owned by the callback, so a failing assert cannot
        // leave the task pointing at stack memory.
        extern "C" fn offset_cb(
            offset: i64,
            result: *const CResult,
            user_data: *mut std::ffi::c_void,
        ) {
            let sender = unsafe { Box::from_raw(user_data as *mut mpsc::Sender<(i64, bool)>) };
            let success = unsafe { (*result).success };
            let _ = sender.send((offset, success));
        }
        let (sender, receiver) = mpsc::channel::<(i64, bool)>();
        let user_data = Box::into_raw(Box::new(sender)) as *mut std::ffi::c_void;
        let mut r = presumed_success_result();
        let started = zerobus_stream_ingest_avro_records_async(
            ptr::null_mut(),
            records.as_ptr(),
            lens.as_ptr(),
            0,
            Some(offset_cb),
            user_data,
            &mut r as *mut CResult,
        );
        assert!(started);
        assert!(r.success);
        let (offset, success) = receiver
            .recv_timeout(Duration::from_secs(10))
            .expect("callback should run");
        assert_eq!(offset, -2);
        assert!(success);
    }

    #[test]
    fn test_encoded_records_to_c_array_maps_avro_datum() {
        // An Avro datum is raw bytes like proto: is_json is false and the
        // bytes pass through unchanged, so a wrapper can replay them.
        let datum = vec![0x02u8, 0xAC, 0x02];
        let array = crate::encoded_records_to_c_array(vec![EncodedRecord::Avro(datum)])
            .expect("avro datums must map to CRecordArray");
        assert_eq!(array.len, 1);
        let record = unsafe { &*array.records };
        assert!(!record.is_json, "an Avro datum is binary, not JSON");
        assert_eq!(record.data_len, 3);
        let bytes = unsafe { std::slice::from_raw_parts(record.data, record.data_len) };
        assert_eq!(bytes, &[0x02, 0xAC, 0x02]);
        crate::zerobus_free_record_array(array);
    }

    // A null stream handle is rejected like the proto and JSON ingest calls.
    #[test]
    fn test_ingest_avro_record_rejects_null_stream() {
        let data = [1u8];
        let mut r = presumed_success_result();
        let offset =
            zerobus_stream_ingest_avro_record(ptr::null_mut(), data.as_ptr(), data.len(), &mut r);
        assert_eq!(offset, -1);
        let (success, retryable, msg) = drain_result(&mut r);
        assert!(!success);
        assert!(!retryable);
        assert_eq!(msg, "Stream pointer is null");
    }
    #[test]
    fn invalid_auth_precedes_other_arguments_and_frees_owned_data() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static FREES: AtomicUsize = AtomicUsize::new(0);
        extern "C" fn free(_: *mut std::ffi::c_void) {
            FREES.fetch_add(1, Ordering::SeqCst);
        }
        extern "C" fn done(
            _: *mut crate::CZerobusStream,
            _: *const CResult,
            _: *mut std::ffi::c_void,
        ) {
            panic!("callback must not run");
        }
        let mut auth: crate::CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<crate::CStreamAuth>();
        auth.kind = crate::CStreamAuthKind(99);
        auth.free_user_data = Some(free);
        for asynchronous in [false, true] {
            let mut r = presumed_success_result();
            if asynchronous {
                assert!(!zerobus_sdk_create_avro_stream_with_auth_async(
                    ptr::null_mut(),
                    ptr::null(),
                    ptr::null(),
                    &auth,
                    ptr::null(),
                    Some(done),
                    ptr::null_mut(),
                    &mut r
                ));
            } else {
                assert!(zerobus_sdk_create_avro_stream_with_auth(
                    ptr::null_mut(),
                    ptr::null(),
                    ptr::null(),
                    &auth,
                    ptr::null(),
                    &mut r
                )
                .is_null());
            }
            assert_eq!(r.error_code, crate::ZEROBUS_ERROR_INVALID_ARGUMENT);
            let (_, _, msg) = drain_result(&mut r);
            assert_eq!(
                msg,
                "Invalid argument: CStreamAuth kind is not a CStreamAuthKind this library supports."
            );
            assert_eq!(FREES.swap(0, Ordering::SeqCst), 1);
        }
        auth.kind = crate::CStreamAuthKind::HEADERS_PROVIDER;
        auth.headers_callback = Some(empty_headers);
        let mut r = presumed_success_result();
        r.struct_size = 0;
        assert!(zerobus_sdk_create_avro_stream_with_auth(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            &auth,
            ptr::null(),
            &mut r
        )
        .is_null());
        assert_eq!(r.struct_size, 0);
        assert_eq!(FREES.swap(0, Ordering::SeqCst), 1);
        assert!(!zerobus_sdk_create_avro_stream_with_auth_async(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            &auth,
            ptr::null(),
            Some(done),
            ptr::null_mut(),
            &mut r
        ));
        assert_eq!(FREES.swap(0, Ordering::SeqCst), 1);
        auth.struct_size = 0;
        r.struct_size = std::mem::size_of::<CResult>();
        assert!(zerobus_sdk_create_avro_stream_with_auth(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            &auth,
            ptr::null(),
            &mut r
        )
        .is_null());
        assert_eq!(r.error_code, crate::ZEROBUS_ERROR_INVALID_ARGUMENT);
        drain_result(&mut r);
        assert_eq!(FREES.swap(0, Ordering::SeqCst), 0);
    }

    #[test]
    fn auth_kinds_match_grpc_validation() {
        extern "C" fn idp(_: *mut std::ffi::c_void, _: *mut crate::CIdpToken) {
            unreachable!()
        }
        let mut auth: crate::CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<crate::CStreamAuth>();
        auth.kind = crate::CStreamAuthKind::FEDERATED;
        auth.idp_token_callback = Some(idp);
        auth.cache_identity = c"test-id".as_ptr();
        let mut r = presumed_success_result();
        assert!(zerobus_sdk_create_avro_stream_with_auth(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            &auth,
            ptr::null(),
            &mut r
        )
        .is_null());
        assert_eq!(r.error_code, crate::ZEROBUS_ERROR_INVALID_POINTER);
        assert_eq!(drain_result(&mut r).2, "SDK pointer is null");
        auth.client_secret = c"secret".as_ptr();
        assert!(zerobus_sdk_create_avro_stream_with_auth(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            &auth,
            ptr::null(),
            &mut r
        )
        .is_null());
        assert_eq!(r.error_code, crate::ZEROBUS_ERROR_INVALID_ARGUMENT);
        assert!(drain_result(&mut r).2.contains("CStreamAuthKind_FEDERATED"));
        auth.kind = crate::CStreamAuthKind(3);
        auth.client_secret = ptr::null();
        auth.idp_token_callback = None;
        auth.cache_identity = ptr::null();
        auth.token = c"pat".as_ptr();
        assert!(zerobus_sdk_create_avro_stream_with_auth(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            &auth,
            ptr::null(),
            &mut r
        )
        .is_null());
        #[cfg(feature = "pat-auth")]
        assert_eq!(r.error_code, crate::ZEROBUS_ERROR_INVALID_POINTER);
        #[cfg(not(feature = "pat-auth"))]
        assert_eq!(r.error_code, crate::ZEROBUS_ERROR_INVALID_ARGUMENT);
        drain_result(&mut r);
    }

    #[test]
    fn every_ingest_rejects_a_small_result_before_inputs() {
        extern "C" fn done(_: i64, _: *const CResult, _: *mut std::ffi::c_void) {
            panic!("callback must not run");
        }
        let mut r = presumed_success_result();
        r.struct_size = 0;
        assert_eq!(
            zerobus_stream_ingest_avro_record(ptr::null_mut(), ptr::null(), 1, &mut r),
            -1
        );
        assert!(!zerobus_stream_ingest_avro_record_async(
            ptr::null_mut(),
            ptr::null(),
            1,
            Some(done),
            ptr::null_mut(),
            &mut r
        ));
        assert_eq!(
            zerobus_stream_ingest_avro_records(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                1,
                &mut r
            ),
            -1
        );
        assert!(!zerobus_stream_ingest_avro_records_async(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            1,
            Some(done),
            ptr::null_mut(),
            &mut r
        ));
        assert_eq!(r.struct_size, 0);
        assert!(r.success);
    }

    #[test]
    fn test_create_avro_stream_async_calls_back_on_task_panic() {
        // A panic inside the async Avro create must still run the callback once,
        // reported as ZEROBUS_ERROR_PANIC, as the other create entry points do.
        // The hook keys on the table name, so concurrent creates are unaffected.
        let sdk = build_unreachable_sdk();
        let table = CString::new("panic.test.create").unwrap();
        let schema = avro_schema();
        let client_id = CString::new("client-id").unwrap();
        let client_secret = CString::new("client-secret").unwrap();
        let opts = avro_stream_config();

        let mut create_result = unwritten_result();
        let (user_data, receiver) = create_stream_outcome_channel();
        let started = zerobus_sdk_create_avro_stream_with_auth_async(
            sdk,
            table.as_ptr(),
            schema.as_ptr(),
            &oauth_auth(&client_id, &client_secret),
            &opts,
            Some(send_create_stream_outcome),
            user_data,
            &mut create_result as *mut CResult,
        );
        assert_create_stream_scheduled(
            started,
            user_data,
            &create_result,
            "create_avro_stream_async",
        );

        let (stream_is_null, success, retryable, message, (_, error_code, grpc_code)) = receiver
            .recv_timeout(CREATE_CALLBACK_RECV_TIMEOUT)
            .expect("callback must run despite the create task panicking");
        assert!(stream_is_null);
        assert!(!success);
        assert!(!retryable);
        assert_eq!(error_code, crate::ZEROBUS_ERROR_PANIC);
        assert_eq!(grpc_code, -1);
        assert!(
            message.contains("test-injected async create panic"),
            "{message}"
        );
        zerobus_sdk_free(sdk);
    }
}

#[cfg(not(feature = "avro"))]
mod avro_without_feature {
    use super::*;

    // Without the feature the generic create must say the library was built
    // without it, and still point at the dedicated create function.
    #[test]
    fn test_create_stream_with_avro_record_type_names_the_missing_feature() {
        let sdk = build_unreachable_sdk();
        let table = CString::new("main.default.events").unwrap();
        let client_id = CString::new("client-id").unwrap();
        let client_secret = CString::new("client-secret").unwrap();

        let mut opts = default_config();
        opts.record_type = 4; // CRecordType::Avro
        opts.recovery = false;

        let mut create_result = presumed_success_result();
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

        assert!(stream.is_null());
        let (success, retryable, msg) = drain_result(&mut create_result);
        assert!(!success);
        assert!(!retryable);
        assert!(
            msg.contains("built without the avro feature"),
            "unexpected error message: {msg}"
        );
        assert!(
            msg.contains("zerobus_sdk_create_avro_stream_with_auth"),
            "unexpected error message: {msg}"
        );
        zerobus_sdk_free(sdk);
    }
}

// With the feature, the generic create must point at the dedicated Avro
// create function instead of silently opening a schema-less stream.
#[cfg(feature = "avro")]
#[test]
fn test_create_stream_with_avro_record_type_directs_to_the_avro_create() {
    let sdk = build_unreachable_sdk();
    let table = CString::new("main.default.events").unwrap();
    let client_id = CString::new("client-id").unwrap();
    let client_secret = CString::new("client-secret").unwrap();

    let mut opts = default_config();
    opts.record_type = 4; // CRecordType::Avro
    opts.recovery = false;

    let mut create_result = presumed_success_result();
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

    assert!(stream.is_null());
    let (success, retryable, msg) = drain_result(&mut create_result);
    assert!(!success);
    assert!(!retryable);
    assert!(
        msg.contains("zerobus_sdk_create_avro_stream_with_auth"),
        "unexpected error message: {msg}"
    );
    zerobus_sdk_free(sdk);
}

/// Pins the 64-bit field offset of every field that the Go SDK's cgo mirrors
/// read or write. go/abi_test.go (headerFieldOffsets) holds the same numbers:
/// a reorder here fails this test before Go writes the wrong fields. Update
/// both tables together, and add a new mirrored field to both.
#[cfg(target_pointer_width = "64")]
#[test]
fn ffi_field_offsets_match_go_mirrors() {
    use std::mem::offset_of;
    macro_rules! offsets {
        ($ty:ty { $($field:ident: $offset:expr),* $(,)? }) => {
            $(assert_eq!(
                offset_of!($ty, $field),
                $offset,
                "{}.{}: offset changed; update go/abi_test.go and the Go mirrors too",
                stringify!($ty),
                stringify!($field),
            );)*
        };
    }
    offsets!(CResult {
        struct_size: 0,
        success: 8,
        error_message: 16,
        is_retryable: 24,
        error_code: 28,
        grpc_code: 32,
    });
    offsets!(CStreamConfigurationOptions {
        struct_size: 0,
        max_inflight_requests: 8,
        recovery: 16,
        recovery_timeout_ms: 24,
        recovery_backoff_ms: 32,
        recovery_retries: 40,
        server_lack_of_ack_timeout_ms: 48,
        flush_timeout_ms: 56,
        record_type: 64,
        stream_paused_max_wait_time_ms: 72,
        has_stream_paused_max_wait_time_ms: 80,
        callback_max_wait_time_ms: 88,
        has_callback_max_wait_time_ms: 96,
        ack_on_ack: 104,
        ack_on_error: 112,
        ack_user_data: 120,
        has_max_ingest_payload_bytes: 128,
        max_ingest_payload_bytes: 136,
        has_offset_id_seed: 144,
        offset_id_seed: 152,
        has_create_retries: 160,
        create_retries: 164,
    });
    offsets!(CRecord {
        is_json: 0,
        data: 8,
        data_len: 16
    });
    offsets!(CRecordArray { records: 0, len: 8 });
    offsets!(CHeader { key: 0, value: 8 });
    offsets!(CHeaders {
        struct_size: 0,
        headers: 8,
        count: 16,
        error_message: 24
    });
    offsets!(CIdpToken {
        struct_size: 0,
        token: 8,
        error_message: 16,
        is_retryable: 24,
        reserved0: 25,
    });
    offsets!(CArrowStreamConfigurationOptions {
        struct_size: 0,
        max_inflight_batches: 8,
        recovery: 16,
        recovery_timeout_ms: 24,
        recovery_backoff_ms: 32,
        recovery_retries: 40,
        server_lack_of_ack_timeout_ms: 48,
        flush_timeout_ms: 56,
        connection_timeout_ms: 64,
        ipc_compression: 72,
        has_stream_paused_max_wait_time_ms: 76,
        stream_paused_max_wait_time_ms: 80,
        dictionary_handling: 88,
        reserved0: 92,
        has_create_retries: 96,
        create_retries: 100,
        stats_callback: 104,
        stats_user_data: 112,
    });
    offsets!(CArrowBatchArray {
        batches: 0,
        lengths: 8,
        count: 16
    });
}
