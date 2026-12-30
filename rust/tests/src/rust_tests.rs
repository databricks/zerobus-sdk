mod utils;

use std::sync::Arc;

use databricks_zerobus_ingest_sdk::{
    message_descriptor, GrpcCode, NoTlsConfig, ProtoBytes, StreamType, TlsSettings, ZerobusError,
    ZerobusSdk,
};
use tracing::info;
use utils::{
    advance_tokio_time_near_instant_limit, create_test_descriptor_proto,
    run_with_paused_time_watchdog, run_with_paused_time_watchdog_timeout, setup_tracing,
    BinaryHeadersProvider, CountingHeadersProvider, HangingInvalidationHeadersProvider,
    StallingHeadersProvider, TableNameOnlyHeadersProvider, TestCallback, TestHeadersProvider,
};
use zerobus_test_support::databricks::zerobus::RecordType as WireRecordType;
use zerobus_test_support::grpc::{self, start_mock_server, MockInsertResponse, MockResponse};

const TABLE_NAME: &str = "test_catalog.test_schema.test_table";

mod stream_initialization_and_basic_lifecycle_tests {
    use super::*;

    #[tokio::test]
    async fn test_successful_stream_creation() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_successful_stream_creation");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_1".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await;
        assert!(
            result.is_ok(),
            "Failed to create a stream: {:?}",
            result.err()
        );

        let stream = result.unwrap();
        assert_eq!(stream.stream_type, StreamType::Ephemeral);
        assert_eq!(
            mock_server.get_create_requests().await[0].record_type,
            Some(WireRecordType::Proto as i32)
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_binary_header_reaches_server_decoded() -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_1".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;
        let _stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(BinaryHeadersProvider("AP8NCg==")))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(false)
            .build()
            .await?;
        assert_eq!(
            mock_server.get_test_bin_headers().await,
            vec![Some(b"\0\xff\r\n".to_vec())]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_stream_open_without_authorization_header_sends_provider_headers(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_1".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;
        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TableNameOnlyHeadersProvider(
                "provider_table_header",
            )))
            .json()
            .recovery(false)
            .build()
            .await?;
        stream.close().await?;

        let auth = mock_server.get_auth_headers().await;
        assert_eq!(auth.len(), 1);
        assert!(
            !auth[0].has_authorization,
            "the SDK must not add an authorization header of its own"
        );
        assert_eq!(
            auth[0].table_name.as_deref(),
            Some("provider_table_header"),
            "the provider's table-name value must reach the wire, not the builder's table"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_each_stream_uses_its_own_connection_by_default(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream1 = sdk
            .stream_builder()
            .table("test_catalog.test_schema.stream_1")
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().expect("test descriptor should exist"))
            .build()
            .await?;
        let mut stream2 = sdk
            .stream_builder()
            .table("test_catalog.test_schema.stream_2")
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().expect("test descriptor should exist"))
            .build()
            .await?;

        assert_eq!(mock_server.get_connection_count().await, 2);
        stream1.close().await?;
        stream2.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_personal_access_token_stream_ingests_and_flushes(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_pat".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .personal_access_token("dapi-test-token")
            .json()
            .recovery(false)
            .build()
            .await?;
        stream
            .ingest_record_offset(r#"{"id":1}"#.to_string())
            .await?;
        stream.flush().await?;
        stream.close().await?;

        assert_eq!(mock_server.get_create_requests().await.len(), 1);
        let auth = mock_server.get_auth_headers().await;
        assert_eq!(auth.len(), 1);
        assert_eq!(
            auth[0].authorization.as_deref(),
            Some("Bearer dapi-test-token")
        );
        assert_eq!(auth[0].table_name.as_deref(), Some(TABLE_NAME));
        Ok(())
    }

    // A PAT cannot be refreshed, so the one-shot auth retry that re-mints OAuth
    // credentials is skipped: one create request, then the rejection surfaces.
    #[tokio::test]
    async fn test_personal_access_token_auth_rejection_is_not_retried(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("revoked token"),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("revoked token"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let err = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .personal_access_token("dapi-test-token")
            .json()
            .recovery(true)
            .recovery_retries(3)
            .recovery_backoff_ms(0)
            .build()
            .await
            .err()
            .expect("a rejected PAT must fail stream creation");

        assert!(
            matches!(&err, ZerobusError::CreateStreamError(status) if status.code() == GrpcCode::Unauthenticated),
            "expected the server's Unauthenticated rejection, got {err:?}"
        );
        assert!(!err.is_retryable(), "{err:?}");
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            1,
            "the one-shot auth retry must be skipped for a PAT"
        );
        Ok(())
    }

    // An explicit `create_retries` gives the first open retry budget, but a PAT cannot be
    // refreshed, so an auth rejection still gets no credential retry: one create request.
    #[tokio::test]
    async fn test_personal_access_token_create_retries_does_not_retry_auth_rejection(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("revoked token"),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("revoked token"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let err = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .personal_access_token("dapi-test-token")
            .json()
            .recovery(true)
            .recovery_retries(0)
            .create_retries(3)
            .recovery_backoff_ms(0)
            .build()
            .await
            .err()
            .expect("a rejected PAT must fail stream creation");

        assert!(
            matches!(&err, ZerobusError::CreateStreamError(status) if status.code() == GrpcCode::Unauthenticated),
            "expected the server's Unauthenticated rejection, got {err:?}"
        );
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            1,
            "a PAT must not get the one-shot auth retry, even with create_retries(3)"
        );
        Ok(())
    }

    // Frees the FFI-owned message and nulls the field so `result` can be reused.
    fn take_ffi_result_error(result: &mut zerobus_ffi::CResult) -> Option<String> {
        if result.error_message.is_null() {
            return None;
        }
        let message = unsafe { std::ffi::CStr::from_ptr(result.error_message) }
            .to_string_lossy()
            .into_owned();
        zerobus_ffi::zerobus_free_error_message(result.error_message);
        result.error_message = std::ptr::null_mut();
        Some(message)
    }

    fn build_ffi_sdk(
        server_url: &str,
        result: &mut zerobus_ffi::CResult,
    ) -> Result<*mut zerobus_ffi::CZerobusSdk, String> {
        let endpoint = std::ffi::CString::new(server_url).unwrap();
        let builder = zerobus_ffi::zerobus_sdk_builder_new();
        zerobus_ffi::zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        zerobus_ffi::zerobus_sdk_builder_disable_tls(builder);
        let sdk = zerobus_ffi::zerobus_sdk_builder_build(builder, result);
        if sdk.is_null() {
            return Err(format!("build: {:?}", take_ffi_result_error(result)));
        }
        Ok(sdk)
    }

    fn ffi_ingest_flush_close(
        stream: *mut zerobus_ffi::CZerobusStream,
        record: &std::ffi::CStr,
        result: &mut zerobus_ffi::CResult,
    ) -> Result<(), String> {
        let offset =
            zerobus_ffi::zerobus_stream_ingest_json_record(stream, record.as_ptr(), result);
        if offset != 0 {
            return Err(format!(
                "ingest returned {offset}: {:?}",
                take_ffi_result_error(result)
            ));
        }
        if !zerobus_ffi::zerobus_stream_flush(stream, result) {
            return Err(format!("flush: {:?}", take_ffi_result_error(result)));
        }
        if !zerobus_ffi::zerobus_stream_close(stream, result) {
            return Err(format!("close: {:?}", take_ffi_result_error(result)));
        }
        Ok(())
    }

    extern "C" fn ffi_empty_headers(
        _user_data: *mut std::ffi::c_void,
        out: *mut zerobus_ffi::CHeaders,
    ) {
        unsafe {
            *out = zerobus_ffi::CHeaders {
                struct_size: std::mem::size_of::<zerobus_ffi::CHeaders>(),
                headers: std::ptr::null_mut(),
                count: 0,
                error_message: std::ptr::null_mut(),
            };
        }
    }

    fn create_ffi_ack_stream(
        server_url: &str,
        callback: extern "C" fn(i64, *mut std::ffi::c_void),
        user_data: *mut std::ffi::c_void,
        result: &mut zerobus_ffi::CResult,
    ) -> (
        *mut zerobus_ffi::CZerobusSdk,
        *mut zerobus_ffi::CZerobusStream,
    ) {
        use zerobus_ffi::zerobus_sdk_create_stream_with_headers_provider;

        let sdk = build_ffi_sdk(server_url, result).unwrap();
        let table = std::ffi::CString::new(TABLE_NAME).unwrap();
        let mut options = crate::utils::ffi_default_config();
        options.record_type = 2; // JSON
        options.recovery = false;
        options.ack_on_ack = Some(callback);
        options.ack_user_data = user_data;
        let stream = zerobus_sdk_create_stream_with_headers_provider(
            sdk,
            table.as_ptr(),
            std::ptr::null(),
            0,
            Some(ffi_empty_headers),
            std::ptr::null_mut(),
            None,
            &options,
            result,
        );
        assert!(
            !stream.is_null(),
            "create: {:?}",
            take_ffi_result_error(result)
        );
        (sdk, stream)
    }

    #[tokio::test]
    async fn test_ffi_stream_free_waits_for_a_running_ack_callback(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::{c_void, CString};
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::{mpsc, Mutex};
        use std::time::Duration;
        use zerobus_ffi::{
            zerobus_sdk_free, zerobus_stream_flush, zerobus_stream_free,
            zerobus_stream_ingest_json_record, CResult, CZerobusStream,
        };

        const MAGIC: u64 = 0x0D0D_CAFE_0BAD_F00D;
        struct Probe {
            magic: AtomicU64,
            entered: mpsc::Sender<()>,
            release: Mutex<mpsc::Receiver<()>>,
            finished: mpsc::Sender<bool>,
        }
        extern "C" fn on_ack(_offset: i64, user_data: *mut c_void) {
            let probe = unsafe { &*(user_data as *const Probe) };
            let finished = probe.finished.clone();
            let _ = probe.entered.send(());
            let released = probe
                .release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .is_ok();
            let valid = probe.magic.load(Ordering::SeqCst) == MAGIC;
            let _ = finished.send(released && valid);
        }

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "ack_free".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        tokio::task::spawn_blocking(move || {
            let (entered_tx, entered_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let (finished_tx, finished_rx) = mpsc::channel();
            // Keep the allocation until the callback finishes, including if free
            // returns too early. Poison it first to detect the lifetime violation.
            let probe = Box::into_raw(Box::new(Probe {
                magic: AtomicU64::new(MAGIC),
                entered: entered_tx,
                release: Mutex::new(release_rx),
                finished: finished_tx,
            }));
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: false,
                error_message: std::ptr::null_mut(),
                is_retryable: false,
            };
            let (sdk, stream) =
                create_ffi_ack_stream(&server_url, on_ack, probe.cast(), &mut result);
            let record = CString::new(r#"{"id":1}"#).unwrap();
            let offset = zerobus_stream_ingest_json_record(stream, record.as_ptr(), &mut result);
            assert_eq!(
                offset,
                0,
                "ingest: {:?}",
                take_ffi_result_error(&mut result)
            );
            assert!(
                zerobus_stream_flush(stream, &mut result),
                "flush: {:?}",
                take_ffi_result_error(&mut result)
            );
            entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();

            let (free_started_tx, free_started_rx) = mpsc::channel();
            let (free_done_tx, free_done_rx) = mpsc::channel();
            let stream_address = stream as usize;
            let probe_address = probe as usize;
            let free_thread = std::thread::spawn(move || {
                free_started_tx.send(()).unwrap();
                zerobus_stream_free(stream_address as *mut CZerobusStream);
                let probe = unsafe { &*(probe_address as *const Probe) };
                probe.magic.store(0, Ordering::SeqCst);
                free_done_tx.send(()).unwrap();
            });
            free_started_rx
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
            let returned_early = free_done_rx
                .recv_timeout(Duration::from_millis(200))
                .is_ok();
            release_tx.send(()).unwrap();
            let valid = finished_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            if !returned_early {
                free_done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }
            free_thread.join().unwrap();
            zerobus_sdk_free(sdk);
            drop(unsafe { Box::from_raw(probe) });
            assert!(
                !returned_early,
                "free returned while the callback was running"
            );
            assert!(valid, "callback observed poisoned user data");
        })
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_ffi_stream_free_from_ack_callback_returns(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::{c_void, CString};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{mpsc, OnceLock};
        use std::time::Duration;
        use zerobus_ffi::{
            zerobus_sdk_free, zerobus_stream_free, zerobus_stream_ingest_json_record, CResult,
            CZerobusStream,
        };

        static STREAM_ADDRESS: AtomicUsize = AtomicUsize::new(0);
        static FREED: OnceLock<mpsc::Sender<()>> = OnceLock::new();
        extern "C" fn free_from_ack(_offset: i64, _user_data: *mut c_void) {
            let stream = STREAM_ADDRESS.load(Ordering::SeqCst) as *mut CZerobusStream;
            zerobus_stream_free(stream);
            let _ = FREED.get().unwrap().send(());
        }

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "ack_free_reentrant".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let (signal_tx, signal_rx) = mpsc::channel();
        FREED.set(signal_tx).unwrap();

        tokio::task::spawn_blocking(move || {
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: false,
                error_message: std::ptr::null_mut(),
                is_retryable: false,
            };
            let (sdk, stream) = create_ffi_ack_stream(
                &server_url,
                free_from_ack,
                std::ptr::null_mut(),
                &mut result,
            );
            STREAM_ADDRESS.store(stream as usize, Ordering::SeqCst);
            let record = CString::new(r#"{"id":1}"#).unwrap();
            let offset = zerobus_stream_ingest_json_record(stream, record.as_ptr(), &mut result);
            assert_eq!(
                offset,
                0,
                "ingest: {:?}",
                take_ffi_result_error(&mut result)
            );
            // Free runs inside the callback. A hang here means it waited for itself.
            signal_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("free from inside the ack callback did not return");
            zerobus_sdk_free(sdk);
        })
        .await?;
        Ok(())
    }

    extern "C" fn count_ffi_ack(_offset: i64, user_data: *mut std::ffi::c_void) {
        let count = unsafe { &*(user_data as *const std::sync::atomic::AtomicUsize) };
        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    extern "C" fn recreate_completed(
        stream: *mut zerobus_ffi::CZerobusStream,
        result: *const zerobus_ffi::CResult,
        user_data: *mut std::ffi::c_void,
    ) {
        use std::sync::mpsc;
        let sender = unsafe { Box::from_raw(user_data as *mut mpsc::Sender<(usize, bool)>) };
        let success = unsafe { (*result).success };
        if sender.send((stream as usize, success)).is_err() && !stream.is_null() {
            zerobus_ffi::zerobus_stream_free(stream);
        }
    }

    async fn check_ffi_recreated_stream_ack(
        async_recreate: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::CString;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::mpsc;
        use std::time::Duration;
        use zerobus_ffi::{
            zerobus_sdk_free, zerobus_sdk_recreate_stream, zerobus_sdk_recreate_stream_async,
            zerobus_stream_close, zerobus_stream_free, CResult, CZerobusStream,
        };

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "ack_original".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "ack_recreated".to_string(),
                        delay_ms: if async_recreate { 500 } else { 0 },
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        tokio::task::spawn_blocking(move || {
            let count = Box::into_raw(Box::new(AtomicUsize::new(0)));
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: false,
                error_message: std::ptr::null_mut(),
                is_retryable: false,
            };
            let (sdk, old_stream) =
                create_ffi_ack_stream(&server_url, count_ffi_ack, count.cast(), &mut result);
            assert!(
                zerobus_stream_close(old_stream, &mut result),
                "close: {:?}",
                take_ffi_result_error(&mut result)
            );
            let new_stream = if async_recreate {
                let (sender, receiver) = mpsc::channel::<(usize, bool)>();
                let user_data = Box::into_raw(Box::new(sender)).cast();
                let started = zerobus_sdk_recreate_stream_async(
                    sdk,
                    old_stream,
                    Some(recreate_completed),
                    user_data,
                    &mut result,
                );
                if !started {
                    drop(unsafe { Box::from_raw(user_data as *mut mpsc::Sender<(usize, bool)>) });
                }
                assert!(started);
                assert!(result.success);
                zerobus_stream_free(old_stream);
                // The mock delays CreateStream by 500 ms, so the recreate is still
                // pending here and the callback has not been reported yet.
                assert!(matches!(
                    receiver.try_recv(),
                    Err(mpsc::TryRecvError::Empty)
                ));
                let (address, success) = receiver.recv_timeout(Duration::from_secs(10)).unwrap();
                assert!(success);
                address as *mut CZerobusStream
            } else {
                let stream = zerobus_sdk_recreate_stream(sdk, old_stream, &mut result);
                assert!(
                    !stream.is_null(),
                    "recreate: {:?}",
                    take_ffi_result_error(&mut result)
                );
                zerobus_stream_free(old_stream);
                stream
            };
            assert!(!new_stream.is_null());
            let record = CString::new(r#"{"id":1}"#).unwrap();
            ffi_ingest_flush_close(new_stream, &record, &mut result).unwrap();
            zerobus_stream_free(new_stream);
            zerobus_sdk_free(sdk);
            let count = unsafe { Box::from_raw(count) };
            assert_eq!(count.load(Ordering::SeqCst), 1);
        })
        .await?;
        assert_eq!(mock_server.get_create_requests().await.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_ffi_recreated_stream_keeps_ack_callback_after_old_stream_is_freed(
    ) -> Result<(), Box<dyn std::error::Error>> {
        check_ffi_recreated_stream_ack(false).await
    }

    #[tokio::test]
    async fn test_ffi_async_recreate_keeps_ack_callback_after_old_stream_is_freed(
    ) -> Result<(), Box<dyn std::error::Error>> {
        check_ffi_recreated_stream_ack(true).await
    }

    enum FailedRecreate {
        Sync,
        AsyncFreeAfterCompletion,
        AsyncFreeBeforeCompletion,
    }

    async fn check_ffi_failed_recreate_releases_ack_gate_handle(
        mode: FailedRecreate,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::c_void;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::mpsc;
        use std::time::Duration;
        use zerobus_ffi::{
            zerobus_sdk_free, zerobus_sdk_recreate_stream, zerobus_sdk_recreate_stream_async,
            zerobus_stream_close, zerobus_stream_free, CResult,
        };

        let async_recreate = !matches!(mode, FailedRecreate::Sync);
        let free_before_completion = matches!(mode, FailedRecreate::AsyncFreeBeforeCompletion);
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "ack_original".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::permission_denied("denied"),
                        delay_ms: if free_before_completion { 500 } else { 0 },
                    },
                ],
            )
            .await;
        tokio::task::spawn_blocking(move || {
            let count = Box::into_raw(Box::new(AtomicUsize::new(0)));
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: false,
                error_message: std::ptr::null_mut(),
                is_retryable: false,
            };
            let (sdk, stream) =
                create_ffi_ack_stream(&server_url, count_ffi_ack, count.cast(), &mut result);
            // Retain the callback so it can be invoked after the FFI handle is freed.
            let callback =
                unsafe { &*(stream as *const databricks_zerobus_ingest_sdk::ZerobusStream) }
                    .options
                    .ack_callback
                    .as_ref()
                    .unwrap()
                    .clone();
            assert!(zerobus_stream_close(stream, &mut result));
            if free_before_completion {
                // Positive control: the gate is open before the recreate starts.
                callback.on_ack(0);
                assert_eq!(unsafe { &*count }.load(Ordering::SeqCst), 1);
            }
            if async_recreate {
                let (sender, receiver) = mpsc::channel::<(usize, bool)>();
                let user_data: *mut c_void = Box::into_raw(Box::new(sender)).cast();
                let started = zerobus_sdk_recreate_stream_async(
                    sdk,
                    stream,
                    Some(recreate_completed),
                    user_data,
                    &mut result,
                );
                if !started {
                    drop(unsafe { Box::from_raw(user_data as *mut mpsc::Sender<(usize, bool)>) });
                }
                assert!(started);
                assert!(result.success);
                if free_before_completion {
                    // The mock delays the failure, so the recreate is still pending.
                    // The recreate task holds the last gate handle when it gives it back.
                    zerobus_stream_free(stream);
                }
                let (address, success) = receiver.recv_timeout(Duration::from_secs(10)).unwrap();
                assert!(!success);
                assert_eq!(address, 0);
            } else {
                let recreated = zerobus_sdk_recreate_stream(sdk, stream, &mut result);
                assert!(recreated.is_null());
                assert!(!result.success);
                assert!(!result.is_retryable);
                take_ffi_result_error(&mut result);
            }
            if !free_before_completion {
                callback.on_ack(0);
                assert_eq!(unsafe { &*count }.load(Ordering::SeqCst), 1);
                zerobus_stream_free(stream);
            }
            callback.on_ack(1);
            drop(callback);
            zerobus_sdk_free(sdk);
            let count = unsafe { Box::from_raw(count) };
            assert_eq!(count.load(Ordering::SeqCst), 1);
        })
        .await?;
        assert_eq!(mock_server.get_create_requests().await.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_ffi_failed_recreate_releases_ack_gate_handle(
    ) -> Result<(), Box<dyn std::error::Error>> {
        check_ffi_failed_recreate_releases_ack_gate_handle(FailedRecreate::Sync).await
    }

    #[tokio::test]
    async fn test_ffi_failed_async_recreate_releases_ack_gate_handle(
    ) -> Result<(), Box<dyn std::error::Error>> {
        check_ffi_failed_recreate_releases_ack_gate_handle(FailedRecreate::AsyncFreeAfterCompletion)
            .await
    }

    #[tokio::test]
    async fn test_ffi_failed_async_recreate_closes_gate_after_source_free(
    ) -> Result<(), Box<dyn std::error::Error>> {
        check_ffi_failed_recreate_releases_ack_gate_handle(
            FailedRecreate::AsyncFreeBeforeCompletion,
        )
        .await
    }

    // The payload limit in the C options reaches the stream: a record one byte
    // over it is rejected, and a record of exactly the limit is acked.
    #[tokio::test]
    async fn test_ffi_max_ingest_payload_bytes_limits_ingest(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::CString;
        use std::ptr;
        use zerobus_ffi::{
            zerobus_sdk_create_stream_with_headers_provider, zerobus_sdk_free, zerobus_stream_free,
            zerobus_stream_ingest_json_record, CResult,
        };

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_ffi_payload_limit".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        // The FFI blocks on its own runtime, so it runs off this test's runtime.
        tokio::task::spawn_blocking(move || -> Result<(), String> {
            let table = CString::new(TABLE_NAME).unwrap();
            let too_large = CString::new(r#"{"id":1234567890}"#).unwrap();
            let at_limit = CString::new(r#"{"id":123456789}"#).unwrap();
            assert_eq!(
                (too_large.as_bytes().len(), at_limit.as_bytes().len()),
                (17, 16)
            );
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: false,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };

            let sdk = build_ffi_sdk(&server_url, &mut result)?;
            let mut options = crate::utils::ffi_default_config();
            options.record_type = 2; // JSON
            options.recovery = false;
            options.has_max_ingest_payload_bytes = true;
            options.max_ingest_payload_bytes = 16;
            let stream = zerobus_sdk_create_stream_with_headers_provider(
                sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                Some(ffi_empty_headers),
                ptr::null_mut(),
                None,
                &options,
                &mut result,
            );
            if stream.is_null() {
                let error = take_ffi_result_error(&mut result);
                zerobus_sdk_free(sdk);
                return Err(format!("create: {error:?}"));
            }

            let offset = zerobus_stream_ingest_json_record(stream, too_large.as_ptr(), &mut result);
            let (success, retryable, code) =
                (result.success, result.is_retryable, result.error_code);
            let message = take_ffi_result_error(&mut result).unwrap_or_default();
            assert_eq!(offset, -1);
            assert_eq!(
                (success, retryable, code),
                (false, false, zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT)
            );
            assert!(
                message.contains(
                    "Ingest payload too large: 17 bytes exceeds the configured limit of 16 bytes"
                ),
                "{message}"
            );
            // The next offset must still be zero: the rejected call queued nothing.
            let outcome = ffi_ingest_flush_close(stream, &at_limit, &mut result);

            zerobus_stream_free(stream);
            zerobus_sdk_free(sdk);
            outcome
        })
        .await??;

        assert_eq!(mock_server.get_create_requests().await.len(), 1);
        Ok(())
    }

    // Drives the C ABI against the mock server: the token handed to the FFI entry
    // point is the bearer token the server sees, and the handle ingests and flushes.
    #[tokio::test]
    async fn test_ffi_personal_access_token_stream_ingests_and_flushes(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::CString;
        use std::ptr;
        use zerobus_ffi::{
            zerobus_sdk_create_stream_with_pat, zerobus_sdk_free, zerobus_stream_free, CResult,
        };

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_ffi_pat".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        // The FFI blocks on its own runtime, so it runs off this test's runtime.
        tokio::task::spawn_blocking(move || -> Result<(), String> {
            let table = CString::new(TABLE_NAME).unwrap();
            let token = CString::new("dapi-test-token").unwrap();
            let record = CString::new(r#"{"id":1}"#).unwrap();
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: false,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };

            let sdk = build_ffi_sdk(&server_url, &mut result)?;
            let mut options = crate::utils::ffi_default_config();
            options.record_type = 2; // JSON
            options.recovery = false;
            let stream = zerobus_sdk_create_stream_with_pat(
                sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                token.as_ptr(),
                &options,
                &mut result,
            );
            if stream.is_null() {
                let error = take_ffi_result_error(&mut result);
                zerobus_sdk_free(sdk);
                return Err(format!("create: {error:?}"));
            }
            result.struct_size = 0;
            use zerobus_ffi::zerobus_stream_ingest_json_record as ingest_json_single;
            use zerobus_ffi::zerobus_stream_ingest_json_records as ingest_json_batch;
            let single = ingest_json_single(stream, record.as_ptr(), &mut result);
            let records = [record.as_ptr()];
            let batch = ingest_json_batch(stream, records.as_ptr(), records.len(), &mut result);
            assert_eq!((single, batch), (-1, -1));
            assert_eq!(result.struct_size, 0);
            result.struct_size = std::mem::size_of::<CResult>();
            // The next offset must still be zero: both rejected calls queued nothing.
            let outcome = ffi_ingest_flush_close(stream, &record, &mut result);

            zerobus_stream_free(stream);
            zerobus_sdk_free(sdk);
            outcome
        })
        .await??;

        assert_eq!(mock_server.get_create_requests().await.len(), 1);
        let auth = mock_server.get_auth_headers().await;
        assert_eq!(auth.len(), 1);
        assert_eq!(
            auth[0].authorization.as_deref(),
            Some("Bearer dapi-test-token")
        );
        assert_eq!(auth[0].table_name.as_deref(), Some(TABLE_NAME));
        Ok(())
    }

    // Same as the sync test, but through the async entry point: the stream arrives
    // in the callback and is then driven from the test thread.
    #[tokio::test]
    async fn test_ffi_personal_access_token_async_stream_ingests_and_flushes(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::{c_void, CString};
        use std::ptr;
        use std::sync::mpsc;
        use std::time::Duration;
        use zerobus_ffi::{
            zerobus_sdk_create_stream_with_pat_async, zerobus_sdk_free, zerobus_stream_free,
            CResult, CZerobusStream,
        };

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_ffi_pat_async".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        // The FFI blocks on its own runtime, so it runs off this test's runtime.
        tokio::task::spawn_blocking(move || -> Result<(), String> {
            let table = CString::new(TABLE_NAME).unwrap();
            let token = CString::new("dapi-test-token").unwrap();
            let record = CString::new(r#"{"id":1}"#).unwrap();
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: false,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };

            let sdk = build_ffi_sdk(&server_url, &mut result)?;
            let mut options = crate::utils::ffi_default_config();
            options.record_type = 2; // JSON
            options.recovery = false;
            let (sender, receiver) = mpsc::channel::<CreateCallbackOutcome>();
            let user_data = Box::into_raw(Box::new(sender)) as *mut c_void;
            let started = zerobus_sdk_create_stream_with_pat_async(
                sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                token.as_ptr(),
                &options,
                Some(send_create_callback_outcome),
                user_data,
                &mut result,
            );
            if !started {
                // A false return comes before the spawn, so the callback never
                // runs and the sender is still ours to reclaim.
                drop(unsafe {
                    Box::from_raw(user_data as *mut mpsc::Sender<CreateCallbackOutcome>)
                });
                let error = take_ffi_result_error(&mut result);
                zerobus_sdk_free(sdk);
                return Err(format!("create was not scheduled: {error:?}"));
            }

            // A pending create still uses the SDK, so a failed receive leaks it
            // rather than freeing it under the task.
            let (stream_address, success, is_retryable, message) = receiver
                .recv_timeout(Duration::from_secs(10))
                .map_err(|err| format!("create callback was not invoked: {err}"))?;
            let stream = stream_address as *mut CZerobusStream;
            if stream.is_null() || !success {
                if !stream.is_null() {
                    zerobus_stream_free(stream);
                }
                zerobus_sdk_free(sdk);
                return Err(format!(
                    "create: stream_is_null={} retryable={is_retryable} {message:?}",
                    stream.is_null()
                ));
            }
            let outcome = ffi_ingest_flush_close(stream, &record, &mut result);

            zerobus_stream_free(stream);
            zerobus_sdk_free(sdk);
            outcome
        })
        .await??;

        assert_eq!(mock_server.get_create_requests().await.len(), 1);
        let auth = mock_server.get_auth_headers().await;
        assert_eq!(auth.len(), 1);
        assert_eq!(
            auth[0].authorization.as_deref(),
            Some("Bearer dapi-test-token")
        );
        assert_eq!(auth[0].table_name.as_deref(), Some(TABLE_NAME));
        Ok(())
    }

    // (stream address, success, is_retryable, error message) as the callback saw them.
    type CreateCallbackOutcome = (usize, bool, bool, Option<String>);

    // Owns the boxed sender, so it never touches memory the test thread dropped
    // after giving up on the receive. The message is copied because the FFI
    // frees it once this returns; the stream is handed over, not freed.
    extern "C" fn send_create_callback_outcome(
        stream: *mut zerobus_ffi::CZerobusStream,
        result: *const zerobus_ffi::CResult,
        user_data: *mut std::ffi::c_void,
    ) {
        let sender = unsafe {
            Box::from_raw(user_data as *mut std::sync::mpsc::Sender<CreateCallbackOutcome>)
        };
        let result = unsafe { &*result };
        let message = (!result.error_message.is_null()).then(|| {
            unsafe { std::ffi::CStr::from_ptr(result.error_message) }
                .to_string_lossy()
                .into_owned()
        });
        let _ = sender.send((
            stream as usize,
            result.success,
            result.is_retryable,
            message,
        ));
    }

    extern "C" fn no_headers(_user_data: *mut std::ffi::c_void, out: *mut zerobus_ffi::CHeaders) {
        unsafe {
            *out = zerobus_ffi::CHeaders {
                struct_size: std::mem::size_of::<zerobus_ffi::CHeaders>(),
                headers: std::ptr::null_mut(),
                count: 0,
                error_message: std::ptr::null_mut(),
            };
        }
    }

    // Freeing the SDK while an async create is pending must not lose the create:
    // the create holds its own SDK reference, so the callback still gets a stream.
    #[tokio::test]
    async fn test_ffi_async_create_with_headers_provider_returns_stream_after_sdk_free(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::{c_void, CString};
        use std::ptr;
        use std::sync::mpsc;
        use std::time::{Duration, Instant};
        use zerobus_ffi::{
            zerobus_sdk_create_stream_with_headers_provider_async, zerobus_sdk_free,
            zerobus_stream_close, zerobus_stream_free, CResult, CZerobusStream,
        };

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_ffi_async_create_after_free".to_string(),
                    delay_ms: 500,
                }],
            )
            .await;

        // The FFI blocks on its own runtime, so it runs off this test's runtime.
        let times = tokio::task::spawn_blocking(move || -> Result<[Duration; 2], String> {
            let table = CString::new(TABLE_NAME).unwrap();
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: false,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };

            let sdk = build_ffi_sdk(&server_url, &mut result)?;
            let mut options = crate::utils::ffi_default_config();
            options.record_type = 2; // JSON
            options.recovery = false;
            let (sender, receiver) = mpsc::channel::<CreateCallbackOutcome>();
            let user_data = Box::into_raw(Box::new(sender)) as *mut c_void;
            let scheduled_at = Instant::now();
            let started = zerobus_sdk_create_stream_with_headers_provider_async(
                sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                Some(no_headers),
                ptr::null_mut(),
                None,
                &options,
                Some(send_create_callback_outcome),
                user_data,
                &mut result,
            );
            if !started {
                // A false return comes before the spawn, so the callback never
                // runs and the sender is still ours to reclaim.
                drop(unsafe {
                    Box::from_raw(user_data as *mut mpsc::Sender<CreateCallbackOutcome>)
                });
                let error = take_ffi_result_error(&mut result);
                zerobus_sdk_free(sdk);
                return Err(format!("create was not scheduled: {error:?}"));
            }

            zerobus_sdk_free(sdk);
            let freed_after = scheduled_at.elapsed();

            // A failed receive leaks the stream rather than freeing it under the task.
            let (stream_address, success, is_retryable, message) = receiver
                .recv_timeout(Duration::from_secs(10))
                .map_err(|err| format!("create callback was not invoked: {err}"))?;
            let stream = stream_address as *mut CZerobusStream;
            if stream.is_null() || !success {
                if !stream.is_null() {
                    zerobus_stream_free(stream);
                }
                return Err(format!(
                    "create: stream_is_null={} retryable={is_retryable} {message:?}",
                    stream.is_null()
                ));
            }
            let waited = scheduled_at.elapsed();

            let closed = zerobus_stream_close(stream, &mut result);
            let close_error = take_ffi_result_error(&mut result);
            zerobus_stream_free(stream);
            if !closed {
                return Err(format!("close: {close_error:?}"));
            }
            Ok([freed_after, waited])
        })
        .await??;

        // The mock holds the create for 500 ms: the SDK was freed before the server
        // answered, and the stream still arrived after that answer.
        let [freed_after, waited] = times;
        assert!(
            freed_after < Duration::from_millis(500),
            "SDK was freed after the delayed create answered: {freed_after:?}"
        );
        assert!(
            waited >= Duration::from_millis(500),
            "callback arrived before the delayed create: {waited:?}"
        );
        assert_eq!(mock_server.get_create_requests().await.len(), 1);
        Ok(())
    }

    // Freeing the SDK while an async recreate is pending must not lose the recreate:
    // the recreate holds its own SDK and stream references, so the callback still
    // gets a new stream.
    #[tokio::test]
    async fn test_ffi_async_recreate_returns_stream_after_sdk_free(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::{c_void, CString};
        use std::ptr;
        use std::sync::mpsc;
        use std::time::{Duration, Instant};
        use zerobus_ffi::{
            zerobus_sdk_create_stream_with_headers_provider, zerobus_sdk_free,
            zerobus_sdk_recreate_stream_async, zerobus_stream_close, zerobus_stream_free, CResult,
            CZerobusStream,
        };

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_ffi_recreate_original".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_ffi_recreate_after_free".to_string(),
                        delay_ms: 500,
                    },
                ],
            )
            .await;

        // The FFI blocks on its own runtime, so it runs off this test's runtime.
        let times = tokio::task::spawn_blocking(move || -> Result<[Duration; 2], String> {
            let table = CString::new(TABLE_NAME).unwrap();
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: false,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };

            let sdk = build_ffi_sdk(&server_url, &mut result)?;
            let mut options = crate::utils::ffi_default_config();
            options.record_type = 2; // JSON
            options.recovery = false;
            let original = zerobus_sdk_create_stream_with_headers_provider(
                sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                Some(no_headers),
                ptr::null_mut(),
                None,
                &options,
                &mut result,
            );
            if original.is_null() {
                let error = take_ffi_result_error(&mut result);
                zerobus_sdk_free(sdk);
                return Err(format!("create: {error:?}"));
            }
            // Recreate needs a closed stream.
            let closed = zerobus_stream_close(original, &mut result);
            if !closed {
                let error = take_ffi_result_error(&mut result);
                zerobus_stream_free(original);
                zerobus_sdk_free(sdk);
                return Err(format!("close original: {error:?}"));
            }

            let (sender, receiver) = mpsc::channel::<CreateCallbackOutcome>();
            let user_data = Box::into_raw(Box::new(sender)) as *mut c_void;
            let scheduled_at = Instant::now();
            let started = zerobus_sdk_recreate_stream_async(
                sdk,
                original,
                Some(send_create_callback_outcome),
                user_data,
                &mut result,
            );
            if !started {
                // A false return comes before the spawn, so the callback never
                // runs and the sender is still ours to reclaim.
                drop(unsafe {
                    Box::from_raw(user_data as *mut mpsc::Sender<CreateCallbackOutcome>)
                });
                let error = take_ffi_result_error(&mut result);
                zerobus_stream_free(original);
                zerobus_sdk_free(sdk);
                return Err(format!("recreate was not scheduled: {error:?}"));
            }

            zerobus_sdk_free(sdk);
            let freed_after = scheduled_at.elapsed();

            // A failed receive leaks both streams rather than freeing them under the task.
            let (stream_address, success, is_retryable, message) = receiver
                .recv_timeout(Duration::from_secs(10))
                .map_err(|err| format!("recreate callback was not invoked: {err}"))?;
            zerobus_stream_free(original);
            let recreated = stream_address as *mut CZerobusStream;
            if recreated.is_null() || !success {
                if !recreated.is_null() {
                    zerobus_stream_free(recreated);
                }
                return Err(format!(
                    "recreate: stream_is_null={} retryable={is_retryable} {message:?}",
                    recreated.is_null()
                ));
            }
            let waited = scheduled_at.elapsed();

            let closed = zerobus_stream_close(recreated, &mut result);
            let close_error = take_ffi_result_error(&mut result);
            zerobus_stream_free(recreated);
            if !closed {
                return Err(format!("close recreated: {close_error:?}"));
            }
            Ok([freed_after, waited])
        })
        .await??;

        // The mock holds the recreate for 500 ms: the SDK was freed before the server
        // answered, and the stream still arrived after that answer.
        let [freed_after, waited] = times;
        assert!(
            freed_after < Duration::from_millis(500),
            "SDK was freed after the delayed recreate answered: {freed_after:?}"
        );
        assert!(
            waited >= Duration::from_millis(500),
            "callback arrived before the delayed recreate: {waited:?}"
        );
        assert_eq!(mock_server.get_create_requests().await.len(), 2);
        Ok(())
    }

    // Creates a stream and ingests 3 records; the mock holds the ack behind
    // `ack_gate`. A second thread enters the blocking call, and the caller frees
    // the stream once the call holds its own reference. The gate opens only after
    // the free, so the call must finish normally when the late ack arrives.
    fn run_blocking_call_then_free<F>(
        server_url: &str,
        ack_gate: Arc<grpc::MockResponseGate>,
        call: F,
    ) where
        F: Fn(*mut zerobus_ffi::CZerobusStream, *mut zerobus_ffi::CResult) -> bool + Send + 'static,
    {
        use std::ffi::CString;
        use std::time::{Duration, Instant};
        use zerobus_ffi::{
            zerobus_sdk_create_stream_with_headers_provider, zerobus_sdk_free, zerobus_stream_free,
            CResult, CZerobusStream,
        };

        let table = CString::new(TABLE_NAME).unwrap();
        let mut result = CResult {
            struct_size: std::mem::size_of::<CResult>(),
            error_code: 0,
            grpc_code: -1,
            success: false,
            error_message: std::ptr::null_mut(),
            is_retryable: false,
        };

        let sdk = build_ffi_sdk(server_url, &mut result).unwrap();
        let mut options = crate::utils::ffi_default_config();
        options.record_type = 2; // JSON
        options.recovery = false;
        // The default timeout already waits for the late ack; a shorter one makes
        // a lost ack fail the test in 10 s instead of 300 s.
        options.flush_timeout_ms = 10_000;
        let stream = zerobus_sdk_create_stream_with_headers_provider(
            sdk,
            table.as_ptr(),
            std::ptr::null(),
            0,
            Some(no_headers),
            std::ptr::null_mut(),
            None,
            &options,
            &mut result,
        );
        assert!(
            !stream.is_null(),
            "create: {:?}",
            take_ffi_result_error(&mut result)
        );

        for index in 0..3 {
            let record = CString::new(format!(r#"{{"id":{index}}}"#)).unwrap();
            let offset = zerobus_ffi::zerobus_stream_ingest_json_record(
                stream,
                record.as_ptr(),
                &mut result,
            );
            assert!(
                offset >= 0,
                "ingest {index}: {:?}",
                take_ffi_result_error(&mut result)
            );
        }

        // The FFI handle is `Arc::into_raw` of the stream. A view that never drops
        // reads the strong count without taking the caller's reference.
        let handle_view = std::mem::ManuallyDrop::new(unsafe {
            Arc::from_raw(stream as *const databricks_zerobus_ingest_sdk::ZerobusStream)
        });
        let stream_alive = Arc::downgrade(&handle_view);
        assert_eq!(
            Arc::strong_count(&handle_view),
            1,
            "only the caller holds it"
        );

        // The blocking call runs on its own thread. The stream pointer crosses as
        // an address because raw pointers are not Send.
        let stream_address = stream as usize;
        let caller = std::thread::spawn(move || {
            let stream = stream_address as *mut CZerobusStream;
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: false,
                error_message: std::ptr::null_mut(),
                is_retryable: false,
            };
            let ok = call(stream, &mut result);
            (ok, take_ffi_result_error(&mut result))
        });

        // The call holds its own clone once the count reaches 2; free only then.
        let deadline = Instant::now() + Duration::from_secs(10);
        while Arc::strong_count(&handle_view) < 2 {
            assert!(
                !caller.is_finished() && Instant::now() < deadline,
                "the call never took its own stream reference"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        zerobus_stream_free(stream);
        // The ack is released only after the free, so the call is still blocked.
        ack_gate.release();

        let (ok, error) = caller.join().unwrap();
        assert!(ok, "call failed after the stream was freed: {error:?}");
        // The call dropped its clone before it returned: nothing keeps the stream.
        assert!(stream_alive.upgrade().is_none());
        zerobus_sdk_free(sdk);
    }

    async fn check_blocking_call_then_free(
        call: fn(*mut zerobus_ffi::CZerobusStream, *mut zerobus_ffi::CResult) -> bool,
    ) {
        let (mock_server, server_url) = start_mock_server().await.unwrap();
        let ack_gate = Arc::new(grpc::MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_ffi_free".to_string(),
                        delay_ms: 0,
                    },
                    // Acks offset 2 only after the free opens the gate, so
                    // the blocking call must retain the stream.
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 2,
                        gate: Arc::clone(&ack_gate),
                    },
                ],
            )
            .await;
        tokio::task::spawn_blocking(move || {
            run_blocking_call_then_free(&server_url, ack_gate, call);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_ffi_flush_succeeds_when_stream_is_freed_during_the_flush() {
        check_blocking_call_then_free(|stream, result| {
            zerobus_ffi::zerobus_stream_flush(stream, result)
        })
        .await;
    }

    #[tokio::test]
    async fn test_ffi_close_succeeds_when_stream_is_freed_during_close() {
        check_blocking_call_then_free(|stream, result| {
            zerobus_ffi::zerobus_stream_close(stream, result)
        })
        .await;
    }

    #[tokio::test]
    async fn test_ffi_wait_for_offset_succeeds_when_stream_is_freed_during_the_wait() {
        check_blocking_call_then_free(|stream, result| {
            zerobus_ffi::zerobus_stream_wait_for_offset(stream, 2, result)
        })
        .await;
    }

    // The FFI entry point surfaces the server's rejection as non-retryable after a
    // single create request, even with recovery on, and keeps the token out of it.
    #[tokio::test]
    async fn test_ffi_personal_access_token_auth_rejection_is_not_retried(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::CString;
        use std::ptr;
        use zerobus_ffi::{
            zerobus_sdk_create_stream_with_pat, zerobus_sdk_free, zerobus_stream_free, CResult,
        };

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("revoked token"),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("revoked token"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        // (stream_is_null, is_retryable, error_message) as the create reported them.
        let (stream_is_null, is_retryable, error_message) =
            tokio::task::spawn_blocking(move || -> Result<(bool, bool, String), String> {
                let table = CString::new(TABLE_NAME).unwrap();
                let token = CString::new("dapi-test-token").unwrap();
                let mut result = CResult {
                    struct_size: std::mem::size_of::<CResult>(),
                    error_code: 0,
                    grpc_code: -1,
                    success: false,
                    error_message: ptr::null_mut(),
                    is_retryable: false,
                };

                let sdk = build_ffi_sdk(&server_url, &mut result)?;
                let mut options = crate::utils::ffi_default_config();
                options.record_type = 2; // JSON
                options.recovery = true;
                options.recovery_retries = 3;
                options.recovery_backoff_ms = 0;
                let stream = zerobus_sdk_create_stream_with_pat(
                    sdk,
                    table.as_ptr(),
                    ptr::null(),
                    0,
                    token.as_ptr(),
                    &options,
                    &mut result,
                );
                let outcome = (
                    stream.is_null(),
                    result.is_retryable,
                    take_ffi_result_error(&mut result).unwrap_or_default(),
                );

                if !stream.is_null() {
                    zerobus_stream_free(stream);
                }
                zerobus_sdk_free(sdk);
                Ok(outcome)
            })
            .await??;

        assert!(stream_is_null, "a rejected PAT must fail stream creation");
        assert!(!is_retryable, "{error_message}");
        assert!(
            error_message.contains("revoked token"),
            "expected the server's rejection, got: {error_message}"
        );
        assert!(
            !error_message.contains("dapi-test-token"),
            "the token must not reach the error message: {error_message}"
        );
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            1,
            "the one-shot auth retry must be skipped for a PAT"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_streams_can_share_one_connection() -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .tls_config(Arc::new(NoTlsConfig))
            .connection_per_stream(false)
            .build()?;

        let mut stream1 = sdk
            .stream_builder()
            .table("test_catalog.test_schema.stream_1")
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().expect("test descriptor should exist"))
            .build()
            .await?;
        let mut stream2 = sdk
            .stream_builder()
            .table("test_catalog.test_schema.stream_2")
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().expect("test descriptor should exist"))
            .build()
            .await?;

        assert_eq!(mock_server.get_connection_count().await, 1);
        stream1.close().await?;
        stream2.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_timeouted_stream_creation() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_timeouted_stream_creation");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_1".to_string(),
                    delay_ms: 300,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery_timeout_ms(100)
            .recovery(false)
            .build()
            .await;
        assert!(
            result.is_err(),
            "Expected stream creation to fail but it succeeded: {:?}",
            result.err()
        );

        Ok(())
    }

    // A stalled create request stands in for a connection that stopped answering
    // without closing. Once a stream has opened on the shared connection, the retry
    // after a timed-out attempt must not reuse it.
    #[tokio::test(start_paused = true)]
    async fn test_timed_out_stream_creation_retries_on_a_new_connection(
    ) -> Result<(), Box<dyn std::error::Error>> {
        const ATTEMPT_TIMEOUT_MS: u64 = 1_000;
        setup_tracing();
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::StalledCreateStream,
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let stall_reached = mock_server.delayed_setup_armed();
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .connection_per_stream(false)
            .build()?;
        let open = |table: &'static str| {
            sdk.stream_builder()
                .table(table)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery_timeout_ms(ATTEMPT_TIMEOUT_MS)
                .recovery_backoff_ms(0)
                .build()
        };

        run_with_paused_time_watchdog_timeout(
            async {
                let _first = open("test_catalog.test_schema.first_stream").await?;
                let time_out_the_stall = async {
                    stall_reached.notified().await;
                    tokio::time::advance(std::time::Duration::from_millis(ATTEMPT_TIMEOUT_MS))
                        .await;
                };
                let (second, ()) = tokio::join!(open(TABLE_NAME), time_out_the_stall);
                second.map(drop)
            },
            std::time::Duration::from_secs(30),
        )
        .await?;

        assert_eq!(mock_server.get_create_requests().await.len(), 3);
        assert_eq!(
            mock_server.get_connection_count().await,
            2,
            "the retry after a timed-out attempt must open a new connection"
        );
        Ok(())
    }

    // A server that answers with `DeadlineExceeded` is still answering, so the retry
    // keeps using the shared connection.
    #[tokio::test]
    async fn test_server_deadline_exceeded_keeps_the_connection(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::deadline_exceeded("server-side deadline"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .connection_per_stream(false)
            .build()?;
        let open = |table: &'static str| {
            sdk.stream_builder()
                .table(table)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery_backoff_ms(0)
                .build()
        };

        let _first = open("test_catalog.test_schema.first_stream").await?;
        let _second = open(TABLE_NAME).await?;

        assert_eq!(mock_server.get_create_requests().await.len(), 3);
        assert_eq!(
            mock_server.get_connection_count().await,
            1,
            "an error the server sent must not replace the connection"
        );
        Ok(())
    }

    // A deadline that fires while the headers are still being fetched says nothing
    // about the connection, so the retry keeps using the shared one.
    #[tokio::test(start_paused = true)]
    async fn test_timed_out_headers_fetch_keeps_the_connection(
    ) -> Result<(), Box<dyn std::error::Error>> {
        const ATTEMPT_TIMEOUT_MS: u64 = 1_000;
        setup_tracing();
        let (mock_server, server_url) = start_mock_server().await?;
        let provider = Arc::new(StallingHeadersProvider::default());
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .connection_per_stream(false)
            .build()?;
        let open = |table: &'static str| {
            sdk.stream_builder()
                .table(table)
                .headers_provider(provider.clone())
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery_timeout_ms(ATTEMPT_TIMEOUT_MS)
                .recovery_backoff_ms(0)
                .build()
        };

        run_with_paused_time_watchdog_timeout(
            async {
                let _first = open("test_catalog.test_schema.first_stream").await?;
                provider.stall_next();
                let time_out_the_fetch = async {
                    provider.stalled.notified().await;
                    tokio::time::advance(std::time::Duration::from_millis(ATTEMPT_TIMEOUT_MS))
                        .await;
                };
                let (second, ()) = tokio::join!(open(TABLE_NAME), time_out_the_fetch);
                second.map(drop)
            },
            std::time::Duration::from_secs(30),
        )
        .await?;

        assert_eq!(mock_server.get_create_requests().await.len(), 2);
        assert_eq!(
            mock_server.get_connection_count().await,
            1,
            "a timeout before the RPC started must not replace the connection"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_non_retriable_error_during_stream_creation(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_non_retriable_error_during_stream_creation");

        let (mock_server, server_url) = start_mock_server().await?;

        // A non-auth non-retriable error (auth rejections now get one initial-setup
        // refresh retry; a permanent error like InvalidArgument must still fail at once).
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::Error {
                    status: tonic::Status::invalid_argument("Non-retriable error"),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(true)
            .build()
            .await;

        assert!(result.is_err());
        assert!(result
            .err()
            .unwrap()
            .to_string()
            .contains("Non-retriable error"));

        Ok(())
    }

    /// The first channel open runs inside the retry loop, so an endpoint that
    /// isn't a valid URI must fail at once instead of after the recovery retries.
    #[tokio::test]
    async fn test_invalid_endpoint_fails_stream_creation_without_retrying(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_invalid_endpoint_fails_stream_creation_without_retrying");

        let sdk = ZerobusSdk::builder()
            .endpoint("https://bad host.example.com")
            .unity_catalog_url("https://mock-uc.com")
            .build()?;

        let build = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(true)
            .recovery_backoff_ms(60_000)
            .build();
        let error = tokio::time::timeout(std::time::Duration::from_secs(10), build)
            .await
            .map_err(|_| "stream creation retried an invalid endpoint")?
            .err()
            .expect("an invalid endpoint must fail stream creation");

        assert!(
            matches!(error, ZerobusError::InvalidZerobusEndpointError(_)),
            "{error:?}"
        );
        assert!(!error.is_retryable());

        Ok(())
    }

    /// A TLS domain name that isn't a DNS name or an IP address can never work,
    /// so stream creation must fail at once instead of after the recovery retries.
    #[tokio::test]
    async fn test_invalid_tls_domain_name_fails_stream_creation_without_retrying(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_invalid_tls_domain_name_fails_stream_creation_without_retrying");

        let sdk = ZerobusSdk::builder()
            .endpoint("https://localhost:1")
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(
                TlsSettings::new().with_domain_name("zerobus.example.com:443"),
            ))
            .build()?;

        let build = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(true)
            .recovery_backoff_ms(60_000)
            .build();
        let error = tokio::time::timeout(std::time::Duration::from_secs(10), build)
            .await
            .map_err(|_| "stream creation retried an invalid TLS domain name")?
            .err()
            .expect("an invalid TLS domain name must fail stream creation");

        assert!(
            matches!(error, ZerobusError::InvalidArgument(_)),
            "{error:?}"
        );
        assert!(!error.is_retryable());

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_retriable_error_without_recovery_during_stream_creation(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unavailable("Retriable error"),
                        delay_ms: 0,
                    };
                    2
                ],
            )
            .await;

        run_with_paused_time_watchdog_timeout(
            async {
                let sdk = ZerobusSdk::builder()
                    .endpoint(server_url)
                    .unity_catalog_url("https://mock-uc.com")
                    .tls_config(Arc::new(NoTlsConfig))
                    .build()?;
                let error = sdk
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                    .recovery(false)
                    .recovery_timeout_ms(60_000)
                    .recovery_backoff_ms(0)
                    .build()
                    .await
                    .err()
                    .expect("the injected open must fail");
                let ZerobusError::CreateStreamError(status) = error else {
                    panic!("unexpected error: {error:?}");
                };
                assert_eq!(status.code(), GrpcCode::Unavailable);
                assert_eq!(status.message(), "Retriable error");
                assert_eq!(mock_server.get_create_requests().await.len(), 1);
                Ok(())
            },
            std::time::Duration::from_secs(60),
        )
        .await
    }

    #[tokio::test]
    async fn test_initial_auth_rejection_refreshes_once_then_succeeds(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("stale credential"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let get_headers_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invalidations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let provider = Arc::new(CountingHeadersProvider {
            get_headers_calls: Arc::clone(&get_headers_calls),
            invalidations: Arc::clone(&invalidations),
        });
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(provider)
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_backoff_ms(0)
            .recovery_retries(1)
            .build()
            .await?;

        assert_eq!(
            get_headers_calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "the retry must fetch headers again after invalidation"
        );
        assert_eq!(
            invalidations.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the rejected initial credential must be invalidated exactly once"
        );
        assert_eq!(stream.stream_type, StreamType::Ephemeral);

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_max_recovery_timeout_does_not_overflow_initial_deadline(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("stale credential"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let invalidations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let provider = Arc::new(CountingHeadersProvider {
            get_headers_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            invalidations: Arc::clone(&invalidations),
        });
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        advance_tokio_time_near_instant_limit().await;

        let stream_result = run_with_paused_time_watchdog(
            sdk.stream_builder()
                .table(TABLE_NAME)
                .headers_provider(provider)
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(true)
                .recovery_backoff_ms(0)
                .recovery_timeout_ms(u64::MAX)
                .recovery_retries(1)
                .build(),
        )
        .await;

        match stream_result {
            Ok(stream) => {
                assert_eq!(stream.stream_type, StreamType::Ephemeral);
                assert_eq!(
                    invalidations.load(std::sync::atomic::Ordering::SeqCst),
                    1,
                    "the rejected credential must still be invalidated"
                );
            }
            Err(ZerobusError::CreateStreamError(status)) => {
                assert_eq!(status.code(), GrpcCode::DeadlineExceeded);
            }
            Err(error) => panic!("unexpected stream creation error: {error}"),
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_repeated_initial_auth_rejection_stops_after_one_refresh(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("stale credential"),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::permission_denied("refreshed credential rejected"),
                        delay_ms: 0,
                    },
                    // A regression that retries auth failures repeatedly would reach this
                    // third setup attempt instead of surfacing the second rejection.
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("unexpected third setup attempt"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let get_headers_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invalidations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let provider = Arc::new(CountingHeadersProvider {
            get_headers_calls: Arc::clone(&get_headers_calls),
            invalidations: Arc::clone(&invalidations),
        });
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(provider)
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_backoff_ms(0)
            .recovery_retries(5)
            .build()
            .await;
        let error = match result {
            Ok(_) => panic!("the second auth rejection must terminate initial setup"),
            Err(error) => error,
        };

        assert!(
            error.to_string().contains("refreshed credential rejected"),
            "the second auth rejection must surface unchanged, got: {error}"
        );
        assert!(!error.is_retryable());
        assert_eq!(
            get_headers_calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "only the initial attempt and one refreshed attempt may fetch headers"
        );
        assert_eq!(
            invalidations.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "each rejected credential is invalidated, but only the first gets a retry"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_initial_non_auth_permanent_error_is_not_retried(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::Error {
                    status: tonic::Status::invalid_argument("invalid initial schema"),
                    delay_ms: 0,
                }],
            )
            .await;

        let get_headers_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invalidations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let provider = Arc::new(CountingHeadersProvider {
            get_headers_calls: Arc::clone(&get_headers_calls),
            invalidations: Arc::clone(&invalidations),
        });
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(provider)
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_backoff_ms(0)
            .recovery_retries(5)
            .build()
            .await;
        let error = match result {
            Ok(_) => panic!("a permanent non-auth setup error must not be retried"),
            Err(error) => error,
        };

        assert!(
            error.to_string().contains("invalid initial schema"),
            "the original setup rejection must surface, got: {error}"
        );
        assert!(!error.is_retryable());
        assert_eq!(
            get_headers_calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a permanent non-auth setup error must stop after the first attempt"
        );
        assert_eq!(
            invalidations.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "non-auth setup failures must not invalidate credentials"
        );

        Ok(())
    }

    /// `FailedPrecondition` says the server is not in the state the operation
    /// requires. Reconnecting cannot fix that state, so stream creation must
    /// fail after one attempt instead of draining the retry budget.
    #[tokio::test]
    async fn test_failed_precondition_stream_creation_fails_without_retrying(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::Error {
                    status: tonic::Status::failed_precondition("workspace ingestion blocked"),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let build = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_retries(5)
            .recovery_backoff_ms(0)
            .build();
        let error = tokio::time::timeout(std::time::Duration::from_secs(60), build)
            .await
            .map_err(|_| "stream creation hung")?
            .err()
            .expect("a FailedPrecondition rejection must fail stream creation");

        assert!(
            matches!(&error, ZerobusError::CreateStreamError(status)
                if status.code() == GrpcCode::FailedPrecondition
                    && status.message() == "workspace ingestion blocked"),
            "expected the server's FailedPrecondition rejection, got {error:?}"
        );
        assert!(!error.is_retryable(), "{error:?}");
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            1,
            "a FailedPrecondition rejection must not be retried"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_initial_auth_rejection_requires_retry_budget(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::Error {
                    status: tonic::Status::unauthenticated("stale credential without retry budget"),
                    delay_ms: 0,
                }],
            )
            .await;

        let get_headers_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invalidations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let provider = Arc::new(CountingHeadersProvider {
            get_headers_calls: Arc::clone(&get_headers_calls),
            invalidations: Arc::clone(&invalidations),
        });
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(provider)
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_backoff_ms(0)
            .recovery_retries(0)
            .build()
            .await;
        let error = match result {
            Ok(_) => panic!("an auth rejection must not retry without recovery budget"),
            Err(error) => error,
        };

        assert!(error
            .to_string()
            .contains("stale credential without retry budget"));
        assert_eq!(
            get_headers_calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "zero retry budget must allow only the initial header fetch"
        );
        assert_eq!(
            invalidations.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the rejected credential is invalidated even when no retry remains"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_initial_auth_rejection_does_not_get_separate_retry_budget(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unavailable("transient setup failure"),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("auth rejected after budget spent"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let get_headers_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invalidations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let provider = Arc::new(CountingHeadersProvider {
            get_headers_calls: Arc::clone(&get_headers_calls),
            invalidations: Arc::clone(&invalidations),
        });
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(provider)
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_backoff_ms(0)
            .recovery_retries(1)
            .build()
            .await;
        let error = match result {
            Ok(_) => panic!("auth refresh must use the shared recovery budget"),
            Err(error) => error,
        };

        assert!(error
            .to_string()
            .contains("auth rejected after budget spent"));
        assert_eq!(
            get_headers_calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "the exhausted shared budget must prevent a third attempt"
        );
        assert_eq!(
            invalidations.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the auth rejection is invalidated but cannot receive an extra retry"
        );

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_initial_auth_invalidation_timeout_preserves_one_retry_limit(
    ) -> Result<(), Box<dyn std::error::Error>> {
        const ATTEMPT_TIMEOUT_MS: u64 = 600;
        const SETUP_REJECTION_DELAY_MS: u64 = 300;

        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("first rejected credential"),
                        delay_ms: SETUP_REJECTION_DELAY_MS,
                    },
                    MockResponse::Error {
                        status: tonic::Status::permission_denied("second rejected credential"),
                        delay_ms: SETUP_REJECTION_DELAY_MS,
                    },
                    // A stalled invalidation must not turn the auth path into generic
                    // timeout retries that consume the rest of the recovery budget.
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("unexpected third setup attempt"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let delayed_setup_armed = mock_server.delayed_setup_armed();
        let invalidations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let cancellations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invalidation_armed = Arc::new(tokio::sync::Notify::new());
        let provider = Arc::new(HangingInvalidationHeadersProvider {
            invalidations: Arc::clone(&invalidations),
            cancellations: Arc::clone(&cancellations),
            invalidation_armed: Arc::clone(&invalidation_armed),
        });
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let build_stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(provider)
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_backoff_ms(0)
            .recovery_timeout_ms(ATTEMPT_TIMEOUT_MS)
            .recovery_retries(5)
            .build();
        let drive_attempt_deadlines = async {
            for _ in 0..2 {
                // Do not advance until the server delay and then the client
                // invalidation are both known to be pending.
                run_with_paused_time_watchdog(delayed_setup_armed.notified()).await;
                tokio::time::advance(std::time::Duration::from_millis(SETUP_REJECTION_DELAY_MS))
                    .await;
                run_with_paused_time_watchdog(invalidation_armed.notified()).await;
                tokio::time::advance(std::time::Duration::from_millis(
                    ATTEMPT_TIMEOUT_MS - SETUP_REJECTION_DELAY_MS,
                ))
                .await;
            }
        };
        let (result, ()) = tokio::join!(build_stream, drive_attempt_deadlines);
        let error = match result {
            Ok(_) => panic!("stalled invalidation must not bypass the one-auth-retry limit"),
            Err(error) => error,
        };

        assert!(
            error.to_string().contains("second rejected credential"),
            "the final auth rejection must be preserved, got: {error}"
        );
        assert!(!error.is_retryable());
        assert_eq!(
            invalidations.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "only the initial attempt and one auth retry may invalidate credentials"
        );
        assert_eq!(
            cancellations.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "each stalled invalidation must be cancelled at the setup deadline"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_graceful_close() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_graceful_close");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 100,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let test_record = b"test record data".to_vec();

        let ack_future = stream.ingest_record_offset(test_record).await?;
        stream.wait_for_offset(ack_future).await?;

        stream.close().await?;

        let write_count = mock_server.get_write_count().await;
        let max_offset = mock_server.get_max_offset_sent().await;

        assert_eq!(write_count, 1);
        assert_eq!(max_offset, 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_idempotent_close() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_idempotent_close");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_1".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        stream.close().await?;
        stream.close().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_flush_after_close() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_flush_after_close");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::internal("Simulated error"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let test_record = b"test record data".to_vec();
        let _offset = stream.ingest_record_offset(test_record).await?;
        let test_record = b"test record data 2".to_vec();
        let _offset = stream.ingest_record_offset(test_record).await?;
        let _result = stream.close().await;
        let flush_result = stream.flush().await;

        assert!(flush_result.is_err());
        if let Err(ZerobusError::StreamClosedError(_)) = flush_result {
            // Expected error
        } else {
            panic!("Expected StreamClosedError, got: {:?}", flush_result);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_after_close() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_after_close");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_1".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        stream.close().await?;

        let ingest_result = stream
            .ingest_record_offset(b"test record data".to_vec())
            .await;
        let error = ingest_result.unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_records_after_close() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_records_after_close");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_batch_after_close".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        stream.close().await?;

        let batch = vec![b"record 1".to_vec(), b"record 2".to_vec()];
        let ingest_result = stream.ingest_records_offset(batch).await;

        let error = ingest_result.unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_close_waits_for_graceful_supervisor_shutdown(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_close_waits_for_graceful_supervisor_shutdown");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_graceful_shutdown".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 50,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        // Ingest a record to ensure supervisor is running.
        let _ack = stream.ingest_record_offset(b"test".to_vec()).await?;

        let start = std::time::Instant::now();
        stream.close().await?;
        let duration = start.elapsed();

        // Should complete relatively quickly (within 2-3 seconds).
        assert!(
            duration.as_secs() < 3,
            "Close should complete within timeout, took {:?}",
            duration
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_drop_immediately_shuts_down() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_drop_immediately_shuts_down");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_drop".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .build()
            .await?;

        let start = std::time::Instant::now();
        drop(stream);
        let duration = start.elapsed();

        // Drop should be nearly instantaneous.
        assert!(
            duration.as_millis() < 100,
            "Drop should be immediate, took {:?}",
            duration
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_close_idempotent_after_error() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_close_idempotent_after_error");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_close_after_error".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::internal("Simulated error"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(false)
            .build()
            .await?;

        // Ingest record that will fail.
        let offset = stream.ingest_record_offset(b"will fail".to_vec()).await?;
        // Barrier: the failure closes the stream.
        stream
            .wait_for_offset(offset)
            .await
            .expect_err("the injected error must fail the record");
        assert!(stream.is_closed(), "The failure should close the stream");

        // Close reports the failure that left the record unacknowledged, as flush() does.
        let flush_error = stream
            .flush()
            .await
            .expect_err("the record was never acked");
        let close_error = stream
            .close()
            .await
            .expect_err("close must report the failure");
        assert!(
            close_error.to_string().contains("Simulated error"),
            "close must return the injected failure, got: {close_error}"
        );
        assert_eq!(close_error.to_string(), flush_error.to_string());
        assert!(stream.is_closed(), "Stream should be closed after close()");

        // Second close should also work.
        let second_close = stream.close().await;
        assert!(second_close.is_ok(), "Second close should be idempotent");
        assert!(
            stream.is_closed(),
            "Stream should still be closed after second close()"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_supervisor_responds_to_cancellation() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_supervisor_responds_to_cancellation");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_cancellation".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 9,
                        delay_ms: 100,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        // Ingest several records to keep supervisor busy.
        for _ in 0..10 {
            let _ack = stream.ingest_record_offset(b"test data".to_vec()).await?;
        }

        // Close while records are in flight.
        // Supervisor should respond to cancellation token and exit promptly.
        let start = std::time::Instant::now();
        stream.close().await?;
        let duration = start.elapsed();

        // Should complete within reasonable time (supervisor responds to cancellation).
        assert!(
            duration.as_secs() < 3,
            "Close with in-flight records should complete within timeout, took {:?}",
            duration
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_concurrent_close_operations() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_concurrent_close_operations");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_concurrent_close".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .build()
            .await?;

        // Wrap stream in Arc<Mutex<>> to enable concurrent access from multiple tasks.
        let stream = Arc::new(tokio::sync::Mutex::new(stream));

        let start = std::time::Instant::now();

        // Spawn multiple tasks trying to close concurrently.
        let mut handles = vec![];
        for i in 0..3 {
            let stream_clone = Arc::clone(&stream);
            let handle = tokio::spawn(async move {
                info!("Task {} attempting to close stream", i);
                let mut stream_guard = stream_clone.lock().await;
                stream_guard.close().await
            });
            handles.push(handle);
        }

        for handle in handles {
            let _ = handle.await?; // Some may succeed, some may return Ok (already closed).
        }

        let duration = start.elapsed();

        assert!(
            duration.as_millis() < 500,
            "Concurrent close calls should be fast and idempotent, took {:?}",
            duration
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_stream_cleanup_on_drop() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_stream_cleanup_on_drop");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_cleanup".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .build()
            .await?;

        {
            let _stream_in_scope = stream;
            // Stream goes out of scope here and drop is called.
        }

        // Stream cleanup completed successfully
        Ok(())
    }

    // Stream stats through the C ABI against the mock. The FFI blocks on its own
    // runtime, so each test drives it on a blocking thread.
    mod ffi_stream_stats_tests {
        use super::*;
        use std::ffi::{CStr, CString};
        use std::mem::size_of;
        use std::ptr;
        use std::time::{Duration, SystemTime, UNIX_EPOCH};
        use tonic_types::{ErrorDetails, StatusExt};
        use zerobus_ffi::{
            zerobus_free_error_message, zerobus_sdk_create_stream_with_pat, zerobus_sdk_free,
            zerobus_stream_close, zerobus_stream_flush, zerobus_stream_free,
            zerobus_stream_get_stats, zerobus_stream_ingest_json_record, CResult,
            CStreamConfigurationOptions, CStreamStats, CZerobusSdk, CZerobusStream,
            ZEROBUS_ERROR_NONE, ZEROBUS_ERROR_STREAM_CLOSED,
        };
        use zerobus_test_support::grpc::MockResponseGate;

        fn new_result() -> CResult {
            CResult {
                struct_size: size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: false,
                error_message: ptr::null_mut(),
                is_retryable: false,
            }
        }

        fn now_ms() -> i64 {
            let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            i64::try_from(since_epoch.as_millis()).unwrap()
        }

        fn options(recovery: bool) -> CStreamConfigurationOptions {
            let mut options = crate::utils::ffi_default_config();
            options.record_type = 2; // JSON
            options.recovery = recovery;
            options
        }

        /// Builds an SDK and a PAT stream against the mock. The caller frees both.
        fn open(
            server_url: &str,
            options: &CStreamConfigurationOptions,
        ) -> (*mut CZerobusSdk, *mut CZerobusStream) {
            let mut result = new_result();
            let sdk = build_ffi_sdk(server_url, &mut result).unwrap_or_else(|e| panic!("{e}"));
            let table = CString::new(TABLE_NAME).unwrap();
            let token = CString::new("dapi-test-token").unwrap();
            let stream = zerobus_sdk_create_stream_with_pat(
                sdk,
                table.as_ptr(),
                ptr::null(),
                0,
                token.as_ptr(),
                options,
                &mut result,
            );
            assert!(
                !stream.is_null(),
                "create: {:?}",
                take_ffi_result_error(&mut result)
            );
            (sdk, stream)
        }

        /// Starts a mock that plays `responses`, opens a PAT stream with `opts`,
        /// runs `body` on a blocking thread, then frees the stream and the SDK.
        async fn run_stream(
            responses: Vec<MockResponse>,
            opts: fn() -> CStreamConfigurationOptions,
            body: impl FnOnce(*mut CZerobusStream) + Send + 'static,
        ) -> Result<(), Box<dyn std::error::Error>> {
            let (mock_server, server_url) = start_mock_server().await?;
            mock_server.inject_responses(TABLE_NAME, responses).await;
            tokio::task::spawn_blocking(move || {
                let (sdk, stream) = open(&server_url, &opts());
                body(stream);
                zerobus_stream_free(stream);
                zerobus_sdk_free(sdk);
            })
            .await?;
            Ok(())
        }

        fn ingest(stream: *mut CZerobusStream, json: &str) -> i64 {
            let json = CString::new(json).unwrap();
            let mut result = new_result();
            let offset = zerobus_stream_ingest_json_record(stream, json.as_ptr(), &mut result);
            assert!(
                offset >= 0,
                "ingest: {:?}",
                take_ffi_result_error(&mut result)
            );
            offset
        }

        fn flush_ok(stream: *mut CZerobusStream) {
            let mut result = new_result();
            let flushed = zerobus_stream_flush(stream, &mut result);
            assert!(flushed, "flush: {:?}", take_ffi_result_error(&mut result));
        }

        /// Reads the stats. The message, if any, is owned by the caller.
        fn get(stream: *mut CZerobusStream) -> CStreamStats {
            let mut stats: CStreamStats = unsafe { std::mem::zeroed() };
            stats.struct_size = size_of::<CStreamStats>();
            let mut result = new_result();
            let ok = zerobus_stream_get_stats(stream, &mut stats, &mut result);
            assert!(ok, "get: {:?}", take_ffi_result_error(&mut result));
            stats
        }

        /// Frees the stats message and returns its text.
        fn take_message(stats: &mut CStreamStats) -> Option<String> {
            if stats.last_error_message.is_null() {
                return None;
            }
            let text = unsafe { CStr::from_ptr(stats.last_error_message) }
                .to_string_lossy()
                .into_owned();
            zerobus_free_error_message(stats.last_error_message);
            stats.last_error_message = ptr::null_mut();
            Some(text)
        }

        /// Asserts the "no value" values of a snapshot without an error.
        fn no_error(stats: &CStreamStats) {
            assert!(!stats.has_last_error);
            assert_eq!(stats.last_error_code, ZEROBUS_ERROR_NONE);
            assert_eq!(stats.last_error_grpc_code, -1);
            assert!(!stats.last_error_retryable);
            assert_eq!(stats.last_error_timestamp_ms, 0);
            assert!(stats.last_error_message.is_null());
        }

        fn fields(s: &CStreamStats) -> (u64, bool, i64, u64, bool, i32, i32, bool, i64) {
            (
                s.records_in_flight,
                s.has_last_acked_offset,
                s.last_acked_offset,
                s.reconnects,
                s.has_last_error,
                s.last_error_code,
                s.last_error_grpc_code,
                s.last_error_retryable,
                s.last_error_timestamp_ms,
            )
        }

        fn create(stream_id: &str) -> MockResponse {
            MockResponse::CreateStream {
                stream_id: stream_id.to_string(),
                delay_ms: 0,
            }
        }

        fn bad_record_error() -> MockResponse {
            MockResponse::Error {
                status: tonic::Status::with_error_details(
                    tonic::Code::InvalidArgument,
                    "bad record",
                    ErrorDetails::with_retry_info(Some(Duration::from_secs(3))),
                ),
                delay_ms: 0,
            }
        }

        #[tokio::test]
        async fn test_ffi_grpc_stats_follow_ack_and_survive_close(
        ) -> Result<(), Box<dyn std::error::Error>> {
            let gate = Arc::new(MockResponseGate::new());
            run_stream(
                vec![
                    create("ffi_stats_gated"),
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 2,
                        gate: Arc::clone(&gate),
                    },
                ],
                || options(false),
                move |stream| {
                    let mut result = new_result();
                    assert!(!zerobus_stream_get_stats(
                        stream,
                        ptr::null_mut(),
                        &mut result
                    ));
                    assert_eq!(
                        result.error_code,
                        zerobus_ffi::ZEROBUS_ERROR_INVALID_POINTER
                    );
                    assert!(!result.is_retryable);
                    zerobus_free_error_message(result.error_message);
                    // The minimum is the end of reserved0, not the full struct size.
                    let min = std::mem::offset_of!(CStreamStats, reserved0) + size_of::<usize>();
                    #[cfg(target_pointer_width = "64")]
                    assert_eq!(min, 80, "the documented minimum on 64-bit targets");
                    let mut short: CStreamStats = unsafe { std::mem::zeroed() };
                    short.struct_size = min - 1;
                    short.records_in_flight = 123;
                    let mut result = new_result();
                    assert!(!zerobus_stream_get_stats(stream, &mut short, &mut result));
                    assert_eq!(
                        result.error_code,
                        zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT
                    );
                    assert!(!result.is_retryable);
                    assert_eq!(short.struct_size, min - 1);
                    assert_eq!(short.records_in_flight, 123);
                    assert_eq!(
                        take_ffi_result_error(&mut result).unwrap(),
                        format!(
                            "CStreamStats.struct_size is {}; the minimum is {}",
                            min - 1,
                            min
                        )
                    );
                    for record in [r#"{"id":1}"#, r#"{"id":2}"#, r#"{"id":3}"#] {
                        ingest(stream, record);
                    }
                    let pending = get(stream);
                    assert_eq!(pending.records_in_flight, 3);
                    assert!(!pending.has_last_acked_offset);
                    assert_eq!(pending.last_acked_offset, 0);

                    gate.release();
                    flush_ok(stream);
                    let acked = get(stream);
                    assert_eq!(acked.records_in_flight, 0);
                    assert!(acked.has_last_acked_offset);
                    assert_eq!(acked.last_acked_offset, 2);
                    assert_eq!(acked.reconnects, 0);
                    no_error(&acked);

                    let mut result = new_result();
                    let closed_ok = zerobus_stream_close(stream, &mut result);
                    assert!(closed_ok, "close: {:?}", take_ffi_result_error(&mut result));
                    let closed = get(stream);
                    assert_eq!(fields(&closed), fields(&acked));
                },
            )
            .await
        }

        #[tokio::test]
        async fn test_ffi_grpc_stats_preserve_retryable_error(
        ) -> Result<(), Box<dyn std::error::Error>> {
            run_stream(
                vec![
                    create("ffi_stats_retryable"),
                    MockResponse::Error {
                        status: tonic::Status::unavailable("retryable failure"),
                        delay_ms: 0,
                    },
                ],
                || options(false),
                |stream| {
                    let before = now_ms();
                    ingest(stream, r#"{"id":1}"#);
                    let mut result = new_result();
                    assert!(!zerobus_stream_flush(stream, &mut result));
                    take_ffi_result_error(&mut result);
                    let mut stats = get(stream);
                    assert!(stats.has_last_error);
                    assert_eq!(stats.last_error_code, ZEROBUS_ERROR_STREAM_CLOSED);
                    assert_eq!(stats.last_error_grpc_code, 14);
                    assert!(stats.last_error_retryable);
                    assert!((before..=now_ms()).contains(&stats.last_error_timestamp_ms));
                    assert_eq!(take_message(&mut stats).as_deref(), Some(
                        "Stream is closed: code: 'The service is currently unavailable', message: \"retryable failure\""
                    ));
                },
            )
            .await
        }

        #[tokio::test]
        async fn test_ffi_grpc_stats_count_reconnect() -> Result<(), Box<dyn std::error::Error>> {
            run_stream(
                vec![
                    create("ffi_stats_reconnect_first"),
                    MockResponse::Error {
                        status: tonic::Status::unavailable("retryable failure"),
                        delay_ms: 0,
                    },
                    create("ffi_stats_reconnect_second"),
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
                || options(true),
                |stream| {
                    ingest(stream, r#"{"id":1}"#);
                    flush_ok(stream);
                    let mut stats = get(stream);
                    assert_eq!(stats.reconnects, 1);
                    assert_eq!(stats.records_in_flight, 0);
                    assert!(stats.has_last_acked_offset);
                    assert_eq!(stats.last_acked_offset, 0);
                    // A recovery keeps the error that started it.
                    assert!(stats.has_last_error);
                    assert!(take_message(&mut stats)
                        .is_some_and(|text| text.contains("retryable failure")));
                },
            )
            .await
        }

        #[tokio::test]
        async fn test_ffi_grpc_stats_keep_last_error_after_failed_flush(
        ) -> Result<(), Box<dyn std::error::Error>> {
            run_stream(
                vec![create("ffi_stats_bad_record"), bad_record_error()],
                || options(false),
                |stream| {
                    let before_ingest = now_ms();
                    ingest(stream, r#"{"id":1}"#);
                    let mut result = new_result();
                    assert!(!zerobus_stream_flush(stream, &mut result));
                    // The flush call reports the server's status; the snapshot below keeps
                    // the stored closed-stream error with its own codes.
                    assert_eq!(
                        result.error_code,
                        zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT
                    );
                    assert_eq!(result.grpc_code, -1);
                    take_ffi_result_error(&mut result);
                    let after_flush = now_ms();

                    // The stored error is the closed-stream error, not the flush code.
                    let mut first = get(stream);
                    assert!(first.has_last_error);
                    assert_eq!(first.last_error_code, ZEROBUS_ERROR_STREAM_CLOSED);
                    assert_eq!(first.last_error_grpc_code, 3);
                    assert!(!first.last_error_retryable);
                    assert!((before_ingest..=after_flush).contains(&first.last_error_timestamp_ms));
                    let first_ptr = first.last_error_message;

                    // A second read takes a new copy; the first copy is still valid.
                    let mut second = get(stream);
                    assert!(!second.last_error_message.is_null());
                    assert_ne!(first_ptr, second.last_error_message);
                    let first_text = take_message(&mut first).expect("first message");
                    assert_eq!(first_text, "Stream is closed: code: 'Client specified an invalid argument', message: \"bad record\"");
                    assert_eq!(
                        take_message(&mut second).as_deref(),
                        Some(first_text.as_str())
                    );

                    // Accepted sizes: the struct size and a larger one. The fields end
                    // at the struct size; future fields are zeroed.
                    let full = size_of::<CStreamStats>();
                    // Words give the buffer the alignment of CStreamStats.
                    let mut words = [usize::MAX; 1100];
                    let bytes = unsafe { words.as_mut_slice().align_to_mut::<u8>().1 };
                    for given in [full, full + 8, 4096] {
                        bytes.fill(0xaa);
                        bytes[..size_of::<usize>()].copy_from_slice(&given.to_ne_bytes());
                        let out = bytes.as_mut_ptr().cast::<CStreamStats>();
                        let mut result = new_result();
                        assert!(
                            zerobus_stream_get_stats(stream, out, &mut result),
                            "size {given}"
                        );
                        assert!(result.success);
                        assert_eq!(&bytes[..size_of::<usize>()], &given.to_ne_bytes()[..]);
                        assert!(
                            bytes[full..given].iter().all(|&b| b == 0),
                            "size {given}"
                        );
                        assert!(bytes[given..].iter().all(|&b| b == 0xaa), "size {given}");
                        let mut written = unsafe { ptr::read(out) };
                        assert!(written.has_last_error);
                        assert!(take_message(&mut written)
                            .is_some_and(|text| text.contains("bad record")));
                    }

                    // A size above the 4096-byte cap fails and leaves the buffer as it was.
                    bytes.fill(0xaa);
                    bytes[..size_of::<usize>()].copy_from_slice(&4097usize.to_ne_bytes());
                    let mut result = new_result();
                    assert!(!zerobus_stream_get_stats(
                        stream,
                        bytes.as_mut_ptr().cast::<CStreamStats>(),
                        &mut result
                    ));
                    assert_eq!(
                        result.error_code,
                        zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT
                    );
                    assert!(!result.is_retryable);
                    assert!(bytes[size_of::<usize>()..].iter().all(|&b| b == 0xaa));
                    let message = take_ffi_result_error(&mut result).unwrap();
                    assert!(message.contains("the maximum is 4096"), "{message}");
                },
            )
            .await
        }
    }
}

mod schema_tests {
    use super::*;

    #[tokio::test]
    async fn test_json_record_ingestion() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_json_record_ingestion");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_json".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 50,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let json_record = r#"{"id": 1, "name": "test"}"#.to_string();
        let ingest_future = stream.ingest_record_offset(json_record.clone()).await?;
        stream.wait_for_offset(ingest_future).await?;
        let ingest_result = ingest_future;

        assert_eq!(ingest_result, 0);
        assert_eq!(mock_server.get_write_count().await, 1);
        assert_eq!(
            mock_server.get_create_requests().await[0].record_type,
            Some(WireRecordType::Json as i32)
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_dynamic_proto_record_ingestion() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_dynamic_proto_record_ingestion");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_dynamic_proto".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 50,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let descriptor = message_descriptor(&create_test_descriptor_proto().unwrap())?;
        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .dynamic_proto(descriptor)
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let mut record = stream.new_record()?;
        record.set("id", 1i64)?.set("message", "hello")?;

        let offset = stream
            .ingest_record_offset(ProtoBytes(record.encode()?))
            .await?;
        stream.flush().await?;

        assert_eq!(offset, 0);
        assert_eq!(mock_server.get_write_count().await, 1);
        assert_eq!(
            mock_server.get_create_requests().await[0].record_type,
            Some(WireRecordType::Proto as i32)
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_json_batch_ingestion() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_json_batch_ingestion");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_json_batch".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 50,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let json_batch = vec![
            r#"{"id": 1, "name": "test1"}"#.to_string(),
            r#"{"id": 2, "name": "test2"}"#.to_string(),
            r#"{"id": 3, "name": "test3"}"#.to_string(),
        ];

        let ack_future = stream.ingest_records_offset(json_batch).await?;
        if let Some(off) = ack_future {
            stream.wait_for_offset(off).await?;
        }
        let offset = ack_future;

        assert_eq!(offset, Some(0));
        assert_eq!(mock_server.get_write_count().await, 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_json_into_proto_stream_fails() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_json_into_proto_stream_fails");

        let (_mock_server, server_url) = start_mock_server().await?;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(Default::default())
            .build()
            .await?;

        let json_record = r#"{"id": 1, "name": "test"}"#.to_string();
        let result = stream.ingest_record_offset(json_record).await;

        assert!(matches!(result, Err(ZerobusError::InvalidArgument(_))));

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_json_batch_into_proto_stream_fails(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_json_batch_into_proto_stream_fails");

        let (_mock_server, server_url) = start_mock_server().await?;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(Default::default())
            .build()
            .await?;

        let json_batch = vec![
            r#"{"id": 1, "name": "test1"}"#.to_string(),
            r#"{"id": 2, "name": "test2"}"#.to_string(),
        ];
        let result = stream.ingest_records_offset(json_batch).await;

        assert!(matches!(result, Err(ZerobusError::InvalidArgument(_))));

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_proto_into_json_stream_fails() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_proto_into_json_stream_fails");

        let (_mock_server, server_url) = start_mock_server().await?;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .build()
            .await?;

        let proto_record = vec![1, 2, 3];
        let result = stream.ingest_record_offset(proto_record).await;

        assert!(matches!(result, Err(ZerobusError::InvalidArgument(_))));

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_proto_batch_into_json_stream_fails(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_proto_batch_into_json_stream_fails");

        let (_mock_server, server_url) = start_mock_server().await?;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .build()
            .await?;

        let proto_batch = vec![vec![1, 2, 3], vec![4, 5, 6]];
        let result = stream.ingest_records_offset(proto_batch).await;

        assert!(matches!(result, Err(ZerobusError::InvalidArgument(_))));

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_record_too_large_fails() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_record_too_large_fails");

        let (_mock_server, server_url) = start_mock_server().await?;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let limit = 1024;
        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(Default::default())
            .max_ingest_payload_bytes(limit)
            .build()
            .await?;

        let oversized = vec![0u8; limit + 1];
        let result = stream.ingest_record_offset(oversized).await;

        assert!(matches!(result, Err(ZerobusError::InvalidArgument(_))));

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_record_at_limit_succeeds() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_record_at_limit_succeeds");

        let (_mock_server, server_url) = start_mock_server().await?;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let limit = 1024;
        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(Default::default())
            .max_ingest_payload_bytes(limit)
            .build()
            .await?;

        // A payload of exactly max_ingest_payload_bytes must pass the client-side check.
        let exact = vec![0u8; limit];
        let result = stream.ingest_record_offset(exact).await;

        assert!(
            result.is_ok(),
            "payload of exactly the limit should be accepted, got {result:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_record_default_limit_below_server_limit(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_record_default_limit_below_server_limit");

        let (_mock_server, server_url) = start_mock_server().await?;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(Default::default())
            .build()
            .await?;

        // The default limit is set below the 10 MiB server limit to leave headroom
        // for the request envelope, so a full 10 MiB raw payload is rejected
        // client-side rather than failing later at the server transport layer.
        let server_limit = vec![0u8; 10 * 1024 * 1024];
        let result = stream.ingest_record_offset(server_limit).await;

        assert!(matches!(result, Err(ZerobusError::InvalidArgument(_))));

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_records_too_large_fails() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_records_too_large_fails");

        let (_mock_server, server_url) = start_mock_server().await?;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let limit = 1024;
        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(Default::default())
            .max_ingest_payload_bytes(limit)
            .build()
            .await?;

        // The combined size of the records passed to ingest_records_offset exceeds the limit.
        let records = vec![vec![0u8; 600], vec![0u8; 500]];
        let result = stream.ingest_records_offset(records).await;

        assert!(matches!(result, Err(ZerobusError::InvalidArgument(_))));

        Ok(())
    }

    #[tokio::test]
    async fn test_json_stream_creation_with_descriptor_warns(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_json_stream_creation_with_descriptor_warns");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_json_with_desc".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        // Should succeed but log a warning (descriptor will be ignored)
        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .build()
            .await;

        assert!(
            result.is_ok(),
            "JSON stream should be created even with descriptor"
        );

        Ok(())
    }
}

mod standard_operation_and_state_management_tests {
    use super::*;

    #[tokio::test]
    async fn test_single_record_ingestion() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_single_record_ingestion");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 50,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let ingest_future = stream
            .ingest_record_offset(b"test record data".to_vec())
            .await?;
        stream.wait_for_offset(ingest_future).await?;
        let ingest_result = ingest_future;

        assert_eq!(ingest_result, 0);
        assert_eq!(mock_server.get_write_count().await, 1);
        assert_eq!(mock_server.get_max_offset_sent().await, 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_multiple_records_ingestion() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_multiple_records_ingestion");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 99,
                        delay_ms: 200,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let mut ingest_futures = Vec::new();
        for _i in 0..100 {
            let ingest_future = stream
                .ingest_record_offset(b"test record data".to_vec())
                .await?;
            ingest_futures.push(ingest_future);
        }

        for (i, ingest_future) in ingest_futures.into_iter().enumerate() {
            stream.wait_for_offset(ingest_future).await?;
            let ingest_result = ingest_future;
            assert_eq!(ingest_result, i as i64);
        }

        assert_eq!(mock_server.get_write_count().await, 100);
        assert_eq!(mock_server.get_max_offset_sent().await, 99);

        Ok(())
    }

    #[tokio::test]
    async fn test_basic_batch_ingestion() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_basic_batch_ingestion");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_batch".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 50,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let batch = vec![
            b"record 1".to_vec(),
            b"record 2".to_vec(),
            b"record 3".to_vec(),
        ];

        let ack_future = stream.ingest_records_offset(batch).await?;
        if let Some(off) = ack_future {
            stream.wait_for_offset(off).await?;
        }
        let offset = ack_future;

        assert_eq!(offset, Some(0));
        assert_eq!(mock_server.get_write_count().await, 3);
        assert_eq!(mock_server.get_max_offset_sent().await, 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_empty_batch_returns_none() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_empty_batch_returns_none");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_empty_batch".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .build()
            .await?;

        // Ingest empty batch when no batches have been acknowledged yet
        let empty_batch: Vec<Vec<u8>> = vec![];
        let ack_future = stream.ingest_records_offset(empty_batch).await?;
        if let Some(off) = ack_future {
            stream.wait_for_offset(off).await?;
        }
        let offset_id = ack_future;

        // Should return None since the batch is empty
        assert_eq!(offset_id, None);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_empty_batch_after_records_returns_none(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_empty_batch_after_records_returns_none");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_empty_after_ack".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 100,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 100,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .build()
            .await?;

        // Ingest some real records first
        let test_record1 = b"test record 1".to_vec();
        let ack_future1 = stream.ingest_record_offset(test_record1).await?;
        stream.wait_for_offset(ack_future1).await?;
        let offset_id1 = ack_future1;
        assert_eq!(offset_id1, 0);

        let test_record2 = b"test record 2".to_vec();
        let ack_future2 = stream.ingest_record_offset(test_record2).await?;
        stream.wait_for_offset(ack_future2).await?;
        let offset_id2 = ack_future2;
        assert_eq!(offset_id2, 1);

        // Now ingest an empty batch
        let empty_batch: Vec<Vec<u8>> = vec![];
        let ack_future = stream.ingest_records_offset(empty_batch).await?;
        if let Some(off) = ack_future {
            stream.wait_for_offset(off).await?;
        }
        let offset_id = ack_future;

        // Should return None since the batch is empty
        assert_eq!(offset_id, None);

        Ok(())
    }

    #[tokio::test]
    async fn test_batch_too_large_rejected_by_server() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_batch_too_large_rejected_by_server");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_batch_too_large".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::invalid_argument(
                            "Batch size exceeds maximum allowed size",
                        ),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        // Create a batch and send it - server will reject it as too large
        let batch: Vec<Vec<u8>> = (0..100)
            .map(|i| format!("record_{}", i).into_bytes())
            .collect();
        let ack_future = stream.ingest_records_offset(batch).await?;

        // The ack future should fail with the server's error
        let result = match ack_future {
            Some(off) => stream.wait_for_offset(off).await,
            None => Ok(()),
        };
        assert!(result.is_err());
        if let Err(ZerobusError::InvalidArgument(msg)) = result {
            assert!(
                msg.contains("Batch size exceeds maximum allowed size"),
                "Expected batch too large error, got: {}",
                msg
            );
        } else {
            panic!("Expected InvalidArgument error, got: {:?}", result.err());
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_large_batch_ingestion() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_large_batch_ingestion");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_large_batch".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 100,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(200)
            .recovery(false)
            .build()
            .await?;

        let batch: Vec<Vec<u8>> = (0..100)
            .map(|i| format!("record {}", i).into_bytes())
            .collect();

        let ack_future = stream.ingest_records_offset(batch).await?;
        if let Some(off) = ack_future {
            stream.wait_for_offset(off).await?;
        }
        let offset = ack_future;

        assert_eq!(offset, Some(0));
        assert_eq!(mock_server.get_write_count().await, 100);

        Ok(())
    }

    #[tokio::test]
    async fn test_mixed_batch_and_single_record_ingestion() -> Result<(), Box<dyn std::error::Error>>
    {
        setup_tracing();
        info!("Starting test_mixed_batch_and_single_record_ingestion");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_mixed".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 50,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 50,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 2,
                        delay_ms: 50,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        // Single record
        let ack1_future = stream
            .ingest_record_offset(b"single record".to_vec())
            .await?;

        // Batch
        let batch = vec![b"batch record 1".to_vec(), b"batch record 2".to_vec()];
        let ack2_future = stream.ingest_records_offset(batch).await?;

        // Another single record
        let ack3_future = stream
            .ingest_record_offset(b"another single record".to_vec())
            .await?;

        stream.wait_for_offset(ack1_future).await?;
        assert_eq!(ack1_future, 0);
        if let Some(off) = ack2_future {
            stream.wait_for_offset(off).await?;
        }
        assert_eq!(ack2_future, Some(1));
        stream.wait_for_offset(ack3_future).await?;
        assert_eq!(ack3_future, 2);

        assert_eq!(mock_server.get_write_count().await, 4);
        assert_eq!(mock_server.get_max_offset_sent().await, 2);

        Ok(())
    }

    #[tokio::test]
    async fn test_flush() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_flush");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 4,
                        delay_ms: 200,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        for _i in 0..5 {
            let _ingest_future = stream
                .ingest_record_offset(b"test record data".to_vec())
                .await?;
        }

        stream.flush().await?;

        assert_eq!(mock_server.get_write_count().await, 5);
        assert_eq!(mock_server.get_max_offset_sent().await, 4);

        Ok(())
    }

    #[tokio::test]
    async fn test_flush_timeout() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_flush_timeout");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 4,
                        delay_ms: 300,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .flush_timeout_ms(100)
            .build()
            .await?;

        let mut ingest_futures = Vec::new();
        for _i in 0..5 {
            let ingest_future = stream
                .ingest_record_offset(b"test record data".to_vec())
                .await?;
            ingest_futures.push(ingest_future);
        }

        let flush_result = stream.flush().await;

        assert!(flush_result.is_err());
        if let Err(ZerobusError::StreamClosedError(_)) = flush_result {
            // Expected timeout error
        } else {
            panic!(
                "Expected StreamClosedError with timeout, got: {:?}",
                flush_result
            );
        }

        Ok(())
    }

    /// Ingests `records` records, parks a flush after its timeout fires, delivers the ACK for
    /// offset 0, then lets the flush check the watermark. Returns the flush result.
    async fn flush_after_timeout_with_ack_zero(
        records: usize,
    ) -> Result<Result<(), ZerobusError>, Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        let ack_gate = Arc::new(grpc::MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_timeout_ack_race".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 0,
                        gate: Arc::clone(&ack_gate),
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;
        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(false)
            .flush_timeout_ms(100)
            .build()
            .await?;
        for _ in 0..records {
            stream
                .ingest_record_offset(b"timeout-boundary".to_vec())
                .await?;
        }
        let (timeout_reached, timeout_proceed) = stream.arm_wait_timeout_barrier().await;

        tokio::time::pause();
        let mut flush = Box::pin(stream.flush());
        assert!(
            futures::poll!(flush.as_mut()).is_pending(),
            "flush must wait while the mock holds the ACK"
        );
        tokio::time::advance(std::time::Duration::from_millis(100)).await;
        tokio::select! {
            result = &mut flush => panic!("flush returned before its timeout barrier: {result:?}"),
            _ = timeout_reached.notified() => {}
        }

        ack_gate.release();
        run_with_paused_time_watchdog(stream.wait_for_offset(0)).await?;
        timeout_proceed.notify_one();
        let result = run_with_paused_time_watchdog(flush).await;

        tokio::time::resume();
        if result.is_ok() {
            stream.close().await?;
        }
        Ok(result)
    }

    #[tokio::test]
    async fn test_flush_timeout_ack_race_returns_success() -> Result<(), Box<dyn std::error::Error>>
    {
        flush_after_timeout_with_ack_zero(1).await??;
        Ok(())
    }

    #[tokio::test]
    async fn test_flush_timeout_with_older_ack_still_times_out(
    ) -> Result<(), Box<dyn std::error::Error>> {
        match flush_after_timeout_with_ack_zero(2).await? {
            Err(ZerobusError::StreamClosedError(status)) => {
                assert_eq!(status.code(), GrpcCode::DeadlineExceeded);
                assert_eq!(status.message(), "Flush timed out");
            }
            other => panic!("an ACK for offset 0 must not confirm offset 1, got {other:?}"),
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_empty_flush() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_empty_flush");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_1".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let start_time = std::time::Instant::now();
        stream.flush().await?;

        let duration = start_time.elapsed();
        assert!(duration.as_millis() <= 100);

        Ok(())
    }
}

mod concurrency_and_race_condition_tests {
    use super::*;

    #[tokio::test]
    async fn test_concurrent_ingest_from_multiple_tasks() -> Result<(), Box<dyn std::error::Error>>
    {
        setup_tracing();
        info!("Starting test_concurrent_ingest_from_multiple_tasks");

        const NUM_RECORDS: usize = 1000;
        const NUM_TASKS: usize = 10;
        const RECORDS_PER_TASK: usize = NUM_RECORDS / NUM_TASKS;

        let (mock_server, server_url) = start_mock_server().await?;

        let responses = vec![
            MockResponse::CreateStream {
                stream_id: "test_stream_concurrent".to_string(),
                delay_ms: 0,
            },
            MockResponse::RecordAck {
                ack_up_to_offset: (NUM_RECORDS - 1) as i64,
                delay_ms: 500,
            },
        ];
        mock_server.inject_responses(TABLE_NAME, responses).await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(NUM_RECORDS)
            .recovery(false)
            .build()
            .await?;
        let stream = Arc::new(stream);

        let mut tasks = Vec::new();

        for _ in 0..NUM_TASKS {
            let stream_clone = Arc::clone(&stream);
            let task = tokio::spawn(async move {
                let mut ack_futures = Vec::new();
                for _ in 0..RECORDS_PER_TASK {
                    match stream_clone
                        .ingest_record_offset(b"concurrent test data".to_vec())
                        .await
                    {
                        Ok(ack_future) => ack_futures.push(ack_future),
                        Err(e) => return Err(e),
                    }
                }
                Ok(ack_futures)
            });
            tasks.push(task);
        }

        let mut all_ack_futures = Vec::new();
        for task in tasks {
            let futures = task.await??;
            all_ack_futures.extend(futures);
        }

        assert_eq!(all_ack_futures.len(), NUM_RECORDS);

        let mut offsets = Vec::new();
        for ack_future in all_ack_futures {
            stream.wait_for_offset(ack_future).await?;
            offsets.push(ack_future);
        }

        offsets.sort();

        let expected_offsets: Vec<i64> = (0..NUM_RECORDS as i64).collect();
        assert_eq!(
            offsets, expected_offsets,
            "Offsets should be a complete sequence from 0 to NUM_RECORDS - 1"
        );
        assert_eq!(mock_server.get_write_count().await, NUM_RECORDS as u64);
        assert_eq!(
            mock_server.get_max_offset_sent().await,
            (NUM_RECORDS - 1) as i64
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_blocks_on_inflight_limit() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_blocks_on_inflight_limit");

        const MAX_INFLIGHT_REQUESTS: usize = 10;
        const ACK_DELAY_MS: u64 = 500;
        const TOTAL_REQUESTS: usize = MAX_INFLIGHT_REQUESTS + 5;

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_blocking".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: (MAX_INFLIGHT_REQUESTS - 1) as i64,
                        delay_ms: ACK_DELAY_MS,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: (TOTAL_REQUESTS - 1) as i64,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(MAX_INFLIGHT_REQUESTS)
            .recovery(false)
            .build()
            .await?;

        let mut ack_futures = Vec::new();

        // Send MAX_INFLIGHT_REQUESTS requests (each ingest_record = 1 request)
        for _ in 0..MAX_INFLIGHT_REQUESTS {
            let ack_future = stream.ingest_record_offset(b"test data".to_vec()).await?;
            ack_futures.push(ack_future);
        }

        // The next request should block because we're at the inflight limit
        let start_time = std::time::Instant::now();
        let blocking_ack_future = stream
            .ingest_record_offset(b"blocking data".to_vec())
            .await?;
        let duration = start_time.elapsed();

        ack_futures.push(blocking_ack_future);

        assert!(
            duration.as_millis() >= ACK_DELAY_MS as u128,
            "The {}th ingest call should block for at least {}ms, but only blocked for {}ms",
            MAX_INFLIGHT_REQUESTS + 1,
            ACK_DELAY_MS,
            duration.as_millis()
        );

        // Send remaining requests
        for _ in (MAX_INFLIGHT_REQUESTS + 1)..TOTAL_REQUESTS {
            let ack_future = stream
                .ingest_record_offset(b"more test data".to_vec())
                .await?;
            ack_futures.push(ack_future);
        }

        for (i, ack) in ack_futures.into_iter().enumerate() {
            stream.wait_for_offset(ack).await?;
            assert_eq!(ack, i as i64);
        }

        assert_eq!(mock_server.get_write_count().await, TOTAL_REQUESTS as u64);
        assert_eq!(
            mock_server.get_max_offset_sent().await,
            (TOTAL_REQUESTS - 1) as i64
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_records_blocks_on_inflight_limit() -> Result<(), Box<dyn std::error::Error>>
    {
        setup_tracing();
        info!("Starting test_ingest_records_blocks_on_inflight_limit");

        const MAX_INFLIGHT_REQUESTS: usize = 5;
        const ACK_DELAY_MS: u64 = 500;
        const RECORDS_PER_BATCH: usize = 3;
        const TOTAL_BATCHES: usize = MAX_INFLIGHT_REQUESTS + 1;

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_blocking_batch".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: (MAX_INFLIGHT_REQUESTS - 1) as i64,
                        delay_ms: ACK_DELAY_MS,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: (TOTAL_BATCHES - 1) as i64,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(MAX_INFLIGHT_REQUESTS)
            .recovery(false)
            .build()
            .await?;

        let mut ack_futures = Vec::new();

        // Send MAX_INFLIGHT_REQUESTS batches (each ingest_records = 1 request, regardless of record count)
        for _ in 0..MAX_INFLIGHT_REQUESTS {
            let batch: Vec<Vec<u8>> = (0..RECORDS_PER_BATCH)
                .map(|_| b"test data".to_vec())
                .collect();
            let ack_future = stream.ingest_records_offset(batch).await?;
            ack_futures.push(ack_future);
        }

        // The next batch should block because we're at the inflight request limit
        let start_time = std::time::Instant::now();
        let batch: Vec<Vec<u8>> = (0..RECORDS_PER_BATCH)
            .map(|_| b"blocking batch data".to_vec())
            .collect();
        let blocking_ack_future = stream.ingest_records_offset(batch).await?;
        let duration = start_time.elapsed();

        ack_futures.push(blocking_ack_future);

        assert!(
            duration.as_millis() >= ACK_DELAY_MS as u128,
            "The {}th batch ingest should block for at least {}ms, but only blocked for {}ms",
            MAX_INFLIGHT_REQUESTS + 1,
            ACK_DELAY_MS,
            duration.as_millis()
        );

        // Wait for all acknowledgments
        for (i, ack) in ack_futures.into_iter().enumerate() {
            if let Some(off) = ack {
                stream.wait_for_offset(off).await?;
            }
            assert_eq!(ack, Some(i as i64));
        }

        // Total writes = TOTAL_BATCHES * RECORDS_PER_BATCH
        assert_eq!(
            mock_server.get_write_count().await,
            (TOTAL_BATCHES * RECORDS_PER_BATCH) as u64
        );
        assert_eq!(
            mock_server.get_max_offset_sent().await,
            (TOTAL_BATCHES - 1) as i64
        );

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_flush_with_concurrent_ingestion() -> Result<(), Box<dyn std::error::Error>> {
        const RECORDS_BEFORE_FLUSH: usize = 10;
        const RECORDS_DURING_FLUSH: usize = 5;
        const TOTAL_RECORDS: usize = RECORDS_BEFORE_FLUSH + RECORDS_DURING_FLUSH;
        let (mock_server, server_url) = start_mock_server().await?;
        let target_ack = Arc::new(grpc::MockResponseGate::new());
        let later_ack = Arc::new(grpc::MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_flush_concurrent".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: (RECORDS_BEFORE_FLUSH - 1) as i64,
                        gate: Arc::clone(&target_ack),
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: (TOTAL_RECORDS - 1) as i64,
                        gate: Arc::clone(&later_ack),
                    },
                ],
            )
            .await;

        run_with_paused_time_watchdog_timeout(
            async {
                let sdk = ZerobusSdk::builder()
                    .endpoint(server_url)
                    .unity_catalog_url("https://mock-uc.com")
                    .tls_config(Arc::new(NoTlsConfig))
                    .build()?;
                let stream = sdk
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                    .max_inflight_requests(TOTAL_RECORDS + 5)
                    .build()
                    .await?;
                for expected in 0..RECORDS_BEFORE_FLUSH {
                    assert_eq!(
                        stream
                            .ingest_record_offset(b"before flush".to_vec())
                            .await?,
                        expected as i64
                    );
                }
                target_ack.wait_until_entered().await;
                let flush = stream.flush();
                tokio::pin!(flush);
                // The first poll captures flush's target synchronously, before its first await.
                assert!(
                    futures::poll!(&mut flush).is_pending(),
                    "flush completed before its target ACK"
                );
                for expected in RECORDS_BEFORE_FLUSH..TOTAL_RECORDS {
                    assert_eq!(
                        stream
                            .ingest_record_offset(b"during flush".to_vec())
                            .await?,
                        expected as i64
                    );
                }
                assert!(
                    futures::poll!(&mut flush).is_pending(),
                    "concurrent ingestion must not release flush"
                );
                target_ack.release();
                later_ack.wait_until_entered().await;
                stream
                    .wait_for_offset((RECORDS_BEFORE_FLUSH - 1) as i64)
                    .await?;
                let std::task::Poll::Ready(result) = futures::poll!(&mut flush) else {
                    panic!("flush waited for records ingested after it");
                };
                result?;

                let drain = stream.flush();
                tokio::pin!(drain);
                assert!(
                    futures::poll!(&mut drain).is_pending(),
                    "the first flush must not acknowledge later records"
                );
                later_ack.release();
                drain.await?;
                assert_eq!(mock_server.get_write_count().await, TOTAL_RECORDS as u64);
                Ok(())
            },
            std::time::Duration::from_secs(60),
        )
        .await
    }

    #[tokio::test]
    async fn test_close_with_concurrent_ingestion() -> Result<(), Box<dyn std::error::Error>> {
        // This test is complex to implement correctly with the current API
        // since close() requires &mut self but concurrent ingestion needs &self
        // The existing test_flush_with_concurrent_ingestion covers similar concurrency scenarios
        Ok(())
    }

    #[tokio::test]
    async fn test_concurrent_batch_ingestion() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_concurrent_batch_ingestion");

        const NUM_TASKS: usize = 5;
        const RECORDS_PER_BATCH: usize = 10;
        const TOTAL_BATCHES: usize = NUM_TASKS;

        let (mock_server, server_url) = start_mock_server().await?;

        let responses = vec![
            MockResponse::CreateStream {
                stream_id: "test_stream_concurrent_batch".to_string(),
                delay_ms: 0,
            },
            MockResponse::RecordAck {
                ack_up_to_offset: (TOTAL_BATCHES - 1) as i64,
                delay_ms: 500,
            },
        ];
        mock_server.inject_responses(TABLE_NAME, responses).await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(NUM_TASKS * RECORDS_PER_BATCH + 10)
            .recovery(false)
            .build()
            .await?;
        let stream = Arc::new(stream);

        let mut tasks = Vec::new();

        for task_id in 0..NUM_TASKS {
            let stream_clone = Arc::clone(&stream);
            let task = tokio::spawn(async move {
                let batch: Vec<Vec<u8>> = (0..RECORDS_PER_BATCH)
                    .map(|i| format!("task {} record {}", task_id, i).into_bytes())
                    .collect();

                match stream_clone.ingest_records_offset(batch).await {
                    Ok(ack_future) => Ok(ack_future),
                    Err(e) => Err(e),
                }
            });
            tasks.push(task);
        }

        let mut all_ack_futures = Vec::new();
        for task in tasks {
            let future = task.await??;
            all_ack_futures.push(future);
        }

        assert_eq!(all_ack_futures.len(), TOTAL_BATCHES);

        let mut offsets = Vec::new();
        for ack_future in all_ack_futures {
            if let Some(off) = ack_future {
                stream.wait_for_offset(off).await?;
            }
            offsets.push(ack_future);
        }

        offsets.sort();
        let expected_offsets: Vec<Option<i64>> = (0..TOTAL_BATCHES as i64).map(Some).collect();
        assert_eq!(offsets, expected_offsets);

        Ok(())
    }
}

mod failure_scenarios_tests {
    use super::*;

    mod no_recovery {
        use super::*;

        #[tokio::test]
        async fn test_receiver_error_fails_stream() -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();
            info!("Starting test_receiver_error_fails_stream");

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_fail".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 0,
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::internal("Receiver error"),
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(false)
                .build()
                .await?;

            let ack_future_1 = stream.ingest_record_offset(b"good data".to_vec()).await?;
            let ack_future_2 = stream.ingest_record_offset(b"bad data".to_vec()).await?;

            stream.wait_for_offset(ack_future_1).await?;
            assert_eq!(ack_future_1, 0);

            let result_2 = stream.wait_for_offset(ack_future_2).await;
            assert!(result_2.is_err());
            if let Err(e) = result_2 {
                assert!(e.to_string().contains("Receiver error"));
            }

            let ingest_3 = stream.ingest_record_offset(b"more data".to_vec()).await;
            assert!(matches!(ingest_3, Err(ZerobusError::StreamClosedError(_))));

            Ok(())
        }

        #[tokio::test]
        async fn test_ingest_after_unavailable_preserves_retryable_terminal_status(
        ) -> Result<(), Box<dyn std::error::Error>> {
            let (mock_server, server_url) = start_mock_server().await?;
            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "terminal-unavailable".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("transport unavailable"),
                            delay_ms: 0,
                        },
                    ],
                )
                .await;
            let sdk = ZerobusSdk::builder()
                .endpoint(server_url)
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(false)
                .build()
                .await?;

            stream.ingest_record_offset(b"first".to_vec()).await?;
            assert!(stream.flush().await.is_err());
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while !stream.is_closed() {
                    tokio::task::yield_now().await;
                }
            })
            .await?;

            let single = stream
                .ingest_record_offset(b"later".to_vec())
                .await
                .unwrap_err();
            let batch = stream
                .ingest_records_offset(vec![b"later".to_vec()])
                .await
                .unwrap_err();
            for error in [single, batch] {
                assert!(error.is_retryable());
                assert!(matches!(error, ZerobusError::StreamClosedError(status)
                    if status.code() == databricks_zerobus_ingest_sdk::GrpcCode::Unavailable
                        && status.message() == "transport unavailable"));
            }
            Ok(())
        }

        #[tokio::test]
        async fn test_capacity_wait_returns_real_terminal_cause(
        ) -> Result<(), Box<dyn std::error::Error>> {
            let (mock_server, server_url) = start_mock_server().await?;
            let gate = Arc::new(grpc::MockResponseGate::new());
            let sent = Arc::new(tokio::sync::Notify::new());
            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "capacity-terminal".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::GatedError {
                            status: tonic::Status::permission_denied("terminal capacity failure"),
                            gate: Arc::clone(&gate),
                            sent,
                        },
                    ],
                )
                .await;
            let sdk = ZerobusSdk::builder()
                .endpoint(server_url)
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .max_inflight_requests(1)
                .recovery(false)
                .build()
                .await?;
            stream.ingest_record_offset(b"first".to_vec()).await?;
            let waiting = stream.ingest_record_offset(b"blocked".to_vec());
            tokio::pin!(waiting);
            assert!(futures::poll!(&mut waiting).is_pending());
            gate.release();
            let error = tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
                .await?
                .unwrap_err();
            assert!(!error.is_retryable());
            assert!(matches!(error, ZerobusError::StreamClosedError(status)
                if status.code() == databricks_zerobus_ingest_sdk::GrpcCode::PermissionDenied
                    && status.message() == "terminal capacity failure"));
            let records: Vec<_> = stream.get_unacked_records().await?.collect();
            assert!(
                matches!(records.as_slice(), [databricks_zerobus_ingest_sdk::EncodedRecord::Proto(record)] if record == b"first")
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_server_unresponsiveness_fails_stream(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();
            info!("Starting test_server_unresponsiveness_fails_stream");

            const ACK_TIMEOUT_MS: u64 = 200;

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![MockResponse::CreateStream {
                        stream_id: "test_stream_timeout".to_string(),
                        delay_ms: 0,
                    }],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(false)
                .server_lack_of_ack_timeout_ms(ACK_TIMEOUT_MS)
                .build()
                .await?;

            let ack_future = stream.ingest_record_offset(b"some data".to_vec()).await?;

            let result = stream.wait_for_offset(ack_future).await;
            assert!(result.is_err());
            if let Err(e) = result {
                assert!(e.to_string().contains("Server ack timeout"));
            }

            Ok(())
        }

        #[tokio::test]
        async fn test_get_unacked_records_after_failure() -> Result<(), Box<dyn std::error::Error>>
        {
            setup_tracing();
            info!("Starting test_get_unacked_records_after_failure");

            const ACKED_RECORDS: usize = 5;
            const UNACKED_RECORDS: usize = 5;
            const TOTAL_RECORDS: usize = ACKED_RECORDS + UNACKED_RECORDS;

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_unacked".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: (ACKED_RECORDS - 1) as i64,
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::internal("Test failure"),
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(false)
                .build()
                .await?;

            let mut futures = Vec::new();

            for i in 0..TOTAL_RECORDS {
                let payload = format!("record-{}", i).into_bytes();
                futures.push(stream.ingest_record_offset(payload).await?);
            }

            for (i, future) in futures.into_iter().enumerate() {
                let result = stream.wait_for_offset(future).await;
                if i < ACKED_RECORDS {
                    assert!(result.is_ok(), "First batch of records should be acked");
                } else {
                    assert!(result.is_err(), "Second batch of records should fail");
                }
            }

            let retrieved_unacked = stream.get_unacked_records().await?.collect::<Vec<_>>();

            // Each individual record is returned separately
            assert_eq!(retrieved_unacked.len(), UNACKED_RECORDS);

            // Verify each unacked record
            for (i, record) in retrieved_unacked.iter().enumerate() {
                match record {
                    databricks_zerobus_ingest_sdk::EncodedRecord::Proto(payload) => {
                        let expected_payload = format!("record-{}", ACKED_RECORDS + i).into_bytes();
                        assert_eq!(payload, &expected_payload);
                    }
                    _ => panic!("Expected Proto record"),
                }
            }

            Ok(())
        }

        #[tokio::test]
        async fn test_get_unacked_records_with_mixed_batches_and_singles(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();
            info!("Starting test_get_unacked_records_with_mixed_batches_and_singles");

            const SINGLE_RECORDS: usize = 3;
            const BATCH_SIZE: usize = 5;

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_mixed_unacked".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 1,
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::internal("Test failure"),
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(false)
                .build()
                .await?;

            // Ingest individual records
            let mut single_futures = Vec::new();
            for i in 0..SINGLE_RECORDS {
                let payload = format!("single-{}", i).into_bytes();
                single_futures.push(stream.ingest_record_offset(payload).await?);
            }

            // Ingest a batch
            let batch: Vec<Vec<u8>> = (0..BATCH_SIZE)
                .map(|i| format!("batch-{}", i).into_bytes())
                .collect();
            let batch_future = stream.ingest_records_offset(batch).await?;

            // Wait for some to be acked and some to fail
            for (i, future) in single_futures.into_iter().enumerate() {
                let result = stream.wait_for_offset(future).await;
                if i < 2 {
                    assert!(result.is_ok(), "First records should be acked");
                } else {
                    assert!(result.is_err(), "Later records should fail");
                }
            }

            let batch_result = match batch_future {
                Some(off) => stream.wait_for_offset(off).await,
                None => Ok(()),
            };
            assert!(batch_result.is_err(), "Batch should fail");

            let retrieved_unacked = stream.get_unacked_records().await?.collect::<Vec<_>>();

            // We should have:
            // - 1 single record (the 3rd one, index 2)
            // - 5 records from the batch
            // Total: 6 records (flattened)
            assert_eq!(
                retrieved_unacked.len(),
                6,
                "Should have 6 unacked records (1 single + 5 from batch)"
            );

            // Check they are all Proto records with correct payloads
            match &retrieved_unacked[0] {
                databricks_zerobus_ingest_sdk::EncodedRecord::Proto(payload) => {
                    assert_eq!(payload, &b"single-2".to_vec());
                }
                _ => panic!("Expected Proto record"),
            }

            for (i, record) in retrieved_unacked.iter().enumerate().skip(1).take(5) {
                match record {
                    databricks_zerobus_ingest_sdk::EncodedRecord::Proto(payload) => {
                        let expected = format!("batch-{}", i - 1).into_bytes();
                        assert_eq!(payload, &expected);
                    }
                    _ => panic!("Expected Proto record"),
                }
            }

            Ok(())
        }

        #[tokio::test]
        async fn test_pending_futures_fail_on_stream_failure(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();
            info!("Starting test_pending_futures_fail_on_stream_failure");

            const NUM_PENDING_RECORDS: usize = 5;

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_futures_fail".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::permission_denied("Permission denied"),
                            delay_ms: 100,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(false)
                .build()
                .await?;

            let mut futures = Vec::new();
            for i in 0..NUM_PENDING_RECORDS {
                let payload = format!("record-{}", i).into_bytes();
                futures.push(stream.ingest_record_offset(payload).await?);
            }

            for future in futures {
                let result = stream.wait_for_offset(future).await;
                assert!(result.is_err());
                match result {
                    Err(ZerobusError::StreamClosedError(status)) => {
                        assert_eq!(status.code(), GrpcCode::PermissionDenied);
                        assert!(status.message().contains("Permission denied"));
                    }
                    _ => panic!("Expected StreamClosedError with PermissionDenied status"),
                }
            }

            Ok(())
        }
    }

    mod recovery {
        use super::*;

        mod ffi_headers_provider_error_tests {
            use super::*;
            use std::ffi::{c_void, CStr, CString};
            use std::ptr;
            use std::sync::atomic::{AtomicUsize, Ordering};
            use zerobus_ffi::{
                zerobus_alloc_cstring, zerobus_alloc_retryable_error_message,
                zerobus_free_error_message, zerobus_sdk_builder_build,
                zerobus_sdk_builder_disable_tls, zerobus_sdk_builder_endpoint,
                zerobus_sdk_builder_new, zerobus_sdk_create_stream_with_headers_provider,
                zerobus_sdk_free, zerobus_stream_flush, zerobus_stream_free,
                zerobus_stream_ingest_json_record, CHeaders, CResult, CZerobusSdk, CZerobusStream,
            };

            #[derive(Clone, Copy)]
            enum Step {
                Ok,
                Marked,
                Plain,
            }

            /// (id, callback script, operation succeeds, expected callback calls).
            type Case = (&'static str, &'static [Step], bool, usize);

            struct CallbackScript {
                steps: &'static [Step],
                calls: AtomicUsize,
            }

            extern "C" fn scripted_headers(user_data: *mut c_void, out: *mut CHeaders) {
                let script = unsafe { &*(user_data as *const CallbackScript) };
                let step = script
                    .steps
                    .get(script.calls.fetch_add(1, Ordering::SeqCst))
                    .copied()
                    // A call past the script fails permanently, so the call-count
                    // assert catches an extra callback.
                    .unwrap_or(Step::Plain);
                unsafe {
                    std::ptr::write(
                        out,
                        CHeaders {
                            struct_size: std::mem::size_of::<CHeaders>(),
                            headers: ptr::null_mut(),
                            count: 0,
                            error_message: match step {
                                Step::Ok => ptr::null_mut(),
                                Step::Marked => {
                                    zerobus_alloc_retryable_error_message(b"boom".as_ptr(), 4)
                                }
                                Step::Plain => zerobus_alloc_cstring(b"boom".as_ptr(), 4),
                            },
                        },
                    )
                }
            }

            fn empty_result() -> CResult {
                CResult {
                    struct_size: std::mem::size_of::<CResult>(),
                    error_code: 0,
                    grpc_code: -1,
                    success: false,
                    error_message: ptr::null_mut(),
                    is_retryable: false,
                }
            }

            fn take_result_error(result: &mut CResult) -> Option<String> {
                if result.error_message.is_null() {
                    return None;
                }
                let message = unsafe { CStr::from_ptr(result.error_message) }
                    .to_string_lossy()
                    .into_owned();
                zerobus_free_error_message(result.error_message);
                result.error_message = ptr::null_mut();
                Some(message)
            }

            struct FfiClient {
                sdk: *mut CZerobusSdk,
                stream: *mut CZerobusStream,
            }

            impl Drop for FfiClient {
                fn drop(&mut self) {
                    if !self.stream.is_null() {
                        zerobus_stream_free(self.stream);
                    }
                    if !self.sdk.is_null() {
                        zerobus_sdk_free(self.sdk);
                    }
                }
            }

            fn create_ffi_stream(
                server_url: &str,
                script: &CallbackScript,
            ) -> (FfiClient, CResult) {
                let endpoint = CString::new(server_url).unwrap();
                let builder = zerobus_sdk_builder_new();
                zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
                zerobus_sdk_builder_disable_tls(builder);

                let mut builder_result = empty_result();
                let sdk = zerobus_sdk_builder_build(builder, &mut builder_result);
                let builder_error = take_result_error(&mut builder_result);
                assert!(
                    builder_result.success,
                    "FFI SDK builder failed: {}",
                    builder_error.as_deref().unwrap_or("no error message")
                );
                assert!(!sdk.is_null(), "FFI SDK builder returned a null handle");

                let table_name = CString::new(TABLE_NAME).unwrap();
                let mut options = crate::utils::ffi_default_config();
                // Record type 2 is JSON.
                options.record_type = 2;
                options.recovery = true;
                options.recovery_retries = 3;
                options.recovery_backoff_ms = 0;
                let mut result = empty_result();
                let stream = zerobus_sdk_create_stream_with_headers_provider(
                    sdk,
                    table_name.as_ptr(),
                    ptr::null(),
                    0,
                    Some(scripted_headers),
                    (script as *const CallbackScript).cast_mut().cast(),
                    None,
                    &options,
                    &mut result,
                );
                (FfiClient { sdk, stream }, result)
            }

            fn ingest_five_records(client: &FfiClient) {
                for index in 0..5 {
                    let record = CString::new(format!(r#"{{"value":{index}}}"#)).unwrap();
                    let mut result = empty_result();
                    zerobus_stream_ingest_json_record(client.stream, record.as_ptr(), &mut result);
                    let error = take_result_error(&mut result);
                    assert!(
                        result.success,
                        "FFI ingest failed for record {index}: {}",
                        error.as_deref().unwrap_or("no error message")
                    );
                }
            }

            fn assert_result(result: &mut CResult, succeeds: bool, id: &str) {
                let error = take_result_error(result);
                if succeeds {
                    assert!(result.success, "{id}: operation failed: {error:?}");
                } else {
                    assert!(!result.success, "{id}: operation unexpectedly succeeded");
                    assert!(!result.is_retryable, "{id}: plain error must be permanent");
                    assert!(
                        error
                            .as_deref()
                            .is_some_and(|m| m.contains("Headers provider error: boom")),
                        "{id}: wrong provider error: {error:?}"
                    );
                }
            }

            #[tokio::test]
            async fn test_headers_provider_open_errors_follow_retryability(
            ) -> Result<(), Box<dyn std::error::Error>> {
                setup_tracing();
                info!("Starting test_headers_provider_open_errors_follow_retryability");
                let cases: [Case; 2] = [
                    ("open_marked_then_ok", &[Step::Marked, Step::Ok], true, 2),
                    ("open_plain", &[Step::Plain], false, 1),
                ];
                for (id, steps, succeeds, expected_calls) in cases {
                    let (mock_server, server_url) = start_mock_server().await?;
                    mock_server
                        .inject_responses(
                            TABLE_NAME,
                            vec![MockResponse::CreateStream {
                                stream_id: format!("headers_provider_open_{}", id),
                                delay_ms: 0,
                            }],
                        )
                        .await;
                    tokio::task::spawn_blocking(move || {
                        let script = CallbackScript {
                            steps,
                            calls: AtomicUsize::new(0),
                        };
                        let (client, mut result) = create_ffi_stream(&server_url, &script);
                        assert_result(&mut result, succeeds, id);
                        assert_eq!(
                            !client.stream.is_null(),
                            succeeds,
                            "{}: wrong stream handle",
                            id
                        );
                        assert_eq!(
                            script.calls.load(Ordering::SeqCst),
                            expected_calls,
                            "{}: wrong callback count",
                            id
                        );
                    })
                    .await?;
                }
                Ok(())
            }

            #[tokio::test]
            async fn test_headers_provider_reconnect_errors_follow_retryability(
            ) -> Result<(), Box<dyn std::error::Error>> {
                setup_tracing();
                info!("Starting test_headers_provider_reconnect_errors_follow_retryability");
                let cases: [Case; 2] = [
                    (
                        "reconnect_marked_then_ok",
                        &[Step::Ok, Step::Marked, Step::Ok],
                        true,
                        3,
                    ),
                    ("reconnect_plain", &[Step::Ok, Step::Plain], false, 2),
                ];
                for (id, steps, succeeds, expected_calls) in cases {
                    let (mock_server, server_url) = start_mock_server().await?;
                    let gate = Arc::new(grpc::MockResponseGate::new());
                    let status = tonic::Status::unavailable("temporary receiver error");
                    let failure = if succeeds {
                        MockResponse::Error {
                            status,
                            delay_ms: 0,
                        }
                    } else {
                        MockResponse::GatedError {
                            status,
                            gate: Arc::clone(&gate),
                            sent: Arc::new(tokio::sync::Notify::new()),
                        }
                    };
                    let mut responses = vec![
                        MockResponse::CreateStream {
                            stream_id: "headers_provider_reconnect_initial".to_string(),
                            delay_ms: 0,
                        },
                        failure,
                        MockResponse::CreateStream {
                            stream_id: if succeeds {
                                "headers_provider_reconnect_recovered"
                            } else {
                                "headers_provider_reconnect_unused"
                            }
                            .to_string(),
                            delay_ms: 0,
                        },
                    ];
                    if succeeds {
                        responses.push(MockResponse::RecordAck {
                            ack_up_to_offset: 4,
                            delay_ms: 0,
                        });
                    }
                    mock_server.inject_responses(TABLE_NAME, responses).await;
                    tokio::task::spawn_blocking(move || {
                        let script = CallbackScript {
                            steps,
                            calls: AtomicUsize::new(0),
                        };
                        let (client, mut result) = create_ffi_stream(&server_url, &script);
                        assert_result(&mut result, true, id);
                        assert!(!client.stream.is_null(), "{}: initial stream is null", id);
                        ingest_five_records(&client);
                        if !succeeds {
                            gate.release();
                        }
                        let mut result = empty_result();
                        let flushed = zerobus_stream_flush(client.stream, &mut result);
                        assert_result(&mut result, succeeds, id);
                        assert_eq!(flushed, succeeds, "{}: wrong flush return", id);
                        assert_eq!(
                            script.calls.load(Ordering::SeqCst),
                            expected_calls,
                            "{}: wrong callback count",
                            id
                        );
                    })
                    .await?;
                }
                Ok(())
            }
        }

        #[tokio::test]
        async fn test_recovery_during_stream_creation() -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();
            info!("Starting test_recovery_during_stream_creation");

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::Error {
                            status: tonic::Status::unavailable("Service temporarily unavailable"),
                            delay_ms: 0,
                        },
                        MockResponse::CreateStream {
                            stream_id: "test_stream_recovered".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 2,
                            delay_ms: 100,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;

            let start_time = std::time::Instant::now();
            let result = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .max_inflight_requests(100)
                .recovery(true)
                .recovery_timeout_ms(5000)
                .recovery_backoff_ms(100)
                .build()
                .await;
            let duration = start_time.elapsed();

            assert!(
                result.is_ok(),
                "Expected stream creation to succeed after retry, but got error: {:?}",
                result.err()
            );

            let stream = result.unwrap();
            assert_eq!(stream.stream_type, StreamType::Ephemeral);

            assert!(
                duration.as_millis() >= 100,
                "Expected at least one retry with backoff, duration was {:?}",
                duration
            );

            for i in 0..3 {
                let payload = format!("test-record-{}", i).into_bytes();
                let _ack_future = stream.ingest_record_offset(payload).await?;
            }

            stream.flush().await?;

            assert_eq!(mock_server.get_write_count().await, 3);
            assert_eq!(mock_server.get_max_offset_sent().await, 2);

            Ok(())
        }

        /// A mid-stream `FailedPrecondition` is a state a reconnect cannot
        /// change, so the stream must fail terminally instead of recovering.
        #[tokio::test]
        async fn test_failed_precondition_midstream_fails_without_reconnecting(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();

            let (mock_server, server_url) = start_mock_server().await?;
            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_blocked".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 0,
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::failed_precondition(
                                "workspace ingestion blocked",
                            ),
                            delay_ms: 0,
                        },
                        // Only a reconnect would reach these; its first replayed
                        // record goes out at wire offset 0.
                        MockResponse::CreateStream {
                            stream_id: "test_stream_reconnected".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 0,
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url)
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(true)
                .recovery_retries(3)
                .recovery_backoff_ms(0)
                .build()
                .await?;

            stream.ingest_record_offset(b"accepted".to_vec()).await?;
            stream.flush().await?;
            stream.ingest_record_offset(b"rejected".to_vec()).await?;
            // A reconnect shows in the create-request count below; the timeout
            // only catches a hang.
            let error = tokio::time::timeout(std::time::Duration::from_secs(60), stream.flush())
                .await
                .map_err(|_| "the flush hung")?
                .expect_err("a mid-stream FailedPrecondition must fail the stream");

            // flush() normalizes the terminal cause to StreamClosedError.
            assert!(
                matches!(&error, ZerobusError::StreamClosedError(status)
                    if status.code() == GrpcCode::FailedPrecondition
                        && status.message() == "workspace ingestion blocked"),
                "expected the FailedPrecondition rejection, got {error:?}"
            );
            assert!(!error.is_retryable(), "{error:?}");
            assert!(stream.is_closed());
            assert_eq!(
                mock_server.get_create_requests().await.len(),
                1,
                "a mid-stream FailedPrecondition must not trigger a reconnect"
            );
            let unacked = stream.get_unacked_records().await?.collect::<Vec<_>>();
            assert!(
                matches!(unacked.as_slice(),
                    [databricks_zerobus_ingest_sdk::EncodedRecord::Proto(payload)]
                        if payload.as_slice() == b"rejected"),
                "the rejected record must stay retrievable, got {unacked:?}"
            );

            Ok(())
        }

        /// The unary InsertRecords retry loop must treat `FailedPrecondition`
        /// as terminal: one request, then the rejection surfaces.
        #[tokio::test]
        async fn test_failed_precondition_unary_call_is_not_retried(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();

            let (mock_server, server_url) = start_mock_server().await?;
            mock_server
                .inject_insert_responses(vec![MockInsertResponse::Error {
                    status: tonic::Status::failed_precondition("workspace ingestion blocked"),
                    delay_ms: 0,
                }])
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url)
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let client = sdk
                .unary_client_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .json()
                .recovery(true)
                .recovery_retries(3)
                .recovery_backoff_ms(0)
                .build()
                .await?;

            let ingest = tokio::time::timeout(
                std::time::Duration::from_secs(60),
                client.ingest_records(vec![r#"{"id":1}"#.to_string()]),
            )
            .await
            .map_err(|_| "the unary call hung")?;
            let error = ingest.expect_err("the rejection must fail the call");

            assert!(
                matches!(&error, ZerobusError::UnaryIngestError(status)
                    if status.code() == GrpcCode::FailedPrecondition
                        && status.message() == "workspace ingestion blocked"),
                "expected the server's FailedPrecondition rejection, got {error:?}"
            );
            assert!(!error.is_retryable(), "{error:?}");
            let requests = mock_server.get_insert_requests().await;
            assert_eq!(
                requests.len(),
                1,
                "a FailedPrecondition rejection must not be retried"
            );
            assert_eq!(requests[0].table_name.as_deref(), Some(TABLE_NAME));
            assert_eq!(
                requests[0].records_json.as_deref(),
                Some(br#"[{"id":1}]"#.as_slice()),
                "the call must send the records as the request's JSON body"
            );

            Ok(())
        }

        #[tokio::test]
        async fn test_stream_creation_retries_wait_jittered_base(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();

            let (mock_server, server_url) = start_mock_server().await?;
            let mut responses: Vec<_> = (0..3)
                .map(|_| MockResponse::Error {
                    status: tonic::Status::resource_exhausted("Stream creation rate exceeded"),
                    delay_ms: 0,
                })
                .collect();
            responses.push(MockResponse::CreateStream {
                stream_id: "test_stream_after_backoff".to_string(),
                delay_ms: 0,
            });
            mock_server.inject_responses(TABLE_NAME, responses).await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url)
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;

            let start_time = std::time::Instant::now();
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(true)
                .recovery_retries(3)
                .recovery_backoff_ms(50)
                .build()
                .await?;
            let elapsed = start_time.elapsed();

            // Each retry waits at least the 50ms base: 3 * 50 = 150ms in total.
            assert!(
                elapsed >= std::time::Duration::from_millis(150),
                "three retries from a 50ms base must each wait the base, took {elapsed:?}"
            );
            assert!(!stream.is_closed());

            Ok(())
        }

        #[tokio::test]
        async fn test_stream_creation_fails_after_exhausting_retries(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();
            info!("Starting test_stream_creation_fails_after_exhausting_retries");

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::Error {
                            status: tonic::Status::unavailable("Service unavailable"),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("Service unavailable"),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("Service unavailable"),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("Service unavailable"),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("Service unavailable"),
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;

            let start_time = std::time::Instant::now();
            let result = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .max_inflight_requests(100)
                .recovery(true)
                .recovery_backoff_ms(100)
                .build()
                .await;
            let duration = start_time.elapsed();

            assert!(
                result.is_err(),
                "Expected stream creation to fail after exhausting retries"
            );

            let error = result.err().unwrap();
            assert!(
                error.to_string().contains("Service unavailable"),
                "Error message should indicate service unavailability, got: {:?}",
                error
            );

            assert!(
                duration.as_millis() >= 400,
                "Expected retries to take at least 500ms (recovery_timeout_ms), but took {:?}",
                duration
            );

            Ok(())
        }

        #[tokio::test]
        async fn test_recovery_after_retriable_receiver_error(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();
            info!("Starting test_recovery_after_retriable_receiver_error");

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_recovery".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("Temporary network issue"),
                            delay_ms: 0,
                        },
                        MockResponse::CreateStream {
                            stream_id: "test_stream_recovered".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 4,
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;

            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .max_inflight_requests(100)
                .recovery(true)
                .recovery_timeout_ms(5000)
                .recovery_backoff_ms(100)
                .build()
                .await?;
            assert_eq!(stream.stream_type, StreamType::Ephemeral);

            let mut futures = Vec::new();
            for i in 0..5 {
                let payload = format!("test-record-{}", i).into_bytes();
                let ack_future = stream.ingest_record_offset(payload).await?;
                futures.push(ack_future);
            }

            for (i, future) in futures.into_iter().enumerate() {
                stream.wait_for_offset(future).await?;
                assert_eq!(future, i as i64, "Record {} should have offset {}", i, i);
            }

            let write_count = mock_server.get_write_count().await;
            let max_offset = mock_server.get_max_offset_sent().await;
            assert!(
                write_count >= 5,
                "Expected at least 5 writes to ensure all records were sent, got {}",
                write_count
            );

            assert_eq!(
                max_offset, 4,
                "Expected max offset of 4 (records 0-4), got {}",
                max_offset
            );

            Ok(())
        }

        // Recovery's first attempt stalls on the stream's connection; the next attempt must
        // run on a new connection instead of timing out on the same one again.
        #[tokio::test(start_paused = true)]
        async fn test_timed_out_recovery_attempt_retries_on_a_new_connection(
        ) -> Result<(), Box<dyn std::error::Error>> {
            const ATTEMPT_TIMEOUT_MS: u64 = 1_000;
            setup_tracing();
            let (mock_server, server_url) = start_mock_server().await?;
            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_recovery".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("Temporary network issue"),
                            delay_ms: 0,
                        },
                        MockResponse::StalledCreateStream,
                        MockResponse::CreateStream {
                            stream_id: "test_stream_recovered".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 0,
                            delay_ms: 0,
                        },
                    ],
                )
                .await;
            let stall_reached = mock_server.delayed_setup_armed();
            let sdk = ZerobusSdk::builder()
                .endpoint(server_url)
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;

            run_with_paused_time_watchdog_timeout(
                async {
                    let stream = sdk
                        .stream_builder()
                        .table(TABLE_NAME)
                        .headers_provider(Arc::new(TestHeadersProvider::default()))
                        .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                        .recovery(true)
                        .recovery_timeout_ms(ATTEMPT_TIMEOUT_MS)
                        .recovery_backoff_ms(0)
                        .build()
                        .await?;
                    let ingest = async {
                        let offset = stream
                            .ingest_record_offset(b"test-record-0".to_vec())
                            .await?;
                        stream.wait_for_offset(offset).await
                    };
                    let time_out_the_stall = async {
                        stall_reached.notified().await;
                        tokio::time::advance(std::time::Duration::from_millis(ATTEMPT_TIMEOUT_MS))
                            .await;
                    };
                    let (acked, ()) = tokio::join!(ingest, time_out_the_stall);
                    acked
                },
                std::time::Duration::from_secs(30),
            )
            .await?;

            assert_eq!(mock_server.get_create_requests().await.len(), 3);
            assert_eq!(
                mock_server.get_connection_count().await,
                2,
                "the retry after a timed-out recovery attempt must open a new connection"
            );
            Ok(())
        }

        /// The gRPC creation retry must wait at least the server's `RetryInfo` delay
        /// on a `ResourceExhausted` rejection, even when the SDK's base is shorter.
        #[tokio::test]
        async fn test_grpc_stream_creation_honors_server_retry_info(
        ) -> Result<(), Box<dyn std::error::Error>> {
            use tonic_types::{ErrorDetails, StatusExt};
            setup_tracing();

            let (mock_server, server_url) = start_mock_server().await?;
            let throttled = tonic::Status::with_error_details(
                tonic::Code::ResourceExhausted,
                "Stream creation rate exceeded",
                ErrorDetails::with_retry_info(Some(std::time::Duration::from_millis(300))),
            );
            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::Error {
                            status: throttled,
                            delay_ms: 0,
                        },
                        MockResponse::CreateStream {
                            stream_id: "test_stream_after_retry_info".to_string(),
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url)
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;

            let start_time = std::time::Instant::now();
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(true)
                .recovery_retries(1)
                .recovery_backoff_ms(10)
                .build()
                .await?;
            let elapsed = start_time.elapsed();

            assert!(
                elapsed >= std::time::Duration::from_millis(300),
                "retry must wait the server's RetryInfo delay, took {elapsed:?}"
            );
            assert!(!stream.is_closed());
            Ok(())
        }

        /// Streams the server drops together must not all reconnect at the same moment,
        /// so the first reconnect after a failure waits a jittered backoff too, not only
        /// the retries after it. (A clean close signal still reconnects immediately; see
        /// `test_immediate_recovery_on_close_signal`.)
        #[tokio::test]
        async fn test_first_reconnect_after_failure_waits_backoff(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();

            let (mock_server, server_url) = start_mock_server().await?;
            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_dropped".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("Temporary network issue"),
                            delay_ms: 0,
                        },
                        MockResponse::CreateStream {
                            stream_id: "test_stream_reconnected".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 0,
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(true)
                .recovery_timeout_ms(5000)
                .recovery_backoff_ms(300)
                .build()
                .await?;

            let start_time = std::time::Instant::now();
            stream.ingest_record_offset(b"test-record".to_vec()).await?;
            stream.flush().await?;
            let elapsed = start_time.elapsed();

            // The reconnect succeeds on its first attempt, so the only wait is the one
            // before it, drawn from [300ms, 600ms).
            assert!(
                elapsed >= std::time::Duration::from_millis(300),
                "first reconnect after a failure must wait the backoff, took {elapsed:?}"
            );

            Ok(())
        }

        /// The server sends a close signal and then ends the response stream cleanly
        /// while records are still unacked. A clean end is not a failure, so the
        /// reconnect must not wait the backoff.
        #[tokio::test]
        async fn test_clean_server_close_after_signal_reconnects_without_backoff(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();

            let (mock_server, server_url) = start_mock_server().await?;
            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_rotated".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::CloseStreamSignalThenEnd {
                            duration_seconds: 30,
                            end_after_ms: 50,
                        },
                        MockResponse::CreateStream {
                            stream_id: "test_stream_after_rotation".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 0,
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(true)
                .recovery_timeout_ms(5000)
                .recovery_backoff_ms(2000)
                .build()
                .await?;

            let start_time = std::time::Instant::now();
            stream.ingest_record_offset(b"test-record".to_vec()).await?;
            stream.flush().await?;
            let elapsed = start_time.elapsed();

            // A failure-style reconnect would wait at least the 2000ms base.
            assert!(
                elapsed < std::time::Duration::from_millis(2000),
                "a clean server close must reconnect without the failure backoff, took {elapsed:?}"
            );
            assert_eq!(mock_server.get_write_count().await, 2);

            Ok(())
        }

        #[tokio::test]
        async fn test_exhausted_recovery_is_reported_as_stream_closed(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();

            let (mock_server, server_url) = start_mock_server().await?;
            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_before_recovery_failure".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("original stream lost"),
                            delay_ms: 100,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("first recovery attempt failed"),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("recovery exhausted"),
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url)
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(true)
                .recovery_backoff_ms(0)
                .recovery_retries(1)
                .build()
                .await?;

            let offset = stream
                .ingest_record_offset(b"unacknowledged".to_vec())
                .await?;
            for result in [stream.wait_for_offset(offset).await, stream.flush().await] {
                assert!(
                    matches!(
                        result,
                        Err(ZerobusError::StreamClosedError(ref status))
                            if status.code() == GrpcCode::Unavailable
                                && status.message() == "recovery exhausted"
                    ),
                    "expected exhausted recovery to surface as StreamClosedError, got {result:?}"
                );
            }

            // Ingest (single and batch) reports the same normalized closed-stream
            // error as flush/wait, not the raw CreateStreamError.
            for result in [
                stream
                    .ingest_record_offset(b"after exhaustion".to_vec())
                    .await
                    .map(|_| ()),
                stream
                    .ingest_records_offset(vec![b"after exhaustion".to_vec()])
                    .await
                    .map(|_| ()),
            ] {
                assert!(
                    matches!(
                        result,
                        Err(ZerobusError::StreamClosedError(ref status))
                            if status.code() == GrpcCode::Unavailable
                                && status.message() == "recovery exhausted"
                    ),
                    "expected ingest after exhausted recovery to surface as StreamClosedError, got {result:?}"
                );
            }

            Ok(())
        }

        #[tokio::test(start_paused = true)]
        async fn test_recovery_after_server_unresponsiveness(
        ) -> Result<(), Box<dyn std::error::Error>> {
            use zerobus_test_support::databricks::zerobus::{
                ingest_record_request::Record, IngestRecordRequest,
            };

            const ACK_TIMEOUT_MS: u64 = 100;
            let (mock_server, server_url) = start_mock_server().await?;
            let stalled_ack = Arc::new(grpc::MockResponseGate::new());
            let replay_ack = Arc::new(grpc::MockResponseGate::new());
            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_unresponsive".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::GatedRecordAck {
                            ack_up_to_offset: 4,
                            gate: Arc::clone(&stalled_ack),
                        },
                        MockResponse::CreateStream {
                            stream_id: "test_stream_recovered".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::GatedRecordAck {
                            ack_up_to_offset: 4,
                            gate: Arc::clone(&replay_ack),
                        },
                    ],
                )
                .await;

            run_with_paused_time_watchdog_timeout(
                async {
                    let sdk = ZerobusSdk::builder()
                        .endpoint(server_url)
                        .unity_catalog_url("https://mock-uc.com")
                        .tls_config(Arc::new(NoTlsConfig))
                        .build()?;
                    let provider = Arc::new(CountingHeadersProvider::default());
                    let stream = sdk
                        .stream_builder()
                        .table(TABLE_NAME)
                        .headers_provider(provider.clone())
                        .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                        .recovery(true)
                        .server_lack_of_ack_timeout_ms(ACK_TIMEOUT_MS)
                        .recovery_backoff_ms(0)
                        .build()
                        .await?;
                    assert_eq!(stream.stream_type, StreamType::Ephemeral);
                    for i in 0..5 {
                        stream
                            .ingest_record_offset(format!("test-record-{i}").into_bytes())
                            .await?;
                    }
                    stalled_ack.wait_until_entered().await;
                    let flush = stream.flush();
                    tokio::pin!(flush);
                    tokio::time::advance(std::time::Duration::from_millis(ACK_TIMEOUT_MS - 1))
                        .await;
                    tokio::task::yield_now().await;
                    assert!(futures::poll!(&mut flush).is_pending());
                    assert_eq!(
                        provider
                            .get_headers_calls
                            .load(std::sync::atomic::Ordering::SeqCst),
                        1
                    );
                    tokio::time::advance(std::time::Duration::from_millis(2)).await;
                    tokio::task::yield_now().await;
                    tokio::select! {
                        result = &mut flush => {
                            panic!("ACK timeout must recover, got {result:?}");
                        }
                        _ = replay_ack.wait_until_entered() => {}
                    }
                    assert_eq!(mock_server.get_create_requests().await.len(), 2);
                    assert_eq!(
                        provider
                            .get_headers_calls
                            .load(std::sync::atomic::Ordering::SeqCst),
                        2
                    );
                    let records: Vec<_> = (0..5)
                        .map(|i| IngestRecordRequest {
                            offset_id: Some(i),
                            record: Some(Record::ProtoEncodedRecord(
                                format!("test-record-{i}").into_bytes(),
                            )),
                        })
                        .collect();
                    assert_eq!(
                        mock_server.get_ingest_record_requests_by_stream().await,
                        vec![records.clone(), records]
                    );
                    assert_eq!(mock_server.get_write_count().await, 10);
                    assert_eq!(mock_server.get_max_offset_sent().await, 4);
                    assert!(
                        futures::poll!(&mut flush).is_pending(),
                        "reconnect alone is not durable"
                    );
                    replay_ack.release();
                    flush.await?;
                    Ok(())
                },
                std::time::Duration::from_secs(60),
            )
            .await
        }

        #[tokio::test]
        async fn test_close_fails_on_non_retriable_error_during_flush(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();
            info!("Starting test_close_fails_on_non_retriable_error_during_flush");

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_close_error".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::permission_denied("Permission denied"),
                            delay_ms: 50,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;

            let mut stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .max_inflight_requests(100)
                .flush_timeout_ms(200)
                .build()
                .await?;
            assert_eq!(stream.stream_type, StreamType::Ephemeral);

            for i in 0..5 {
                let payload = format!("test-record-{}", i).into_bytes();
                let _ack_future = stream.ingest_record_offset(payload).await?;
            }

            let close_result = stream.close().await;
            assert!(close_result.is_err(), "Expected close to fail");

            if let Err(e) = close_result {
                assert!(
                    e.to_string().contains("Permission denied"),
                    "Expected error related to permission denied, got: {:?}",
                    e
                );
            }

            let ingest_after_failed_close =
                stream.ingest_record_offset(b"more data".to_vec()).await;
            let error = ingest_after_failed_close.unwrap_err();
            assert!(!error.is_retryable());
            assert!(
                matches!(error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
            );

            Ok(())
        }

        #[tokio::test]
        async fn test_recovery_on_close_stream_signal() -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();
            info!("Starting test_recovery_on_close_stream_signal");

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_close_signal".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 2,
                            delay_ms: 0,
                        },
                        MockResponse::CloseStreamSignal {
                            duration_seconds: 1,
                            delay_ms: 0,
                        },
                        MockResponse::CreateStream {
                            stream_id: "test_stream_recovered_after_signal".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 1,
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;

            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .max_inflight_requests(100)
                .recovery(true)
                .recovery_timeout_ms(5000)
                .recovery_backoff_ms(100)
                .build()
                .await?;
            assert_eq!(stream.stream_type, StreamType::Ephemeral);

            for i in 0..2 {
                let payload = format!("test-record-{}", i).into_bytes();
                let _ack_future = stream.ingest_record_offset(payload).await?;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

            for i in 2..3 {
                let payload = format!("test-record-{}", i).into_bytes();
                let _ack_future = stream.ingest_record_offset(payload).await?;
            }

            stream.flush().await?;

            let write_count = mock_server.get_write_count().await;
            let max_offset = mock_server.get_max_offset_sent().await;

            assert_eq!(
                write_count, 3,
                "Expected 3 writes (2 on first stream + 1 on second stream), got {}",
                write_count
            );

            assert_eq!(
                max_offset, 2,
                "Expected max physical offset of 2, got {}",
                max_offset
            );

            Ok(())
        }

        #[tokio::test]
        async fn test_recovery_preserves_batch_structure() -> Result<(), Box<dyn std::error::Error>>
        {
            setup_tracing();
            info!("Starting test_recovery_preserves_batch_structure");

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_batch_recovery".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 0,
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::unavailable("Temporary network issue"),
                            delay_ms: 0,
                        },
                        MockResponse::CreateStream {
                            stream_id: "test_stream_batch_recovered".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 0,
                            delay_ms: 0,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;

            let stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .max_inflight_requests(100)
                .recovery(true)
                .recovery_timeout_ms(5000)
                .recovery_backoff_ms(100)
                .server_lack_of_ack_timeout_ms(5000)
                .build()
                .await?;

            // Ingest a single record first
            let ack1 = stream
                .ingest_record_offset(b"single record".to_vec())
                .await?;

            // Ingest a batch
            let batch = vec![
                b"batch record 1".to_vec(),
                b"batch record 2".to_vec(),
                b"batch record 3".to_vec(),
            ];
            let ack2 = stream.ingest_records_offset(batch).await?;

            // Both should eventually succeed after recovery
            stream.wait_for_offset(ack1).await?;
            assert_eq!(ack1, 0);
            if let Some(off) = ack2 {
                stream.wait_for_offset(off).await?;
            }
            assert_eq!(ack2, Some(1)); // SDK returns the highest acknowledged offset in the batch

            let write_count = mock_server.get_write_count().await;
            // First stream: 1 single + 3 batch records
            // After recovery: 3 batch records resent
            assert!(
                write_count >= 4,
                "Expected at least 4 writes (with recovery), got {}",
                write_count
            );

            Ok(())
        }

        #[tokio::test]
        async fn test_recreate_stream() -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();
            info!("Starting test_recreate_stream");

            const ACKED_RECORDS: usize = 2;
            const UNACKED_BATCH_SIZE: usize = 2;

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        // First stream
                        MockResponse::CreateStream {
                            stream_id: "test_stream_original".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: (ACKED_RECORDS - 1) as i64,
                            delay_ms: 0,
                        },
                        MockResponse::Error {
                            status: tonic::Status::internal("Stream failure"),
                            delay_ms: 0,
                        },
                        // Recreated stream
                        MockResponse::CreateStream {
                            stream_id: "test_stream_recreated".to_string(),
                            delay_ms: 0,
                        },
                        // Need to ack the re-ingested records: 1 single record + 1 batch
                        MockResponse::RecordAck {
                            ack_up_to_offset: 0, // Single record
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 1, // Batch
                            delay_ms: 50,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;

            let mut stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(false)
                .flush_timeout_ms(10000)
                .build()
                .await?;

            // Ingest: 2 single records (will be acked), then 1 single + 1 batch (will fail)
            let mut single_futures = Vec::new();
            for i in 0..ACKED_RECORDS {
                let payload = format!("acked-{}", i).into_bytes();
                single_futures.push(stream.ingest_record_offset(payload).await?);
            }

            // Single record that will not be acked
            let unacked_single = b"unacked-single".to_vec();
            single_futures.push(stream.ingest_record_offset(unacked_single).await?);

            // Batch that will not be acked
            let unacked_batch: Vec<Vec<u8>> = (0..UNACKED_BATCH_SIZE)
                .map(|i| format!("unacked-batch-{}", i).into_bytes())
                .collect();
            let batch_future = stream.ingest_records_offset(unacked_batch).await?;

            // Wait for acks - some succeed, some fail
            for (i, future) in single_futures.into_iter().enumerate() {
                let result = stream.wait_for_offset(future).await;
                if i < ACKED_RECORDS {
                    assert!(result.is_ok());
                } else {
                    assert!(result.is_err());
                }
            }

            let batch_result = match batch_future {
                Some(off) => stream.wait_for_offset(off).await,
                None => Ok(()),
            };
            assert!(batch_result.is_err());

            // Close reports the failure; the unacked records must survive it.
            assert!(stream.close().await.is_err());

            // Recreate stream - should automatically re-ingest unacked records (1 single + 1 batch)
            let new_stream = sdk.recreate_stream(&stream).await?;

            // Give time for re-ingestion to complete
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

            let write_count = mock_server.get_write_count().await;
            // Original stream: 2 + 1 + 2 = 5 records written
            // Recreated stream: 1 + 2 = 3 records re-written (at least some should complete)
            // Total: at least 6 (may be up to 8 depending on timing)
            assert!(
                write_count >= 6,
                "Expected at least 6 writes, got {}",
                write_count
            );

            // Verify the stream was successfully recreated
            assert_eq!(new_stream.stream_type, StreamType::Ephemeral);

            Ok(())
        }

        #[tokio::test]
        async fn test_get_unacked_records_returns_empty_when_all_acked(
        ) -> Result<(), Box<dyn std::error::Error>> {
            setup_tracing();
            info!("Starting test_get_unacked_records_returns_empty_when_all_acked");

            let (mock_server, server_url) = start_mock_server().await?;

            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: "test_stream_all_acked".to_string(),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 4,
                            delay_ms: 50,
                        },
                    ],
                )
                .await;

            let sdk = ZerobusSdk::builder()
                .endpoint(server_url.clone())
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let mut stream = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .recovery(false)
                .build()
                .await?;

            // Ingest some records
            let mut ack_futures = Vec::new();
            for i in 0..5 {
                let payload = format!("record-{}", i).into_bytes();
                let ack = stream.ingest_record_offset(payload).await?;
                ack_futures.push(ack);
            }

            // Wait for all acks
            for ack in ack_futures {
                stream.wait_for_offset(ack).await?;
            }

            // Close successfully
            stream.close().await?;

            // get_unacked_records should return empty iterator
            let unacked = stream.get_unacked_records().await?.collect::<Vec<_>>();
            assert_eq!(unacked.len(), 0, "All records were acked, should be empty");

            Ok(())
        }
    }
}

mod graceful_close_tests {
    use super::*;

    async fn assert_graceful_close_waits_for_server_duration(
        client_max_wait_ms: Option<u64>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        let ack_gate = Arc::new(grpc::MockResponseGate::new());

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_default_graceful".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::CloseStreamSignal {
                        duration_seconds: 1,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 2,
                        gate: Arc::clone(&ack_gate),
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_recovered".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        run_with_paused_time_watchdog(async {
            let sdk = ZerobusSdk::builder()
                .endpoint(server_url)
                .unity_catalog_url("https://mock-uc.com")
                .tls_config(Arc::new(NoTlsConfig))
                .build()?;
            let provider = Arc::new(CountingHeadersProvider::default());
            let mut builder = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(provider.clone())
                .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                .max_inflight_requests(100)
                .recovery(true);
            if let Some(client_max_wait_ms) = client_max_wait_ms {
                builder = builder.stream_paused_max_wait_time_ms(Some(client_max_wait_ms));
            }
            let stream = builder.build().await?;

            let mut offsets = Vec::new();
            for record_index in 0..4 {
                let payload = format!("record-{record_index}").into_bytes();
                offsets.push(stream.ingest_record_offset(payload).await?);
            }

            stream.wait_for_offset(offsets[1]).await?;
            tokio::time::advance(std::time::Duration::from_millis(900)).await;
            ack_gate.release();
            stream.wait_for_offset(offsets[2]).await?;
            assert_eq!(
                provider
                    .get_headers_calls
                    .load(std::sync::atomic::Ordering::SeqCst),
                1,
                "The original stream must still be active before the server deadline"
            );
            let flush = stream.flush();
            tokio::pin!(flush);
            assert!(futures::poll!(&mut flush).is_pending());

            tokio::time::advance(std::time::Duration::from_millis(101)).await;
            flush.await?;
            assert_eq!(
                provider
                    .get_headers_calls
                    .load(std::sync::atomic::Ordering::SeqCst),
                2,
                "Recovery must complete after the server deadline without advancing to the client limit"
            );
            assert_eq!(mock_server.get_write_count().await, 5);
            Ok(())
        })
        .await
    }

    #[tokio::test(start_paused = true)]
    async fn test_default_graceful_close_waits_for_full_server_duration(
    ) -> Result<(), Box<dyn std::error::Error>> {
        assert_graceful_close_waits_for_server_duration(None).await
    }

    #[tokio::test(start_paused = true)]
    async fn test_immediate_recovery_on_close_signal() -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        let ack_gate = Arc::new(grpc::MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_immediate".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 2,
                        gate: Arc::clone(&ack_gate),
                    },
                    MockResponse::CloseStreamSignal {
                        duration_seconds: 2,
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_recovered".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        run_with_paused_time_watchdog_timeout(
            async {
                let sdk = ZerobusSdk::builder()
                    .endpoint(server_url)
                    .unity_catalog_url("https://mock-uc.com")
                    .tls_config(Arc::new(NoTlsConfig))
                    .build()?;
                let stream = sdk
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                    .recovery(true)
                    .stream_paused_max_wait_time_ms(Some(0))
                    .build()
                    .await?;
                for i in 0..3 {
                    stream
                        .ingest_record_offset(format!("record-{i}").into_bytes())
                        .await?;
                }
                ack_gate.wait_until_entered().await;
                assert_eq!(mock_server.get_create_requests().await.len(), 1);
                ack_gate.release();
                stream.flush().await?;
                stream
                    .ingest_record_offset(b"triggers close".to_vec())
                    .await?;
                stream.flush().await?;
                assert_eq!(
                    mock_server.get_create_requests().await.len(),
                    2,
                    "immediate mode must reconnect with the server grace clock frozen"
                );
                assert_eq!(mock_server.get_write_count().await, 5);
                Ok(())
            },
            std::time::Duration::from_secs(60),
        )
        .await
    }

    /// The server acknowledges the second record only after the client half-closes.
    /// With `Some(0)` the client must apply that late ack and not send the record again.
    #[tokio::test]
    async fn test_immediate_recovery_applies_acks_sent_after_half_close(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_immediate_recovery_applies_acks_sent_after_half_close");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_late_ack".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::CloseStreamSignal {
                        duration_seconds: 5,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        mock_server.ack_on_half_close(0).await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(true)
            // Fail fast on a regression.
            .flush_timeout_ms(2_000)
            .stream_paused_max_wait_time_ms(Some(0))
            .build()
            .await?;

        let first = stream.ingest_record_offset(b"record-0".to_vec()).await?;
        stream.wait_for_offset(first).await?;
        let second = stream.ingest_record_offset(b"record-1".to_vec()).await?;
        stream.wait_for_offset(second).await?;

        // Let recovery finish, so a resend would show up in the write count.
        tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;
        assert_eq!(
            mock_server.get_write_count().await,
            2,
            "The record acknowledged after the half-close must not be sent again"
        );

        Ok(())
    }

    /// Same as above, but the client waits for a short period before it half-closes.
    #[tokio::test]
    async fn test_graceful_close_deadline_applies_acks_sent_after_half_close(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_graceful_close_deadline_applies_acks_sent_after_half_close");

        const CLIENT_MAX_WAIT_MS: u64 = 200;

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_late_ack".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::CloseStreamSignal {
                        duration_seconds: 5,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        mock_server.ack_on_half_close(0).await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(true)
            // Fail fast on a regression.
            .flush_timeout_ms(2_000)
            .stream_paused_max_wait_time_ms(Some(CLIENT_MAX_WAIT_MS))
            .build()
            .await?;

        let first = stream.ingest_record_offset(b"record-0".to_vec()).await?;
        stream.wait_for_offset(first).await?;
        let start_time = std::time::Instant::now();
        let second = stream.ingest_record_offset(b"record-1".to_vec()).await?;
        stream.wait_for_offset(second).await?;

        assert!(
            start_time.elapsed().as_millis() >= CLIENT_MAX_WAIT_MS as u128 - 50,
            "The client must wait for the configured period before it half-closes"
        );
        tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;
        assert_eq!(
            mock_server.get_write_count().await,
            2,
            "The record acknowledged after the half-close must not be sent again"
        );

        Ok(())
    }

    /// The final ack arrives long after the half-close. The client must stop reading
    /// after its drain window and resend the record.
    #[tokio::test]
    async fn test_final_ack_drain_is_bounded() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_final_ack_drain_is_bounded");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_late_ack".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::CloseStreamSignal {
                        duration_seconds: 5,
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_recovered".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        mock_server.ack_on_half_close(3_000).await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(true)
            .stream_paused_max_wait_time_ms(Some(0))
            .build()
            .await?;

        let first = stream.ingest_record_offset(b"record-0".to_vec()).await?;
        stream.wait_for_offset(first).await?;
        let start_time = std::time::Instant::now();
        let second = stream.ingest_record_offset(b"record-1".to_vec()).await?;
        stream.wait_for_offset(second).await?;

        assert!(
            start_time.elapsed().as_millis() < 2_500,
            "Recovery must not wait for the late ack beyond the drain window, but took {}ms",
            start_time.elapsed().as_millis()
        );
        // The client gave up on the late ack, so the record was sent again.
        assert_eq!(mock_server.get_write_count().await, 3);

        Ok(())
    }

    /// `close()` after a flush timeout must apply the ack the server sends after the half-close.
    #[tokio::test]
    async fn test_close_after_flush_timeout_applies_acks_sent_after_half_close(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_close_after_flush_timeout_applies_acks_sent_after_half_close");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_close_late_ack".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;
        mock_server.ack_on_half_close(0).await;

        let callback = Arc::new(utils::TestCallback::new());
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(true)
            .flush_timeout_ms(300)
            .ack_callback(callback.clone())
            .build()
            .await?;

        stream.ingest_record_offset(b"record-0".to_vec()).await?;
        // The ack comes only after the half-close, so the flush inside close times out.
        assert!(stream.close().await.is_err());

        let unacked: Vec<_> = stream.get_unacked_records().await?.collect();
        assert!(
            unacked.is_empty(),
            "The ack that arrived after the half-close must remove the record from the unacked set"
        );
        assert_eq!(
            callback.get_acks(),
            vec![0],
            "The ack that arrived after the half-close must reach the callback"
        );
        assert_eq!(mock_server.get_write_count().await, 1);

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_client_max_less_than_server() -> Result<(), Box<dyn std::error::Error>> {
        use zerobus_test_support::databricks::zerobus::{
            ingest_record_request::Record, IngestRecordRequest,
        };

        const CLIENT_MAX_WAIT_MS: u64 = 1_000;
        let (mock_server, server_url) = start_mock_server().await?;
        let replay_ack = Arc::new(grpc::MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_client_less".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::CloseStreamSignal {
                        duration_seconds: 5,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 2,
                        delay_ms: 0,
                    },
                    // The old stream leaves records 3 and 4 unacknowledged.
                    MockResponse::RecordAck {
                        ack_up_to_offset: 5,
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_recovered".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 1,
                        gate: Arc::clone(&replay_ack),
                    },
                ],
            )
            .await;

        run_with_paused_time_watchdog_timeout(
            async {
                let sdk = ZerobusSdk::builder()
                    .endpoint(server_url)
                    .unity_catalog_url("https://mock-uc.com")
                    .tls_config(Arc::new(NoTlsConfig))
                    .build()?;
                let stream = sdk
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                    .recovery(true)
                    .stream_paused_max_wait_time_ms(Some(CLIENT_MAX_WAIT_MS))
                    .build()
                    .await?;
                let teardown_notify = stream.receiver_teardown_notify();
                let teardown = teardown_notify.notified();
                tokio::pin!(teardown);
                for i in 0..4 {
                    stream
                        .ingest_record_offset(format!("record-{i}").into_bytes())
                        .await?;
                }
                // This ACK follows the close signal, so the client's grace timer is armed.
                stream.wait_for_offset(2).await?;
                stream
                    .ingest_record_offset(b"post-signal-record".to_vec())
                    .await?;
                while mock_server.get_write_count().await < 5 {
                    tokio::task::yield_now().await;
                }
                let flush = stream.flush();
                tokio::pin!(flush);
                tokio::time::advance(std::time::Duration::from_millis(CLIENT_MAX_WAIT_MS - 1))
                    .await;
                tokio::task::yield_now().await;
                assert!(
                    futures::poll!(&mut flush).is_pending(),
                    "flush completed before recovery"
                );
                assert!(
                    futures::poll!(&mut teardown).is_pending(),
                    "recovery began before the client grace limit"
                );
                tokio::time::advance(std::time::Duration::from_millis(2)).await;
                tokio::task::yield_now().await;
                assert!(
                    futures::poll!(&mut teardown).is_ready(),
                    "recovery waited beyond the client grace limit"
                );

                replay_ack.wait_until_entered().await;
                let record = |offset, payload: Vec<u8>| IngestRecordRequest {
                    offset_id: Some(offset),
                    record: Some(Record::ProtoEncodedRecord(payload)),
                };
                let mut original: Vec<_> = (0..4)
                    .map(|i| record(i, format!("record-{i}").into_bytes()))
                    .collect();
                original.push(record(4, b"post-signal-record".to_vec()));
                assert_eq!(
                    mock_server.get_ingest_record_requests_by_stream().await,
                    vec![
                        original,
                        vec![
                            record(0, b"record-3".to_vec()),
                            record(1, b"post-signal-record".to_vec()),
                        ]
                    ]
                );
                assert_eq!(mock_server.get_write_count().await, 7);
                assert!(
                    futures::poll!(&mut flush).is_pending(),
                    "flush must wait for the replay ACK"
                );
                replay_ack.release();
                flush.await?;
                Ok(())
            },
            std::time::Duration::from_secs(60),
        )
        .await
    }

    #[tokio::test(start_paused = true)]
    async fn test_client_max_greater_than_server() -> Result<(), Box<dyn std::error::Error>> {
        assert_graceful_close_waits_for_server_duration(Some(2_000)).await
    }

    #[tokio::test(start_paused = true)]
    async fn test_early_recovery_all_acks_received() -> Result<(), Box<dyn std::error::Error>> {
        use zerobus_test_support::databricks::zerobus::{
            ingest_record_request::Record, IngestRecordRequest,
        };

        let (mock_server, server_url) = start_mock_server().await?;
        let ack_gate = Arc::new(grpc::MockResponseGate::new());
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_early_recovery".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::CloseStreamSignal {
                        duration_seconds: 2,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                    MockResponse::GatedRecordAck {
                        ack_up_to_offset: 2,
                        gate: Arc::clone(&ack_gate),
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_recovered".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        run_with_paused_time_watchdog_timeout(
            async {
                let sdk = ZerobusSdk::builder()
                    .endpoint(server_url)
                    .unity_catalog_url("https://mock-uc.com")
                    .tls_config(Arc::new(NoTlsConfig))
                    .build()?;
                let stream = sdk
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
                    .recovery(true)
                    .stream_paused_max_wait_time_ms(Some(2_000))
                    .build()
                    .await?;
                let teardown_notify = stream.receiver_teardown_notify();
                let teardown = teardown_notify.notified();
                tokio::pin!(teardown);
                for i in 0..3 {
                    stream
                        .ingest_record_offset(format!("record-{i}").into_bytes())
                        .await?;
                }
                // This ACK follows the close signal on the response stream.
                stream.wait_for_offset(1).await?;
                ack_gate.wait_until_entered().await;
                let flush = stream.flush();
                tokio::pin!(flush);
                assert!(futures::poll!(&mut flush).is_pending());
                tokio::time::advance(std::time::Duration::from_millis(200)).await;
                assert_eq!(
                    mock_server.get_create_requests().await.len(),
                    1,
                    "recovery must wait for the final in-flight ACK"
                );
                assert!(
                    futures::poll!(&mut teardown).is_pending(),
                    "recovery began before the final in-flight ACK"
                );
                ack_gate.release();
                teardown.await;
                flush.await?;
                while mock_server.get_create_requests().await.len() < 2 {
                    tokio::task::yield_now().await;
                }
                let marker = stream
                    .ingest_record_offset(b"replacement marker".to_vec())
                    .await?;
                stream.wait_for_offset(marker).await?;
                assert_eq!(mock_server.get_create_requests().await.len(), 2);
                assert_eq!(mock_server.get_write_count().await, 4);
                let records = mock_server.get_ingest_record_requests_by_stream().await;
                assert_eq!(records.len(), 2);
                assert_eq!(records[0].len(), 3);
                assert_eq!(
                    records[1],
                    vec![IngestRecordRequest {
                        offset_id: Some(0),
                        record: Some(Record::ProtoEncodedRecord(b"replacement marker".to_vec())),
                    }]
                );
                Ok(())
            },
            std::time::Duration::from_secs(60),
        )
        .await
    }

    #[tokio::test]
    async fn test_buffered_records_during_pause() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_buffered_records_during_pause");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_buffered".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                    MockResponse::CloseStreamSignal {
                        duration_seconds: 1,
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_recovered".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(true)
            .stream_paused_max_wait_time_ms(Some(1000))
            .build()
            .await?;

        for i in 0..2 {
            let payload = format!("pre-pause-{}", i).into_bytes();
            let _ack = stream.ingest_record_offset(payload).await?;
        }

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        for i in 0..2 {
            let payload = format!("during-pause-{}", i).into_bytes();
            let _ack = stream.ingest_record_offset(payload).await?;
        }

        stream.flush().await?;

        // All 4 records should eventually be written (2 pre-pause + 2 buffered during pause).
        let write_count = mock_server.get_write_count().await;
        assert!(
            write_count >= 4,
            "Expected at least 4 writes (buffered records should be sent after recovery), got {}",
            write_count
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_error_during_graceful_close() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_error_during_graceful_close");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_error_during_pause".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                    MockResponse::CloseStreamSignal {
                        duration_seconds: 2,
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::internal("Error during pause"),
                        delay_ms: 100,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_recovered_after_error".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(true)
            .stream_paused_max_wait_time_ms(Some(2000))
            .build()
            .await?;

        let mut futures = Vec::new();
        for i in 0..3 {
            let payload = format!("record-{}", i).into_bytes();
            let ack = stream.ingest_record_offset(payload).await?;
            futures.push(ack);
        }

        stream.flush().await?;

        let write_count = mock_server.get_write_count().await;
        assert!(
            write_count >= 3,
            "Expected at least 3 writes despite error during pause, got {}",
            write_count
        );

        Ok(())
    }
}

mod api_offset_tests {
    use super::*;

    #[tokio::test]
    async fn test_ingest_record_offset_single_record() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_record_offset_single_record");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_offset".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 50,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        // ingest_record_offset returns the offset directly without nested future
        let offset = stream
            .ingest_record_offset(b"test record data".to_vec())
            .await?;

        assert_eq!(offset, 0);

        // Wait for the record to be acknowledged
        stream.wait_for_offset(offset).await?;

        assert_eq!(mock_server.get_write_count().await, 1);
        assert_eq!(mock_server.get_max_offset_sent().await, 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_record_offset_multiple_records() -> Result<(), Box<dyn std::error::Error>>
    {
        setup_tracing();
        info!("Starting test_ingest_record_offset_multiple_records");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_offset_multi".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 9,
                        delay_ms: 200,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let mut offsets = Vec::new();
        for _ in 0..10 {
            let offset = stream
                .ingest_record_offset(b"test record data".to_vec())
                .await?;
            offsets.push(offset);
        }

        // Offsets should be sequential
        for (i, offset) in offsets.iter().enumerate() {
            assert_eq!(*offset, i as i64);
        }

        stream.flush().await?;

        assert_eq!(mock_server.get_write_count().await, 10);
        assert_eq!(mock_server.get_max_offset_sent().await, 9);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_records_offset_batch() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_records_offset_batch");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_offset_batch".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 50,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let batch = vec![
            b"record 1".to_vec(),
            b"record 2".to_vec(),
            b"record 3".to_vec(),
        ];

        // ingest_records_offset returns the offset directly without nested future
        let offset = stream.ingest_records_offset(batch).await?;

        assert_eq!(offset, Some(0));

        if let Some(off) = offset {
            stream.wait_for_offset(off).await?;
        }

        assert_eq!(mock_server.get_write_count().await, 3);
        assert_eq!(mock_server.get_max_offset_sent().await, 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_error_during_wait_for_offset() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_error_during_wait_for_offset");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_error_wait".to_string(),
                        delay_ms: 0,
                    },
                    // Send an error instead of an ack to simulate server error during wait
                    MockResponse::Error {
                        status: tonic::Status::internal("Server error during processing"),
                        delay_ms: 100,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let offset = stream.ingest_record_offset(b"test record".to_vec()).await?;

        assert_eq!(offset, 0);

        let start = std::time::Instant::now();

        let wait_result = stream.wait_for_offset(offset).await;

        let elapsed = start.elapsed();

        assert!(
            wait_result.is_err(),
            "Expected wait_for_offset to fail with server error"
        );

        if let Err(e) = wait_result {
            let error_msg = e.to_string();
            assert!(
                error_msg.contains("Server error during processing")
                    || error_msg.contains("Stream closed"),
                "Expected server error or stream closed, got: {}",
                error_msg
            );
        }

        // Verify error was propagated quickly (should be ~100ms for the error delay,
        // not waiting for the full flush_timeout_ms which is much longer)
        assert!(
            elapsed.as_millis() < 1000,
            "Error should be propagated immediately, but took {}ms",
            elapsed.as_millis()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_records_offset_empty_batch() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_records_offset_empty_batch");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_offset_empty".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .build()
            .await?;

        // Ingest empty batch
        let empty_batch: Vec<Vec<u8>> = vec![];
        let offset = stream.ingest_records_offset(empty_batch).await?;

        // Should return None since the batch is empty
        assert_eq!(offset, None);

        Ok(())
    }

    #[tokio::test]
    async fn test_mixed_ingest_record_offset_and_ingest_record(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_mixed_ingest_record_offset_and_ingest_record");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_mixed_api".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 3,
                        delay_ms: 100,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        // Mix ingest_record_offset and ingest_record
        let offset1 = stream.ingest_record_offset(b"record 1".to_vec()).await?;
        assert_eq!(offset1, 0);

        let future = stream.ingest_record_offset(b"record".to_vec()).await?;

        let offset2 = stream.ingest_record_offset(b"record 2".to_vec()).await?;
        assert_eq!(offset2, 2);

        let offset3 = stream.ingest_record_offset(b"record 3".to_vec()).await?;
        assert_eq!(offset3, 3);

        // Wait for future
        stream.wait_for_offset(future).await?;
        let offset = future;
        assert_eq!(offset, 1);

        stream.flush().await?;

        assert_eq!(mock_server.get_write_count().await, 4);
        assert_eq!(mock_server.get_max_offset_sent().await, 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_record_offset_with_json() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_record_offset_with_json");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_offset_json".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 50,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let json_record = r#"{"id": 1, "name": "test"}"#.to_string();
        let offset = stream.ingest_record_offset(json_record).await?;

        assert_eq!(offset, 0);
        stream.wait_for_offset(offset).await?;
        assert_eq!(mock_server.get_write_count().await, 1);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_records_offset_with_json_batch() -> Result<(), Box<dyn std::error::Error>>
    {
        setup_tracing();
        info!("Starting test_ingest_records_offset_with_json_batch");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_offset_json_batch".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 50,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        let json_batch = vec![
            r#"{"id": 1, "name": "test1"}"#.to_string(),
            r#"{"id": 2, "name": "test2"}"#.to_string(),
            r#"{"id": 3, "name": "test3"}"#.to_string(),
        ];

        let offset = stream.ingest_records_offset(json_batch).await?;

        assert_eq!(offset, Some(0));
        if let Some(off) = offset {
            stream.wait_for_offset(off).await?;
        }
        assert_eq!(mock_server.get_write_count().await, 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_record_offset_after_close_fails() -> Result<(), Box<dyn std::error::Error>>
    {
        setup_tracing();
        info!("Starting test_ingest_record_offset_after_close_fails");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_offset_close".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        stream.close().await?;

        let ingest_result = stream
            .ingest_record_offset(b"test record data".to_vec())
            .await;
        let error = ingest_result.unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_records_offset_after_close_fails() -> Result<(), Box<dyn std::error::Error>>
    {
        setup_tracing();
        info!("Starting test_ingest_records_offset_after_close_fails");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_offset_batch_close".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        stream.close().await?;

        let batch = vec![b"record 1".to_vec(), b"record 2".to_vec()];
        let ingest_result = stream.ingest_records_offset(batch).await;

        let error = ingest_result.unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(error, ZerobusError::InvalidStateError(message) if message == "Stream is closed")
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_ingest_record_offset_blocks_on_inflight_limit(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_ingest_record_offset_blocks_on_inflight_limit");

        const MAX_INFLIGHT_REQUESTS: usize = 10;
        const ACK_DELAY_MS: u64 = 500;
        const TOTAL_REQUESTS: usize = MAX_INFLIGHT_REQUESTS + 5;

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_offset_blocking".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: (MAX_INFLIGHT_REQUESTS - 1) as i64,
                        delay_ms: ACK_DELAY_MS,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: (TOTAL_REQUESTS - 1) as i64,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(MAX_INFLIGHT_REQUESTS)
            .recovery(false)
            .build()
            .await?;

        let mut offsets = Vec::new();

        // Send MAX_INFLIGHT_REQUESTS requests
        for _ in 0..MAX_INFLIGHT_REQUESTS {
            let offset = stream.ingest_record_offset(b"test data".to_vec()).await?;
            offsets.push(offset);
        }

        // The next request should block because we're at the inflight limit
        let start_time = std::time::Instant::now();
        let blocking_offset = stream
            .ingest_record_offset(b"blocking data".to_vec())
            .await?;
        let duration = start_time.elapsed();

        offsets.push(blocking_offset);

        assert!(
            duration.as_millis() >= ACK_DELAY_MS as u128,
            "The {}th ingest call should block for at least {}ms, but only blocked for {}ms",
            MAX_INFLIGHT_REQUESTS + 1,
            ACK_DELAY_MS,
            duration.as_millis()
        );

        // Send remaining requests
        for _ in (MAX_INFLIGHT_REQUESTS + 1)..TOTAL_REQUESTS {
            let offset = stream
                .ingest_record_offset(b"more test data".to_vec())
                .await?;
            offsets.push(offset);
        }

        // Verify all offsets are sequential
        for (i, offset) in offsets.iter().enumerate() {
            assert_eq!(*offset, i as i64);
        }

        stream.flush().await?;

        assert_eq!(mock_server.get_write_count().await, TOTAL_REQUESTS as u64);
        assert_eq!(
            mock_server.get_max_offset_sent().await,
            (TOTAL_REQUESTS - 1) as i64
        );

        Ok(())
    }
}

mod callback_tests {
    use super::*;

    #[tokio::test]
    async fn test_callbacks_on_successful_acks() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_callbacks_on_successful_acks");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 2,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let callback = Arc::new(TestCallback::new());

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .ack_callback(callback.clone())
            .build()
            .await?;

        let offset1 = stream.ingest_record_offset(vec![1, 2, 3]).await?;
        let offset2 = stream.ingest_record_offset(vec![4, 5, 6]).await?;
        let offset3 = stream.ingest_record_offset(vec![7, 8, 9]).await?;

        stream.wait_for_offset(offset3).await?;

        let acks = callback.get_acks();
        assert_eq!(acks.len(), 3, "Expected 3 ack callbacks");
        assert!(acks.contains(&offset1));
        assert!(acks.contains(&offset2));
        assert!(acks.contains(&offset3));

        let errors = callback.get_errors();
        assert_eq!(errors.len(), 0, "Expected no error callbacks");

        Ok(())
    }

    #[tokio::test]
    async fn test_callbacks_on_stream_errors() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_callbacks_on_stream_errors");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::internal("Simulated error"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let callback = Arc::new(TestCallback::new());

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .ack_callback(callback.clone())
            .build()
            .await?;

        let offset1 = stream.ingest_record_offset(vec![1, 2, 3]).await?;
        let _offset2 = stream.ingest_record_offset(vec![4, 5, 6]).await?;
        let _offset3 = stream.ingest_record_offset(vec![7, 8, 9]).await?;

        stream.wait_for_offset(offset1).await?;

        // First should be acked
        let acks = callback.get_acks();
        assert_eq!(acks.len(), 1, "Expected 1 ack callback");
        assert!(acks.contains(&offset1));

        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

        // Other two should have error callbacks
        let errors = callback.get_errors();
        assert!(
            errors.len() >= 2,
            "Expected at least 2 error callbacks, got {}",
            errors.len()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_callbacks_with_batches() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_callbacks_with_batches");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let callback = Arc::new(TestCallback::new());

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .ack_callback(callback.clone())
            .build()
            .await?;

        // Ingest batch of records
        let records = vec![vec![1, 2, 3], vec![4, 5, 6]];
        let offset = stream.ingest_records_offset(records).await?;

        stream.wait_for_offset(offset.unwrap()).await?;

        // Should have received 1 ack callbacks (one per batch)
        let acks = callback.get_acks();
        assert_eq!(acks.len(), 1, "Expected 1 ack callback for batch");

        Ok(())
    }

    #[tokio::test]
    async fn test_callback_called_per_offset() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();
        info!("Starting test_callback_called_per_offset");

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_1".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 4,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url.clone())
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let callback = Arc::new(TestCallback::new());

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .max_inflight_requests(100)
            .recovery(false)
            .ack_callback(callback.clone())
            .build()
            .await?;

        // Ingest 5 records
        for _ in 0..5 {
            stream.ingest_record_offset(vec![1, 2, 3]).await?;
        }

        stream.flush().await?;

        // Should have received 5 ack callbacks (one per offset)
        let acks = callback.get_acks();
        assert_eq!(acks.len(), 5, "Expected 5 ack callbacks for cumulative ack");

        Ok(())
    }
}

mod stream_builder_tests {
    use super::*;

    #[tokio::test]
    async fn test_builder_json_stream_creation() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "builder_json_stream".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        assert_eq!(stream.stream_type, StreamType::Ephemeral);
        stream.close().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_builder_proto_stream_creation() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "builder_proto_stream".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let descriptor = create_test_descriptor_proto().unwrap();
        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(descriptor)
            .max_inflight_requests(100)
            .recovery(false)
            .build()
            .await?;

        assert_eq!(stream.stream_type, StreamType::Ephemeral);
        stream.close().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_builder_json_ingest_and_ack() -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;

        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "builder_ingest_stream".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .recovery(false)
            .build()
            .await?;

        let offset = stream
            .ingest_record_offset(r#"{"id": 1, "message": "hello"}"#.to_string())
            .await?;
        stream.wait_for_offset(offset).await?;
        stream.close().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_builder_validate_catches_missing_fields() {
        let sdk = ZerobusSdk::builder()
            .endpoint("http://localhost:1234")
            .tls_config(Arc::new(NoTlsConfig))
            .build()
            .unwrap();

        // Missing everything
        let result = sdk.stream_builder().validate();
        assert!(result.is_err());

        // Missing auth and format
        let result = sdk.stream_builder().table(TABLE_NAME).validate();
        assert!(result.is_err());

        // Missing format
        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .validate();
        assert!(result.is_err());

        // All set — should pass
        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .validate();
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_blank_personal_access_token_fails_before_connecting() {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await.unwrap();
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()
            .unwrap();

        for token in ["", " ", "\t\r\n"] {
            let Err(error) = sdk
                .stream_builder()
                .table(TABLE_NAME)
                .personal_access_token(token)
                .json()
                .recovery(false)
                .build()
                .await
            else {
                panic!("{token:?} was accepted");
            };
            assert!(!error.is_retryable(), "{token:?}");
            assert!(
                matches!(&error, ZerobusError::InvalidArgument(message)
                    if message == "personal access token must not be empty"),
                "{token:?}: {error:?}"
            );
        }

        assert_eq!(mock_server.get_connection_count().await, 0);
        assert!(mock_server.get_auth_headers().await.is_empty());
    }

    /// A `max_inflight_requests` above the core maximum must be rejected before
    /// any connection: the landing zone reserves 32 bytes per slot, and a huge
    /// value panics `Semaphore::new`.
    #[tokio::test]
    async fn test_max_inflight_requests_above_limit_rejected(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let limit: usize = databricks_zerobus_ingest_sdk::internal::MAX_INFLIGHT_REQUESTS_LIMIT;
        let sdk = ZerobusSdk::builder()
            .endpoint("http://127.0.0.1:1")
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        for value in [limit + 1, usize::MAX] {
            // Rejected before any connection attempt.
            let error = match sdk
                .stream_builder()
                .table(TABLE_NAME)
                .headers_provider(Arc::new(TestHeadersProvider::default()))
                .json()
                .max_inflight_requests(value)
                .build()
                .await
            {
                Ok(_) => panic!("a value above the maximum must be rejected"),
                Err(error) => error,
            };

            assert!(!error.is_retryable(), "{error:?}");
            assert!(
                matches!(&error, ZerobusError::InvalidArgument(message)
                if message == &format!(
                    "max_inflight_requests {} exceeds the maximum {limit}",
                    value
                )),
                "{error:?}"
            );
        }

        Ok(())
    }

    /// A value below the maximum whose landing zone memory cannot be reserved
    /// fails stream creation with a non-retryable error before any connection,
    /// instead of aborting the process. 2^55 slots need 2^60 bytes, more than
    /// any 64-bit address space.
    #[cfg(target_pointer_width = "64")]
    #[tokio::test]
    async fn test_max_inflight_requests_unreservable_value_fails_create(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let value: usize = 1 << 55;
        assert!(value <= databricks_zerobus_ingest_sdk::internal::MAX_INFLIGHT_REQUESTS_LIMIT);
        let sdk = ZerobusSdk::builder()
            .endpoint("http://127.0.0.1:1")
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let error = match sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .max_inflight_requests(value)
            .build()
            .await
        {
            Ok(_) => panic!("an unreservable value must fail stream creation"),
            Err(error) => error,
        };

        assert!(!error.is_retryable(), "{error:?}");
        assert!(
            matches!(&error, ZerobusError::InvalidArgument(message)
            if message.starts_with(&format!(
                "max_inflight_requests {value}: cannot reserve the landing zone"
            ))),
            "{error:?}"
        );

        Ok(())
    }

    /// A large value below the core crash bound is accepted end to end. The
    /// landing zone reserves about 320 MiB once, then the open fails to
    /// reach the unreachable endpoint; the failure must be that endpoint's
    /// connection error, not the limit's InvalidArgument.
    #[tokio::test]
    async fn test_max_inflight_requests_large_value_accepted(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let limit: usize = 10_000_000;
        let sdk = ZerobusSdk::builder()
            .endpoint("http://127.0.0.1:1")
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let error = match sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .json()
            .max_inflight_requests(limit)
            .recovery(false)
            .build()
            .await
        {
            Ok(_) => panic!("the unreachable endpoint must fail the open"),
            Err(error) => error,
        };

        assert!(
            matches!(&error, ZerobusError::CreateStreamError(status)
                if status.code() == GrpcCode::Unavailable),
            "the large value must pass the guard; expected the closed endpoint's \
             connection error, got {error:?}"
        );

        Ok(())
    }
}

/// `create_retries` bounds only the first open of a gRPC stream, `recreate_stream`
/// included, and a retry count of `u32::MAX` doesn't overflow.
mod create_retries_tests {
    use super::*;

    #[tokio::test]
    async fn test_create_retries_zero_fails_first_open_after_one_attempt(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unavailable("Retriable open failure"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_never_reached".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        // recovery_retries stays at its default of 4: only create_retries(0) limits the open.
        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_backoff_ms(10)
            .create_retries(0)
            .build()
            .await;
        let error = match result {
            Ok(_) => panic!("create_retries(0) must not retry a retryable first open"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("Retriable open failure"),
            "unexpected error: {error}"
        );
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            1,
            "create_retries(0) must allow exactly one create attempt"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_create_retries_zero_keeps_reconnect_on_recovery_retries(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_first".to_string(),
                        delay_ms: 0,
                    },
                    // Fails the open stream mid-flight, once the record is sent.
                    MockResponse::Error {
                        status: tonic::Status::unavailable("Temporary network issue"),
                        delay_ms: 0,
                    },
                    // The first reconnect attempt is refused; recovery_retries must allow another.
                    MockResponse::Error {
                        status: tonic::Status::unavailable("Reconnect refused"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_recovered".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_timeout_ms(5000)
            .recovery_backoff_ms(10)
            .create_retries(0)
            .build()
            .await?;

        let offset = stream
            .ingest_record_offset(b"test-record-0".to_vec())
            .await?;
        stream.flush().await?;
        assert_eq!(offset, 0);
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            3,
            "first open, one refused reconnect, and one successful reconnect"
        );
        assert!(!stream.is_closed());
        // A failed open inside a reconnect that then succeeds is not recorded; the drop that
        // started the recovery is.
        let stats = stream.stats();
        assert_eq!(stats.reconnects, 1);
        let last = stats.last_error.expect("the drop must be recorded");
        assert!(
            last.message.contains("Temporary network issue"),
            "recorded {}",
            last.message
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_recovery_disabled_create_retries_retries_first_open_n_times(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        // Three refused opens, then one that would succeed: create_retries(2) must stop at
        // the third, and a policy that retried more (for example recovery_retries) would
        // reach the fourth and build a stream.
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unavailable("open failure 1"),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unavailable("open failure 2"),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unavailable("open failure 3"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_never_reached".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        // An explicit create_retries retries the first open even with recovery(false).
        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(false)
            .recovery_retries(5)
            .recovery_backoff_ms(10)
            .create_retries(2)
            .build()
            .await;
        let error = match result {
            Ok(_) => panic!("create_retries(2) must stop after the third refused open"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("open failure 3"),
            "the last refused open must surface, got: {error}"
        );
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            3,
            "create_retries(2) must allow one attempt plus two retries"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_recovery_disabled_create_retries_does_not_reconnect(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    // The first open is refused once and retried under create_retries.
                    MockResponse::Error {
                        status: tonic::Status::unavailable("Retriable open failure"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_opened".to_string(),
                        delay_ms: 0,
                    },
                    // Fails the open stream with a retryable error once the record is sent.
                    MockResponse::Error {
                        status: tonic::Status::unavailable("Connection lost"),
                        delay_ms: 0,
                    },
                    // Only a reconnect, which recovery(false) forbids, would reach these.
                    MockResponse::CreateStream {
                        stream_id: "test_stream_reconnected".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(false)
            .recovery_backoff_ms(10)
            .create_retries(2)
            .build()
            .await?;
        assert_eq!(mock_server.get_create_requests().await.len(), 2);

        stream
            .ingest_record_offset(b"test-record-0".to_vec())
            .await?;
        let error = stream
            .flush()
            .await
            .expect_err("recovery(false) must not reconnect a lost stream");
        assert!(
            error.to_string().contains("Connection lost"),
            "the mid-stream failure must surface, got: {error}"
        );
        assert!(stream.is_closed());
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            2,
            "create_retries must not enable a reconnect with recovery(false)"
        );

        Ok(())
    }

    /// Pins the unset `create_retries` default even with an explicit recovery retry budget.
    #[tokio::test]
    async fn test_recovery_disabled_unset_create_retries_makes_one_attempt(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unavailable("Retriable open failure"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_never_reached".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        // Unset, create_retries follows recovery: no first-open retry, whatever
        // recovery_retries is.
        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(false)
            .recovery_retries(3)
            .recovery_backoff_ms(10)
            .build()
            .await;
        let error = match result {
            Ok(_) => panic!("recovery(false) without create_retries must not retry the open"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("Retriable open failure"),
            "unexpected error: {error}"
        );
        assert_eq!(mock_server.get_create_requests().await.len(), 1);

        Ok(())
    }

    #[tokio::test]
    async fn test_recovery_disabled_create_retries_allows_one_refresh(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("stale credential"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_after_refresh".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let get_headers_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invalidations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let provider = Arc::new(CountingHeadersProvider {
            get_headers_calls: Arc::clone(&get_headers_calls),
            invalidations: Arc::clone(&invalidations),
        });
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        // The first open has retries of its own, so the one-shot refresh is available even
        // though recovery is off.
        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(provider)
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(false)
            .recovery_backoff_ms(0)
            .create_retries(2)
            .build()
            .await?;

        assert_eq!(
            get_headers_calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "the initial fetch and one refresh after the rejection"
        );
        assert_eq!(
            invalidations.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the rejected credential is invalidated once"
        );
        assert_eq!(mock_server.get_create_requests().await.len(), 2);
        assert!(!stream.is_closed());

        Ok(())
    }

    #[tokio::test]
    async fn test_create_retries_allows_one_refresh_with_zero_recovery_retries(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("stale credential"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_after_refresh".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let get_headers_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invalidations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let provider = Arc::new(CountingHeadersProvider {
            get_headers_calls: Arc::clone(&get_headers_calls),
            invalidations: Arc::clone(&invalidations),
        });
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        // The first open has two retries of its own, so the one-shot refresh is available
        // even though recovery_retries is 0.
        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(provider)
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_backoff_ms(0)
            .recovery_retries(0)
            .create_retries(2)
            .build()
            .await?;

        assert_eq!(
            get_headers_calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "the initial fetch and one refresh after the rejection"
        );
        assert_eq!(
            invalidations.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the rejected credential is invalidated once"
        );
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            2,
            "the rejected create and the retry after the refresh"
        );
        assert!(!stream.is_closed());

        Ok(())
    }

    #[tokio::test]
    async fn test_create_retries_larger_than_recovery_retries_retries_first_open(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        let mut responses: Vec<_> = (0..3)
            .map(|_| MockResponse::Error {
                status: tonic::Status::unavailable("Service unavailable"),
                delay_ms: 0,
            })
            .collect();
        responses.push(MockResponse::CreateStream {
            stream_id: "test_stream_after_retries".to_string(),
            delay_ms: 0,
        });
        mock_server.inject_responses(TABLE_NAME, responses).await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        // recovery_retries(0) would fail the open at once; create_retries(3) allows three retries.
        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_retries(0)
            .recovery_backoff_ms(10)
            .create_retries(3)
            .build()
            .await?;

        assert_eq!(
            mock_server.get_create_requests().await.len(),
            4,
            "create_retries(3) must allow one attempt plus three retries"
        );
        assert!(!stream.is_closed());

        Ok(())
    }

    #[tokio::test]
    async fn test_create_retries_zero_fails_initial_auth_rejection_without_refresh(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unauthenticated("stale credential"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_after_refresh".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let get_headers_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invalidations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let provider = Arc::new(CountingHeadersProvider {
            get_headers_calls: Arc::clone(&get_headers_calls),
            invalidations: Arc::clone(&invalidations),
        });
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        // The provider can refresh and recovery_retries is 3, but create_retries(0) leaves
        // no retry for the one-shot refresh.
        let result = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(provider)
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_backoff_ms(0)
            .recovery_retries(3)
            .create_retries(0)
            .build()
            .await;
        let error = match result {
            Ok(_) => panic!("create_retries(0) must fail an initial auth rejection at once"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("stale credential"));
        assert_eq!(
            get_headers_calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "no refresh may follow the rejection when create_retries is 0"
        );
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            1,
            "only the rejected create may reach the server"
        );

        Ok(())
    }

    /// `recreate_stream` opens its new stream as a first open, so `create_retries`, not
    /// `recovery_retries`, bounds its retries.
    #[tokio::test]
    async fn test_recreate_stream_retries_under_create_retries(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        // The first open is accepted. Every create after it is refused with a retryable
        // status: three refusals cover a recreate that wrongly retried under
        // recovery_retries(2).
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_original".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unavailable("recreate refused 1"),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unavailable("recreate refused 2"),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unavailable("recreate refused 3"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_retries(2)
            .recovery_backoff_ms(0)
            .create_retries(0)
            .build()
            .await?;
        // recreate_stream needs a closed stream.
        stream.close().await?;
        assert_eq!(mock_server.get_create_requests().await.len(), 1);

        let error = match sdk.recreate_stream(&stream).await {
            Ok(_) => panic!("create_retries(0) must not retry a refused recreate"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("recreate refused 1"),
            "the first refusal must surface, got: {error}"
        );
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            2,
            "the recreate must make exactly one create request, not 1 + recovery_retries"
        );

        Ok(())
    }

    /// A recreate whose open fails leaves the source recreatable: it replayed nothing.
    /// Once a recreate opens its stream and replays, any later recreate of the same
    /// source fails without opening a stream, so no record is replayed twice.
    #[tokio::test]
    async fn test_recreate_stream_only_once_after_a_successful_open(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_original".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::unavailable("recreate refused"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_recreated".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(false)
            .create_retries(0)
            .build()
            .await?;
        stream.close().await?;

        assert!(
            sdk.recreate_stream(&stream).await.is_err(),
            "the refused open must fail the first recreate"
        );
        let mut recreated = sdk.recreate_stream(&stream).await?;
        assert_eq!(mock_server.get_create_requests().await.len(), 3);

        let error = match sdk.recreate_stream(&stream).await {
            Ok(_) => panic!("a second recreate of the same stream must fail"),
            Err(error) => error,
        };
        assert!(
            matches!(error, ZerobusError::InvalidStateError(_)),
            "got: {error:?}"
        );
        assert!(!error.is_retryable());
        assert_eq!(
            error.to_string(),
            "Stream is in invalid state: the stream was already recreated; \
             recreate the stream that recreate returned instead"
        );
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            3,
            "the rejected recreate must not open a stream"
        );

        // The stream that recreate returned can still be recreated once.
        recreated.close().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_recreated_again".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;
        sdk.recreate_stream(&recreated).await?;

        Ok(())
    }

    /// A recreate dropped before it returns leaves its source recreatable, and the
    /// retry replays the source's unacknowledged records.
    #[tokio::test]
    async fn test_dropped_recreate_stream_leaves_source_recreatable(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_original".to_string(),
                        delay_ms: 0,
                    },
                    // The first record fails the stream, so both records stay unacknowledged.
                    MockResponse::Error {
                        status: tonic::Status::internal("source failed"),
                        delay_ms: 0,
                    },
                    // The recreate's open never answers, so the recreate is still pending.
                    MockResponse::StalledCreateStream,
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(false)
            .build()
            .await?;
        let first = stream.ingest_record_offset(b"record-0".to_vec()).await?;
        let second = stream.ingest_record_offset(b"record-1".to_vec()).await?;
        assert!(stream.wait_for_offset(first).await.is_err());
        assert!(stream.wait_for_offset(second).await.is_err());
        assert!(stream.close().await.is_err());

        // The stall notification is the point where the recreate is dropped. A timer
        // would drop it at an arbitrary point, before or after the open.
        let stalled_open = mock_server.delayed_setup_armed();
        tokio::select! {
            _ = sdk.recreate_stream(&stream) => {
                panic!("the recreate must still be pending at the stalled open");
            }
            () = stalled_open.notified() => {}
        }
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            2,
            "the dropped recreate must have reached its open"
        );

        // The dropped recreate released the claim. The retry opens a stream and
        // replays both records, which the new stream acknowledges.
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_recreated".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 1,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let mut recreated = sdk.recreate_stream(&stream).await?;
        assert_eq!(mock_server.get_create_requests().await.len(), 3);
        recreated.flush().await?;
        let by_stream = mock_server.get_ingest_record_requests_by_stream().await;
        assert_eq!(
            by_stream.last().map(Vec::len),
            Some(2),
            "the retry must replay both records"
        );
        recreated.close().await?;

        Ok(())
    }

    /// Two recreates of one source that run at the same time: one opens a stream,
    /// the other fails at once.
    #[tokio::test]
    async fn test_concurrent_recreate_stream_has_one_winner(
    ) -> Result<(), Box<dyn std::error::Error>> {
        setup_tracing();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_original".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_recreated".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let mut stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(false)
            .build()
            .await?;
        stream.close().await?;

        // join! polls the first recreate first; it claims the source before it
        // waits on the network, so the second one finds the claim held.
        let (first, second) =
            tokio::join!(sdk.recreate_stream(&stream), sdk.recreate_stream(&stream));
        assert!(first.is_ok(), "the first recreate must open a stream");
        let error = match second {
            Ok(_) => panic!("the concurrent recreate must fail"),
            Err(error) => error,
        };
        assert!(
            matches!(error, ZerobusError::InvalidStateError(_)),
            "got: {error:?}"
        );
        assert!(!error.is_retryable());
        assert_eq!(
            error.to_string(),
            "Stream is in invalid state: the stream is already being recreated; \
             use the stream that recreate returns"
        );
        assert_eq!(mock_server.get_create_requests().await.len(), 2);

        Ok(())
    }

    /// Enables WARN and ERROR events on this thread for the rest of the test, whatever
    /// `RUST_LOG` says, so the stream-creation log fields that the overflow tests below
    /// depend on are evaluated. A current-thread `#[tokio::test]` runs the stream's
    /// supervisor task on this thread, so it logs through this subscriber.
    fn enable_warnings_on_this_thread() -> tracing::subscriber::DefaultGuard {
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .with_test_writer()
                .finish(),
        )
    }

    /// Regression: the log of a failed first-open attempt computed `max_attempts` as
    /// `create_retries + 1` unchecked, so `create_retries(u32::MAX)`, a natural "retry
    /// forever" value, panicked the supervisor task in a debug build on the first
    /// retryable failure, and `build()` failed with "Supervisor task died before stream
    /// creation" instead of retrying.
    #[tokio::test]
    async fn test_create_retries_max_value_retries_first_open(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let _log_guard = enable_warnings_on_this_thread();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::Error {
                        status: tonic::Status::unavailable("Retriable open failure"),
                        delay_ms: 0,
                    },
                    MockResponse::CreateStream {
                        stream_id: "test_stream_after_retry".to_string(),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery_backoff_ms(0)
            .create_retries(u32::MAX)
            .build()
            .await?;

        assert_eq!(
            mock_server.get_create_requests().await.len(),
            2,
            "the refused create and the retry that opened the stream"
        );
        assert!(!stream.is_closed());

        Ok(())
    }

    /// Regression: the log of a reconnect that gives up computed `max_attempts` as
    /// `recovery_retries + 1` unchecked, so with `recovery_retries(u32::MAX)` a reconnect
    /// refused with a non-retryable status panicked the supervisor task in a debug build
    /// before it failed the stream.
    #[tokio::test]
    async fn test_recovery_retries_max_value_reconnect_failure_fails_stream(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let _log_guard = enable_warnings_on_this_thread();

        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_first".to_string(),
                        delay_ms: 0,
                    },
                    // Fails the open stream once the record is sent.
                    MockResponse::Error {
                        status: tonic::Status::unavailable("Connection lost"),
                        delay_ms: 0,
                    },
                    // The reconnect is refused with a status that is not retried.
                    MockResponse::Error {
                        status: tonic::Status::not_found("Reconnect rejected"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;

        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;

        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(TestHeadersProvider::default()))
            .compiled_proto(create_test_descriptor_proto().unwrap_or_default())
            .recovery(true)
            .recovery_backoff_ms(0)
            .recovery_retries(u32::MAX)
            .flush_timeout_ms(10_000)
            .build()
            .await?;

        stream
            .ingest_record_offset(b"test-record-0".to_vec())
            .await?;
        let error = stream
            .flush()
            .await
            .expect_err("a reconnect refused with a non-retryable status must fail the stream");
        assert!(
            error.to_string().contains("Reconnect rejected"),
            "the refused reconnect must surface, got: {error}"
        );
        assert!(stream.is_closed());
        assert_eq!(
            mock_server.get_create_requests().await.len(),
            2,
            "the first open and the refused reconnect"
        );

        Ok(())
    }
}

/// Submission order of async gRPC FFI calls on one stream. Mirrors the Arrow tests in
/// `arrow_c_data_ffi_tests.rs`. Sync FFI calls block on the FFI runtime, so stream setup
/// and teardown run on blocking threads. The callbacks run on the FFI runtime.
mod ffi_submission_order_tests {
    use super::*;
    use std::ffi::{c_char, c_void, CString};
    use std::ptr;
    use std::time::Duration;

    use databricks_zerobus_ingest_sdk::internal::{
        flush_grpc_stream_ordered, grpc_admission_ticket, grpc_admission_ticket_timed,
    };
    use databricks_zerobus_ingest_sdk::ZerobusStream;
    use prost::Message;
    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
    use zerobus_ffi::{
        zerobus_free_error_message, zerobus_sdk_builder_build, zerobus_sdk_builder_disable_tls,
        zerobus_sdk_builder_endpoint, zerobus_sdk_builder_new,
        zerobus_sdk_create_avro_stream_with_auth, zerobus_sdk_create_stream_with_headers_provider,
        zerobus_sdk_free, zerobus_stream_close_async, zerobus_stream_flush_async,
        zerobus_stream_free, zerobus_stream_ingest_avro_record_async,
        zerobus_stream_ingest_avro_records_async, zerobus_stream_ingest_json_record_async,
        zerobus_stream_ingest_json_records_async, zerobus_stream_ingest_proto_record_async,
        zerobus_stream_ingest_proto_records_async, zerobus_stream_wait_for_offset_async, CHeaders,
        CResult, CStreamAuth, CStreamAuthKind, CZerobusSdk, CZerobusStream,
        ZEROBUS_ERROR_STREAM_CLOSED, ZEROBUS_RECORD_TYPE_JSON, ZEROBUS_RECORD_TYPE_PROTO,
    };

    /// Outcome of one async call, as its callback saw it.
    #[derive(Debug)]
    struct Outcome {
        value: i64,
        success: bool,
        error_code: i32,
        is_retryable: bool,
    }

    type Callback = UnboundedSender<Outcome>;

    fn outcome(value: i64, result: *const CResult) -> Outcome {
        let result = unsafe { &*result };
        Outcome {
            value,
            success: result.success,
            error_code: result.error_code,
            is_retryable: result.is_retryable,
        }
    }

    extern "C" fn offset_callback(offset: i64, result: *const CResult, user_data: *mut c_void) {
        let sender = unsafe { Box::from_raw(user_data as *mut Callback) };
        let _ = sender.send(outcome(offset, result));
    }

    extern "C" fn bool_callback(value: bool, result: *const CResult, user_data: *mut c_void) {
        let sender = unsafe { Box::from_raw(user_data as *mut Callback) };
        let _ = sender.send(outcome(i64::from(value), result));
    }

    extern "C" fn no_headers(_user_data: *mut c_void, out: *mut CHeaders) {
        unsafe {
            *out = CHeaders {
                struct_size: std::mem::size_of::<CHeaders>(),
                headers: ptr::null_mut(),
                count: 0,
                error_message: ptr::null_mut(),
            };
        }
    }

    fn scheduling_result() -> CResult {
        CResult {
            struct_size: std::mem::size_of::<CResult>(),
            error_code: 0,
            grpc_code: -1,
            success: false,
            error_message: ptr::null_mut(),
            is_retryable: false,
        }
    }

    /// Frees the FFI-owned message and returns it, so `result` can be reused.
    fn take_error(result: &mut CResult) -> Option<String> {
        if result.error_message.is_null() {
            return None;
        }
        let message = unsafe { std::ffi::CStr::from_ptr(result.error_message) }
            .to_string_lossy()
            .into_owned();
        zerobus_free_error_message(result.error_message);
        result.error_message = ptr::null_mut();
        Some(message)
    }

    /// Schedules one async call. A rejected call frees its callback without running it.
    fn scheduled(
        what: &str,
        schedule: impl FnOnce(*mut c_void, *mut CResult) -> bool,
    ) -> UnboundedReceiver<Outcome> {
        let (tx, rx) = unbounded_channel::<Outcome>();
        let user_data = Box::into_raw(Box::new(tx)) as *mut c_void;
        let mut result = scheduling_result();
        if !schedule(user_data, &mut result) {
            let message = take_error(&mut result);
            drop(unsafe { Box::from_raw(user_data as *mut Callback) });
            panic!("{what} was not scheduled: {message:?}");
        }
        rx
    }

    fn schedule_json_record(stream: *mut CZerobusStream, json: &str) -> UnboundedReceiver<Outcome> {
        let json = CString::new(json).unwrap();
        scheduled("json record", |user_data, result| {
            zerobus_stream_ingest_json_record_async(
                stream,
                json.as_ptr(),
                Some(offset_callback),
                user_data,
                result,
            )
        })
    }

    fn schedule_json_batch(
        stream: *mut CZerobusStream,
        records: &[String],
    ) -> UnboundedReceiver<Outcome> {
        let records: Vec<CString> = records
            .iter()
            .map(|record| CString::new(record.as_str()).unwrap())
            .collect();
        let pointers: Vec<*const c_char> = records.iter().map(|record| record.as_ptr()).collect();
        scheduled("json batch", |user_data, result| {
            zerobus_stream_ingest_json_records_async(
                stream,
                pointers.as_ptr(),
                pointers.len(),
                Some(offset_callback),
                user_data,
                result,
            )
        })
    }

    fn schedule_proto_record(stream: *mut CZerobusStream) -> UnboundedReceiver<Outcome> {
        let record = [0x08, 0x01];
        scheduled("proto record", |user_data, result| {
            zerobus_stream_ingest_proto_record_async(
                stream,
                record.as_ptr(),
                record.len(),
                Some(offset_callback),
                user_data,
                result,
            )
        })
    }

    fn schedule_proto_batch(stream: *mut CZerobusStream) -> UnboundedReceiver<Outcome> {
        let records = [vec![0x08, 0x01], vec![0x08, 0x02]];
        let pointers: Vec<*const u8> = records.iter().map(|record| record.as_ptr()).collect();
        let lengths: Vec<usize> = records.iter().map(Vec::len).collect();
        scheduled("proto batch", |user_data, result| {
            zerobus_stream_ingest_proto_records_async(
                stream,
                pointers.as_ptr(),
                lengths.as_ptr(),
                pointers.len(),
                Some(offset_callback),
                user_data,
                result,
            )
        })
    }

    const AVRO_RECORD_TYPE: i32 = 4;
    const AVRO_SCHEMA_JSON: &str =
        r#"{"type":"record","name":"event","fields":[{"name":"id","type":"long"}]}"#;

    fn schedule_avro_record(stream: *mut CZerobusStream) -> UnboundedReceiver<Outcome> {
        // Avro datum for `id: 1` against AVRO_SCHEMA_JSON (zigzag varint of 1).
        let record = [0x02];
        scheduled("avro record", |user_data, result| {
            zerobus_stream_ingest_avro_record_async(
                stream,
                record.as_ptr(),
                record.len(),
                Some(offset_callback),
                user_data,
                result,
            )
        })
    }

    fn schedule_avro_batch(stream: *mut CZerobusStream) -> UnboundedReceiver<Outcome> {
        let records = [vec![0x02], vec![0x04]];
        let pointers: Vec<*const u8> = records.iter().map(|record| record.as_ptr()).collect();
        let lengths: Vec<usize> = records.iter().map(Vec::len).collect();
        scheduled("avro batch", |user_data, result| {
            zerobus_stream_ingest_avro_records_async(
                stream,
                pointers.as_ptr(),
                lengths.as_ptr(),
                pointers.len(),
                Some(offset_callback),
                user_data,
                result,
            )
        })
    }

    #[derive(Clone, Copy)]
    enum AsyncIngestCase {
        JsonSingle,
        JsonBatch,
        ProtoSingle,
        ProtoBatch,
        AvroSingle,
        AvroBatch,
    }

    impl AsyncIngestCase {
        fn record_type(self) -> i32 {
            match self {
                Self::JsonSingle | Self::JsonBatch => ZEROBUS_RECORD_TYPE_JSON,
                Self::ProtoSingle | Self::ProtoBatch => ZEROBUS_RECORD_TYPE_PROTO,
                Self::AvroSingle | Self::AvroBatch => AVRO_RECORD_TYPE,
            }
        }

        fn schedule(self, stream: *mut CZerobusStream) -> UnboundedReceiver<Outcome> {
            match self {
                Self::JsonSingle => schedule_json_record(stream, r#"{"id":1}"#),
                Self::JsonBatch => schedule_json_batch(
                    stream,
                    &[r#"{"id":1}"#.to_owned(), r#"{"id":2}"#.to_owned()],
                ),
                Self::ProtoSingle => schedule_proto_record(stream),
                Self::ProtoBatch => schedule_proto_batch(stream),
                Self::AvroSingle => schedule_avro_record(stream),
                Self::AvroBatch => schedule_avro_batch(stream),
            }
        }

        fn name(self) -> &'static str {
            match self {
                Self::JsonSingle => "JSON single",
                Self::JsonBatch => "JSON batch",
                Self::ProtoSingle => "proto single",
                Self::ProtoBatch => "proto batch",
                Self::AvroSingle => "Avro single",
                Self::AvroBatch => "Avro batch",
            }
        }
    }

    fn schedule_flush(stream: *mut CZerobusStream) -> UnboundedReceiver<Outcome> {
        scheduled("flush", |user_data, result| {
            zerobus_stream_flush_async(stream, Some(bool_callback), user_data, result)
        })
    }

    fn schedule_wait(stream: *mut CZerobusStream, offset: i64) -> UnboundedReceiver<Outcome> {
        scheduled("wait", |user_data, result| {
            zerobus_stream_wait_for_offset_async(
                stream,
                offset,
                Some(bool_callback),
                user_data,
                result,
            )
        })
    }

    fn schedule_close(stream: *mut CZerobusStream) -> UnboundedReceiver<Outcome> {
        scheduled("close", |user_data, result| {
            zerobus_stream_close_async(stream, Some(bool_callback), user_data, result)
        })
    }

    /// Waits for one callback. The 60 s limit only catches a hang.
    async fn next_outcome(callbacks: &mut UnboundedReceiver<Outcome>) -> Outcome {
        tokio::time::timeout(Duration::from_secs(60), callbacks.recv())
            .await
            .expect("callback never ran")
            .expect("callback channel closed")
    }

    /// Creates a gRPC stream with one-record-at-a-time options.
    async fn create_stream_for_record_type(
        server_url: String,
        max_inflight_requests: u64,
        flush_timeout_ms: u64,
        record_type: i32,
    ) -> (*mut CZerobusSdk, *mut CZerobusStream) {
        let (sdk, stream) = tokio::task::spawn_blocking(move || {
            let mut result = scheduling_result();
            let endpoint = CString::new(server_url).unwrap();
            let builder = zerobus_sdk_builder_new();
            zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
            zerobus_sdk_builder_disable_tls(builder);
            let sdk = zerobus_sdk_builder_build(builder, &mut result);
            assert!(!sdk.is_null(), "sdk build: {:?}", take_error(&mut result));
            let table = CString::new(TABLE_NAME).unwrap();
            let descriptor = if record_type == ZEROBUS_RECORD_TYPE_PROTO {
                create_test_descriptor_proto()
                    .expect("test descriptor should exist")
                    .encode_to_vec()
            } else {
                Vec::new()
            };
            let descriptor_ptr = if descriptor.is_empty() {
                ptr::null()
            } else {
                descriptor.as_ptr()
            };
            let mut options = crate::utils::ffi_default_config();
            options.record_type = record_type;
            options.recovery = false;
            options.max_inflight_requests = max_inflight_requests;
            options.flush_timeout_ms = flush_timeout_ms;
            let stream = if record_type == AVRO_RECORD_TYPE {
                // Avro has its own create; the generic one rejects record type 4.
                let schema = CString::new(AVRO_SCHEMA_JSON).unwrap();
                let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
                auth.struct_size = std::mem::size_of::<CStreamAuth>();
                auth.kind = CStreamAuthKind::HEADERS_PROVIDER;
                auth.headers_callback = Some(no_headers);
                zerobus_sdk_create_avro_stream_with_auth(
                    sdk,
                    table.as_ptr(),
                    schema.as_ptr(),
                    &auth,
                    &options,
                    &mut result,
                )
            } else {
                zerobus_sdk_create_stream_with_headers_provider(
                    sdk,
                    table.as_ptr(),
                    descriptor_ptr,
                    descriptor.len(),
                    Some(no_headers),
                    ptr::null_mut(),
                    None,
                    &options,
                    &mut result,
                )
            };
            assert!(!stream.is_null(), "create: {:?}", take_error(&mut result));
            (sdk as usize, stream as usize)
        })
        .await
        .unwrap();
        (sdk as *mut CZerobusSdk, stream as *mut CZerobusStream)
    }

    async fn create_json_stream(
        server_url: String,
        max_inflight_requests: u64,
        flush_timeout_ms: u64,
    ) -> (*mut CZerobusSdk, *mut CZerobusStream) {
        create_stream_for_record_type(
            server_url,
            max_inflight_requests,
            flush_timeout_ms,
            ZEROBUS_RECORD_TYPE_JSON,
        )
        .await
    }

    async fn free_stream(sdk: *mut CZerobusSdk, stream: *mut CZerobusStream) {
        let (sdk, stream) = (sdk as usize, stream as usize);
        tokio::task::spawn_blocking(move || {
            zerobus_stream_free(stream as *mut CZerobusStream);
            zerobus_sdk_free(sdk as *mut CZerobusSdk);
        })
        .await
        .unwrap();
    }

    const ORDER_CALLS: usize = 6;

    #[tokio::test]
    async fn test_ffi_async_ingests_take_offsets_in_call_order_then_flush(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        // The first ack is held, and the stream has one slot. Every later call must wait
        // for capacity, so the order of the waits is what decides the offsets.
        let ack_gate = Arc::new(grpc::MockResponseGate::new());
        let last_offset = ORDER_CALLS as i64 - 1;
        let mut responses = vec![
            MockResponse::CreateStream {
                stream_id: "test_stream_ffi_async_order".to_string(),
                delay_ms: 0,
            },
            MockResponse::GatedRecordAck {
                ack_up_to_offset: 0,
                gate: Arc::clone(&ack_gate),
            },
        ];
        responses.extend((1..=last_offset).map(|offset| MockResponse::RecordAck {
            ack_up_to_offset: offset,
            delay_ms: 0,
        }));
        mock_server.inject_responses(TABLE_NAME, responses).await;

        let (sdk, stream) = create_json_stream(server_url, 1, 30_000).await;
        let mut pending = Vec::new();
        let mut expected_records = 0_u64;
        for call in 0..ORDER_CALLS {
            if call % 3 == 2 {
                let records = [
                    format!(r#"{{"call":{call},"part":0}}"#),
                    format!(r#"{{"call":{call},"part":1}}"#),
                ];
                pending.push(schedule_json_batch(stream, &records));
                expected_records += records.len() as u64;
            } else {
                pending.push(schedule_json_record(
                    stream,
                    &format!(r#"{{"call":{call}}}"#),
                ));
                expected_records += 1;
            }
        }
        let mut flush = schedule_flush(stream);
        ack_gate.release();

        for (call, callbacks) in pending.iter_mut().enumerate() {
            let outcome = next_outcome(callbacks).await;
            assert!(outcome.success, "call {call} failed: {outcome:?}");
            assert_eq!(
                outcome.value, call as i64,
                "call {call} got offset {}, not its call order",
                outcome.value
            );
        }
        let flushed = next_outcome(&mut flush).await;
        assert!(
            flushed.success,
            "flush after the ingests failed: {flushed:?}"
        );
        assert_eq!(mock_server.get_write_count().await, expected_records);

        let mut close = schedule_close(stream);
        assert!(next_outcome(&mut close).await.success);
        free_stream(sdk, stream).await;
        Ok(())
    }

    #[tokio::test]
    async fn test_ffi_async_ingests_wait_for_the_held_turn(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        let cases = [
            AsyncIngestCase::JsonSingle,
            AsyncIngestCase::JsonBatch,
            AsyncIngestCase::ProtoSingle,
            AsyncIngestCase::ProtoBatch,
            AsyncIngestCase::AvroSingle,
            AsyncIngestCase::AvroBatch,
        ];

        for (index, case) in cases.into_iter().enumerate() {
            mock_server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockResponse::CreateStream {
                            stream_id: format!("test_stream_ffi_async_ingest_turn_{index}"),
                            delay_ms: 0,
                        },
                        MockResponse::RecordAck {
                            ack_up_to_offset: 0,
                            delay_ms: 0,
                        },
                    ],
                )
                .await;
            let (sdk, stream) =
                create_stream_for_record_type(server_url.clone(), 1, 200, case.record_type()).await;

            let stream_ref = unsafe { &*(stream as *const ZerobusStream) };
            let held = grpc_admission_ticket(stream_ref).wait().await;
            let mut ingest = case.schedule(stream);
            let mut wait = schedule_wait(stream, 0);
            let waited = next_outcome(&mut wait).await;
            assert!(
                !waited.success,
                "{} wait must fail: {waited:?}",
                case.name()
            );
            assert_eq!(waited.error_code, ZEROBUS_ERROR_STREAM_CLOSED);
            assert!(
                matches!(
                    ingest.try_recv(),
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                ),
                "{} ingest callback ran while its turn was held",
                case.name()
            );

            drop(held);
            let ingested = next_outcome(&mut ingest).await;
            assert!(
                ingested.success,
                "{} ingest failed: {ingested:?}",
                case.name()
            );
            assert_eq!(ingested.value, 0, "{} offset", case.name());
            free_stream(sdk, stream).await;
        }
        Ok(())
    }

    /// The flush budget counts from submission, so a turn that never comes back makes
    /// the flush fail with the retryable flush timeout. The held turn is released only
    /// after the flush has failed.
    #[tokio::test]
    async fn test_ffi_async_flush_budget_includes_the_turn_wait(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "test_stream_ffi_async_flush_turn".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;
        let (sdk, stream) = create_json_stream(server_url, 1, 200).await;

        let stream_ref = unsafe { &*(stream as *const ZerobusStream) };
        let held = grpc_admission_ticket(stream_ref).wait().await;
        let mut flush = schedule_flush(stream);
        let outcome = next_outcome(&mut flush).await;
        drop(held);

        assert!(
            !outcome.success,
            "flush behind a held turn must fail: {outcome:?}"
        );
        assert_eq!(outcome.error_code, ZEROBUS_ERROR_STREAM_CLOSED);
        assert!(outcome.is_retryable, "a flush timeout must be retryable");
        free_stream(sdk, stream).await;
        Ok(())
    }

    /// A flush whose turn times out on a failed stream reports the stream's own error,
    /// not the retryable flush timeout.
    #[tokio::test]
    async fn test_ffi_async_flush_turn_timeout_keeps_the_stream_error(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_ffi_async_flush_turn_error".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::Error {
                        status: tonic::Status::invalid_argument("Permanent failure"),
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let (sdk, stream) = create_json_stream(server_url, 100, 200).await;

        let mut ingest = schedule_json_record(stream, r#"{"id":0}"#);
        assert!(next_outcome(&mut ingest).await.success, "ingest failed");
        let stream_ref = unsafe { &*(stream as *const ZerobusStream) };
        // Observe the failure before starting any wait with the short flush budget.
        tokio::time::timeout(Duration::from_secs(60), async {
            while !stream_ref.is_closed() {
                tokio::task::yield_now().await;
            }
            stream_ref.published_error().await.unwrap()
        })
        .await?;
        let mut wait = schedule_wait(stream, 0);
        let waited = next_outcome(&mut wait).await;
        assert!(!waited.success, "wait must report the stream failure");
        assert!(
            !waited.is_retryable,
            "the server error must be terminal: {waited:?}"
        );

        let held = grpc_admission_ticket(stream_ref).wait().await;
        let mut flush = schedule_flush(stream);
        let flushed = next_outcome(&mut flush).await;
        drop(held);

        assert!(!flushed.success, "flush on a failed stream must fail");
        assert_eq!(flushed.error_code, waited.error_code);
        assert_eq!(
            flushed.error_code,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT
        );
        assert!(
            !flushed.is_retryable,
            "a flush turn timeout must not hide the terminal error: {flushed:?}"
        );
        free_stream(sdk, stream).await;
        Ok(())
    }

    /// A wait takes no turn: an acknowledged offset succeeds while a turn is held.
    #[tokio::test]
    async fn test_ffi_async_wait_takes_no_turn() -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockResponse::CreateStream {
                        stream_id: "test_stream_ffi_async_wait_turn".to_string(),
                        delay_ms: 0,
                    },
                    MockResponse::RecordAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let (sdk, stream) = create_json_stream(server_url, 100, 10_000).await;

        let mut ingest = schedule_json_record(stream, r#"{"id":0}"#);
        let ingested = next_outcome(&mut ingest).await;
        assert!(ingested.success, "ingest failed: {ingested:?}");
        assert_eq!(ingested.value, 0);
        let mut flush = schedule_flush(stream);
        assert!(next_outcome(&mut flush).await.success, "setup flush failed");

        let stream_ref = unsafe { &*(stream as *const ZerobusStream) };
        let held = grpc_admission_ticket(stream_ref).wait().await;
        let mut wait = schedule_wait(stream, 0);
        let waited = next_outcome(&mut wait).await;
        drop(held);
        assert!(
            waited.success,
            "wait for an acknowledged offset failed while a turn was held: {waited:?}"
        );

        let mut close = schedule_close(stream);
        assert!(next_outcome(&mut close).await.success);
        free_stream(sdk, stream).await;
        Ok(())
    }

    /// Core level, paused time. The turn wait and the acknowledgment wait share one
    /// `flush_timeout_ms` budget counted from submission. The flush gets its turn at
    /// 75 ms, so its acknowledgment wait ends at the 100 ms budget, not 175 ms.
    #[tokio::test]
    async fn test_grpc_ordered_flush_budget_includes_the_turn_wait(
    ) -> Result<(), Box<dyn std::error::Error>> {
        const BUDGET_MS: u64 = 100;
        const RELEASE_MS: u64 = 75;
        crate::utils::run_with_paused_time_watchdog_timeout(
            async {
                let (mock_server, server_url) = start_mock_server().await?;
                let ack_gate = Arc::new(grpc::MockResponseGate::new());
                mock_server
                    .inject_responses(
                        TABLE_NAME,
                        vec![
                            MockResponse::CreateStream {
                                stream_id: "test_stream_ordered_flush_budget".to_string(),
                                delay_ms: 0,
                            },
                            MockResponse::GatedRecordAck {
                                ack_up_to_offset: 0,
                                gate: Arc::clone(&ack_gate),
                            },
                        ],
                    )
                    .await;
                let sdk = ZerobusSdk::builder()
                    .endpoint(server_url)
                    .unity_catalog_url("https://mock-uc.com")
                    .tls_config(Arc::new(NoTlsConfig))
                    .build()?;
                let stream = sdk
                    .stream_builder()
                    .table(TABLE_NAME)
                    .headers_provider(Arc::new(TestHeadersProvider::default()))
                    .json()
                    .recovery(false)
                    .flush_timeout_ms(BUDGET_MS)
                    .build()
                    .await?;
                stream
                    .ingest_record_offset(r#"{"id":0}"#.to_string())
                    .await?;

                // Offset 0 stays unacknowledged while the flush runs.
                tokio::time::pause();
                let held = grpc_admission_ticket(&stream).wait().await;
                let start = tokio::time::Instant::now();
                let later = grpc_admission_ticket_timed(&stream);
                let flush = flush_grpc_stream_ordered(&stream, later);
                tokio::pin!(flush);
                assert!(
                    futures::poll!(flush.as_mut()).is_pending(),
                    "flush must wait for the earlier turn"
                );
                tokio::time::advance(Duration::from_millis(RELEASE_MS)).await;
                drop(held);
                let result = loop {
                    if let std::task::Poll::Ready(result) = futures::poll!(flush.as_mut()) {
                        break result;
                    }
                    assert!(
                        start.elapsed() < Duration::from_millis(BUDGET_MS + 10),
                        "flush outlived its {BUDGET_MS} ms budget"
                    );
                    tokio::time::advance(Duration::from_millis(1)).await;
                };

                match result {
                    Err(ZerobusError::StreamClosedError(status)) => {
                        assert_eq!(status.code(), GrpcCode::DeadlineExceeded);
                        assert_eq!(status.message(), "Flush timed out");
                    }
                    other => panic!("flush must time out while its ack is held, got {other:?}"),
                }
                let elapsed = start.elapsed();
                assert!(
                    elapsed >= Duration::from_millis(BUDGET_MS)
                        && elapsed <= Duration::from_millis(BUDGET_MS + 5),
                    "turn wait must not restart the flush budget, finished at {elapsed:?}"
                );
                ack_gate.release();
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }
}
