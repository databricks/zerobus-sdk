use zerobus_test_support::flight::scripted;
mod utils;

use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StructArray};
use arrow_schema::Schema;
use databricks_zerobus_ingest_sdk::internal::arrow_c_data::{FFI_ArrowArray, FFI_ArrowSchema};

use crate::scripted::{start_mock_flight_server, MockFlightResponse};
use crate::utils::{create_test_arrow_schema, create_test_record_batch};

const TABLE_NAME: &str = "test_catalog.test_schema.test_table";

mod ffi_c_data_lifetime_tests {
    use std::ffi::{c_void, CStr, CString};
    use std::ptr;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    use databricks_zerobus_ingest_sdk::internal::arrow_c_data::import_c_data_record_batch;
    use databricks_zerobus_ingest_sdk::internal::arrow_stream_has_ingested_c_data;
    use databricks_zerobus_ingest_sdk::ZerobusArrowStream;
    use tonic::Status;
    use zerobus_ffi::{
        zerobus_alloc_cstring, zerobus_alloc_header_array, zerobus_alloc_retryable_error_message,
        zerobus_arrow_get_default_config, zerobus_arrow_stream_close, zerobus_arrow_stream_flush,
        zerobus_arrow_stream_free, zerobus_arrow_stream_ingest_batch,
        zerobus_arrow_stream_ingest_c_data, zerobus_free_error_message, zerobus_sdk_builder_build,
        zerobus_sdk_builder_disable_tls, zerobus_sdk_builder_endpoint, zerobus_sdk_builder_new,
        zerobus_sdk_create_arrow_stream_with_auth,
        zerobus_sdk_create_arrow_stream_with_headers_provider, zerobus_sdk_free, CArrowArray,
        CArrowSchema, CArrowStreamConfigurationOptions, CHeader, CHeaders, CResult, CStreamAuth,
        CStreamAuthKind, HeadersProviderCallback,
    };

    use super::{
        create_test_arrow_schema, create_test_record_batch, start_mock_flight_server, Arc, Array,
        FFI_ArrowArray, FFI_ArrowSchema, MockFlightResponse, RecordBatch, Schema, StructArray,
        TABLE_NAME,
    };

    // SAFETY: FfiArrowStream is repr(C) and its first field is the core stream.
    unsafe fn test_arrow_stream<'a>(stream: usize) -> &'a ZerobusArrowStream {
        &*(stream as *const ZerobusArrowStream)
    }

    fn default_arrow_options() -> CArrowStreamConfigurationOptions {
        let mut options = CArrowStreamConfigurationOptions {
            struct_size: std::mem::size_of::<CArrowStreamConfigurationOptions>(),
            ..unsafe { std::mem::zeroed() }
        };
        assert!(zerobus_arrow_get_default_config(&mut options));
        options
    }

    struct CountingArrayRelease {
        inner_release: Option<unsafe extern "C" fn(*mut FFI_ArrowArray)>,
        inner_private_data: *mut c_void,
        releases: Arc<AtomicUsize>,
    }

    struct CountingSchemaRelease {
        inner_release: Option<unsafe extern "C" fn(*mut FFI_ArrowSchema)>,
        inner_private_data: *mut c_void,
        releases: Arc<AtomicUsize>,
    }

    unsafe extern "C" fn counting_array_release(array: *mut FFI_ArrowArray) {
        let array = unsafe { &mut *array };
        let state = unsafe { Box::from_raw(array.private_data().cast::<CountingArrayRelease>()) };
        unsafe {
            array.set_release(state.inner_release);
            array.set_private_data(state.inner_private_data);
        }
        state.releases.fetch_add(1, Ordering::SeqCst);
        if let Some(release) = state.inner_release {
            unsafe { release(array) };
        }
    }

    unsafe extern "C" fn counting_schema_release(schema: *mut FFI_ArrowSchema) {
        let schema = unsafe { &mut *schema };
        let state = unsafe { Box::from_raw(schema.private_data().cast::<CountingSchemaRelease>()) };
        unsafe {
            schema.set_release(state.inner_release);
            schema.set_private_data(state.inner_private_data);
        }
        state.releases.fetch_add(1, Ordering::SeqCst);
        if let Some(release) = state.inner_release {
            unsafe { release(schema) };
        }
    }

    struct TimingArrayRelease {
        inner_release: Option<unsafe extern "C" fn(*mut FFI_ArrowArray)>,
        inner_private_data: *mut c_void,
        release_count: Arc<AtomicUsize>,
    }

    unsafe extern "C" fn timing_array_release(array: *mut FFI_ArrowArray) {
        let array = unsafe { &mut *array };
        let state = unsafe { Box::from_raw(array.private_data().cast::<TimingArrayRelease>()) };
        unsafe {
            array.set_release(state.inner_release);
            array.set_private_data(state.inner_private_data);
        }
        state.release_count.fetch_add(1, Ordering::SeqCst);
        if let Some(release) = state.inner_release {
            unsafe { release(array) };
        }
    }

    struct LockCheckingArrayRelease {
        inner_release: Option<unsafe extern "C" fn(*mut FFI_ArrowArray)>,
        inner_private_data: *mut c_void,
        stream: usize,
        locks_available: Arc<AtomicBool>,
        release_count: Arc<AtomicUsize>,
    }

    unsafe extern "C" fn lock_checking_array_release(array: *mut FFI_ArrowArray) {
        let array = unsafe { &mut *array };
        let state =
            unsafe { Box::from_raw(array.private_data().cast::<LockCheckingArrayRelease>()) };
        // SAFETY: the stream handle remains live for this release callback.
        let stream = unsafe { test_arrow_stream(state.stream) };
        state.locks_available.store(
            stream.retained_batch_locks_available_for_test(),
            Ordering::SeqCst,
        );
        state.release_count.fetch_add(1, Ordering::SeqCst);
        unsafe {
            array.set_release(state.inner_release);
            array.set_private_data(state.inner_private_data);
        }
        if let Some(release) = state.inner_release {
            unsafe { release(array) };
        }
    }

    fn exported_lock_checking_batch(
        batch: RecordBatch,
        stream: usize,
        locks_available: Arc<AtomicBool>,
        release_count: Arc<AtomicUsize>,
    ) -> (FFI_ArrowArray, FFI_ArrowSchema) {
        let schema = batch.schema();
        let struct_array = StructArray::from(batch);
        let mut array = FFI_ArrowArray::new(&struct_array.to_data());
        let array_state = Box::new(LockCheckingArrayRelease {
            inner_release: array.release(),
            inner_private_data: array.private_data(),
            stream,
            locks_available,
            release_count,
        });
        unsafe {
            array.set_release(Some(lock_checking_array_release));
            array.set_private_data(Box::into_raw(array_state).cast());
        }
        let schema = FFI_ArrowSchema::try_from(schema.as_ref()).unwrap();
        (array, schema)
    }

    struct RuntimeWaitingArrayRelease {
        inner_release: Option<unsafe extern "C" fn(*mut FFI_ArrowArray)>,
        inner_private_data: *mut c_void,
        runtime: tokio::runtime::Handle,
        runtime_progressed: Arc<AtomicBool>,
        release_count: Arc<AtomicUsize>,
    }

    unsafe extern "C" fn runtime_waiting_array_release(array: *mut FFI_ArrowArray) {
        let array = unsafe { &mut *array };
        let state =
            unsafe { Box::from_raw(array.private_data().cast::<RuntimeWaitingArrayRelease>()) };
        let (completed_tx, completed_rx) = mpsc::sync_channel(1);
        state.runtime.spawn(async move {
            let _ = completed_tx.send(());
        });
        state.runtime_progressed.store(
            completed_rx.recv_timeout(Duration::from_secs(2)).is_ok(),
            Ordering::SeqCst,
        );
        state.release_count.fetch_add(1, Ordering::SeqCst);
        unsafe {
            array.set_release(state.inner_release);
            array.set_private_data(state.inner_private_data);
        }
        if let Some(release) = state.inner_release {
            unsafe { release(array) };
        }
    }

    fn exported_runtime_waiting_batch(
        batch: RecordBatch,
        runtime: tokio::runtime::Handle,
        runtime_progressed: Arc<AtomicBool>,
        release_count: Arc<AtomicUsize>,
    ) -> (FFI_ArrowArray, FFI_ArrowSchema) {
        let schema = batch.schema();
        let struct_array = StructArray::from(batch);
        let mut array = FFI_ArrowArray::new(&struct_array.to_data());
        let array_state = Box::new(RuntimeWaitingArrayRelease {
            inner_release: array.release(),
            inner_private_data: array.private_data(),
            runtime,
            runtime_progressed,
            release_count,
        });
        unsafe {
            array.set_release(Some(runtime_waiting_array_release));
            array.set_private_data(Box::into_raw(array_state).cast());
        }
        let schema = FFI_ArrowSchema::try_from(schema.as_ref()).unwrap();
        (array, schema)
    }

    fn exported_timing_batch(
        batch: RecordBatch,
        release_count: Arc<AtomicUsize>,
        schema_releases: Arc<AtomicUsize>,
    ) -> (FFI_ArrowArray, FFI_ArrowSchema) {
        let schema = batch.schema();
        let struct_array = StructArray::from(batch);
        let mut array = FFI_ArrowArray::new(&struct_array.to_data());
        let array_state = Box::new(TimingArrayRelease {
            inner_release: array.release(),
            inner_private_data: array.private_data(),
            release_count,
        });
        unsafe {
            array.set_release(Some(timing_array_release));
            array.set_private_data(Box::into_raw(array_state).cast());
        }

        let mut schema = FFI_ArrowSchema::try_from(schema.as_ref()).unwrap();
        let schema_state = Box::new(CountingSchemaRelease {
            inner_release: schema.release(),
            inner_private_data: schema.private_data(),
            releases: schema_releases,
        });
        unsafe {
            schema.set_release(Some(counting_schema_release));
            schema.set_private_data(Box::into_raw(schema_state).cast());
        }
        (array, schema)
    }

    fn exported_counting_batch(
        batch: RecordBatch,
        array_releases: Arc<AtomicUsize>,
        schema_releases: Arc<AtomicUsize>,
    ) -> (FFI_ArrowArray, FFI_ArrowSchema) {
        let schema = batch.schema();
        let struct_array = StructArray::from(batch);
        let mut array = FFI_ArrowArray::new(&struct_array.to_data());
        let array_state = Box::new(CountingArrayRelease {
            inner_release: array.release(),
            inner_private_data: array.private_data(),
            releases: array_releases,
        });
        unsafe {
            array.set_release(Some(counting_array_release));
            array.set_private_data(Box::into_raw(array_state).cast());
        }

        let mut schema = FFI_ArrowSchema::try_from(schema.as_ref()).unwrap();
        let schema_state = Box::new(CountingSchemaRelease {
            inner_release: schema.release(),
            inner_private_data: schema.private_data(),
            releases: schema_releases,
        });
        unsafe {
            schema.set_release(Some(counting_schema_release));
            schema.set_private_data(Box::into_raw(schema_state).cast());
        }
        (array, schema)
    }

    fn schema_ipc_bytes(schema: &Schema) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut bytes, schema).unwrap();
        writer.finish().unwrap();
        bytes
    }

    fn batch_ipc_bytes(batch: &RecordBatch) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut bytes, batch.schema().as_ref()).unwrap();
        writer.write(batch).unwrap();
        writer.finish().unwrap();
        bytes
    }

    extern "C" fn empty_headers(_user_data: *mut c_void, out: *mut CHeaders) {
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

    async fn create_ffi_stream(
        server_url: String,
        schema: Arc<Schema>,
    ) -> Result<(usize, usize), String> {
        let options = default_arrow_options();
        create_ffi_stream_with(server_url, schema, empty_headers, options)
            .await
            .map_err(|(message, _, _)| message)
    }

    /// Like `create_ffi_stream`, with a chosen callback and options. The error
    /// carries the CResult's message, `success` and `is_retryable`.
    async fn create_ffi_stream_with(
        server_url: String,
        schema: Arc<Schema>,
        callback: HeadersProviderCallback,
        options: CArrowStreamConfigurationOptions,
    ) -> Result<(usize, usize), (String, bool, bool)> {
        tokio::task::spawn_blocking(move || {
            let endpoint = CString::new(server_url).unwrap();
            let builder = zerobus_sdk_builder_new();
            zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
            zerobus_sdk_builder_disable_tls(builder);
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: true,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };
            let sdk = zerobus_sdk_builder_build(builder, &mut result);
            if sdk.is_null() {
                let message = take_result_error(&mut result)
                    .unwrap_or_else(|| "SDK builder returned null".to_string());
                return Err((message, result.success, result.is_retryable));
            }

            let table_name = CString::new(TABLE_NAME).unwrap();
            let schema_bytes = schema_ipc_bytes(schema.as_ref());
            let stream = zerobus_sdk_create_arrow_stream_with_headers_provider(
                sdk,
                table_name.as_ptr(),
                schema_bytes.as_ptr(),
                schema_bytes.len(),
                callback,
                ptr::null_mut(),
                None,
                &options,
                &mut result,
            );
            if stream.is_null() {
                let error = take_result_error(&mut result)
                    .unwrap_or_else(|| "Arrow stream builder returned null".to_string());
                zerobus_sdk_free(sdk);
                return Err((error, result.success, result.is_retryable));
            }
            Ok((sdk as usize, stream as usize))
        })
        .await
        .unwrap()
    }

    /// Like `create_ffi_stream_with`, but drives the auth-based create. The
    /// caller owns the `CStreamAuth` pieces: a HEADERS_PROVIDER callback plus
    /// the `user_data` pointer and free hook it shares.
    async fn create_ffi_stream_with_auth(
        server_url: String,
        schema: Arc<Schema>,
        callback: HeadersProviderCallback,
        user_data: usize,
        free_hook: extern "C" fn(*mut c_void),
        options: CArrowStreamConfigurationOptions,
    ) -> Result<(usize, usize), (String, bool, bool)> {
        tokio::task::spawn_blocking(move || {
            let endpoint = CString::new(server_url).unwrap();
            let builder = zerobus_sdk_builder_new();
            zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
            zerobus_sdk_builder_disable_tls(builder);
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: true,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };
            let sdk = zerobus_sdk_builder_build(builder, &mut result);
            if sdk.is_null() {
                let message = take_result_error(&mut result)
                    .unwrap_or_else(|| "SDK builder returned null".to_string());
                return Err((message, result.success, result.is_retryable));
            }

            let table_name = CString::new(TABLE_NAME).unwrap();
            let schema_bytes = schema_ipc_bytes(schema.as_ref());
            let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
            auth.struct_size = std::mem::size_of::<CStreamAuth>();
            auth.kind = CStreamAuthKind::HEADERS_PROVIDER;
            auth.headers_callback = Some(callback);
            auth.user_data = user_data as *mut c_void;
            auth.free_user_data = Some(free_hook);
            let stream = zerobus_sdk_create_arrow_stream_with_auth(
                sdk,
                table_name.as_ptr(),
                schema_bytes.as_ptr(),
                schema_bytes.len(),
                &auth,
                &options,
                &mut result,
            );
            if stream.is_null() {
                let error = take_result_error(&mut result)
                    .unwrap_or_else(|| "Arrow stream builder returned null".to_string());
                zerobus_sdk_free(sdk);
                return Err((error, result.success, result.is_retryable));
            }
            assert!(result.success, "a non-NULL stream must report success");
            Ok((sdk as usize, stream as usize))
        })
        .await
        .unwrap()
    }

    async fn ingest_ffi_batch(
        stream: usize,
        mut array: FFI_ArrowArray,
        mut schema: FFI_ArrowSchema,
    ) -> Result<i64, String> {
        tokio::task::spawn_blocking(move || {
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: true,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };
            let offset = zerobus_arrow_stream_ingest_c_data(
                stream as *mut _,
                (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
                (&mut schema as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
                &mut result,
            );
            assert!(array.release().is_none(), "array ownership must transfer");
            assert!(schema.release().is_none(), "schema ownership must transfer");
            if result.success {
                Ok(offset)
            } else {
                Err(take_result_error(&mut result)
                    .unwrap_or_else(|| "C Data ingest failed without a message".to_string()))
            }
        })
        .await
        .unwrap()
    }

    async fn ingest_ffi_ipc_batch(stream: usize, ipc: Vec<u8>) -> Result<i64, String> {
        tokio::task::spawn_blocking(move || {
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: true,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };
            let offset = zerobus_arrow_stream_ingest_batch(
                stream as *mut _,
                ipc.as_ptr(),
                ipc.len(),
                &mut result,
            );
            if result.success {
                Ok(offset)
            } else {
                Err(take_result_error(&mut result)
                    .unwrap_or_else(|| "IPC ingest failed without a message".to_string()))
            }
        })
        .await
        .unwrap()
    }

    async fn flush_ffi_stream(stream: usize) -> Result<(), String> {
        tokio::task::spawn_blocking(move || {
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: true,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };
            let flushed = zerobus_arrow_stream_flush(stream as *mut _, &mut result);
            if flushed {
                Ok(())
            } else {
                Err(take_result_error(&mut result)
                    .unwrap_or_else(|| "Arrow stream flush failed without a message".to_string()))
            }
        })
        .await
        .unwrap()
    }

    async fn close_ffi_stream(stream: usize) -> Result<(), String> {
        tokio::task::spawn_blocking(move || {
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: true,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };
            if zerobus_arrow_stream_close(stream as *mut _, &mut result) {
                Ok(())
            } else {
                Err(take_result_error(&mut result)
                    .unwrap_or_else(|| "Arrow stream close failed without a message".to_string()))
            }
        })
        .await
        .unwrap()
    }

    async fn free_ffi_handles(sdk: usize, stream: usize) {
        tokio::task::spawn_blocking(move || {
            zerobus_arrow_stream_free(stream as *mut _);
            zerobus_sdk_free(sdk as *mut _);
        })
        .await
        .unwrap();
    }

    async fn wait_for_release_count(releases: &AtomicUsize, expected: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while releases.load(Ordering::SeqCst) != expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("release callback did not run before timeout");
    }

    struct TestBarrierGuard(Option<Arc<tokio::sync::Notify>>);

    impl TestBarrierGuard {
        fn release(&mut self) {
            if let Some(proceed) = self.0.take() {
                proceed.notify_one();
            }
        }
    }

    impl Drop for TestBarrierGuard {
        fn drop(&mut self) {
            self.release();
        }
    }

    async fn wait_for_free_completion(
        completion: &mut mpsc::Receiver<()>,
    ) -> Result<(), &'static str> {
        loop {
            match completion.try_recv() {
                Ok(()) => return Ok(()),
                Err(mpsc::TryRecvError::Empty) => {
                    tokio::time::sleep(Duration::from_millis(1)).await
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    return Err("stream free thread exited without reporting completion");
                }
            }
        }
    }

    async fn assert_mixed_mode_free_waits(
        c_data_first: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let ipc_batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("IPC")]);
        let c_data_batch =
            create_test_record_batch(Arc::clone(&schema), vec![2], vec![Some("C Data")]);
        let ipc = batch_ipc_bytes(&ipc_batch);
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (array, schema_ffi) = exported_counting_batch(
            c_data_batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let (sdk, stream) = create_ffi_stream(server_url, schema).await?;

        if c_data_first {
            assert_eq!(ingest_ffi_batch(stream, array, schema_ffi).await?, 0);
            assert_eq!(ingest_ffi_ipc_batch(stream, ipc).await?, 1);
        } else {
            assert_eq!(ingest_ffi_ipc_batch(stream, ipc).await?, 0);
            assert_eq!(ingest_ffi_batch(stream, array, schema_ffi).await?, 1);
        }

        // This mirrors the opaque-handle cast in arrow.rs and must change with it.
        let stream_ref = unsafe { test_arrow_stream(stream) };
        assert!(arrow_stream_has_ingested_c_data(stream_ref));
        let (shutdown_reached, shutdown_proceed) =
            stream_ref.arm_free_shutdown_complete_barrier().await;
        let mut shutdown_guard = TestBarrierGuard(Some(shutdown_proceed));

        let (free_completed_tx, mut free_completed_rx) = mpsc::channel();
        drop(std::thread::spawn(move || {
            zerobus_arrow_stream_free(stream as *mut _);
            let _ = free_completed_tx.send(());
        }));

        tokio::time::timeout(Duration::from_secs(5), shutdown_reached.notified())
            .await
            .expect("mixed-mode free must use complete C Data shutdown");
        assert!(matches!(
            free_completed_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        shutdown_guard.release();
        tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_free_completion(&mut free_completed_rx),
        )
        .await
        .expect("mixed-mode free did not complete after shutdown proceeded")?;

        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
        Ok(())
    }

    #[tokio::test]
    async fn ffi_create_retryable_headers_error_stays_retryable(
    ) -> Result<(), Box<dyn std::error::Error>> {
        extern "C" fn retryable_headers(_user_data: *mut c_void, out: *mut CHeaders) {
            unsafe {
                std::ptr::write(
                    out,
                    CHeaders {
                        struct_size: std::mem::size_of::<CHeaders>(),
                        headers: ptr::null_mut(),
                        count: 0,
                        error_message: zerobus_alloc_retryable_error_message(b"boom".as_ptr(), 4),
                    },
                )
            }
        }
        let (_server, url) = start_mock_flight_server().await?;
        let mut options = default_arrow_options();
        options.recovery = false;
        let schema = create_test_arrow_schema();
        let result = create_ffi_stream_with(url, schema, retryable_headers, options).await;
        let (message, success, is_retryable) = match result {
            Err(error) => error,
            Ok((sdk, stream)) => {
                free_ffi_handles(sdk, stream).await;
                panic!("retryable provider error must not create an Arrow stream");
            }
        };
        assert!(!success, "provider error must fail creation");
        assert!(is_retryable, "provider error must remain retryable");
        assert!(
            message.contains("Headers provider error: boom"),
            "unexpected provider error: {message}"
        );
        Ok(())
    }

    /// The auth-based Arrow create sends the callback's headers on the wire,
    /// and the stream owns `user_data` until it is closed and freed.
    #[tokio::test]
    async fn ffi_create_with_auth_sends_callback_headers_and_keeps_user_data_until_free(
    ) -> Result<(), Box<dyn std::error::Error>> {
        extern "C" fn free_counter(user_data: *mut c_void) {
            let counter = unsafe { Arc::from_raw(user_data as *const AtomicUsize) };
            counter.fetch_add(1, Ordering::SeqCst);
        }

        // A `-bin` header: the mock decodes the base64 wire value.
        extern "C" fn bin_header_callback(_user_data: *mut c_void, out: *mut CHeaders) {
            let headers = zerobus_alloc_header_array(1);
            unsafe {
                *headers = CHeader {
                    key: zerobus_alloc_cstring(b"x-test-bin".as_ptr(), 10),
                    value: zerobus_alloc_cstring(b"AP8NCg==".as_ptr(), 8),
                };
                std::ptr::write(
                    out,
                    CHeaders {
                        struct_size: std::mem::size_of::<CHeaders>(),
                        headers,
                        count: 1,
                        error_message: ptr::null_mut(),
                    },
                );
            }
        }

        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
        let frees = Arc::new(AtomicUsize::new(0));
        let user_data = Arc::into_raw(Arc::clone(&frees)) as usize;
        let mut options = default_arrow_options();
        options.recovery = false;

        let (sdk, stream) = match create_ffi_stream_with_auth(
            server_url,
            schema,
            bin_header_callback,
            user_data,
            free_counter,
            options,
        )
        .await
        {
            Ok(handles) => handles,
            Err((message, _, _)) => panic!("auth-based create failed: {message}"),
        };
        assert_eq!(
            frees.load(Ordering::SeqCst),
            0,
            "the stream must own user_data while it lives"
        );

        assert_eq!(
            ingest_ffi_ipc_batch(stream, batch_ipc_bytes(&batch)).await?,
            0
        );
        flush_ffi_stream(stream).await?;
        close_ffi_stream(stream).await?;
        free_ffi_handles(sdk, stream).await;
        wait_for_release_count(&frees, 1).await;

        assert_eq!(
            mock_server.get_test_bin_headers().await,
            vec![Some(b"\0\xff\r\n".to_vec())],
            "the callback's header must reach the wire"
        );
        Ok(())
    }

    #[tokio::test]
    async fn ffi_ipc_only_free_does_not_wait_for_complete_shutdown(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("IPC")]);
        let (sdk, stream) = create_ffi_stream(server_url, schema).await?;
        assert_eq!(
            ingest_ffi_ipc_batch(stream, batch_ipc_bytes(&batch)).await?,
            0
        );
        // This mirrors the opaque-handle cast in arrow.rs and must change with it.
        let stream_ref = unsafe { test_arrow_stream(stream) };
        assert!(!arrow_stream_has_ingested_c_data(stream_ref));
        let (_shutdown_reached, shutdown_proceed) =
            stream_ref.arm_free_shutdown_complete_barrier().await;
        let mut shutdown_guard = TestBarrierGuard(Some(shutdown_proceed));

        let (free_completed_tx, mut free_completed_rx) = mpsc::channel();
        drop(std::thread::spawn(move || {
            zerobus_arrow_stream_free(stream as *mut _);
            let _ = free_completed_tx.send(());
        }));

        let completion = tokio::time::timeout(
            Duration::from_secs(1),
            wait_for_free_completion(&mut free_completed_rx),
        )
        .await;
        shutdown_guard.release();
        if completion.is_err() {
            tokio::time::timeout(
                Duration::from_secs(5),
                wait_for_free_completion(&mut free_completed_rx),
            )
            .await
            .expect("free did not complete after releasing the test barrier")?;
        }

        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
        completion.expect("IPC-only free must preserve best-effort nonblocking destruction")?;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_ipc_then_c_data_free_waits_for_complete_shutdown(
    ) -> Result<(), Box<dyn std::error::Error>> {
        assert_mixed_mode_free_waits(false).await
    }

    #[tokio::test]
    async fn ffi_c_data_then_ipc_free_waits_for_complete_shutdown(
    ) -> Result<(), Box<dyn std::error::Error>> {
        assert_mixed_mode_free_waits(true).await
    }

    #[tokio::test]
    async fn ffi_c_data_owner_releases_once_after_ack_and_flush(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::BatchAck {
                    ack_up_to_offset: 0,
                    delay_ms: 200,
                    ack_up_to_records: 3,
                }],
            )
            .await;
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let batch =
            create_test_record_batch(schema, vec![1, 2, 3], vec![Some("a"), Some("b"), Some("c")]);
        let (array, schema) = exported_counting_batch(
            batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );

        assert_eq!(ingest_ffi_batch(stream, array, schema).await?, 0);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        assert_eq!(
            array_releases.load(Ordering::SeqCst),
            0,
            "array owner must remain alive while the batch is pending"
        );

        flush_ffi_stream(stream).await?;
        wait_for_release_count(array_releases.as_ref(), 1).await;
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);

        free_ffi_handles(sdk, stream).await;
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_c_data_failed_owner_releases_once_when_stream_is_freed(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: Status::invalid_argument("terminal C Data test failure"),
                    delay_ms: 50,
                }],
            )
            .await;
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(schema, vec![1], vec![Some("retained until free")]);
        let (array, schema) = exported_counting_batch(
            batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );

        assert_eq!(ingest_ffi_batch(stream, array, schema).await?, 0);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        let error = flush_ffi_stream(stream)
            .await
            .expect_err("terminal server error must fail flush");
        assert!(error.contains("terminal C Data test failure"));
        assert_eq!(
            array_releases.load(Ordering::SeqCst),
            0,
            "failed unacknowledged owner must remain available for recovery"
        );

        free_ffi_handles(sdk, stream).await;
        assert_eq!(
            array_releases.load(Ordering::SeqCst),
            1,
            "failed unacknowledged owner must be released during stream free, not later"
        );
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_c_data_owner_remains_released_after_close_then_free(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::BatchAck {
                    ack_up_to_offset: 0,
                    delay_ms: 0,
                    ack_up_to_records: 1,
                }],
            )
            .await;
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(schema, vec![1], vec![Some("closed")]);
        let (array, schema) = exported_counting_batch(
            batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );

        assert_eq!(ingest_ffi_batch(stream, array, schema).await?, 0);
        close_ffi_stream(stream).await?;
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);

        free_ffi_handles(sdk, stream).await;
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_c_data_release_callbacks_run_without_retained_batch_locks(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let locks_available = Arc::new(AtomicBool::new(false));
        let release_count = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(schema, vec![1], vec![Some("retained")]);
        let (array, schema_ffi) = exported_lock_checking_batch(
            batch,
            stream,
            Arc::clone(&locks_available),
            Arc::clone(&release_count),
        );
        let batch = unsafe { import_c_data_record_batch(array, schema_ffi) }?;

        // This intentionally mirrors the opaque-handle cast in arrow.rs. If that handle
        // gains an outer wrapper, this test hook and the production cast must change together.
        let stream_ref = unsafe { test_arrow_stream(stream) };
        stream_ref.retain_failed_batch_for_test(batch).await;
        assert_eq!(release_count.load(Ordering::SeqCst), 0);

        free_ffi_handles(sdk, stream).await;

        assert_eq!(release_count.load(Ordering::SeqCst), 1);
        assert!(
            locks_available.load(Ordering::SeqCst),
            "release callback must not run while retained-batch locks are held"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ffi_c_data_free_from_multithread_runtime_releases_before_return(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(schema, vec![1], vec![Some("multi-thread free")]);
        let (array, schema_ffi) = exported_counting_batch(
            batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let batch = unsafe { import_c_data_record_batch(array, schema_ffi) }?;
        // This mirrors the opaque-handle cast in arrow.rs and must change with it.
        let stream_ref = unsafe { test_arrow_stream(stream) };
        stream_ref.retain_failed_batch_for_test(batch).await;

        zerobus_arrow_stream_free(stream as *mut _);

        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ffi_c_data_free_offloaded_from_current_thread_runtime_allows_callback_progress(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let runtime_progressed = Arc::new(AtomicBool::new(false));
        let release_count = Arc::new(AtomicUsize::new(0));
        let batch =
            create_test_record_batch(schema, vec![1], vec![Some("current-thread callback")]);
        let (array, schema_ffi) = exported_runtime_waiting_batch(
            batch,
            tokio::runtime::Handle::current(),
            Arc::clone(&runtime_progressed),
            Arc::clone(&release_count),
        );
        let batch = unsafe { import_c_data_record_batch(array, schema_ffi) }?;
        // This mirrors the opaque-handle cast in arrow.rs and must change with it.
        let stream_ref = unsafe { test_arrow_stream(stream) };
        stream_ref.retain_failed_batch_for_test(batch).await;

        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || {
                zerobus_arrow_stream_free(stream as *mut _);
            }),
        )
        .await
        .expect("offloaded free timed out")
        .expect("offloaded free task panicked");

        assert_eq!(release_count.load(Ordering::SeqCst), 1);
        assert!(
            runtime_progressed.load(Ordering::SeqCst),
            "offloaded free must let the current-thread runtime drive callback work"
        );
        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
        Ok(())
    }

    #[tokio::test]
    async fn ffi_c_data_request_body_owner_releases_before_free_returns(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::BatchAck {
                    ack_up_to_offset: 0,
                    delay_ms: 5_000,
                    ack_up_to_records: 3,
                }],
            )
            .await;
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let release_count = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let batch =
            create_test_record_batch(schema, vec![1, 2, 3], vec![Some("a"), Some("b"), Some("c")]);
        let (array, schema_ffi) = exported_timing_batch(
            batch,
            Arc::clone(&release_count),
            Arc::clone(&schema_releases),
        );

        let (before_batch_poll_reached, before_batch_poll_proceed) = {
            // This mirrors the opaque-handle cast in arrow.rs and must change with it.
            let stream_ref = unsafe { test_arrow_stream(stream) };
            stream_ref
                .arm_request_body_before_batch_poll_barrier()
                .await
        };
        let mut before_batch_poll_guard = TestBarrierGuard(Some(before_batch_poll_proceed));
        assert_eq!(ingest_ffi_batch(stream, array, schema_ffi).await?, 0);
        // This mirrors the opaque-handle cast in arrow.rs and must change with it.
        let stream_ref = unsafe { test_arrow_stream(stream) };
        assert!(arrow_stream_has_ingested_c_data(stream_ref));
        tokio::time::timeout(Duration::from_secs(5), before_batch_poll_reached.notified())
            .await
            .expect("request body must park before consuming the queued batch");
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        assert_eq!(
            release_count.load(Ordering::SeqCst),
            0,
            "array owner must remain alive while the batch is pending"
        );

        let (
            request_shutdown_reached,
            request_shutdown_proceed,
            retained_batches_cleared,
            free_shutdown_complete_reached,
            free_shutdown_complete_proceed,
        ) = {
            // This mirrors the opaque-handle cast in arrow.rs and must change with it.
            let stream_ref = unsafe { test_arrow_stream(stream) };
            let (request_shutdown_reached, request_shutdown_proceed) =
                stream_ref.arm_request_body_shutdown_barrier().await;
            let retained_batches_cleared = stream_ref.arm_retained_batches_cleared_notify().await;
            let (free_shutdown_complete_reached, free_shutdown_complete_proceed) =
                stream_ref.arm_free_shutdown_complete_barrier().await;
            (
                request_shutdown_reached,
                request_shutdown_proceed,
                retained_batches_cleared,
                free_shutdown_complete_reached,
                free_shutdown_complete_proceed,
            )
        };
        let mut request_shutdown_guard = TestBarrierGuard(Some(request_shutdown_proceed));
        let mut free_shutdown_complete_guard =
            TestBarrierGuard(Some(free_shutdown_complete_proceed));

        let (free_completed_tx, mut free_completed_rx) = mpsc::channel();
        drop(std::thread::spawn(move || {
            zerobus_arrow_stream_free(stream as *mut _);
            let _ = free_completed_tx.send(());
        }));

        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                _ = request_shutdown_reached.notified() => Ok(()),
                _ = free_shutdown_complete_reached.notified() => Err(
                    "free reached its pre-return boundary without shutting down the request body"
                ),
                result = wait_for_free_completion(&mut free_completed_rx) => {
                    result.and(Err(
                        "zerobus_arrow_stream_free returned before request-body shutdown"
                    ))
                },
            }
        })
        .await
        .expect("request body must observe forced shutdown")?;

        tokio::time::timeout(Duration::from_secs(5), retained_batches_cleared.notified())
            .await
            .expect("destructive free must clear retained batches before waiting for request EOF");
        assert_eq!(
            release_count.load(Ordering::SeqCst),
            0,
            "the blocked request body must retain the owner after SDK collections are cleared"
        );

        before_batch_poll_guard.release();
        request_shutdown_guard.release();
        tokio::time::timeout(
            Duration::from_secs(5),
            free_shutdown_complete_reached.notified(),
        )
        .await
        .expect("free must reach its completed pre-return boundary");

        assert_eq!(
            release_count.load(Ordering::SeqCst),
            1,
            "all request-body and SDK owners must release before the pre-return boundary"
        );
        assert!(matches!(
            free_completed_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));

        free_shutdown_complete_guard.release();
        tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_free_completion(&mut free_completed_rx),
        )
        .await
        .expect("zerobus_arrow_stream_free did not complete after shutdown proceeded")?;

        tokio::task::spawn_blocking(move || {
            zerobus_sdk_free(sdk as *mut _);
        })
        .await
        .expect("sdk free task panicked");
        Ok(())
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ipc_close_finishes_after_handle_is_freed() -> Result<(), Box<dyn std::error::Error>> {
        let (_server, server_url) = start_mock_flight_server().await?;
        let (sdk, stream) = create_ffi_stream(server_url, create_test_arrow_schema()).await?;
        // SAFETY: the handle remains owned by this test until the close barrier is reached.
        let stream_ref = unsafe { test_arrow_stream(stream) };
        let (reached, proceed) = stream_ref.arm_close_finalize_barrier().await;
        let mut barrier = TestBarrierGuard(Some(proceed));

        let close = tokio::spawn(close_ffi_stream(stream));
        tokio::time::timeout(Duration::from_secs(5), reached.notified())
            .await
            .expect("close did not reach finalization");
        tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(stream as *mut _)).await?;
        assert!(!close.is_finished());
        barrier.release();
        tokio::time::timeout(Duration::from_secs(5), close).await???;
        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _)).await?;
        Ok(())
    }
    fn sized_result() -> CResult {
        CResult {
            struct_size: std::mem::size_of::<CResult>(),
            error_code: 0,
            grpc_code: -1,
            success: false,
            error_message: ptr::null_mut(),
            is_retryable: false,
        }
    }

    type AsyncReply = tokio::sync::oneshot::Sender<(i64, bool, i32)>;

    extern "C" fn offset_callback(value: i64, result: *const CResult, user_data: *mut c_void) {
        // SAFETY: the async call owns this boxed sender and supplies a live result.
        let sender = unsafe { Box::from_raw(user_data.cast::<AsyncReply>()) };
        // SAFETY: result is valid for this callback.
        let result = unsafe { &*result };
        let _ = sender.send((value, result.success, result.error_code));
    }

    extern "C" fn bool_callback(value: bool, result: *const CResult, user_data: *mut c_void) {
        offset_callback(i64::from(value), result, user_data);
    }

    extern "C" fn create_arrow_callback(
        stream: *mut zerobus_ffi::CArrowStream,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        offset_callback(stream as usize as i64, result, user_data);
    }

    extern "C" fn array_callback(
        array: zerobus_ffi::CArrowBatchArray,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        let count = array.count;
        zerobus_ffi::zerobus_arrow_free_batch_array(array);
        offset_callback(count as i64, result, user_data);
    }

    fn callback_data() -> (
        tokio::sync::oneshot::Receiver<(i64, bool, i32)>,
        *mut c_void,
    ) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        (rx, Box::into_raw(Box::new(tx)).cast())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn async_arrow_operations_succeed_and_report_errors(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use zerobus_ffi::{
            zerobus_arrow_stream_close_async, zerobus_arrow_stream_flush_async,
            zerobus_arrow_stream_get_unacked_batches_async,
            zerobus_arrow_stream_ingest_batch_async, zerobus_arrow_stream_ingest_c_data_async,
            zerobus_arrow_stream_wait_for_offset_async,
            zerobus_sdk_create_arrow_stream_with_auth_async,
        };
        let (_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, original_stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let table = CString::new(TABLE_NAME)?;
        let schema_bytes = schema_ipc_bytes(&schema);
        // SAFETY: all-zero auth is a valid starting value before its fields are set.
        let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<CStreamAuth>();
        auth.kind = CStreamAuthKind::HEADERS_PROVIDER;
        auth.headers_callback = Some(empty_headers);
        let mut result = sized_result();
        let (rx, data) = callback_data();
        assert!(zerobus_sdk_create_arrow_stream_with_auth_async(
            sdk as *mut _,
            table.as_ptr(),
            schema_bytes.as_ptr(),
            schema_bytes.len(),
            &auth,
            ptr::null(),
            create_arrow_callback,
            data,
            &mut result,
        ));
        assert!(result.success);
        let (stream, success, _) = rx.await?;
        assert!(success && stream != 0);
        let stream = stream as usize;

        let ipc = batch_ipc_bytes(&create_test_record_batch(
            Arc::clone(&schema),
            vec![1],
            vec![Some("IPC")],
        ));
        let (rx, data) = callback_data();
        assert!(zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            ipc.as_ptr(),
            ipc.len(),
            offset_callback,
            data,
            &mut result
        ));
        assert_eq!(rx.await?, (0, true, 0));

        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (mut array, mut data_schema) = exported_counting_batch(
            create_test_record_batch(Arc::clone(&schema), vec![2], vec![Some("C Data")]),
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let (rx, data) = callback_data();
        assert!(zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast(),
            (&mut data_schema as *mut FFI_ArrowSchema).cast(),
            offset_callback,
            data,
            &mut result,
        ));
        assert!(array.release().is_none() && data_schema.release().is_none());
        assert_eq!(rx.await?, (1, true, 0));

        let (rx, data) = callback_data();
        assert!(zerobus_arrow_stream_get_unacked_batches_async(
            stream as *mut _,
            array_callback,
            data,
            &mut result
        ));
        assert!(!rx.await?.1, "a live stream has no unacked snapshot");
        let (rx, data) = callback_data();
        assert!(zerobus_arrow_stream_flush_async(
            stream as *mut _,
            bool_callback,
            data,
            &mut result
        ));
        assert_eq!(rx.await?, (1, true, 0));
        let (rx, data) = callback_data();
        assert!(zerobus_arrow_stream_wait_for_offset_async(
            stream as *mut _,
            1,
            bool_callback,
            data,
            &mut result
        ));
        assert_eq!(rx.await?, (1, true, 0));
        let (rx, data) = callback_data();
        assert!(zerobus_arrow_stream_close_async(
            stream as *mut _,
            bool_callback,
            data,
            &mut result
        ));
        assert_eq!(rx.await?, (1, true, 0));
        let (rx, data) = callback_data();
        assert!(zerobus_arrow_stream_get_unacked_batches_async(
            stream as *mut _,
            array_callback,
            data,
            &mut result
        ));
        assert_eq!(rx.await?, (0, true, 0));
        let (rx, data) = callback_data();
        assert!(zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            ipc.as_ptr(),
            ipc.len(),
            offset_callback,
            data,
            &mut result
        ));
        assert!(!rx.await?.1, "ingestion after close must fail");

        zerobus_arrow_stream_free(original_stream as *mut _);
        free_ffi_handles(sdk, stream).await;
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn async_ipc_close_callback_outlives_free() -> Result<(), Box<dyn std::error::Error>> {
        let (_server, server_url) = start_mock_flight_server().await?;
        let (sdk, stream) = create_ffi_stream(server_url, create_test_arrow_schema()).await?;
        // SAFETY: the handle remains live until close reaches its barrier.
        let stream_ref = unsafe { test_arrow_stream(stream) };
        let (reached, proceed) = stream_ref.arm_close_finalize_barrier().await;
        let mut barrier = TestBarrierGuard(Some(proceed));
        let mut result = sized_result();
        let (rx, data) = callback_data();
        assert!(zerobus_ffi::zerobus_arrow_stream_close_async(
            stream as *mut _,
            bool_callback,
            data,
            &mut result
        ));
        tokio::time::timeout(Duration::from_secs(5), reached.notified()).await?;
        zerobus_arrow_stream_free(stream as *mut _);
        barrier.release();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), rx).await??,
            (1, true, 0)
        );
        zerobus_sdk_free(sdk as *mut _);
        Ok(())
    }

    #[test]
    fn async_c_data_transfers_ownership_on_rejected_call() {
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let schema = create_test_arrow_schema();
        let (mut array, mut data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("C Data")]),
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let mut result = sized_result();
        let (rx, data) = callback_data();
        assert!(!zerobus_ffi::zerobus_arrow_stream_ingest_c_data_async(
            ptr::null_mut(),
            (&mut array as *mut FFI_ArrowArray).cast(),
            (&mut data_schema as *mut FFI_ArrowSchema).cast(),
            offset_callback,
            data,
            &mut result,
        ));
        // SAFETY: false means the async callback did not take ownership of this sender.
        unsafe { drop(Box::from_raw(data.cast::<AsyncReply>())) };
        drop(rx);
        assert!(!result.success);
        zerobus_free_error_message(result.error_message);
        assert!(array.release().is_none() && data_schema.release().is_none());
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn free_waits_for_pending_async_c_data_ownership(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        // SAFETY: the test owns the stream handle until the barrier is reached.
        let stream_ref = unsafe { test_arrow_stream(stream) };
        let (reached, proceed) = stream_ref.arm_ingest_admission_barrier().await;
        let _barrier = TestBarrierGuard(Some(proceed));
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (mut array, mut data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("C Data")]),
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let mut result = sized_result();
        let (rx, data) = callback_data();
        assert!(zerobus_ffi::zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast(),
            (&mut data_schema as *mut FFI_ArrowSchema).cast(),
            offset_callback,
            data,
            &mut result,
        ));
        tokio::time::timeout(Duration::from_secs(5), reached.notified()).await?;
        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || {
                zerobus_arrow_stream_free(stream as *mut _);
            }),
        )
        .await??;
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        assert!(!tokio::time::timeout(Duration::from_secs(5), rx).await??.1);
        zerobus_sdk_free(sdk as *mut _);
        Ok(())
    }

    struct FreeInCallback {
        stream: usize,
        sender: tokio::sync::oneshot::Sender<bool>,
    }

    extern "C" fn free_in_offset_callback(_offset: i64, result: *const CResult, data: *mut c_void) {
        // SAFETY: ownership of the boxed context is transferred to this callback.
        let context = unsafe { Box::from_raw(data.cast::<FreeInCallback>()) };
        // SAFETY: result is valid for the duration of the callback.
        let success = unsafe { (*result).success };
        zerobus_arrow_stream_free(context.stream as *mut _);
        let _ = context.sender.send(success);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn async_c_data_callback_can_free_its_stream() -> Result<(), Box<dyn std::error::Error>> {
        let (_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (mut array, mut data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("C Data")]),
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        let data = Box::into_raw(Box::new(FreeInCallback { stream, sender: tx })).cast();
        let mut result = sized_result();
        assert!(zerobus_ffi::zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast(),
            (&mut data_schema as *mut FFI_ArrowSchema).cast(),
            free_in_offset_callback,
            data,
            &mut result,
        ));
        assert!(tokio::time::timeout(Duration::from_secs(5), rx).await??);
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        zerobus_sdk_free(sdk as *mut _);
        Ok(())
    }
    extern "C" fn ignored_offset(_value: i64, _result: *const CResult, _data: *mut c_void) {}
    extern "C" fn ignored_bool(_value: bool, _result: *const CResult, _data: *mut c_void) {}
    extern "C" fn ignored_create(
        _stream: *mut zerobus_ffi::CArrowStream,
        _result: *const CResult,
        _data: *mut c_void,
    ) {
    }
    extern "C" fn ignored_array(
        array: zerobus_ffi::CArrowBatchArray,
        _result: *const CResult,
        _data: *mut c_void,
    ) {
        zerobus_ffi::zerobus_arrow_free_batch_array(array);
    }

    fn assert_rejected(result: CResult) {
        assert!(!result.success);
        assert_eq!(
            result.error_code,
            zerobus_ffi::ZEROBUS_ERROR_INVALID_POINTER
        );
        zerobus_free_error_message(result.error_message);
    }

    #[test]
    fn async_arrow_calls_reject_null_handles() {
        let mut result = sized_result();
        let bytes = [1_u8];
        assert!(!zerobus_ffi::zerobus_arrow_stream_ingest_batch_async(
            ptr::null_mut(),
            bytes.as_ptr(),
            bytes.len(),
            ignored_offset,
            ptr::null_mut(),
            &mut result
        ));
        assert_rejected(result);
        let mut result = sized_result();
        assert!(!zerobus_ffi::zerobus_arrow_stream_wait_for_offset_async(
            ptr::null_mut(),
            1,
            ignored_bool,
            ptr::null_mut(),
            &mut result
        ));
        assert_rejected(result);
        let mut result = sized_result();
        assert!(!zerobus_ffi::zerobus_arrow_stream_flush_async(
            ptr::null_mut(),
            ignored_bool,
            ptr::null_mut(),
            &mut result
        ));
        assert_rejected(result);
        let mut result = sized_result();
        assert!(!zerobus_ffi::zerobus_arrow_stream_close_async(
            ptr::null_mut(),
            ignored_bool,
            ptr::null_mut(),
            &mut result
        ));
        assert_rejected(result);
        let mut result = sized_result();
        assert!(
            !zerobus_ffi::zerobus_arrow_stream_get_unacked_batches_async(
                ptr::null_mut(),
                ignored_array,
                ptr::null_mut(),
                &mut result
            )
        );
        assert_rejected(result);
        let mut result = sized_result();
        assert!(
            !zerobus_ffi::zerobus_sdk_create_arrow_stream_with_auth_async(
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                0,
                ptr::null(),
                ptr::null(),
                ignored_create,
                ptr::null_mut(),
                &mut result
            )
        );
        assert_rejected(result);
    }

    #[test]
    fn async_c_data_transfers_even_when_result_is_too_small() {
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        let schema = create_test_arrow_schema();
        let (mut array, mut data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("C Data")]),
            Arc::clone(&arrays),
            Arc::clone(&schemas),
        );
        let mut result = sized_result();
        result.struct_size = 0;
        assert!(!zerobus_ffi::zerobus_arrow_stream_ingest_c_data_async(
            ptr::null_mut(),
            (&mut array as *mut FFI_ArrowArray).cast(),
            (&mut data_schema as *mut FFI_ArrowSchema).cast(),
            ignored_offset,
            ptr::null_mut(),
            &mut result
        ));
        assert!(array.release().is_none() && data_schema.release().is_none());
        assert_eq!(arrays.load(Ordering::SeqCst), 1);
        assert_eq!(schemas.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn sync_and_async_c_data_leave_single_non_null_input_owned_by_caller() {
        for asynchronous in [false, true] {
            for null_schema in [false, true] {
                let arrays = Arc::new(AtomicUsize::new(0));
                let schemas = Arc::new(AtomicUsize::new(0));
                let schema = create_test_arrow_schema();
                let (mut array, mut data_schema) = exported_counting_batch(
                    create_test_record_batch(schema, vec![1], vec![Some("C Data")]),
                    Arc::clone(&arrays),
                    Arc::clone(&schemas),
                );
                let array_ptr = if null_schema {
                    (&mut array as *mut FFI_ArrowArray).cast()
                } else {
                    ptr::null_mut()
                };
                let schema_ptr = if null_schema {
                    ptr::null_mut()
                } else {
                    (&mut data_schema as *mut FFI_ArrowSchema).cast()
                };
                let mut result = sized_result();
                if asynchronous {
                    assert!(!zerobus_ffi::zerobus_arrow_stream_ingest_c_data_async(
                        ptr::null_mut(),
                        array_ptr,
                        schema_ptr,
                        ignored_offset,
                        ptr::null_mut(),
                        &mut result
                    ));
                } else {
                    assert_eq!(
                        zerobus_arrow_stream_ingest_c_data(
                            ptr::null_mut(),
                            array_ptr,
                            schema_ptr,
                            &mut result
                        ),
                        -1
                    );
                }
                assert_rejected(result);
                assert!(array.release().is_some());
                assert!(data_schema.release().is_some());
                assert_eq!(arrays.load(Ordering::SeqCst), 0);
                assert_eq!(schemas.load(Ordering::SeqCst), 0);
                drop((array, data_schema));
                assert_eq!(arrays.load(Ordering::SeqCst), 1);
                assert_eq!(schemas.load(Ordering::SeqCst), 1);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn async_ingests_are_ordered_before_immediate_flush(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let mut completions = Vec::new();
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        let count = 32;
        for index in 0..count {
            let batch =
                create_test_record_batch(Arc::clone(&schema), vec![index], vec![Some("ordered")]);
            let (rx, data) = callback_data();
            let mut result = sized_result();
            if index % 2 == 0 {
                let bytes = batch_ipc_bytes(&batch);
                assert!(zerobus_ffi::zerobus_arrow_stream_ingest_batch_async(
                    stream as *mut _,
                    bytes.as_ptr(),
                    bytes.len(),
                    offset_callback,
                    data,
                    &mut result
                ));
            } else {
                let (mut array, mut data_schema) =
                    exported_counting_batch(batch, Arc::clone(&arrays), Arc::clone(&schemas));
                assert!(zerobus_ffi::zerobus_arrow_stream_ingest_c_data_async(
                    stream as *mut _,
                    (&mut array as *mut FFI_ArrowArray).cast(),
                    (&mut data_schema as *mut FFI_ArrowSchema).cast(),
                    offset_callback,
                    data,
                    &mut result
                ));
            }
            completions.push(rx);
        }
        let (flushed, data) = callback_data();
        let mut result = sized_result();
        assert!(zerobus_ffi::zerobus_arrow_stream_flush_async(
            stream as *mut _,
            bool_callback,
            data,
            &mut result
        ));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), flushed).await??,
            (1, true, 0)
        );
        assert_eq!(server.get_batch_count().await, count as u64);
        for (offset, completion) in completions.into_iter().enumerate() {
            assert_eq!(completion.await?, (offset as i64, true, 0));
        }
        free_ffi_handles(sdk, stream).await;
        assert_eq!(arrays.load(Ordering::SeqCst), (count / 2) as usize);
        assert_eq!(schemas.load(Ordering::SeqCst), (count / 2) as usize);
        Ok(())
    }
    struct CallbackChain {
        stream: usize,
        ipc: Vec<u8>,
        ingests: Vec<AsyncReply>,
        flush: AsyncReply,
    }

    extern "C" fn schedule_from_callback(_value: bool, _result: *const CResult, data: *mut c_void) {
        // SAFETY: the callback owns the boxed chain context.
        let chain = unsafe { Box::from_raw(data.cast::<CallbackChain>()) };
        let CallbackChain {
            stream,
            ipc,
            ingests,
            flush,
        } = *chain;
        for sender in ingests {
            let context = Box::into_raw(Box::new(sender));
            let mut result = sized_result();
            if !zerobus_ffi::zerobus_arrow_stream_ingest_batch_async(
                stream as *mut _,
                ipc.as_ptr(),
                ipc.len(),
                offset_callback,
                context.cast(),
                &mut result,
            ) {
                // SAFETY: a rejected scheduling call does not take the callback context.
                let sender = unsafe { Box::from_raw(context) };
                let _ = sender.send((-1, false, result.error_code));
                zerobus_free_error_message(result.error_message);
            }
        }
        let context = Box::into_raw(Box::new(flush));
        let mut result = sized_result();
        if !zerobus_ffi::zerobus_arrow_stream_flush_async(
            stream as *mut _,
            bool_callback,
            context.cast(),
            &mut result,
        ) {
            // SAFETY: a rejected scheduling call does not take the callback context.
            let sender = unsafe { Box::from_raw(context) };
            let _ = sender.send((0, false, result.error_code));
            zerobus_free_error_message(result.error_message);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn callback_scheduled_ingests_keep_offset_order() -> Result<(), Box<dyn std::error::Error>>
    {
        let (server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let ipc = batch_ipc_bytes(&create_test_record_batch(
            schema,
            vec![1],
            vec![Some("ordered")],
        ));
        let mut senders = Vec::new();
        let mut replies = Vec::new();
        for _ in 0..16 {
            let (sender, receiver) = tokio::sync::oneshot::channel();
            senders.push(sender);
            replies.push(receiver);
        }
        let (flush_tx, flush_rx) = tokio::sync::oneshot::channel();
        let context = Box::into_raw(Box::new(CallbackChain {
            stream,
            ipc,
            ingests: senders,
            flush: flush_tx,
        }))
        .cast();
        let mut result = sized_result();
        assert!(zerobus_ffi::zerobus_arrow_stream_flush_async(
            stream as *mut _,
            schedule_from_callback,
            context,
            &mut result
        ));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), flush_rx).await??,
            (1, true, 0)
        );
        assert_eq!(server.get_batch_count().await, 16);
        for (offset, reply) in replies.into_iter().enumerate() {
            assert_eq!(reply.await?, (offset as i64, true, 0));
        }
        free_ffi_handles(sdk, stream).await;
        Ok(())
    }

    type CancelReply = tokio::sync::oneshot::Sender<(i64, i32, String)>;

    extern "C" fn cancelled_offset_callback(
        offset: i64,
        result: *const CResult,
        data: *mut c_void,
    ) {
        // SAFETY: the callback owns this sender and result is valid during the call.
        let sender = unsafe { Box::from_raw(data.cast::<CancelReply>()) };
        let result = unsafe { &*result };
        let message = if result.error_message.is_null() {
            String::new()
        } else {
            // SAFETY: error_message belongs to this live callback result.
            unsafe { CStr::from_ptr(result.error_message) }
                .to_string_lossy()
                .into_owned()
        };
        let _ = sender.send((offset, result.error_code, message));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn free_cancels_pending_and_queued_ingests() -> Result<(), Box<dyn std::error::Error>> {
        let (_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        // SAFETY: the test owns the stream until the admission barrier is reached.
        let stream_ref = unsafe { test_arrow_stream(stream) };
        let (reached, proceed) = stream_ref.arm_ingest_admission_barrier().await;
        let _barrier = TestBarrierGuard(Some(proceed));
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        let (mut array, mut data_schema) = exported_counting_batch(
            create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("pending")]),
            Arc::clone(&arrays),
            Arc::clone(&schemas),
        );
        let (tx, pending) = tokio::sync::oneshot::channel::<(i64, i32, String)>();
        let mut result = sized_result();
        assert!(zerobus_ffi::zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast(),
            (&mut data_schema as *mut FFI_ArrowSchema).cast(),
            cancelled_offset_callback,
            Box::into_raw(Box::new(tx)).cast(),
            &mut result
        ));
        tokio::time::timeout(Duration::from_secs(5), reached.notified()).await?;
        let ipc = batch_ipc_bytes(&create_test_record_batch(
            schema,
            vec![2],
            vec![Some("queued")],
        ));
        let mut queued = Vec::new();
        for _ in 0..12 {
            let (tx, rx) = tokio::sync::oneshot::channel::<(i64, i32, String)>();
            assert!(zerobus_ffi::zerobus_arrow_stream_ingest_batch_async(
                stream as *mut _,
                ipc.as_ptr(),
                ipc.len(),
                cancelled_offset_callback,
                Box::into_raw(Box::new(tx)).cast(),
                &mut result
            ));
            queued.push(rx);
        }
        let (flush_rx, data) = callback_data();
        assert!(zerobus_ffi::zerobus_arrow_stream_flush_async(
            stream as *mut _,
            bool_callback,
            data,
            &mut result
        ));
        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(stream as *mut _)),
        )
        .await??;
        let expected = (
            -1,
            zerobus_ffi::ZEROBUS_ERROR_STREAM_CLOSED,
            "Arrow stream was freed".to_string(),
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), pending).await??,
            expected
        );
        for reply in queued {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), reply).await??,
                expected
            );
        }
        let (_, success, code) = tokio::time::timeout(Duration::from_secs(5), flush_rx).await??;
        assert!(!success);
        assert_eq!(code, zerobus_ffi::ZEROBUS_ERROR_STREAM_CLOSED);
        assert_eq!(arrays.load(Ordering::SeqCst), 1);
        assert_eq!(schemas.load(Ordering::SeqCst), 1);
        zerobus_sdk_free(sdk as *mut _);
        Ok(())
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn free_cancels_pending_c_data_flush_wait_and_close(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::BatchAck {
                    ack_up_to_offset: 0,
                    ack_up_to_records: 1,
                    delay_ms: 30_000,
                }],
            )
            .await;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        let (array, data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("pending")]),
            Arc::clone(&arrays),
            Arc::clone(&schemas),
        );
        assert_eq!(ingest_ffi_batch(stream, array, data_schema).await?, 0);
        tokio::time::timeout(
            Duration::from_secs(5),
            server.delayed_ack_armed().notified(),
        )
        .await?;
        let mut result = sized_result();
        let (flush, flush_data) = callback_data();
        let (wait, wait_data) = callback_data();
        let (close, close_data) = callback_data();
        assert!(zerobus_ffi::zerobus_arrow_stream_flush_async(
            stream as *mut _,
            bool_callback,
            flush_data,
            &mut result
        ));
        assert!(zerobus_ffi::zerobus_arrow_stream_wait_for_offset_async(
            stream as *mut _,
            0,
            bool_callback,
            wait_data,
            &mut result
        ));
        assert!(zerobus_ffi::zerobus_arrow_stream_close_async(
            stream as *mut _,
            bool_callback,
            close_data,
            &mut result
        ));
        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(stream as *mut _)),
        )
        .await??;
        for reply in [flush, wait, close] {
            let (_, success, code) = tokio::time::timeout(Duration::from_secs(5), reply).await??;
            assert!(!success);
            assert_eq!(code, zerobus_ffi::ZEROBUS_ERROR_STREAM_CLOSED);
        }
        assert_eq!(arrays.load(Ordering::SeqCst), 1);
        assert_eq!(schemas.load(Ordering::SeqCst), 1);
        zerobus_sdk_free(sdk as *mut _);
        Ok(())
    }

    extern "C" fn create_and_free_callback(
        stream: *mut zerobus_ffi::CArrowStream,
        result: *const CResult,
        data: *mut c_void,
    ) {
        // SAFETY: the callback owns the sender and the result is live for this call.
        let sender = unsafe { Box::from_raw(data.cast::<tokio::sync::oneshot::Sender<bool>>()) };
        let success = unsafe { (*result).success };
        if !stream.is_null() {
            zerobus_arrow_stream_free(stream);
        }
        let _ = sender.send(success);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn create_callback_can_free_new_stream() -> Result<(), Box<dyn std::error::Error>> {
        let (_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, original) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let table = CString::new(TABLE_NAME)?;
        let schema_bytes = schema_ipc_bytes(&schema);
        // SAFETY: all zero is a valid starting value for auth.
        let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<CStreamAuth>();
        auth.kind = CStreamAuthKind::HEADERS_PROVIDER;
        auth.headers_callback = Some(empty_headers);
        let (tx, rx) = tokio::sync::oneshot::channel::<bool>();
        let mut result = sized_result();
        assert!(
            zerobus_ffi::zerobus_sdk_create_arrow_stream_with_auth_async(
                sdk as *mut _,
                table.as_ptr(),
                schema_bytes.as_ptr(),
                schema_bytes.len(),
                &auth,
                ptr::null(),
                create_and_free_callback,
                Box::into_raw(Box::new(tx)).cast(),
                &mut result
            )
        );
        // Once scheduled, the task owns an SDK reference until the callback returns.
        zerobus_sdk_free(sdk as *mut _);
        assert!(tokio::time::timeout(Duration::from_secs(5), rx).await??);
        tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(original as *mut _)).await?;
        Ok(())
    }

    struct SnapshotContext {
        stream: usize,
        free_in_callback: bool,
        sender: tokio::sync::oneshot::Sender<(usize, bool)>,
    }

    extern "C" fn snapshot_callback(
        array: zerobus_ffi::CArrowBatchArray,
        result: *const CResult,
        data: *mut c_void,
    ) {
        // SAFETY: the callback owns the context and the result is valid during this call.
        let context = unsafe { Box::from_raw(data.cast::<SnapshotContext>()) };
        let success = unsafe { (*result).success };
        let count = array.count;
        zerobus_ffi::zerobus_arrow_free_batch_array(array);
        if context.free_in_callback {
            zerobus_arrow_stream_free(context.stream as *mut _);
        }
        let _ = context.sender.send((count, success));
    }

    async fn c_data_snapshot_free(
        free_in_callback: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: Status::invalid_argument("snapshot test failure"),
                    delay_ms: 50,
                }],
            )
            .await;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        let (array, data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("snapshot")]),
            Arc::clone(&arrays),
            Arc::clone(&schemas),
        );
        assert_eq!(ingest_ffi_batch(stream, array, data_schema).await?, 0);
        assert!(flush_ffi_stream(stream).await.is_err());
        let _ = close_ffi_stream(stream).await;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let context = Box::into_raw(Box::new(SnapshotContext {
            stream,
            free_in_callback,
            sender: tx,
        }))
        .cast();
        let mut result = sized_result();
        assert!(zerobus_ffi::zerobus_arrow_stream_get_unacked_batches_async(
            stream as *mut _,
            snapshot_callback,
            context,
            &mut result
        ));
        let free = if free_in_callback {
            None
        } else {
            Some(tokio::task::spawn_blocking(move || {
                zerobus_arrow_stream_free(stream as *mut _)
            }))
        };
        let (count, success) = tokio::time::timeout(Duration::from_secs(5), rx).await??;
        if free_in_callback {
            assert_eq!((count, success), (1, true));
        }
        if let Some(free) = free {
            tokio::time::timeout(Duration::from_secs(5), free).await??;
        }
        assert_eq!(arrays.load(Ordering::SeqCst), 1);
        assert_eq!(schemas.load(Ordering::SeqCst), 1);
        zerobus_sdk_free(sdk as *mut _);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn c_data_unacked_callback_can_free_stream() -> Result<(), Box<dyn std::error::Error>> {
        c_data_snapshot_free(true).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn free_races_c_data_unacked_snapshot() -> Result<(), Box<dyn std::error::Error>> {
        c_data_snapshot_free(false).await
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sync_flush_waits_for_prior_async_ingest_admission(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        // SAFETY: the handle remains live until the test frees it.
        let core = unsafe { test_arrow_stream(stream) };
        let (reached, proceed) = core.arm_ingest_admission_barrier().await;
        let mut barrier = TestBarrierGuard(Some(proceed));
        let ipc = batch_ipc_bytes(&create_test_record_batch(
            schema,
            vec![1],
            vec![Some("ordered")],
        ));
        let (rx, data) = callback_data();
        let mut result = sized_result();
        assert!(zerobus_ffi::zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            ipc.as_ptr(),
            ipc.len(),
            offset_callback,
            data,
            &mut result
        ));
        tokio::time::timeout(Duration::from_secs(5), reached.notified()).await?;
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let flush = tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            let mut result = sized_result();
            let success = zerobus_arrow_stream_flush(stream as *mut _, &mut result);
            if !success {
                zerobus_free_error_message(result.error_message);
            }
            success
        });
        started_rx.await?;
        barrier.release();
        assert!(tokio::time::timeout(Duration::from_secs(5), flush).await??);
        assert_eq!(rx.await?, (0, true, 0));
        assert_eq!(server.get_batch_count().await, 1);
        free_ffi_handles(sdk, stream).await;
        Ok(())
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_ingest_does_not_block_later_tickets() -> Result<(), Box<dyn std::error::Error>>
    {
        let (server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let mut result = sized_result();
        let (failed, data) = callback_data();
        let invalid = [0_u8];
        assert!(zerobus_ffi::zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            invalid.as_ptr(),
            invalid.len(),
            offset_callback,
            data,
            &mut result
        ));
        let bytes = batch_ipc_bytes(&create_test_record_batch(
            schema,
            vec![1],
            vec![Some("valid")],
        ));
        let (good, data) = callback_data();
        assert!(zerobus_ffi::zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            bytes.as_ptr(),
            bytes.len(),
            offset_callback,
            data,
            &mut result
        ));
        let (flush, data) = callback_data();
        assert!(zerobus_ffi::zerobus_arrow_stream_flush_async(
            stream as *mut _,
            bool_callback,
            data,
            &mut result
        ));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), flush).await??,
            (1, true, 0)
        );
        assert!(!failed.await?.1);
        assert_eq!(good.await?, (0, true, 0));
        assert_eq!(server.get_batch_count().await, 1);
        free_ffi_handles(sdk, stream).await;
        Ok(())
    }
    async fn recreate_c_data_in_order(
        old_first: bool,
        asynchronous: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockFlightResponse::Error {
                        status: Status::invalid_argument("recreate test failure"),
                        delay_ms: 50,
                    },
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 0,
                        ack_up_to_records: 1,
                        delay_ms: 30_000,
                    },
                ],
            )
            .await;
        let schema = create_test_arrow_schema();
        let (sdk, old) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (array, data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![7], vec![Some("replayed")]),
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        assert_eq!(ingest_ffi_batch(old, array, data_schema).await?, 0);
        assert!(flush_ffi_stream(old).await.is_err());
        let _ = close_ffi_stream(old).await;

        let new = if asynchronous {
            let (rx, data) = callback_data();
            let mut result = sized_result();
            assert!(zerobus_ffi::zerobus_sdk_recreate_arrow_stream_async(
                sdk as *mut _,
                old as *mut _,
                create_arrow_callback,
                data,
                &mut result
            ));
            let (stream, success, _) = tokio::time::timeout(Duration::from_secs(5), rx).await??;
            assert!(success && stream != 0);
            stream as usize
        } else {
            tokio::task::spawn_blocking(move || {
                let mut result = sized_result();
                let stream = zerobus_ffi::zerobus_sdk_recreate_arrow_stream(
                    sdk as *mut _,
                    old as *mut _,
                    &mut result,
                );
                assert!(result.success, "{:?}", take_result_error(&mut result));
                assert!(!stream.is_null());
                stream as usize
            })
            .await?
        };
        // SAFETY: the recreated stream handle is live until it is freed below.
        let new_ref = unsafe { test_arrow_stream(new) };
        assert!(arrow_stream_has_ingested_c_data(new_ref));
        tokio::time::timeout(
            Duration::from_secs(5),
            server.delayed_ack_armed().notified(),
        )
        .await?;
        assert_eq!(
            server.get_batch_count().await,
            2,
            "failed and recreated streams both sent the batch"
        );
        assert_eq!(array_releases.load(Ordering::SeqCst), 0);
        let (first, second) = if old_first { (old, new) } else { (new, old) };
        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(first as *mut _)),
        )
        .await??;
        assert_eq!(
            array_releases.load(Ordering::SeqCst),
            0,
            "the other stream still owns the buffer"
        );
        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(second as *mut _)),
        )
        .await??;
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        zerobus_sdk_free(sdk as *mut _);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recreate_c_data_old_then_new() -> Result<(), Box<dyn std::error::Error>> {
        recreate_c_data_in_order(true, false).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recreate_c_data_new_then_old() -> Result<(), Box<dyn std::error::Error>> {
        recreate_c_data_in_order(false, true).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recreate_arrow_rejects_null_and_open_streams() -> Result<(), Box<dyn std::error::Error>>
    {
        let (_server, server_url) = start_mock_flight_server().await?;
        let (sdk, stream) = create_ffi_stream(server_url, create_test_arrow_schema()).await?;
        tokio::task::spawn_blocking(move || {
            let mut result = sized_result();
            assert!(zerobus_ffi::zerobus_sdk_recreate_arrow_stream(
                sdk as *mut _,
                ptr::null_mut(),
                &mut result
            )
            .is_null());
            assert_rejected(result);
            let mut result = sized_result();
            assert!(!zerobus_ffi::zerobus_sdk_recreate_arrow_stream_async(
                sdk as *mut _,
                ptr::null_mut(),
                ignored_create,
                ptr::null_mut(),
                &mut result
            ));
            assert_rejected(result);
            let mut result = sized_result();
            assert!(zerobus_ffi::zerobus_sdk_recreate_arrow_stream(
                sdk as *mut _,
                stream as *mut _,
                &mut result
            )
            .is_null());
            assert!(!result.success);
            assert_eq!(result.error_code, zerobus_ffi::ZEROBUS_ERROR_INVALID_STATE);
            zerobus_free_error_message(result.error_message);
        })
        .await?;
        let mut result = sized_result();
        let (rx, data) = callback_data();
        assert!(zerobus_ffi::zerobus_sdk_recreate_arrow_stream_async(
            sdk as *mut _,
            stream as *mut _,
            create_arrow_callback,
            data,
            &mut result
        ));
        assert_eq!(
            rx.await?,
            (0, false, zerobus_ffi::ZEROBUS_ERROR_INVALID_STATE)
        );
        free_ffi_handles(sdk, stream).await;
        Ok(())
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn freeing_source_cancels_recreate_setup() -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockFlightResponse::Error {
                        status: Status::invalid_argument("terminal failure"),
                        delay_ms: 50,
                    },
                    MockFlightResponse::FailSetupAfter {
                        status: Status::unavailable("try again"),
                        delay_ms: 500,
                    },
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 0,
                        ack_up_to_records: 1,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let schema = create_test_arrow_schema();
        let mut options = default_arrow_options();
        options.recovery_backoff_ms = 10;
        options.recovery_retries = 3;
        let (sdk, old) =
            create_ffi_stream_with(server_url, Arc::clone(&schema), empty_headers, options)
                .await
                .map_err(|(message, _, _)| message)?;
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        let (array, data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("replayed")]),
            Arc::clone(&arrays),
            Arc::clone(&schemas),
        );
        assert_eq!(ingest_ffi_batch(old, array, data_schema).await?, 0);
        assert!(flush_ffi_stream(old).await.is_err());
        let _ = close_ffi_stream(old).await;
        let mut result = sized_result();
        let (rx, data) = callback_data();
        assert!(zerobus_ffi::zerobus_sdk_recreate_arrow_stream_async(
            sdk as *mut _,
            old as *mut _,
            create_arrow_callback,
            data,
            &mut result
        ));
        tokio::time::timeout(
            Duration::from_secs(5),
            server.delayed_setup_armed().notified(),
        )
        .await?;
        let free = tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(old as *mut _));
        tokio::time::timeout(Duration::from_secs(5), free).await??;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), rx).await??,
            (0, false, zerobus_ffi::ZEROBUS_ERROR_STREAM_CLOSED)
        );
        zerobus_sdk_free(sdk as *mut _);
        assert_eq!(arrays.load(Ordering::SeqCst), 1);
        assert_eq!(schemas.load(Ordering::SeqCst), 1);
        Ok(())
    }
    struct BlockingHeaders {
        calls: AtomicUsize,
        entered: tokio::sync::Notify,
        released: std::sync::Mutex<bool>,
        wake: std::sync::Condvar,
        frees: Arc<AtomicUsize>,
    }

    extern "C" fn blocking_headers(user_data: *mut c_void, out: *mut CHeaders) {
        // SAFETY: the provider owns this Arc allocation until the callback returns.
        let state = unsafe { &*user_data.cast::<BlockingHeaders>() };
        if state.calls.fetch_add(1, Ordering::SeqCst) > 0 {
            state.entered.notify_one();
            let released = state.released.lock().unwrap();
            drop(
                state
                    .wake
                    .wait_while(released, |released| !*released)
                    .unwrap(),
            );
        }
        empty_headers(ptr::null_mut(), out);
    }

    extern "C" fn free_blocking_headers(user_data: *mut c_void) {
        // SAFETY: one Arc reference was transferred to the provider.
        let state = unsafe { Arc::from_raw(user_data.cast::<BlockingHeaders>()) };
        state.frees.fetch_add(1, Ordering::SeqCst);
    }

    struct WakeBlockingHeaders(Arc<BlockingHeaders>);
    impl Drop for WakeBlockingHeaders {
        fn drop(&mut self) {
            *self.0.released.lock().unwrap() = true;
            self.0.wake.notify_all();
        }
    }

    type CancelCreateReply = tokio::sync::oneshot::Sender<(bool, i32, String)>;
    extern "C" fn cancelled_create_callback(
        stream: *mut zerobus_ffi::CArrowStream,
        result: *const CResult,
        data: *mut c_void,
    ) {
        // SAFETY: the callback owns this sender and the result is live during the callback.
        let sender = unsafe { Box::from_raw(data.cast::<CancelCreateReply>()) };
        let result = unsafe { &*result };
        let message = if result.error_message.is_null() {
            String::new()
        } else {
            // SAFETY: the result owns its error string throughout the callback.
            unsafe { CStr::from_ptr(result.error_message) }
                .to_string_lossy()
                .into_owned()
        };
        if !stream.is_null() {
            zerobus_arrow_stream_free(stream);
        }
        let _ = sender.send((result.success, result.error_code, message));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn free_cancels_recreate_blocked_in_headers_callback(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: Status::invalid_argument("old stream failed"),
                    delay_ms: 50,
                }],
            )
            .await;
        let schema = create_test_arrow_schema();
        let frees = Arc::new(AtomicUsize::new(0));
        let state = Arc::new(BlockingHeaders {
            calls: AtomicUsize::new(0),
            entered: tokio::sync::Notify::new(),
            released: std::sync::Mutex::new(false),
            wake: std::sync::Condvar::new(),
            frees: Arc::clone(&frees),
        });
        let gate = WakeBlockingHeaders(Arc::clone(&state));
        let data = Arc::into_raw(Arc::clone(&state)) as usize;
        let (sdk, stream) = create_ffi_stream_with_auth(
            server_url,
            Arc::clone(&schema),
            blocking_headers,
            data,
            free_blocking_headers,
            default_arrow_options(),
        )
        .await
        .map_err(|(message, _, _)| message)?;
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        let (array, data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("pending")]),
            Arc::clone(&arrays),
            Arc::clone(&schemas),
        );
        assert_eq!(ingest_ffi_batch(stream, array, data_schema).await?, 0);
        assert!(flush_ffi_stream(stream).await.is_err());
        let _ = close_ffi_stream(stream).await;
        let (tx, rx) = tokio::sync::oneshot::channel::<(bool, i32, String)>();
        let mut result = sized_result();
        assert!(zerobus_ffi::zerobus_sdk_recreate_arrow_stream_async(
            sdk as *mut _,
            stream as *mut _,
            cancelled_create_callback,
            Box::into_raw(Box::new(tx)).cast(),
            &mut result
        ));
        tokio::time::timeout(Duration::from_secs(5), state.entered.notified()).await?;
        tokio::time::timeout(
            Duration::from_secs(2),
            tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(stream as *mut _)),
        )
        .await??;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), rx).await??,
            (
                false,
                zerobus_ffi::ZEROBUS_ERROR_STREAM_CLOSED,
                "Arrow stream was freed".to_string()
            )
        );
        assert_eq!(arrays.load(Ordering::SeqCst), 1);
        assert_eq!(schemas.load(Ordering::SeqCst), 1);
        assert_eq!(frees.load(Ordering::SeqCst), 0);
        drop(gate);
        wait_for_release_count(&frees, 1).await;
        zerobus_sdk_free(sdk as *mut _);
        Ok(())
    }
    async fn async_recreate(sdk: usize, stream: usize) -> Result<usize, String> {
        let (rx, data) = callback_data();
        let mut result = sized_result();
        if !zerobus_ffi::zerobus_sdk_recreate_arrow_stream_async(
            sdk as *mut _,
            stream as *mut _,
            create_arrow_callback,
            data,
            &mut result,
        ) {
            // SAFETY: a rejected call does not take ownership of its callback data.
            unsafe { drop(Box::from_raw(data.cast::<AsyncReply>())) };
            return Err(
                take_result_error(&mut result).unwrap_or_else(|| "recreate rejected".into())
            );
        }
        let (stream, success, code) = rx.await.map_err(|error| error.to_string())?;
        if success {
            Ok(stream as usize)
        } else {
            Err(format!("recreate failed: {code}"))
        }
    }

    async fn chained_c_data_recreation_in_order(
        order: [usize; 3],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockFlightResponse::Error {
                        status: Status::invalid_argument("first failed"),
                        delay_ms: 50,
                    },
                    MockFlightResponse::Error {
                        status: Status::invalid_argument("second failed"),
                        delay_ms: 50,
                    },
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 0,
                        ack_up_to_records: 1,
                        delay_ms: 30_000,
                    },
                ],
            )
            .await;
        let schema = create_test_arrow_schema();
        let (sdk, first) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        let (array, data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("shared")]),
            Arc::clone(&arrays),
            Arc::clone(&schemas),
        );
        assert_eq!(ingest_ffi_batch(first, array, data_schema).await?, 0);
        assert!(flush_ffi_stream(first).await.is_err());
        let _ = close_ffi_stream(first).await;
        let second = async_recreate(sdk, first).await?;
        assert!(flush_ffi_stream(second).await.is_err());
        let _ = close_ffi_stream(second).await;
        let third = async_recreate(sdk, second).await?;
        tokio::time::timeout(
            Duration::from_secs(5),
            server.delayed_ack_armed().notified(),
        )
        .await?;
        assert_eq!(server.get_batch_count().await, 3);
        let streams = [first, second, third];
        for (index, position) in order.into_iter().enumerate() {
            let stream = streams[position];
            tokio::time::timeout(
                Duration::from_secs(5),
                tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(stream as *mut _)),
            )
            .await??;
            assert_eq!(arrays.load(Ordering::SeqCst), usize::from(index == 2));
        }
        assert_eq!(schemas.load(Ordering::SeqCst), 1);
        zerobus_sdk_free(sdk as *mut _);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn chained_c_data_recreation_releases_in_any_order(
    ) -> Result<(), Box<dyn std::error::Error>> {
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            chained_c_data_recreation_in_order(order).await?;
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recreate_callback_can_free_replacement() -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: Status::invalid_argument("failed"),
                    delay_ms: 50,
                }],
            )
            .await;
        let schema = create_test_arrow_schema();
        let (sdk, old) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        let (array, data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("shared")]),
            Arc::clone(&arrays),
            Arc::clone(&schemas),
        );
        assert_eq!(ingest_ffi_batch(old, array, data_schema).await?, 0);
        assert!(flush_ffi_stream(old).await.is_err());
        let _ = close_ffi_stream(old).await;
        let (tx, rx) = tokio::sync::oneshot::channel::<bool>();
        let mut result = sized_result();
        assert!(zerobus_ffi::zerobus_sdk_recreate_arrow_stream_async(
            sdk as *mut _,
            old as *mut _,
            create_and_free_callback,
            Box::into_raw(Box::new(tx)).cast(),
            &mut result
        ));
        // Once scheduled, the task owns an SDK reference until the callback returns.
        zerobus_sdk_free(sdk as *mut _);
        assert!(tokio::time::timeout(Duration::from_secs(5), rx).await??);
        assert_eq!(arrays.load(Ordering::SeqCst), 0);
        tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(old as *mut _)).await?;
        assert_eq!(arrays.load(Ordering::SeqCst), 1);
        assert_eq!(schemas.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_recreate_setup_retains_c_data_on_source(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockFlightResponse::Error {
                        status: Status::invalid_argument("old failed"),
                        delay_ms: 50,
                    },
                    MockFlightResponse::FailSetup {
                        status: Status::invalid_argument("replacement rejected"),
                    },
                ],
            )
            .await;
        let schema = create_test_arrow_schema();
        let (sdk, old) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        let (array, data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("retained")]),
            Arc::clone(&arrays),
            Arc::clone(&schemas),
        );
        assert_eq!(ingest_ffi_batch(old, array, data_schema).await?, 0);
        assert!(flush_ffi_stream(old).await.is_err());
        let _ = close_ffi_stream(old).await;
        let (rx, data) = callback_data();
        let mut result = sized_result();
        assert!(zerobus_ffi::zerobus_sdk_recreate_arrow_stream_async(
            sdk as *mut _,
            old as *mut _,
            create_arrow_callback,
            data,
            &mut result
        ));
        let (replacement, success, _) = tokio::time::timeout(Duration::from_secs(5), rx).await??;
        assert!(!success && replacement == 0);
        assert_eq!(arrays.load(Ordering::SeqCst), 0);
        free_ffi_handles(sdk, old).await;
        assert_eq!(arrays.load(Ordering::SeqCst), 1);
        assert_eq!(schemas.load(Ordering::SeqCst), 1);
        Ok(())
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn partial_recreate_failure_preserves_source_for_retry(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockFlightResponse::Error {
                        status: Status::invalid_argument("source failed"),
                        delay_ms: 100,
                    },
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 1,
                        ack_up_to_records: 2,
                        delay_ms: 0,
                    },
                ],
            )
            .await;
        let schema = create_test_arrow_schema();
        let mut options = default_arrow_options();
        options.recovery = false;
        let (sdk, old) =
            create_ffi_stream_with(server_url, Arc::clone(&schema), empty_headers, options)
                .await
                .map_err(|(message, _, _)| message)?;
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        for index in 0..2 {
            let (array, data_schema) = exported_counting_batch(
                create_test_record_batch(Arc::clone(&schema), vec![index], vec![Some("retained")]),
                Arc::clone(&arrays),
                Arc::clone(&schemas),
            );
            assert_eq!(ingest_ffi_batch(old, array, data_schema).await?, index);
        }
        assert!(flush_ffi_stream(old).await.is_err());
        let _ = close_ffi_stream(old).await;
        // SAFETY: the source handle stays live until the test frees it.
        unsafe { test_arrow_stream(old) }.fail_replay_after_first_for_test();
        let mut result = sized_result();
        let (rx, data) = callback_data();
        assert!(zerobus_ffi::zerobus_sdk_recreate_arrow_stream_async(
            sdk as *mut _,
            old as *mut _,
            create_arrow_callback,
            data,
            &mut result
        ));
        let (new, success, _) = tokio::time::timeout(Duration::from_secs(10), rx).await??;
        assert!(!success && new == 0);
        assert_eq!(arrays.load(Ordering::SeqCst), 0);
        let (snapshot, data) = callback_data();
        assert!(zerobus_ffi::zerobus_arrow_stream_get_unacked_batches_async(
            old as *mut _,
            array_callback,
            data,
            &mut result
        ));
        assert_eq!(snapshot.await?, (2, true, 0));
        let (rx, data) = callback_data();
        assert!(zerobus_ffi::zerobus_sdk_recreate_arrow_stream_async(
            sdk as *mut _,
            old as *mut _,
            create_arrow_callback,
            data,
            &mut result
        ));
        let (new, success, _) = tokio::time::timeout(Duration::from_secs(10), rx).await??;
        assert!(success && new != 0);
        flush_ffi_stream(new as usize).await?;
        zerobus_arrow_stream_free(old as *mut _);
        free_ffi_handles(sdk, new as usize).await;
        assert_eq!(arrays.load(Ordering::SeqCst), 2);
        assert_eq!(schemas.load(Ordering::SeqCst), 2);
        Ok(())
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn free_cancels_recreate_during_replay_admission(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, server_url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: Status::invalid_argument("source failed"),
                    delay_ms: 50,
                }],
            )
            .await;
        let schema = create_test_arrow_schema();
        let (sdk, old) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let arrays = Arc::new(AtomicUsize::new(0));
        let schemas = Arc::new(AtomicUsize::new(0));
        let (array, data_schema) = exported_counting_batch(
            create_test_record_batch(schema, vec![1], vec![Some("retained")]),
            Arc::clone(&arrays),
            Arc::clone(&schemas),
        );
        assert_eq!(ingest_ffi_batch(old, array, data_schema).await?, 0);
        assert!(flush_ffi_stream(old).await.is_err());
        let _ = close_ffi_stream(old).await;
        // SAFETY: the source handle stays live until its replay reaches the barrier.
        let source = unsafe { test_arrow_stream(old) };
        let (reached, proceed) = source.arm_recreate_ingest_barrier().await;
        let _barrier = TestBarrierGuard(Some(proceed));
        let (tx, rx) = tokio::sync::oneshot::channel::<(bool, i32, String)>();
        let mut result = sized_result();
        assert!(zerobus_ffi::zerobus_sdk_recreate_arrow_stream_async(
            sdk as *mut _,
            old as *mut _,
            cancelled_create_callback,
            Box::into_raw(Box::new(tx)).cast(),
            &mut result
        ));
        tokio::time::timeout(Duration::from_secs(5), reached.notified()).await?;
        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(old as *mut _)),
        )
        .await??;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), rx).await??,
            (
                false,
                zerobus_ffi::ZEROBUS_ERROR_STREAM_CLOSED,
                "Arrow stream was freed".to_string()
            )
        );
        assert_eq!(arrays.load(Ordering::SeqCst), 1);
        assert_eq!(schemas.load(Ordering::SeqCst), 1);
        zerobus_sdk_free(sdk as *mut _);
        Ok(())
    }
}
