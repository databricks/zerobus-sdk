#[allow(dead_code)]
mod mock_arrow_flight;
mod utils;

use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StructArray};
use arrow_schema::Schema;
use databricks_zerobus_ingest_sdk::internal::arrow_c_data::{FFI_ArrowArray, FFI_ArrowSchema};

use crate::mock_arrow_flight::{start_mock_flight_server, MockFlightResponse};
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
        zerobus_alloc_retryable_error_message, zerobus_arrow_get_default_config,
        zerobus_arrow_stream_close, zerobus_arrow_stream_flush, zerobus_arrow_stream_free,
        zerobus_arrow_stream_ingest_batch, zerobus_arrow_stream_ingest_c_data,
        zerobus_free_error_message, zerobus_sdk_builder_build, zerobus_sdk_builder_disable_tls,
        zerobus_sdk_builder_endpoint, zerobus_sdk_builder_new,
        zerobus_sdk_create_arrow_stream_with_headers_provider, zerobus_sdk_free, CArrowArray,
        CArrowSchema, CArrowStreamConfigurationOptions, CHeaders, CResult, HeadersProviderCallback,
    };

    use super::{
        create_test_arrow_schema, create_test_record_batch, start_mock_flight_server, Arc, Array,
        FFI_ArrowArray, FFI_ArrowSchema, MockFlightResponse, RecordBatch, Schema, StructArray,
        TABLE_NAME,
    };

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
        // This intentionally mirrors the opaque-handle cast in arrow.rs. If that handle
        // gains an outer wrapper, this test hook and the production cast must change together.
        let stream = unsafe { &*(state.stream as *const ZerobusArrowStream) };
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

    extern "C" fn empty_headers(_user_data: *mut c_void) -> CHeaders {
        CHeaders {
            headers: ptr::null_mut(),
            count: 0,
            error_message: ptr::null_mut(),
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
        let options = zerobus_arrow_get_default_config();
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

    async fn assert_create_retries_attempts(
        recovery: bool,
        has_create_retries: bool,
        create_retries: u32,
        expected_attempts: u64,
    ) {
        let (mock_server, server_url) = start_mock_flight_server().await.unwrap();
        mock_server
            .inject_responses(
                TABLE_NAME,
                (0..8)
                    .map(|_| MockFlightResponse::FailSetup {
                        status: Status::unavailable("refused setup"),
                    })
                    .collect(),
            )
            .await;
        let schema = create_test_arrow_schema();
        let schema_bytes = schema_ipc_bytes(schema.as_ref());

        let error = tokio::task::spawn_blocking(move || {
            let endpoint = CString::new(server_url).unwrap();
            let builder = zerobus_sdk_builder_new();
            zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
            zerobus_sdk_builder_disable_tls(builder);
            let mut result = CResult {
                success: true,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };
            let sdk = zerobus_sdk_builder_build(builder, &mut result);
            assert!(!sdk.is_null(), "SDK builder returned null");

            let table_name = CString::new(TABLE_NAME).unwrap();
            let mut options = zerobus_arrow_get_default_config();
            options.recovery = recovery;
            options.recovery_backoff_ms = 1;
            options.has_create_retries = has_create_retries;
            options.create_retries = create_retries;
            let stream = zerobus_sdk_create_arrow_stream_with_headers_provider(
                sdk,
                table_name.as_ptr(),
                schema_bytes.as_ptr(),
                schema_bytes.len(),
                empty_headers,
                ptr::null_mut(),
                None,
                &options,
                &mut result,
            );
            assert!(stream.is_null(), "all scripted setup attempts should fail");
            let error = take_result_error(&mut result)
                .unwrap_or_else(|| "Arrow stream creation failed without an error".to_string());
            zerobus_sdk_free(sdk);
            error
        })
        .await
        .unwrap();

        assert!(!error.is_empty());
        assert_eq!(
            mock_server.connection_count(),
            expected_attempts,
            "recovery {recovery}, has_create_retries {has_create_retries}, create_retries {create_retries}"
        );
    }

    #[tokio::test]
    async fn ffi_create_retries_are_forwarded_to_arrow_builder() {
        let defaults = zerobus_arrow_get_default_config();
        assert_create_retries_attempts(true, false, 0, u64::from(defaults.recovery_retries) + 1)
            .await;
        assert_create_retries_attempts(true, true, 0, 1).await;
        assert_create_retries_attempts(false, true, 2, 3).await;
    }

    #[tokio::test]
    async fn temporary_headers_errors_use_arrow_first_open_retry_budget() {
        struct Counts {
            calls: AtomicUsize,
            frees: AtomicUsize,
        }
        extern "C" fn temporary_error(user_data: *mut c_void) -> CHeaders {
            let counts = unsafe { &*user_data.cast::<Counts>() };
            counts.calls.fetch_add(1, Ordering::SeqCst);
            let message = b"temporary headers failure";
            CHeaders {
                headers: ptr::null_mut(),
                count: 0,
                error_message: zerobus_alloc_retryable_error_message(
                    message.as_ptr(),
                    message.len(),
                ),
            }
        }
        extern "C" fn free_counts(user_data: *mut c_void) {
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
            let (_server, server_url) = start_mock_flight_server().await.unwrap();
            let schema_bytes = schema_ipc_bytes(create_test_arrow_schema().as_ref());
            let counts = Arc::new(Counts {
                calls: AtomicUsize::new(0),
                frees: AtomicUsize::new(0),
            });
            let callback_counts = Arc::clone(&counts);
            // Leaked on purpose: the provider can be dropped on an SDK thread after
            // the create call returns, so the callbacks must never see freed memory.
            std::mem::forget(Arc::clone(&counts));
            tokio::task::spawn_blocking(move || {
                let endpoint = CString::new(server_url).unwrap();
                let builder = zerobus_sdk_builder_new();
                zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
                zerobus_sdk_builder_disable_tls(builder);
                let mut result = CResult {
                    success: true,
                    error_message: ptr::null_mut(),
                    is_retryable: false,
                };
                let sdk = zerobus_sdk_builder_build(builder, &mut result);
                assert!(!sdk.is_null());
                let table = CString::new(TABLE_NAME).unwrap();
                let mut options = zerobus_arrow_get_default_config();
                options.recovery = recovery;
                options.recovery_retries = 2;
                options.recovery_backoff_ms = 0;
                options.has_create_retries = setting.is_some();
                options.create_retries = setting.unwrap_or(0);
                let stream = zerobus_sdk_create_arrow_stream_with_headers_provider(
                    sdk,
                    table.as_ptr(),
                    schema_bytes.as_ptr(),
                    schema_bytes.len(),
                    temporary_error,
                    Arc::as_ptr(&callback_counts).cast_mut().cast(),
                    Some(free_counts),
                    &options,
                    &mut result,
                );
                assert!(stream.is_null());
                assert!(!result.success);
                assert!(result.is_retryable);
                zerobus_free_error_message(result.error_message);
                zerobus_sdk_free(sdk);
            })
            .await
            .unwrap();
            assert_eq!(
                counts.calls.load(Ordering::SeqCst),
                expected_attempts,
                "recovery {recovery}, setting {setting:?}"
            );
            // `free_user_data` may run on an internal SDK thread once the last
            // holder of the provider goes away, so wait for it, with a deadline.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while counts.frees.load(Ordering::SeqCst) == 0 && std::time::Instant::now() < deadline {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                counts.frees.load(Ordering::SeqCst),
                1,
                "free_user_data must run exactly once (recovery {recovery}, setting {setting:?})"
            );
        }
    }

    async fn ingest_ffi_batch(
        stream: usize,
        mut array: FFI_ArrowArray,
        mut schema: FFI_ArrowSchema,
    ) -> Result<i64, String> {
        tokio::task::spawn_blocking(move || {
            let mut result = CResult {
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
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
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
        extern "C" fn retryable_headers(_user_data: *mut c_void) -> CHeaders {
            CHeaders {
                headers: ptr::null_mut(),
                count: 0,
                error_message: zerobus_alloc_retryable_error_message(b"boom".as_ptr(), 4),
            }
        }
        let (_server, url) = start_mock_flight_server().await?;
        let mut options = zerobus_arrow_get_default_config();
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
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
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
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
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
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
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
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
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
            let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
            stream_ref
                .arm_request_body_before_batch_poll_barrier()
                .await
        };
        let mut before_batch_poll_guard = TestBarrierGuard(Some(before_batch_poll_proceed));
        assert_eq!(ingest_ffi_batch(stream, array, schema_ffi).await?, 0);
        // This mirrors the opaque-handle cast in arrow.rs and must change with it.
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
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
            let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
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
}
