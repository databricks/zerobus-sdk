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

    pub(crate) fn default_arrow_options() -> CArrowStreamConfigurationOptions {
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

    pub(crate) fn exported_counting_batch(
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

    /// Like `exported_counting_batch`, but the struct array carries a null
    /// top-level row, which the importer must reject. Mirrors the core's
    /// `import_rejects_nullable_top_level_rows` test setup.
    pub(crate) fn exported_null_top_level_row_counting_batch(
        schema: Arc<Schema>,
        array_releases: Arc<AtomicUsize>,
        schema_releases: Arc<AtomicUsize>,
    ) -> (FFI_ArrowArray, FFI_ArrowSchema) {
        let mut nulls = arrow_array::builder::NullBufferBuilder::new(1);
        nulls.append_null();
        let struct_array = StructArray::new(
            schema.fields().clone(),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![1])),
                Arc::new(arrow_array::StringArray::from(vec![Option::<String>::None])),
            ],
            nulls.finish(),
        );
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

    pub(crate) fn schema_ipc_bytes(schema: &Schema) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut bytes, schema).unwrap();
        writer.finish().unwrap();
        bytes
    }

    pub(crate) fn batch_ipc_bytes(batch: &RecordBatch) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut bytes, batch.schema().as_ref()).unwrap();
        writer.write(batch).unwrap();
        writer.finish().unwrap();
        bytes
    }

    pub(crate) extern "C" fn empty_headers(_user_data: *mut c_void, out: *mut CHeaders) {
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

    pub(crate) fn take_result_error(result: &mut CResult) -> Option<String> {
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

    pub(crate) async fn create_ffi_stream(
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
    pub(crate) async fn create_ffi_stream_with(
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

    pub(crate) async fn ingest_ffi_batch(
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

    pub(crate) async fn ingest_ffi_ipc_batch(stream: usize, ipc: Vec<u8>) -> Result<i64, String> {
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

    pub(crate) async fn flush_ffi_stream(stream: usize) -> Result<(), String> {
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

    pub(crate) async fn close_ffi_stream(stream: usize) -> Result<(), String> {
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

    pub(crate) async fn free_ffi_handles(sdk: usize, stream: usize) {
        tokio::task::spawn_blocking(move || {
            zerobus_arrow_stream_free(stream as *mut _);
            zerobus_sdk_free(sdk as *mut _);
        })
        .await
        .unwrap();
    }

    pub(crate) async fn wait_for_release_count(releases: &AtomicUsize, expected: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while releases.load(Ordering::SeqCst) != expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("release callback did not run before timeout");
    }

    pub(crate) struct TestBarrierGuard(pub(crate) Option<Arc<tokio::sync::Notify>>);

    impl TestBarrierGuard {
        pub(crate) fn release(&mut self) {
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

    pub(crate) async fn wait_for_free_completion(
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
        let user_data = Arc::into_raw(Arc::clone(&frees)) as *const AtomicUsize as usize;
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

// Async Arrow stream operations (#1133 PR 1): scheduling, completion callbacks,
// and free interaction.
mod ffi_async_tests {
    use std::ffi::c_void;
    use std::ptr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use databricks_zerobus_ingest_sdk::internal::arrow_stream_has_ingested_c_data;
    use databricks_zerobus_ingest_sdk::ZerobusArrowStream;
    use tonic::Status;
    use zerobus_ffi::{
        zerobus_arrow_stream_close_async, zerobus_arrow_stream_flush_async,
        zerobus_arrow_stream_free, zerobus_arrow_stream_ingest_batch_async,
        zerobus_arrow_stream_ingest_c_data_async, zerobus_arrow_stream_is_closed,
        zerobus_arrow_stream_wait_for_offset_async, zerobus_sdk_free, CArrowArray, CArrowSchema,
        CArrowStream, CResult, ZEROBUS_ERROR_INVALID_ARGUMENT, ZEROBUS_ERROR_NONE,
        ZEROBUS_ERROR_STREAM_CLOSED,
    };

    use super::ffi_c_data_lifetime_tests::{
        batch_ipc_bytes, close_ffi_stream, create_ffi_stream, create_ffi_stream_with,
        default_arrow_options, empty_headers, exported_counting_batch,
        exported_null_top_level_row_counting_batch, free_ffi_handles, ingest_ffi_ipc_batch,
        wait_for_release_count, TestBarrierGuard,
    };
    use super::{
        create_test_arrow_schema, create_test_record_batch, start_mock_flight_server,
        FFI_ArrowArray, FFI_ArrowSchema, MockFlightResponse, RecordBatch, TABLE_NAME,
    };

    /// An unwritten scheduling `CResult`: a scheduling success must flip
    /// `success` to true, so a prefilled success could hide a missing write.
    fn async_scheduling_result() -> CResult {
        CResult {
            struct_size: std::mem::size_of::<CResult>(),
            success: false,
            error_message: ptr::null_mut(),
            is_retryable: false,
            error_code: 0,
            grpc_code: -1,
        }
    }

    /// The value an Arrow async completion callback carried.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ArrowAsyncValue {
        Offset(i64),
        Bool(bool),
    }

    /// What a completion callback saw. The `CResult` is only valid for the
    /// call, so the fields are copied before the callback returns.
    #[derive(Debug)]
    struct ArrowAsyncOutcome {
        value: ArrowAsyncValue,
        success: bool,
        error_code: i32,
        grpc_code: i32,
        is_retryable: bool,
    }

    /// Counts and copies Arrow async completion outcomes. The recorder lives in
    /// a boxed `user_data`; the callback re-boxes it so a later callback on the
    /// same pointer finds it, and the test frees it after the last callback.
    /// Callbacks run on SDK runtime threads, so everything it touches is
    /// thread-safe. Each pending callback gets its own recorder.
    struct AsyncOutcomeRecorder {
        calls: Arc<AtomicUsize>,
        sender: tokio::sync::mpsc::UnboundedSender<ArrowAsyncOutcome>,
    }

    fn async_outcome_recorder() -> (
        Arc<AtomicUsize>,
        *mut c_void,
        tokio::sync::mpsc::UnboundedReceiver<ArrowAsyncOutcome>,
    ) {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        let calls = Arc::new(AtomicUsize::new(0));
        let user_data = Box::into_raw(Box::new(AsyncOutcomeRecorder {
            calls: Arc::clone(&calls),
            sender,
        }));
        (calls, user_data.cast(), receiver)
    }

    extern "C" fn record_arrow_offset_outcome(
        offset: i64,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        let recorder = unsafe { Box::from_raw(user_data as *mut AsyncOutcomeRecorder) };
        recorder.calls.fetch_add(1, Ordering::SeqCst);
        let result = unsafe { &*result };
        let _ = recorder.sender.send(ArrowAsyncOutcome {
            value: ArrowAsyncValue::Offset(offset),
            success: result.success,
            error_code: result.error_code,
            grpc_code: result.grpc_code,
            is_retryable: result.is_retryable,
        });
        // Ownership returns to the caller for the next callback.
        std::mem::forget(recorder);
    }

    extern "C" fn record_arrow_bool_outcome(
        value: bool,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        let recorder = unsafe { Box::from_raw(user_data as *mut AsyncOutcomeRecorder) };
        recorder.calls.fetch_add(1, Ordering::SeqCst);
        let result = unsafe { &*result };
        let _ = recorder.sender.send(ArrowAsyncOutcome {
            value: ArrowAsyncValue::Bool(value),
            success: result.success,
            error_code: result.error_code,
            grpc_code: result.grpc_code,
            is_retryable: result.is_retryable,
        });
        // Ownership returns to the caller for the next callback.
        std::mem::forget(recorder);
    }

    async fn next_outcome(
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ArrowAsyncOutcome>,
    ) -> ArrowAsyncOutcome {
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .expect("async callback did not run before timeout")
            .expect("async outcome channel closed")
    }

    // The settle only catches a duplicate or unrequested callback; no test
    // correctness depends on the wait itself.
    async fn assert_callback_count(calls: &AtomicUsize, expected: usize) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(calls.load(Ordering::SeqCst), expected);
    }

    fn drop_recorder(user_data: *mut c_void) {
        drop(unsafe { Box::from_raw(user_data as *mut AsyncOutcomeRecorder) });
    }

    /// A bool completion callback that frees its own stream and reports the
    /// value it saw. The boxed state is consumed by the single callback.
    struct BoolFreeInCallbackState {
        stream: usize,
        completed: tokio::sync::mpsc::UnboundedSender<bool>,
    }

    extern "C" fn free_stream_in_bool_callback(
        value: bool,
        _result: *const CResult,
        user_data: *mut c_void,
    ) {
        let state = unsafe { Box::from_raw(user_data as *mut BoolFreeInCallbackState) };
        zerobus_arrow_stream_free(state.stream as *mut CArrowStream);
        let _ = state.completed.send(value);
    }

    /// The offset-callback variant of `free_stream_in_bool_callback`.
    struct OffsetFreeInCallbackState {
        stream: usize,
        completed: tokio::sync::mpsc::UnboundedSender<i64>,
    }

    extern "C" fn free_stream_in_offset_callback(
        offset: i64,
        _result: *const CResult,
        user_data: *mut c_void,
    ) {
        let state = unsafe { Box::from_raw(user_data as *mut OffsetFreeInCallbackState) };
        zerobus_arrow_stream_free(state.stream as *mut CArrowStream);
        let _ = state.completed.send(offset);
    }

    /// The `grpc_code` value of the standard `InvalidArgument` status.
    const GRPC_CODE_INVALID_ARGUMENT: i32 = 3;

    #[tokio::test]
    async fn ffi_async_ingest_batch_reports_each_offset() -> Result<(), Box<dyn std::error::Error>>
    {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let (calls, user_data, mut receiver) = async_outcome_recorder();

        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
        let ipc = batch_ipc_bytes(&batch);
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            ipc.as_ptr(),
            ipc.len(),
            record_arrow_offset_outcome,
            user_data,
            &mut result,
        ));
        assert!(
            result.success,
            "scheduling must write success over the sentinel"
        );
        assert_eq!(result.error_code, ZEROBUS_ERROR_NONE);

        let outcome = next_outcome(&mut receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(0));
        assert!(outcome.success, "a queued batch must report success");
        assert_eq!(outcome.error_code, ZEROBUS_ERROR_NONE);
        assert_callback_count(&calls, 1).await;

        let batch = create_test_record_batch(Arc::clone(&schema), vec![2], vec![Some("b")]);
        let ipc = batch_ipc_bytes(&batch);
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            ipc.as_ptr(),
            ipc.len(),
            record_arrow_offset_outcome,
            user_data,
            &mut result,
        ));
        assert!(result.success);

        let outcome = next_outcome(&mut receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(1));
        assert!(outcome.success);
        assert_callback_count(&calls, 2).await;

        free_ffi_handles(sdk, stream).await;
        drop_recorder(user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_ingest_c_data_imports_before_return_and_releases_once(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
        let (mut array, mut schema_ffi) = exported_counting_batch(
            batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let (calls, user_data, mut receiver) = async_outcome_recorder();

        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            record_arrow_offset_outcome,
            user_data,
            &mut result,
        ));
        assert!(
            result.success,
            "scheduling must write success over the sentinel"
        );
        assert!(
            array.release().is_none(),
            "the import must consume the array before return"
        );
        assert!(
            schema_ffi.release().is_none(),
            "the import must consume the schema before return"
        );
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        assert_eq!(
            array_releases.load(Ordering::SeqCst),
            0,
            "the array owner must stay alive while the batch is pending"
        );

        let outcome = next_outcome(&mut receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(0));
        assert!(outcome.success);
        assert_callback_count(&calls, 1).await;

        wait_for_release_count(&array_releases, 1).await;
        free_ffi_handles(sdk, stream).await;
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        drop_recorder(user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_wait_for_offset_and_flush_wait_for_the_held_batch_ack(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
        let ipc = batch_ipc_bytes(&batch);
        let (sdk, stream) = create_ffi_stream(server_url, schema).await?;

        // This mirrors the opaque-handle cast in arrow.rs and must change with it.
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
        let (before_batch_poll_reached, before_batch_poll_proceed) = stream_ref
            .arm_request_body_before_batch_poll_barrier()
            .await;
        let mut before_batch_poll_guard = TestBarrierGuard(Some(before_batch_poll_proceed));
        assert_eq!(ingest_ffi_ipc_batch(stream, ipc).await?, 0);
        tokio::time::timeout(Duration::from_secs(5), before_batch_poll_reached.notified())
            .await
            .expect("request body must park before consuming the queued batch");

        let (wait_calls, wait_user_data, mut wait_receiver) = async_outcome_recorder();
        let mut wait_result = async_scheduling_result();
        assert!(zerobus_arrow_stream_wait_for_offset_async(
            stream as *mut _,
            0,
            record_arrow_bool_outcome,
            wait_user_data,
            &mut wait_result,
        ));
        assert!(wait_result.success);
        let (flush_calls, flush_user_data, mut flush_receiver) = async_outcome_recorder();
        let mut flush_result = async_scheduling_result();
        assert!(zerobus_arrow_stream_flush_async(
            stream as *mut _,
            record_arrow_bool_outcome,
            flush_user_data,
            &mut flush_result,
        ));
        assert!(flush_result.success);

        assert_callback_count(&wait_calls, 0).await;
        assert_callback_count(&flush_calls, 0).await;

        before_batch_poll_guard.release();
        for outcome in [
            next_outcome(&mut wait_receiver).await,
            next_outcome(&mut flush_receiver).await,
        ] {
            assert_eq!(outcome.value, ArrowAsyncValue::Bool(true));
            assert!(outcome.success, "the ack must complete both waits");
            assert_eq!(outcome.error_code, ZEROBUS_ERROR_NONE);
        }
        assert_callback_count(&wait_calls, 1).await;
        assert_callback_count(&flush_calls, 1).await;

        free_ffi_handles(sdk, stream).await;
        drop_recorder(wait_user_data);
        drop_recorder(flush_user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_close_waits_for_held_batch_and_second_close_is_ok(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
        let ipc = batch_ipc_bytes(&batch);
        let (sdk, stream) = create_ffi_stream(server_url, schema).await?;

        // This mirrors the opaque-handle cast in arrow.rs and must change with it.
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
        let (before_batch_poll_reached, before_batch_poll_proceed) = stream_ref
            .arm_request_body_before_batch_poll_barrier()
            .await;
        let mut before_batch_poll_guard = TestBarrierGuard(Some(before_batch_poll_proceed));
        assert_eq!(ingest_ffi_ipc_batch(stream, ipc).await?, 0);
        tokio::time::timeout(Duration::from_secs(5), before_batch_poll_reached.notified())
            .await
            .expect("request body must park before consuming the queued batch");

        let (close_calls, close_user_data, mut close_receiver) = async_outcome_recorder();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_close_async(
            stream as *mut _,
            record_arrow_bool_outcome,
            close_user_data,
            &mut result,
        ));
        assert!(result.success);
        assert_callback_count(&close_calls, 0).await;

        before_batch_poll_guard.release();
        let outcome = next_outcome(&mut close_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Bool(true));
        assert!(outcome.success, "close must drain the held batch");
        assert_callback_count(&close_calls, 1).await;
        assert!(
            zerobus_arrow_stream_is_closed(stream as *mut _),
            "close_async must close the stream"
        );

        let (second_calls, second_user_data, mut second_receiver) = async_outcome_recorder();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_close_async(
            stream as *mut _,
            record_arrow_bool_outcome,
            second_user_data,
            &mut result,
        ));
        assert!(result.success);
        let outcome = next_outcome(&mut second_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Bool(true));
        assert!(outcome.success, "a second close must still report success");
        assert_callback_count(&second_calls, 1).await;

        free_ffi_handles(sdk, stream).await;
        drop_recorder(close_user_data);
        drop_recorder(second_user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_ingest_after_close_reports_stream_closed(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
        let ipc = batch_ipc_bytes(&batch);
        let (sdk, stream) = create_ffi_stream(server_url, schema).await?;
        assert_eq!(ingest_ffi_ipc_batch(stream, ipc.clone()).await?, 0);
        close_ffi_stream(stream).await?;

        let (calls, user_data, mut receiver) = async_outcome_recorder();
        let mut result = async_scheduling_result();
        assert!(
            zerobus_arrow_stream_ingest_batch_async(
                stream as *mut _,
                ipc.as_ptr(),
                ipc.len(),
                record_arrow_offset_outcome,
                user_data,
                &mut result,
            ),
            "scheduling succeeds even on a closed stream; the task reports the failure"
        );
        assert!(result.success);

        let outcome = next_outcome(&mut receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(-1));
        assert!(!outcome.success);
        assert_eq!(outcome.error_code, ZEROBUS_ERROR_STREAM_CLOSED);
        assert_callback_count(&calls, 1).await;

        free_ffi_handles(sdk, stream).await;
        drop_recorder(user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_server_error_reaches_each_callback_once_with_pinned_values(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_flight_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: Status::invalid_argument("terminal async error test failure"),
                    delay_ms: 50,
                }],
            )
            .await;
        let schema = create_test_arrow_schema();
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
        let ipc = batch_ipc_bytes(&batch);
        let (sdk, stream) = create_ffi_stream(server_url, schema).await?;
        let (ingest_calls, ingest_user_data, mut ingest_receiver) = async_outcome_recorder();
        let (flush_calls, flush_user_data, mut flush_receiver) = async_outcome_recorder();
        let (wait_calls, wait_user_data, mut wait_receiver) = async_outcome_recorder();
        let (close_calls, close_user_data, mut close_receiver) = async_outcome_recorder();

        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            ipc.as_ptr(),
            ipc.len(),
            record_arrow_offset_outcome,
            ingest_user_data,
            &mut result,
        ));
        assert!(result.success);
        let outcome = next_outcome(&mut ingest_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(0));
        assert!(
            outcome.success,
            "the ingest must queue before the error lands"
        );
        assert_callback_count(&ingest_calls, 1).await;

        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_flush_async(
            stream as *mut _,
            record_arrow_bool_outcome,
            flush_user_data,
            &mut result,
        ));
        assert!(result.success);
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_wait_for_offset_async(
            stream as *mut _,
            0,
            record_arrow_bool_outcome,
            wait_user_data,
            &mut result,
        ));
        assert!(result.success);
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_close_async(
            stream as *mut _,
            record_arrow_bool_outcome,
            close_user_data,
            &mut result,
        ));
        assert!(result.success);

        let outcome = next_outcome(&mut flush_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Bool(false));
        assert!(!outcome.success);
        assert_eq!(
            outcome.error_code, ZEROBUS_ERROR_STREAM_CLOSED,
            "the terminal server error must surface with the core's code"
        );
        assert_eq!(
            outcome.grpc_code, GRPC_CODE_INVALID_ARGUMENT,
            "the server's InvalidArgument status must be preserved"
        );
        assert!(!outcome.is_retryable);
        assert_callback_count(&flush_calls, 1).await;

        let outcome = next_outcome(&mut wait_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Bool(false));
        assert!(!outcome.success);
        assert_eq!(outcome.error_code, ZEROBUS_ERROR_STREAM_CLOSED);
        assert_eq!(outcome.grpc_code, GRPC_CODE_INVALID_ARGUMENT);
        assert!(!outcome.is_retryable);
        assert_callback_count(&wait_calls, 1).await;

        let outcome = next_outcome(&mut close_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Bool(false));
        assert!(
            !outcome.success,
            "close on a failed stream reports the terminal error"
        );
        assert_eq!(outcome.error_code, ZEROBUS_ERROR_STREAM_CLOSED);
        assert_eq!(outcome.grpc_code, GRPC_CODE_INVALID_ARGUMENT);
        assert!(!outcome.is_retryable);
        assert_callback_count(&close_calls, 1).await;

        free_ffi_handles(sdk, stream).await;
        drop_recorder(ingest_user_data);
        drop_recorder(flush_user_data);
        drop_recorder(wait_user_data);
        drop_recorder(close_user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_core_rejects_mismatched_c_data_schema_in_the_task(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use arrow_array::Int32Array;
        use arrow_schema::{DataType, Field, Schema};

        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let stream_schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&stream_schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        // A valid C Data batch whose schema does not match the stream schema.
        let mismatch_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&mismatch_schema),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )?;
        let (mut array, mut schema_ffi) = exported_counting_batch(
            batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let (calls, user_data, mut receiver) = async_outcome_recorder();

        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            record_arrow_offset_outcome,
            user_data,
            &mut result,
        ));
        assert!(
            result.success,
            "scheduling succeeds; the core rejects the batch in the task"
        );

        let outcome = next_outcome(&mut receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(-1));
        assert!(!outcome.success);
        assert_eq!(outcome.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
        assert!(!outcome.is_retryable);
        assert_callback_count(&calls, 1).await;
        wait_for_release_count(&array_releases, 1).await;
        wait_for_release_count(&schema_releases, 1).await;

        // The stream still accepts a matching C Data batch afterwards.
        let batch = create_test_record_batch(stream_schema, vec![1], vec![Some("a")]);
        let (mut array, mut schema_ffi) = exported_counting_batch(
            batch,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            record_arrow_offset_outcome,
            user_data,
            &mut result,
        ));
        assert!(result.success);
        let outcome = next_outcome(&mut receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(0));
        assert!(outcome.success);
        assert_callback_count(&calls, 2).await;

        free_ffi_handles(sdk, stream).await;
        drop_recorder(user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_too_small_result_size_fails_without_callback(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, schema).await?;
        let (calls, user_data, _receiver) = async_outcome_recorder();

        let mut result = async_scheduling_result();
        result.struct_size = 0;
        assert!(!zerobus_arrow_stream_flush_async(
            stream as *mut _,
            record_arrow_bool_outcome,
            user_data,
            &mut result,
        ));
        assert_callback_count(&calls, 0).await;

        free_ffi_handles(sdk, stream).await;
        drop_recorder(user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_import_failure_keeps_free_ipc_only() -> Result<(), Box<dyn std::error::Error>>
    {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (mut array, mut schema_ffi) = exported_null_top_level_row_counting_batch(
            Arc::clone(&schema),
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let (calls, user_data, _receiver) = async_outcome_recorder();

        let mut result = async_scheduling_result();
        assert!(!zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            record_arrow_offset_outcome,
            user_data,
            &mut result,
        ));
        assert!(!result.success);
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
        assert!(!result.is_retryable);
        assert!(
            array.release().is_none(),
            "the failed import must still consume the array"
        );
        assert!(
            schema_ffi.release().is_none(),
            "the failed import must still consume the schema"
        );
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        assert_callback_count(&calls, 0).await;

        // The mark comes after the import, so an import failure leaves the
        // stream in IPC-only free mode even though a C Data call was made.
        // This mirrors the opaque-handle cast in arrow.rs and must change with it.
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
        assert!(!arrow_stream_has_ingested_c_data(stream_ref));
        let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
        let ipc = batch_ipc_bytes(&batch);
        assert_eq!(ingest_ffi_ipc_batch(stream, ipc).await?, 0);

        let (_shutdown_reached, shutdown_proceed) =
            stream_ref.arm_free_shutdown_complete_barrier().await;
        let mut shutdown_guard = TestBarrierGuard(Some(shutdown_proceed));
        let (free_done_tx, mut free_done_rx) = tokio::sync::mpsc::unbounded_channel();
        drop(std::thread::spawn(move || {
            zerobus_arrow_stream_free(stream as *mut _);
            let _ = free_done_tx.send(());
        }));
        tokio::time::timeout(Duration::from_secs(2), free_done_rx.recv())
            .await
            .expect("free must not wait for the complete shutdown it never needs")
            .expect("free thread panicked before signaling");
        shutdown_guard.release();

        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
        drop_recorder(user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_null_result_pointer_is_accepted() -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
        let ipc = batch_ipc_bytes(&batch);
        let (sdk, stream) = create_ffi_stream(server_url, schema).await?;

        let (ingest_calls, ingest_user_data, mut ingest_receiver) = async_outcome_recorder();
        assert!(zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            ipc.as_ptr(),
            ipc.len(),
            record_arrow_offset_outcome,
            ingest_user_data,
            ptr::null_mut(),
        ));
        let (flush_calls, flush_user_data, mut flush_receiver) = async_outcome_recorder();
        assert!(zerobus_arrow_stream_flush_async(
            stream as *mut _,
            record_arrow_bool_outcome,
            flush_user_data,
            ptr::null_mut(),
        ));

        let outcome = next_outcome(&mut ingest_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(0));
        assert!(outcome.success);
        let outcome = next_outcome(&mut flush_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Bool(true));
        assert!(outcome.success);
        assert_callback_count(&ingest_calls, 1).await;
        assert_callback_count(&flush_calls, 1).await;

        free_ffi_handles(sdk, stream).await;
        drop_recorder(ingest_user_data);
        drop_recorder(flush_user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_ipc_only_free_returns_during_pending_flush(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
        let ipc = batch_ipc_bytes(&batch);
        let (sdk, stream) = create_ffi_stream(server_url, schema).await?;

        // This mirrors the opaque-handle cast in arrow.rs and must change with it.
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
        let (before_batch_poll_reached, before_batch_poll_proceed) = stream_ref
            .arm_request_body_before_batch_poll_barrier()
            .await;
        let mut before_batch_poll_guard = TestBarrierGuard(Some(before_batch_poll_proceed));
        assert_eq!(ingest_ffi_ipc_batch(stream, ipc).await?, 0);
        tokio::time::timeout(Duration::from_secs(5), before_batch_poll_reached.notified())
            .await
            .expect("request body must park before consuming the queued batch");

        let (flush_calls, flush_user_data, mut flush_receiver) = async_outcome_recorder();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_flush_async(
            stream as *mut _,
            record_arrow_bool_outcome,
            flush_user_data,
            &mut result,
        ));
        assert!(result.success);
        assert_callback_count(&flush_calls, 0).await;

        // The pending flush holds the only other reference, so the IPC-only
        // free drops the handle and returns while the batch is still held.
        zerobus_arrow_stream_free(stream as *mut _);
        assert_callback_count(&flush_calls, 0).await;

        before_batch_poll_guard.release();
        let outcome = next_outcome(&mut flush_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Bool(true));
        assert!(outcome.success, "the scheduled flush must still complete");
        assert_callback_count(&flush_calls, 1).await;

        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
        drop_recorder(flush_user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_c_data_free_during_pending_flush_releases_before_callback(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_flight_server().await?;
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
        let schema = create_test_arrow_schema();
        let mut options = default_arrow_options();
        options.max_inflight_batches = 1;
        let (sdk, stream) =
            match create_ffi_stream_with(server_url, Arc::clone(&schema), empty_headers, options)
                .await
            {
                Ok(handles) => handles,
                Err((message, _, _)) => panic!("stream create failed: {message}"),
            };
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
        let (mut array, mut schema_ffi) = exported_counting_batch(
            batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let (ingest_calls, ingest_user_data, mut ingest_receiver) = async_outcome_recorder();

        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            record_arrow_offset_outcome,
            ingest_user_data,
            &mut result,
        ));
        assert!(result.success);
        let outcome = next_outcome(&mut ingest_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(0));
        assert!(outcome.success);
        assert_callback_count(&ingest_calls, 1).await;

        let (flush_calls, flush_user_data, mut flush_receiver) = async_outcome_recorder();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_flush_async(
            stream as *mut _,
            record_arrow_bool_outcome,
            flush_user_data,
            &mut result,
        ));
        assert!(result.success);
        assert_callback_count(&flush_calls, 0).await;

        let (free_done_tx, mut free_done_rx) = tokio::sync::mpsc::unbounded_channel();
        drop(std::thread::spawn(move || {
            zerobus_arrow_stream_free(stream as *mut _);
            let _ = free_done_tx.send(());
        }));
        tokio::time::timeout(Duration::from_secs(20), free_done_rx.recv())
            .await
            .expect("free did not complete while the flush was pending")
            .expect("free thread panicked before signaling");

        // The task drops its reference before it calls the callback, so free
        // returns once every release has run; the callback may still follow.
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        let outcome = next_outcome(&mut flush_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Bool(false));
        assert!(!outcome.success, "the pending flush must fail after free");
        assert_callback_count(&flush_calls, 1).await;

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            array_releases.load(Ordering::SeqCst),
            1,
            "no release callback may run after free returns"
        );
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);

        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
        drop_recorder(ingest_user_data);
        drop_recorder(flush_user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_c_data_free_during_pending_second_ingest_reports_stream_closed(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_flight_server().await?;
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
        let schema = create_test_arrow_schema();
        let mut options = default_arrow_options();
        options.max_inflight_batches = 1;
        let (sdk, stream) =
            match create_ffi_stream_with(server_url, Arc::clone(&schema), empty_headers, options)
                .await
            {
                Ok(handles) => handles,
                Err((message, _, _)) => panic!("stream create failed: {message}"),
            };
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
        let (mut array, mut schema_ffi) = exported_counting_batch(
            batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let (ingest_calls, ingest_user_data, mut ingest_receiver) = async_outcome_recorder();

        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            record_arrow_offset_outcome,
            ingest_user_data,
            &mut result,
        ));
        assert!(result.success);
        let outcome = next_outcome(&mut ingest_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(0));
        assert!(outcome.success);
        assert_callback_count(&ingest_calls, 1).await;

        // With one inflight permit taken, the second ingest waits in
        // reserve_capacity until free aborts the stream.
        let second_array_releases = Arc::new(AtomicUsize::new(0));
        let second_schema_releases = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(schema, vec![2], vec![Some("b")]);
        let (mut array, mut schema_ffi) = exported_counting_batch(
            batch,
            Arc::clone(&second_array_releases),
            Arc::clone(&second_schema_releases),
        );
        let (second_calls, second_user_data, mut second_receiver) = async_outcome_recorder();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            record_arrow_offset_outcome,
            second_user_data,
            &mut result,
        ));
        assert!(result.success);
        assert_callback_count(&second_calls, 0).await;
        assert_eq!(
            second_array_releases.load(Ordering::SeqCst),
            0,
            "the second batch must wait in reserve_capacity"
        );

        let (free_done_tx, mut free_done_rx) = tokio::sync::mpsc::unbounded_channel();
        drop(std::thread::spawn(move || {
            zerobus_arrow_stream_free(stream as *mut _);
            let _ = free_done_tx.send(());
        }));
        tokio::time::timeout(Duration::from_secs(20), free_done_rx.recv())
            .await
            .expect("free did not complete while the second ingest was pending")
            .expect("free thread panicked before signaling");

        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        assert_eq!(second_array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(second_schema_releases.load(Ordering::SeqCst), 1);
        let outcome = next_outcome(&mut second_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(-1));
        assert!(!outcome.success);
        assert_eq!(outcome.error_code, ZEROBUS_ERROR_STREAM_CLOSED);
        assert_callback_count(&second_calls, 1).await;

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(second_array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(second_schema_releases.load(Ordering::SeqCst), 1);

        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
        drop_recorder(ingest_user_data);
        drop_recorder(second_user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_flush_callback_frees_ipc_only_stream(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
        let ipc = batch_ipc_bytes(&batch);
        let (sdk, stream) = create_ffi_stream(server_url, schema).await?;
        assert_eq!(ingest_ffi_ipc_batch(stream, ipc).await?, 0);

        let (completed_tx, mut completed_rx) = tokio::sync::mpsc::unbounded_channel();
        let user_data = Box::into_raw(Box::new(BoolFreeInCallbackState {
            stream,
            completed: completed_tx,
        }))
        .cast::<c_void>();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_flush_async(
            stream as *mut _,
            free_stream_in_bool_callback,
            user_data,
            &mut result,
        ));
        assert!(result.success);

        let flushed = tokio::time::timeout(Duration::from_secs(2), completed_rx.recv())
            .await
            .expect("the flush callback must free its own stream without deadlock")
            .expect("callback signal");
        assert!(
            flushed,
            "the flush must have succeeded before the callback freed the stream"
        );

        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_flush_callback_frees_c_data_stream() -> Result<(), Box<dyn std::error::Error>>
    {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
        let (mut array, mut schema_ffi) = exported_counting_batch(
            batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let (ingest_calls, ingest_user_data, mut ingest_receiver) = async_outcome_recorder();

        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            record_arrow_offset_outcome,
            ingest_user_data,
            &mut result,
        ));
        assert!(result.success);
        let outcome = next_outcome(&mut ingest_receiver).await;
        assert_eq!(outcome.value, ArrowAsyncValue::Offset(0));
        assert!(outcome.success);
        assert_callback_count(&ingest_calls, 1).await;
        wait_for_release_count(&array_releases, 1).await;

        let (completed_tx, mut completed_rx) = tokio::sync::mpsc::unbounded_channel();
        let user_data = Box::into_raw(Box::new(BoolFreeInCallbackState {
            stream,
            completed: completed_tx,
        }))
        .cast::<c_void>();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_flush_async(
            stream as *mut _,
            free_stream_in_bool_callback,
            user_data,
            &mut result,
        ));
        assert!(result.success);

        let flushed = tokio::time::timeout(Duration::from_secs(2), completed_rx.recv())
            .await
            .expect("the flush callback must free its own stream without deadlock")
            .expect("callback signal");
        assert!(flushed);
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);

        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
        drop_recorder(ingest_user_data);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_ingest_callback_frees_c_data_stream(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
        let (mut array, mut schema_ffi) = exported_counting_batch(
            batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );

        let (completed_tx, mut completed_rx) = tokio::sync::mpsc::unbounded_channel();
        let user_data = Box::into_raw(Box::new(OffsetFreeInCallbackState {
            stream,
            completed: completed_tx,
        }))
        .cast::<c_void>();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            free_stream_in_offset_callback,
            user_data,
            &mut result,
        ));
        assert!(result.success);

        let offset = tokio::time::timeout(Duration::from_secs(2), completed_rx.recv())
            .await
            .expect("the ingest callback must free its own stream without deadlock")
            .expect("callback signal");
        assert_eq!(offset, 0);
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);

        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
        Ok(())
    }
}
