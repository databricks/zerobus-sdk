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

    /// An array release that blocks until the gate sender is dropped, then
    /// counts. Runs on the FFI runtime worker that drops the batch, so a test
    /// can observe free waiting for it.
    struct GatedArrayRelease {
        inner_release: Option<unsafe extern "C" fn(*mut FFI_ArrowArray)>,
        inner_private_data: *mut c_void,
        gate: mpsc::Receiver<()>,
        entered: tokio::sync::oneshot::Sender<()>,
        releases: Arc<AtomicUsize>,
    }

    unsafe extern "C" fn gated_array_release(array: *mut FFI_ArrowArray) {
        let array = unsafe { &mut *array };
        let state = unsafe { Box::from_raw(array.private_data().cast::<GatedArrayRelease>()) };
        let _ = state.entered.send(());
        let _ = state.gate.recv();
        state.releases.fetch_add(1, Ordering::SeqCst);
        unsafe {
            array.set_release(state.inner_release);
            array.set_private_data(state.inner_private_data);
        }
        if let Some(release) = state.inner_release {
            unsafe { release(array) };
        }
    }

    fn wrap_counting_array(array: &mut FFI_ArrowArray, releases: Arc<AtomicUsize>) {
        let state = Box::new(CountingArrayRelease {
            inner_release: array.release(),
            inner_private_data: array.private_data(),
            releases,
        });
        unsafe {
            array.set_release(Some(counting_array_release));
            array.set_private_data(Box::into_raw(state).cast());
        }
    }

    fn wrap_counting_schema(schema: &mut FFI_ArrowSchema, releases: Arc<AtomicUsize>) {
        let state = Box::new(CountingSchemaRelease {
            inner_release: schema.release(),
            inner_private_data: schema.private_data(),
            releases,
        });
        unsafe {
            schema.set_release(Some(counting_schema_release));
            schema.set_private_data(Box::into_raw(state).cast());
        }
    }

    pub(crate) fn exported_counting_batch(
        batch: RecordBatch,
        array_releases: Arc<AtomicUsize>,
        schema_releases: Arc<AtomicUsize>,
    ) -> (FFI_ArrowArray, FFI_ArrowSchema) {
        let schema = batch.schema();
        let struct_array = StructArray::from(batch);
        let mut array = FFI_ArrowArray::new(&struct_array.to_data());
        wrap_counting_array(&mut array, array_releases);
        let mut schema = FFI_ArrowSchema::try_from(schema.as_ref()).unwrap();
        wrap_counting_schema(&mut schema, schema_releases);
        (array, schema)
    }

    /// An exported batch whose release callbacks count into shared counters, so
    /// a test can pin exactly when the SDK releases it.
    pub(crate) struct CountedBatch {
        array: FFI_ArrowArray,
        schema: FFI_ArrowSchema,
        array_releases: Arc<AtomicUsize>,
        schema_releases: Arc<AtomicUsize>,
    }

    impl CountedBatch {
        pub(crate) fn new(
            batch: RecordBatch,
            array_releases: Arc<AtomicUsize>,
            schema_releases: Arc<AtomicUsize>,
        ) -> Self {
            let (array, schema) = exported_counting_batch(
                batch,
                Arc::clone(&array_releases),
                Arc::clone(&schema_releases),
            );
            Self {
                array,
                schema,
                array_releases,
                schema_releases,
            }
        }

        /// Like `new`, but the struct array carries a null top-level row, which
        /// the importer must reject. Mirrors the core's
        /// `import_rejects_nullable_top_level_rows` test setup.
        pub(crate) fn unimportable(
            schema: Arc<Schema>,
            array_releases: Arc<AtomicUsize>,
            schema_releases: Arc<AtomicUsize>,
        ) -> Self {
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
            wrap_counting_array(&mut array, Arc::clone(&array_releases));
            let mut schema = FFI_ArrowSchema::try_from(schema.as_ref()).unwrap();
            wrap_counting_schema(&mut schema, Arc::clone(&schema_releases));
            Self {
                array,
                schema,
                array_releases,
                schema_releases,
            }
        }

        /// Holds the array release until the test opens the gate.
        pub(crate) fn with_gated_array_release(
            batch: RecordBatch,
            array_releases: Arc<AtomicUsize>,
            schema_releases: Arc<AtomicUsize>,
            gate: mpsc::Receiver<()>,
            entered: tokio::sync::oneshot::Sender<()>,
        ) -> Self {
            let schema = batch.schema();
            let struct_array = StructArray::from(batch);
            let mut array = FFI_ArrowArray::new(&struct_array.to_data());
            let state = Box::new(GatedArrayRelease {
                inner_release: array.release(),
                inner_private_data: array.private_data(),
                gate,
                entered,
                releases: Arc::clone(&array_releases),
            });
            unsafe {
                array.set_release(Some(gated_array_release));
                array.set_private_data(Box::into_raw(state).cast());
            }
            let mut schema = FFI_ArrowSchema::try_from(schema.as_ref()).unwrap();
            wrap_counting_schema(&mut schema, Arc::clone(&schema_releases));
            Self {
                array,
                schema,
                array_releases,
                schema_releases,
            }
        }

        pub(crate) fn array_ptr(&mut self) -> *mut CArrowArray {
            (&mut self.array as *mut FFI_ArrowArray).cast::<CArrowArray>()
        }

        pub(crate) fn schema_ptr(&mut self) -> *mut CArrowSchema {
            (&mut self.schema as *mut FFI_ArrowSchema).cast::<CArrowSchema>()
        }

        /// Whether the caller's release fields were consumed by an import.
        pub(crate) fn consumed(&self) -> (bool, bool) {
            (
                self.array.release().is_none(),
                self.schema.release().is_none(),
            )
        }

        pub(crate) fn assert_releases(&self, array: usize, schema: usize) {
            assert_eq!(self.array_releases.load(Ordering::SeqCst), array);
            assert_eq!(self.schema_releases.load(Ordering::SeqCst), schema);
        }

        pub(crate) async fn wait_for_array_release(&self, expected: usize) {
            wait_for_release_count(&self.array_releases, expected).await;
        }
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

    pub(crate) extern "C" fn free_counter(user_data: *mut c_void) {
        let counter = unsafe { Arc::from_raw(user_data as *const AtomicUsize) };
        counter.fetch_add(1, Ordering::SeqCst);
    }

    // A `-bin` header: the mock decodes the base64 wire value.
    pub(crate) fn write_bin_header(out: *mut CHeaders) {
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

    pub(crate) extern "C" fn bin_header_callback(_user_data: *mut c_void, out: *mut CHeaders) {
        write_bin_header(out);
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

    pub(crate) fn build_ffi_sdk(
        server_url: String,
        result: &mut CResult,
    ) -> Result<usize, (String, bool, bool)> {
        let endpoint = CString::new(server_url).unwrap();
        let builder = zerobus_sdk_builder_new();
        zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        zerobus_sdk_builder_disable_tls(builder);
        let sdk = zerobus_sdk_builder_build(builder, result);
        if sdk.is_null() {
            let message = take_result_error(result)
                .unwrap_or_else(|| "SDK builder returned null".to_string());
            return Err((message, result.success, result.is_retryable));
        }
        Ok(sdk as usize)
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
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: true,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };
            let sdk = build_ffi_sdk(server_url, &mut result)? as *mut _;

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
    pub(crate) async fn create_ffi_stream_with_auth(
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

    /// Like `create_ffi_stream_with`, with a `user_data` pointer and a free
    /// hook that the stream owns.
    pub(crate) async fn create_ffi_stream_with_user_data(
        server_url: String,
        schema: Arc<Schema>,
        callback: HeadersProviderCallback,
        user_data: usize,
        free_hook: extern "C" fn(*mut c_void),
        options: CArrowStreamConfigurationOptions,
    ) -> Result<(usize, usize), (String, bool, bool)> {
        tokio::task::spawn_blocking(move || {
            let mut result = CResult {
                struct_size: std::mem::size_of::<CResult>(),
                error_code: 0,
                grpc_code: -1,
                success: true,
                error_message: ptr::null_mut(),
                is_retryable: false,
            };
            let sdk = build_ffi_sdk(server_url, &mut result)? as *mut _;

            let table_name = CString::new(TABLE_NAME).unwrap();
            let schema_bytes = schema_ipc_bytes(schema.as_ref());
            let stream = zerobus_sdk_create_arrow_stream_with_headers_provider(
                sdk,
                table_name.as_ptr(),
                schema_bytes.as_ptr(),
                schema_bytes.len(),
                callback,
                user_data as *mut c_void,
                Some(free_hook),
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

    extern "C" fn free_nothing(_: *mut c_void) {}

    async fn assert_create_retries_attempts(
        recovery: bool,
        has_create_retries: bool,
        create_retries: u32,
        expected_attempts: u64,
        use_auth_create: bool,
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
        let mut options = default_arrow_options();
        options.recovery = recovery;
        options.recovery_backoff_ms = 0;
        options.has_create_retries = has_create_retries;
        options.create_retries = create_retries;

        let error = if use_auth_create {
            create_ffi_stream_with_auth(server_url, schema, empty_headers, 0, free_nothing, options)
                .await
                .expect_err("all scripted setup attempts should fail")
                .0
        } else {
            create_ffi_stream_with(server_url, schema, empty_headers, options)
                .await
                .expect_err("all scripted setup attempts should fail")
                .0
        };
        assert!(!error.is_empty());
        assert_eq!(
            mock_server.connection_count(),
            expected_attempts,
            "recovery {recovery}, has_create_retries {has_create_retries}, create_retries {create_retries}, auth {use_auth_create}"
        );
    }

    #[tokio::test]
    async fn ffi_create_retries_are_forwarded_to_arrow_builder() {
        let defaults = default_arrow_options();
        assert_create_retries_attempts(
            true,
            false,
            0,
            u64::from(defaults.recovery_retries) + 1,
            false,
        )
        .await;
        assert_create_retries_attempts(true, true, 0, 1, false).await;
        assert_create_retries_attempts(false, true, 2, 3, false).await;
        assert_create_retries_attempts(false, true, 2, 3, true).await;
    }

    #[tokio::test]
    async fn temporary_headers_errors_use_arrow_first_open_retry_budget() {
        struct Counts {
            calls: AtomicUsize,
            frees: AtomicUsize,
        }
        extern "C" fn temporary_error(user_data: *mut c_void, out: *mut CHeaders) {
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
                    struct_size: std::mem::size_of::<CResult>(),
                    success: true,
                    error_message: ptr::null_mut(),
                    is_retryable: false,
                    error_code: 0,
                    grpc_code: -1,
                };
                let sdk = zerobus_sdk_builder_build(builder, &mut result);
                assert!(!sdk.is_null());
                let table = CString::new(TABLE_NAME).unwrap();
                let mut options = default_arrow_options();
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
    use std::ffi::{c_void, CStr};
    use std::ptr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{mpsc, Arc, Condvar, Mutex};
    use std::time::Duration;

    use databricks_zerobus_ingest_sdk::internal::{
        arrow_admission_ticket, arrow_admission_ticket_timed, arrow_stream_has_ingested_c_data,
        close_arrow_stream_ordered, flush_arrow_stream_ordered,
    };
    use databricks_zerobus_ingest_sdk::{
        ArrowStreamConfigurationOptions, NoTlsConfig, ZerobusArrowStream, ZerobusSdk,
    };
    use tonic::Status;
    use zerobus_ffi::{
        zerobus_arrow_free_batch_array, zerobus_arrow_stream_close_async,
        zerobus_arrow_stream_flush_async, zerobus_arrow_stream_free,
        zerobus_arrow_stream_get_unacked_batches_async, zerobus_arrow_stream_ingest_batch_async,
        zerobus_arrow_stream_ingest_c_data_async, zerobus_arrow_stream_is_closed,
        zerobus_arrow_stream_wait_for_offset_async, zerobus_free_error_message,
        zerobus_sdk_create_arrow_stream_with_auth_async, zerobus_sdk_free,
        zerobus_sdk_recreate_arrow_stream, zerobus_sdk_recreate_arrow_stream_async,
        zerobus_sdk_recreate_arrow_stream_with_copy,
        zerobus_sdk_recreate_arrow_stream_with_copy_async, CArrowBatchArray, CArrowStream, CResult,
        CStreamAuth, CStreamAuthKind, ZEROBUS_ERROR_INVALID_ARGUMENT,
        ZEROBUS_ERROR_INVALID_POINTER, ZEROBUS_ERROR_INVALID_STATE, ZEROBUS_ERROR_NONE,
        ZEROBUS_ERROR_STREAM_CLOSED,
    };

    use super::ffi_c_data_lifetime_tests::{
        batch_ipc_bytes, bin_header_callback, build_ffi_sdk, close_ffi_stream, create_ffi_stream,
        create_ffi_stream_with, create_ffi_stream_with_user_data, default_arrow_options,
        empty_headers, exported_counting_batch, flush_ffi_stream, free_counter, free_ffi_handles,
        ingest_ffi_batch, ingest_ffi_ipc_batch, schema_ipc_bytes, wait_for_release_count,
        CountedBatch, TestBarrierGuard,
    };
    use super::{
        create_test_arrow_schema, create_test_record_batch, start_mock_flight_server,
        MockFlightResponse, RecordBatch, TABLE_NAME,
    };
    use crate::scripted::MockFlightServer;

    /// The `grpc_code` value of the standard `InvalidArgument` status.
    const GRPC_CODE_INVALID_ARGUMENT: i32 = 3;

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
        Stream(usize),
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

    /// Counts and copies Arrow async completion outcomes. Lives in a boxed
    /// `user_data`; callbacks run on SDK runtime threads, so everything it
    /// touches is thread-safe. Each pending callback gets its own recorder.
    struct AsyncOutcomeRecorder {
        calls: Arc<AtomicUsize>,
        sender: tokio::sync::mpsc::UnboundedSender<ArrowAsyncOutcome>,
    }

    /// A test's handle on one pending callback: the count, the boxed
    /// `user_data` (freed on drop, after the last callback), and the outcomes.
    struct Recorder {
        calls: Arc<AtomicUsize>,
        user_data: *mut c_void,
        receiver: tokio::sync::mpsc::UnboundedReceiver<ArrowAsyncOutcome>,
    }

    impl Recorder {
        fn new() -> Self {
            let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
            let calls = Arc::new(AtomicUsize::new(0));
            let user_data = Box::into_raw(Box::new(AsyncOutcomeRecorder {
                calls: Arc::clone(&calls),
                sender,
            }));
            Self {
                calls,
                user_data: user_data.cast(),
                receiver,
            }
        }
    }

    impl Drop for Recorder {
        fn drop(&mut self) {
            if std::thread::panicking() {
                // A pending FFI callback may still use this pointer.
                return;
            }
            // Each callback re-boxes the pointer and hands ownership back, so
            // this drop is the only one.
            drop(unsafe { Box::from_raw(self.user_data as *mut AsyncOutcomeRecorder) });
        }
    }

    fn copy_outcome(
        value: ArrowAsyncValue,
        result: &CResult,
        sender: &tokio::sync::mpsc::UnboundedSender<ArrowAsyncOutcome>,
    ) {
        let _ = sender.send(ArrowAsyncOutcome {
            value,
            success: result.success,
            error_code: result.error_code,
            grpc_code: result.grpc_code,
            is_retryable: result.is_retryable,
        });
    }

    extern "C" fn record_arrow_offset_outcome(
        offset: i64,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        let recorder = unsafe { Box::from_raw(user_data as *mut AsyncOutcomeRecorder) };
        recorder.calls.fetch_add(1, Ordering::SeqCst);
        let sender = recorder.sender.clone();
        // Ownership returns to the caller for the next callback.
        std::mem::forget(recorder);
        copy_outcome(
            ArrowAsyncValue::Offset(offset),
            unsafe { &*result },
            &sender,
        );
    }

    extern "C" fn record_arrow_bool_outcome(
        value: bool,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        let recorder = unsafe { Box::from_raw(user_data as *mut AsyncOutcomeRecorder) };
        recorder.calls.fetch_add(1, Ordering::SeqCst);
        let sender = recorder.sender.clone();
        // Ownership returns to the caller for the next callback.
        std::mem::forget(recorder);
        copy_outcome(ArrowAsyncValue::Bool(value), unsafe { &*result }, &sender);
    }

    extern "C" fn record_arrow_create_outcome(
        stream: *mut CArrowStream,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        let recorder = unsafe { Box::from_raw(user_data as *mut AsyncOutcomeRecorder) };
        recorder.calls.fetch_add(1, Ordering::SeqCst);
        let sender = recorder.sender.clone();
        // Ownership returns to the caller for the next callback.
        std::mem::forget(recorder);
        copy_outcome(
            ArrowAsyncValue::Stream(stream as usize),
            unsafe { &*result },
            &sender,
        );
    }

    async fn next_outcome(
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ArrowAsyncOutcome>,
    ) -> ArrowAsyncOutcome {
        tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .expect("async callback did not run before timeout")
            .expect("async outcome channel closed")
    }

    /// Waits for the next outcome and asserts the pinned value, success and
    /// error code.
    async fn expect_once(
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ArrowAsyncOutcome>,
        value: ArrowAsyncValue,
        success: bool,
        error_code: i32,
    ) -> ArrowAsyncOutcome {
        let outcome = next_outcome(receiver).await;
        assert_eq!(outcome.value, value);
        assert_eq!(outcome.success, success);
        assert_eq!(outcome.error_code, error_code);
        outcome
    }

    /// The callback reports the offset with
    /// `ERROR_NONE`.
    async fn expect_offset_ok(
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ArrowAsyncOutcome>,
        offset: i64,
    ) -> ArrowAsyncOutcome {
        expect_once(
            receiver,
            ArrowAsyncValue::Offset(offset),
            true,
            ZEROBUS_ERROR_NONE,
        )
        .await
    }

    async fn expect_bool_ok(
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ArrowAsyncOutcome>,
        value: bool,
    ) -> ArrowAsyncOutcome {
        expect_once(
            receiver,
            ArrowAsyncValue::Bool(value),
            true,
            ZEROBUS_ERROR_NONE,
        )
        .await
    }

    /// Failed ingests report offset -1.
    async fn expect_offset_err(
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ArrowAsyncOutcome>,
        error_code: i32,
    ) -> ArrowAsyncOutcome {
        expect_once(receiver, ArrowAsyncValue::Offset(-1), false, error_code).await
    }

    async fn expect_bool_err(
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ArrowAsyncOutcome>,
        error_code: i32,
    ) -> ArrowAsyncOutcome {
        expect_once(receiver, ArrowAsyncValue::Bool(false), false, error_code).await
    }

    // The settle only catches a duplicate or unrequested callback; no test
    // correctness depends on the wait itself.
    async fn assert_callback_count(calls: &AtomicUsize, expected: usize, label: &str) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            expected,
            "{label} callback count"
        );
    }

    /// Recorded scheduling helpers: each creates the [`Recorder`], schedules
    /// the op with the recording callback and the sentinel result, asserts the
    /// call reported success with `ERROR_NONE`, and returns the recorder.
    fn assert_scheduled(result: &CResult) {
        assert!(
            result.success,
            "scheduling must write success over the sentinel"
        );
        assert_eq!(result.error_code, ZEROBUS_ERROR_NONE);
    }

    fn schedule_ingest_ipc_recorded(stream: usize, ipc: &[u8]) -> Recorder {
        let recorder = Recorder::new();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            ipc.as_ptr(),
            ipc.len(),
            Some(record_arrow_offset_outcome),
            recorder.user_data,
            &mut result,
        ));
        assert_scheduled(&result);
        recorder
    }

    fn schedule_ingest_c_data_recorded(stream: usize, batch: &mut CountedBatch) -> Recorder {
        let recorder = Recorder::new();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            batch.array_ptr(),
            batch.schema_ptr(),
            Some(record_arrow_offset_outcome),
            recorder.user_data,
            &mut result,
        ));
        assert_scheduled(&result);
        recorder
    }

    fn schedule_wait_recorded(stream: usize, offset: i64) -> Recorder {
        let recorder = Recorder::new();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_wait_for_offset_async(
            stream as *mut _,
            offset,
            Some(record_arrow_bool_outcome),
            recorder.user_data,
            &mut result,
        ));
        assert_scheduled(&result);
        recorder
    }

    fn schedule_flush_recorded(stream: usize) -> Recorder {
        let recorder = Recorder::new();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_flush_async(
            stream as *mut _,
            Some(record_arrow_bool_outcome),
            recorder.user_data,
            &mut result,
        ));
        assert_scheduled(&result);
        recorder
    }

    fn schedule_close_recorded(stream: usize) -> Recorder {
        let recorder = Recorder::new();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_close_async(
            stream as *mut _,
            Some(record_arrow_bool_outcome),
            recorder.user_data,
            &mut result,
        ));
        assert_scheduled(&result);
        recorder
    }

    /// Runs `zerobus_arrow_stream_free` on its own thread and reports
    /// completion, so a hanging free fails a bounded wait instead of blocking
    /// the test runtime.
    fn free_stream_on_thread(stream: usize) -> tokio::sync::mpsc::UnboundedReceiver<()> {
        let (free_done_tx, free_done_rx) = tokio::sync::mpsc::unbounded_channel();
        drop(std::thread::spawn(move || {
            zerobus_arrow_stream_free(stream as *mut _);
            let _ = free_done_tx.send(());
        }));
        free_done_rx
    }

    /// The 20 s limit is a hang watchdog, not a latency bound.
    async fn wait_free(free_done: &mut tokio::sync::mpsc::UnboundedReceiver<()>, message: &str) {
        tokio::time::timeout(Duration::from_secs(20), free_done.recv())
            .await
            .expect(message)
            .expect("free thread panicked before signaling");
    }

    async fn free_sdk(sdk: usize) {
        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("sdk free task panicked");
    }

    /// A stream with an IPC batch queued, whose request body parks before the
    /// batch poll until the returned guard is released. This mirrors the
    /// opaque-handle cast in arrow.rs and must change with it.
    async fn ingest_and_hold(
        stream: usize,
        ipc: Vec<u8>,
    ) -> Result<TestBarrierGuard, Box<dyn std::error::Error>> {
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
        let (reached, proceed) = stream_ref
            .arm_request_body_before_batch_poll_barrier()
            .await;
        assert_eq!(ingest_ffi_ipc_batch(stream, ipc).await?, 0);
        tokio::time::timeout(Duration::from_secs(5), reached.notified())
            .await
            .expect("request body must park before consuming the queued batch");
        Ok(TestBarrierGuard(Some(proceed)))
    }

    /// A mock server plus a live IPC-mode stream and its schema.
    async fn async_ipc_stream() -> Result<
        (MockFlightServer, usize, usize, Arc<arrow_schema::Schema>),
        Box<dyn std::error::Error>,
    > {
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        Ok((mock_server, sdk, stream, schema))
    }

    fn take_arrow_error_message(result: &mut CResult) -> Option<String> {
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

    async fn recreate_sync(sdk: usize, source: usize) -> (usize, bool, bool, i32, Option<String>) {
        tokio::task::spawn_blocking(move || {
            let mut result = async_scheduling_result();
            let stream =
                zerobus_sdk_recreate_arrow_stream(sdk as *mut _, source as *mut _, &mut result);
            let message = take_arrow_error_message(&mut result);
            (
                stream as usize,
                result.success,
                result.is_retryable,
                result.error_code,
                message,
            )
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn ffi_arrow_recreate_uses_saved_first_open_retries_sync_and_async(
    ) -> Result<(), Box<dyn std::error::Error>> {
        for asynchronous in [false, true] {
            for retries in [0_u32, 2] {
                let (server, url) = start_mock_flight_server().await?;
                let mut options = default_arrow_options();
                options.recovery = false;
                options.recovery_backoff_ms = 0;
                options.has_create_retries = true;
                options.create_retries = retries;
                let (sdk, source) =
                    create_ffi_stream_with(url, create_test_arrow_schema(), empty_headers, options)
                        .await
                        .map_err(|e| e.0)?;
                close_ffi_stream(source).await?;
                let before = server.connection_count();
                server
                    .inject_responses(
                        TABLE_NAME,
                        (0..4)
                            .map(|_| MockFlightResponse::FailSetup {
                                status: Status::unavailable("refused recreate"),
                            })
                            .collect(),
                    )
                    .await;
                if asynchronous {
                    let mut recorder = Recorder::new();
                    let mut result = async_scheduling_result();
                    assert!(zerobus_sdk_recreate_arrow_stream_async(
                        sdk as *mut _,
                        source as *mut _,
                        Some(record_arrow_create_outcome),
                        recorder.user_data,
                        &mut result,
                    ));
                    assert_scheduled(&result);
                    let outcome = next_outcome(&mut recorder.receiver).await;
                    assert_eq!(outcome.value, ArrowAsyncValue::Stream(0));
                    assert!(!outcome.success && outcome.is_retryable);
                    assert_eq!(recorder.calls.load(Ordering::SeqCst), 1);
                } else {
                    let (stream, success, retryable, _, _) = recreate_sync(sdk, source).await;
                    assert_eq!(stream, 0);
                    assert!(!success && retryable);
                }
                assert_eq!(
                    server.connection_count() - before,
                    u64::from(retries) + 1,
                    "async={asynchronous}, retries={retries}"
                );
                free_ffi_handles(sdk, source).await;
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn ffi_recreate_rejects_c_data_source_and_open_sync_source(
    ) -> Result<(), Box<dyn std::error::Error>> {
        const ERROR_MESSAGE: &str =
            "Invalid argument: Cannot recreate an Arrow stream that imported C Data; use zerobus_sdk_recreate_arrow_stream_with_copy or zerobus_sdk_recreate_arrow_stream_with_copy_async.";

        let (server, url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(url, Arc::clone(&schema)).await?;
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
        let (array, schema) = exported_counting_batch(
            batch,
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        ingest_ffi_batch(stream, array, schema).await?;
        flush_ffi_stream(stream).await?;
        wait_for_release_count(array_releases.as_ref(), 1).await;

        let mut copy_recorder = None;
        for closed in [false, true] {
            if closed {
                close_ffi_stream(stream).await?;
            }
            let before = (
                server.get_do_put_times().await.len(),
                array_releases.load(Ordering::SeqCst),
                schema_releases.load(Ordering::SeqCst),
            );
            if !closed {
                let (new_stream, success, code) = tokio::task::spawn_blocking(move || {
                    let mut result = async_scheduling_result();
                    let new_stream = zerobus_sdk_recreate_arrow_stream_with_copy(
                        sdk as *mut _,
                        stream as *mut _,
                        &mut result,
                    );
                    let code = result.error_code;
                    let success = result.success;
                    take_arrow_error_message(&mut result);
                    (new_stream as usize, success, code)
                })
                .await?;
                assert_eq!(
                    (new_stream, success, code),
                    (0, false, ZEROBUS_ERROR_INVALID_STATE)
                );

                let mut recorder = Recorder::new();
                let mut result = async_scheduling_result();
                assert!(zerobus_sdk_recreate_arrow_stream_with_copy_async(
                    sdk as *mut _,
                    stream as *mut _,
                    Some(record_arrow_create_outcome),
                    recorder.user_data,
                    &mut result,
                ));
                assert_scheduled(&result);
                let outcome = expect_once(
                    &mut recorder.receiver,
                    ArrowAsyncValue::Stream(0),
                    false,
                    ZEROBUS_ERROR_INVALID_STATE,
                )
                .await;
                assert!(!outcome.is_retryable);
                assert_eq!(recorder.calls.load(Ordering::SeqCst), 1);
                copy_recorder = Some(recorder);
            }
            let sync_result = recreate_sync(sdk, stream).await;
            assert_eq!(
                (sync_result.0, sync_result.1, sync_result.2),
                (0, false, false)
            );
            if closed {
                assert_eq!(sync_result.3, ZEROBUS_ERROR_INVALID_ARGUMENT);
                assert_eq!(sync_result.4.as_deref(), Some(ERROR_MESSAGE));
            } else {
                assert_eq!(sync_result.3, ZEROBUS_ERROR_INVALID_STATE);
            }

            let recorder = Recorder::new();
            let mut result = async_scheduling_result();
            assert!(!zerobus_sdk_recreate_arrow_stream_async(
                sdk as *mut _,
                stream as *mut _,
                Some(record_arrow_create_outcome),
                recorder.user_data,
                &mut result
            ));
            assert_eq!(
                (result.success, result.is_retryable, result.error_code),
                (false, false, ZEROBUS_ERROR_INVALID_ARGUMENT)
            );
            assert_eq!(
                take_arrow_error_message(&mut result).as_deref(),
                Some(ERROR_MESSAGE)
            );
            assert_callback_count(&recorder.calls, 0, "recreate").await;

            assert_eq!(
                before,
                (
                    server.get_do_put_times().await.len(),
                    array_releases.load(Ordering::SeqCst),
                    schema_releases.load(Ordering::SeqCst)
                )
            );
        }
        let mut free_done = free_stream_on_thread(stream);
        wait_free(
            &mut free_done,
            "source free must release the recreate guard",
        )
        .await;
        let mut recorder = copy_recorder.expect("open-source callback must be tested");
        assert_eq!(recorder.calls.load(Ordering::SeqCst), 1);
        assert!(recorder.receiver.try_recv().is_err());
        free_sdk(sdk).await;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_recreate_with_copy_replays_c_data_sync_async_and_ipc(
    ) -> Result<(), Box<dyn std::error::Error>> {
        for (use_c_data, asynchronous) in
            [(true, false), (true, true), (false, false), (false, true)]
        {
            let (server, url) = start_mock_flight_server().await?;
            server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockFlightResponse::BatchAck {
                            ack_up_to_offset: 0,
                            delay_ms: 0,
                            ack_up_to_records: 1,
                        },
                        MockFlightResponse::Error {
                            status: Status::invalid_argument("terminal recreate copy test failure"),
                            delay_ms: 0,
                        },
                    ],
                )
                .await;
            let schema = create_test_arrow_schema();
            let mut options = default_arrow_options();
            options.recovery = false;
            let (sdk, source) =
                create_ffi_stream_with(url, Arc::clone(&schema), empty_headers, options)
                    .await
                    .map_err(|e| e.0)?;

            let first =
                create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("acknowledged")]);
            if use_c_data {
                let (array, schema_ffi) = exported_counting_batch(
                    first,
                    Arc::new(AtomicUsize::new(0)),
                    Arc::new(AtomicUsize::new(0)),
                );
                assert_eq!(ingest_ffi_batch(source, array, schema_ffi).await?, 0);
            } else {
                ingest_ffi_ipc_batch(source, batch_ipc_bytes(&first)).await?;
            }
            flush_ffi_stream(source).await?;

            let unacked = create_test_record_batch(
                Arc::clone(&schema),
                vec![2],
                vec![Some("unacknowledged")],
            );
            let unacked_releases = Arc::new(AtomicUsize::new(0));
            let unacked_schema_releases = Arc::new(AtomicUsize::new(0));
            if use_c_data {
                let (array, schema_ffi) = exported_counting_batch(
                    unacked,
                    Arc::clone(&unacked_releases),
                    Arc::clone(&unacked_schema_releases),
                );
                assert_eq!(ingest_ffi_batch(source, array, schema_ffi).await?, 1);
            } else {
                ingest_ffi_ipc_batch(source, batch_ipc_bytes(&unacked)).await?;
            }
            assert!(flush_ffi_stream(source).await.is_err());
            assert!(close_ffi_stream(source).await.is_err());

            // Freeze the mock's delayed ACK until after the foreign source is freed.
            server
                .inject_responses(
                    TABLE_NAME,
                    vec![MockFlightResponse::BatchAck {
                        ack_up_to_offset: 0,
                        delay_ms: 3_600_000,
                        ack_up_to_records: 1,
                    }],
                )
                .await;
            let ack_armed = server.delayed_ack_armed();
            tokio::time::pause();
            let recreated = crate::utils::run_with_paused_time_watchdog_timeout(
                async {
                    let recreated = if asynchronous {
                        let mut recorder = Recorder::new();
                        let mut result = async_scheduling_result();
                        assert!(zerobus_sdk_recreate_arrow_stream_with_copy_async(
                            sdk as *mut _,
                            source as *mut _,
                            Some(record_arrow_create_outcome),
                            recorder.user_data,
                            &mut result,
                        ));
                        assert_scheduled(&result);

                        // Free may start as soon as scheduling returns. The recreate
                        // task retains the source until its IPC copy is complete.
                        free_stream_on_thread(source)
                            .recv()
                            .await
                            .expect("source free thread failed");

                        let outcome = recorder
                            .receiver
                            .recv()
                            .await
                            .expect("recreate callback did not send an outcome");
                        assert_eq!(recorder.calls.load(Ordering::SeqCst), 1);
                        assert!(outcome.success && !outcome.is_retryable);
                        assert_eq!(outcome.error_code, ZEROBUS_ERROR_NONE);
                        let ArrowAsyncValue::Stream(stream) = outcome.value else {
                            panic!("expected recreated stream")
                        };
                        stream
                    } else {
                        let (stream, success, retryable, code, message) =
                            tokio::task::spawn_blocking(move || {
                                let mut result = async_scheduling_result();
                                let stream = zerobus_sdk_recreate_arrow_stream_with_copy(
                                    sdk as *mut _,
                                    source as *mut _,
                                    &mut result,
                                );
                                let message = take_arrow_error_message(&mut result);
                                (
                                    stream as usize,
                                    result.success,
                                    result.is_retryable,
                                    result.error_code,
                                    message,
                                )
                            })
                            .await?;
                        assert!(success, "{message:?}");
                        assert!(!retryable);
                        assert_eq!(code, ZEROBUS_ERROR_NONE);
                        assert_ne!(stream, 0);
                        free_stream_on_thread(source)
                            .recv()
                            .await
                            .expect("source free thread failed");
                        stream
                    };

                    ack_armed.notified().await;
                    if use_c_data {
                        assert_eq!(
                            unacked_releases.load(Ordering::SeqCst),
                            1,
                            "free must release the source while the replacement awaits its ACK"
                        );
                        assert_eq!(unacked_schema_releases.load(Ordering::SeqCst), 1);
                    }
                    tokio::time::advance(Duration::from_secs(3600)).await;
                    Ok::<_, Box<dyn std::error::Error>>(recreated)
                },
                Duration::from_secs(20),
            )
            .await?;
            tokio::time::resume();
            flush_ffi_stream(recreated).await?;
            let received: Vec<_> = server
                .get_decoded_utf8_columns()
                .await
                .into_iter()
                .flatten()
                .flatten()
                .collect();
            assert_eq!(
                received
                    .iter()
                    .filter(|value| *value == "acknowledged")
                    .count(),
                1,
                "source should deliver the acknowledged batch once"
            );
            assert_eq!(
                received
                    .iter()
                    .filter(|value| *value == "unacknowledged")
                    .count(),
                2,
                "source and recreate should deliver the unacknowledged batch"
            );
            close_ffi_stream(recreated).await?;
            free_ffi_handles(sdk, recreated).await;
        }
        Ok(())
    }

    struct RecreateHeaderGate {
        calls: AtomicUsize,
        reached: mpsc::SyncSender<()>,
        released: (Mutex<bool>, Condvar),
    }

    impl RecreateHeaderGate {
        fn release(&self) {
            let (released, ready) = &self.released;
            *released.lock().unwrap() = true;
            ready.notify_one();
        }
    }

    struct RecreateHeaderGateGuard(Arc<RecreateHeaderGate>);

    impl Drop for RecreateHeaderGateGuard {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    extern "C" fn gated_recreate_headers(user_data: *mut c_void, out: *mut zerobus_ffi::CHeaders) {
        let gate = unsafe { &*(user_data as *const RecreateHeaderGate) };
        if gate.calls.fetch_add(1, Ordering::SeqCst) == 1 {
            let _ = gate.reached.send(());
            let (released, ready) = &gate.released;
            let mut released = released.lock().unwrap();
            while !*released {
                released = ready.wait(released).unwrap();
            }
        }
        empty_headers(user_data, out);
    }

    extern "C" fn free_recreate_header_gate(user_data: *mut c_void) {
        drop(unsafe { Arc::from_raw(user_data as *const RecreateHeaderGate) });
    }

    #[tokio::test]
    async fn ffi_async_copy_source_free_finishes_before_recreate_auth(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: Status::invalid_argument("source failure"),
                    delay_ms: 0,
                }],
            )
            .await;
        let schema = create_test_arrow_schema();
        let (reached, reached_rx) = mpsc::sync_channel(1);
        let gate = Arc::new(RecreateHeaderGate {
            calls: AtomicUsize::new(0),
            reached,
            released: (Mutex::new(false), Condvar::new()),
        });
        let _gate_guard = RecreateHeaderGateGuard(Arc::clone(&gate));
        let mut options = default_arrow_options();
        options.recovery = false;
        let (sdk, source) = create_ffi_stream_with_user_data(
            url,
            Arc::clone(&schema),
            gated_recreate_headers,
            Arc::into_raw(Arc::clone(&gate)) as usize,
            free_recreate_header_gate,
            options,
        )
        .await
        .map_err(|error| error.0)?;
        let releases = Arc::new(AtomicUsize::new(0));
        let batch = create_test_record_batch(schema, vec![1], vec![Some("replayed")]);
        let (array, ffi_schema) =
            exported_counting_batch(batch, Arc::clone(&releases), Arc::new(AtomicUsize::new(0)));
        ingest_ffi_batch(source, array, ffi_schema).await?;
        assert!(flush_ffi_stream(source).await.is_err());
        assert!(close_ffi_stream(source).await.is_err());

        let mut recorder = Recorder::new();
        let mut result = async_scheduling_result();
        assert!(zerobus_sdk_recreate_arrow_stream_with_copy_async(
            sdk as *mut _,
            source as *mut _,
            Some(record_arrow_create_outcome),
            recorder.user_data,
            &mut result,
        ));
        assert_scheduled(&result);
        tokio::task::spawn_blocking(move || reached_rx.recv_timeout(Duration::from_secs(5)))
            .await??;
        let mut free_done = free_stream_on_thread(source);
        wait_free(
            &mut free_done,
            "source free must not wait for recreate auth",
        )
        .await;
        assert_eq!(releases.load(Ordering::SeqCst), 1);
        assert_eq!(recorder.calls.load(Ordering::SeqCst), 0);
        gate.release();
        let outcome = next_outcome(&mut recorder.receiver).await;
        assert!(outcome.success && !outcome.is_retryable);
        let ArrowAsyncValue::Stream(recreated) = outcome.value else {
            panic!("expected recreated stream")
        };
        assert_ne!(recreated, 0);
        flush_ffi_stream(recreated).await?;
        close_ffi_stream(recreated).await?;
        free_ffi_handles(sdk, recreated).await;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_recreate_returns_stream_after_sdk_free_and_replays(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, url) = start_mock_flight_server().await?;
        server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: Status::invalid_argument("replay source failure"),
                    delay_ms: 0,
                }],
            )
            .await;
        let schema = create_test_arrow_schema();
        let (reached, reached_rx) = mpsc::sync_channel(1);
        let gate = Arc::new(RecreateHeaderGate {
            calls: AtomicUsize::new(0),
            reached,
            released: (Mutex::new(false), Condvar::new()),
        });
        let _gate_guard = RecreateHeaderGateGuard(Arc::clone(&gate));
        let mut options = default_arrow_options();
        options.recovery = false;
        let (sdk, source) = create_ffi_stream_with_user_data(
            url,
            Arc::clone(&schema),
            gated_recreate_headers,
            Arc::into_raw(Arc::clone(&gate)) as usize,
            free_recreate_header_gate,
            options,
        )
        .await
        .map_err(|error| error.0)?;

        let batch = create_test_record_batch(schema, vec![1], vec![Some("replayed")]);
        ingest_ffi_ipc_batch(source, batch_ipc_bytes(&batch)).await?;
        assert!(flush_ffi_stream(source).await.is_err());
        assert!(close_ffi_stream(source).await.is_err());

        let mut recorder = Recorder::new();
        let mut result = async_scheduling_result();
        assert!(zerobus_sdk_recreate_arrow_stream_async(
            sdk as *mut _,
            source as *mut _,
            Some(record_arrow_create_outcome),
            recorder.user_data,
            &mut result
        ));
        assert_scheduled(&result);
        tokio::task::spawn_blocking(move || {
            reached_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("recreate auth callback did not block before SDK free");
        })
        .await
        .expect("recreate auth callback wait failed");
        tokio::task::spawn_blocking(move || zerobus_sdk_free(sdk as *mut _))
            .await
            .expect("SDK free task failed");
        gate.release();

        let outcome = next_outcome(&mut recorder.receiver).await;
        assert!(outcome.success && !outcome.is_retryable);
        assert_eq!(outcome.error_code, ZEROBUS_ERROR_NONE);
        let ArrowAsyncValue::Stream(recreated) = outcome.value else {
            panic!("expected recreated stream")
        };
        flush_ffi_stream(recreated).await?;
        assert_eq!(server.get_do_put_times().await.len(), 2);
        let values: Vec<_> = server
            .get_decoded_utf8_columns()
            .await
            .into_iter()
            .flatten()
            .flatten()
            .collect();
        assert_eq!(
            values.iter().filter(|value| *value == "replayed").count(),
            2
        );

        close_ffi_stream(recreated).await?;
        tokio::task::spawn_blocking(move || {
            zerobus_arrow_stream_free(source as *mut _);
            zerobus_arrow_stream_free(recreated as *mut _);
        })
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_recreate_replays_unacked_ipc_and_user_data_outlives_source(
    ) -> Result<(), Box<dyn std::error::Error>> {
        // Both runs free the source before flushing the new stream. The
        // source's user_data must outlive that free.
        for asynchronous in [false, true] {
            let (server, url) = start_mock_flight_server().await?;
            server
                .inject_responses(
                    TABLE_NAME,
                    vec![
                        MockFlightResponse::BatchAck {
                            ack_up_to_offset: 0,
                            delay_ms: 0,
                            ack_up_to_records: 1,
                        },
                        MockFlightResponse::Error {
                            status: Status::invalid_argument("invalid batch"),
                            delay_ms: 0,
                        },
                    ],
                )
                .await;
            let schema = create_test_arrow_schema();
            let frees = Arc::new(AtomicUsize::new(0));
            let mut options = default_arrow_options();
            options.recovery = false;
            let (sdk, source) = create_ffi_stream_with_user_data(
                url,
                Arc::clone(&schema),
                bin_header_callback,
                Arc::into_raw(Arc::clone(&frees)) as usize,
                free_counter,
                options,
            )
            .await
            .map_err(|e| e.0)?;
            let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
            ingest_ffi_ipc_batch(source, batch_ipc_bytes(&batch)).await?;
            flush_ffi_stream(source).await?;
            if asynchronous {
                let mut recorder = Recorder::new();
                let mut result = async_scheduling_result();
                assert!(zerobus_sdk_recreate_arrow_stream_async(
                    sdk as *mut _,
                    source as *mut _,
                    Some(record_arrow_create_outcome),
                    recorder.user_data,
                    &mut result
                ));
                assert_scheduled(&result);
                let outcome = next_outcome(&mut recorder.receiver).await;
                assert_eq!(
                    (
                        outcome.value,
                        outcome.success,
                        outcome.is_retryable,
                        outcome.error_code
                    ),
                    (
                        ArrowAsyncValue::Stream(0),
                        false,
                        false,
                        ZEROBUS_ERROR_INVALID_STATE
                    )
                );
                assert_callback_count(&recorder.calls, 1, "open recreate").await;
            } else {
                let (stream, success, is_retryable, error_code, _) =
                    recreate_sync(sdk, source).await;
                assert_eq!(
                    (stream, success, is_retryable, error_code),
                    (0, false, false, ZEROBUS_ERROR_INVALID_STATE)
                );
            }
            let batch = create_test_record_batch(schema, vec![2], vec![Some("b")]);
            ingest_ffi_ipc_batch(source, batch_ipc_bytes(&batch)).await?;
            assert!(flush_ffi_stream(source).await.is_err());
            assert!(close_ffi_stream(source).await.is_err());
            let before = server.get_do_put_times().await.len();
            // No second script: the mock index persists per table, so past the
            // scripted BatchAck/Error entries the replay connection auto-acks.
            let stream = if asynchronous {
                let mut recorder = Recorder::new();
                let mut result = async_scheduling_result();
                assert!(zerobus_sdk_recreate_arrow_stream_async(
                    sdk as *mut _,
                    source as *mut _,
                    Some(record_arrow_create_outcome),
                    recorder.user_data,
                    &mut result
                ));
                assert_scheduled(&result);
                let outcome = next_outcome(&mut recorder.receiver).await;
                assert!(outcome.success && !outcome.is_retryable);
                assert_eq!(outcome.error_code, ZEROBUS_ERROR_NONE);
                assert_callback_count(&recorder.calls, 1, "recreate").await;
                let ArrowAsyncValue::Stream(stream) = outcome.value else {
                    panic!("expected stream")
                };
                tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(source as *mut _))
                    .await?;
                stream
            } else {
                let (stream, success, _, code, _) = recreate_sync(sdk, source).await;
                assert!(success);
                assert_eq!(code, ZEROBUS_ERROR_NONE);
                assert!(zerobus_arrow_stream_is_closed(source as *mut _));
                tokio::task::spawn_blocking(move || zerobus_arrow_stream_free(source as *mut _))
                    .await?;
                stream
            };
            assert_ne!(stream, 0);
            flush_ffi_stream(stream).await?;
            assert_eq!(server.get_do_put_times().await.len(), before + 1);
            let values: Vec<_> = server
                .get_decoded_utf8_columns()
                .await
                .into_iter()
                .flatten()
                .flatten()
                .collect();
            assert_eq!(values.iter().filter(|v| *v == "a").count(), 1);
            assert_eq!(values.iter().filter(|v| *v == "b").count(), 2);
            assert_eq!(
                server.get_test_bin_headers().await.last(),
                Some(&Some(b"\0\xff\r\n".to_vec()))
            );
            assert_eq!(frees.load(Ordering::SeqCst), 0);
            close_ffi_stream(stream).await?;
            free_ffi_handles(sdk, stream).await;
            wait_for_release_count(&frees, 1).await;
        }
        Ok(())
    }

    // These ordering tests use one outer watchdog rather than a deadline for
    // each callback. Loaded runners may pause between any two operations.
    async fn expect_ordered(recorder: &mut Recorder, value: ArrowAsyncValue, code: i32) {
        let outcome = recorder
            .receiver
            .recv()
            .await
            .expect("callback channel closed");
        assert_eq!(outcome.value, value);
        assert_eq!(outcome.success, code == ZEROBUS_ERROR_NONE);
        assert_eq!(outcome.error_code, code);
    }

    /// Paused test time. The mock runs on the test runtime, so its held ack waits for
    /// `tokio::time::advance`. The FFI runtime keeps real time and its timers are not
    /// paused. The hold length only sets the advance target.
    const ORDER_ACK_HOLD_MS: u64 = 60_000;

    #[tokio::test]
    async fn ffi_async_submissions_keep_order_and_flush() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::utils::run_with_paused_time_watchdog_timeout(
            async {
                // One batch in flight at a time. Batch 0 acks at once, batch 1's ack
                // is held, and the rest ack as each arrives.
                let (server, server_url) = start_mock_flight_server().await?;
                let mut responses = vec![
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                        ack_up_to_records: 1,
                    },
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 1,
                        delay_ms: ORDER_ACK_HOLD_MS,
                        ack_up_to_records: 2,
                    },
                ];
                responses.extend((2..64).map(|offset: i64| MockFlightResponse::BatchAck {
                    ack_up_to_offset: offset,
                    delay_ms: 0,
                    ack_up_to_records: offset as u64 + 1,
                }));
                server.inject_responses(TABLE_NAME, responses).await;
                let schema = create_test_arrow_schema();
                let mut options = default_arrow_options();
                options.max_inflight_batches = 1;
                let (sdk, stream) =
                    create_ffi_stream_with(server_url, Arc::clone(&schema), empty_headers, options)
                        .await
                        .map_err(|(message, _, _)| message)?;
                // Pause after startup. The mock's batch 1 ack now waits for `advance`.
                tokio::time::pause();
                let delayed_ack_armed = server.delayed_ack_armed();
                let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
                let (reached, proceed) = stream_ref.arm_ingest_admission_barrier().await;
                let mut admission_gate = TestBarrierGuard(Some(proceed));
                let (body_reached, body_proceed) = stream_ref
                    .arm_request_body_before_batch_poll_barrier()
                    .await;
                let mut body_gate = TestBarrierGuard(Some(body_proceed));
                let mut pending = Vec::new();
                for i in 0..64 {
                    let text = format!("{i:03}");
                    let ipc = batch_ipc_bytes(&create_test_record_batch(
                        Arc::clone(&schema),
                        vec![i],
                        vec![Some(&text)],
                    ));
                    pending.push(schedule_ingest_ipc_recorded(stream, &ipc));
                    if i == 0 {
                        reached.notified().await;
                    }
                }
                let mut flush = schedule_flush_recorded(stream);
                // This rejected C Data call is admitted after the flush, but sends
                // nothing. Its callback proves that flush captured its target.
                let empty = create_test_record_batch(Arc::clone(&schema), vec![], vec![]);
                let mut empty = CountedBatch::new(
                    empty,
                    Arc::new(AtomicUsize::new(0)),
                    Arc::new(AtomicUsize::new(0)),
                );
                let mut probe = schedule_ingest_c_data_recorded(stream, &mut empty);
                admission_gate.release();
                expect_ordered(
                    &mut pending[0],
                    ArrowAsyncValue::Offset(0),
                    ZEROBUS_ERROR_NONE,
                )
                .await;
                body_reached.notified().await;
                body_gate.release();
                // Batch 1 is on the mock with its ack held. Batches 1 to 63 were
                // submitted before flush, so flush ends only after batch 63 is
                // acknowledged. A flush that captured offset 0 ends here, and this
                // check catches it. A correct build cannot end flush while the ack is held.
                delayed_ack_armed.notified().await;
                assert!(
                    flush.receiver.try_recv().is_err(),
                    "flush ended while batch 1's ack was held"
                );
                // One extra millisecond: tokio fires a timer only after its deadline.
                tokio::time::advance(Duration::from_millis(ORDER_ACK_HOLD_MS + 1)).await;
                expect_ordered(&mut flush, ArrowAsyncValue::Bool(true), ZEROBUS_ERROR_NONE).await;
                assert_eq!(
                    server.get_batch_count().await,
                    64,
                    "flush ended before every earlier batch was sent"
                );
                expect_ordered(
                    &mut probe,
                    ArrowAsyncValue::Offset(-1),
                    ZEROBUS_ERROR_INVALID_ARGUMENT,
                )
                .await;
                for (i, recorder) in pending.iter_mut().enumerate().skip(1) {
                    expect_ordered(
                        recorder,
                        ArrowAsyncValue::Offset(i as i64),
                        ZEROBUS_ERROR_NONE,
                    )
                    .await;
                }
                let received = server.get_decoded_utf8_columns().await;
                let expected: Vec<_> = (0..64).map(|i| vec![Some(format!("{i:03}"))]).collect();
                assert_eq!(received, expected);
                let mut close = schedule_close_recorded(stream);
                expect_ordered(&mut close, ArrowAsyncValue::Bool(true), ZEROBUS_ERROR_NONE).await;
                assert!(stream_ref.get_unacked_batches().await?.is_empty());
                free_ffi_handles(sdk, stream).await;
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    /// Real time: the FFI runtime cannot be paused, so this test uses a short
    /// `flush_timeout_ms`. Its outcomes do not depend on timing: the held batch never
    /// acks, so no flush or close can succeed.
    const BOUNDED_ADMISSION_TIMEOUT_MS: u64 = 200;

    #[tokio::test]
    async fn ffi_async_flush_and_close_admission_is_bounded_by_flush_timeout(
    ) -> Result<(), Box<dyn std::error::Error>> {
        // The held batch never acks, so the blocked ingest keeps the admission turn while
        // it waits for capacity. Flush and close must not wait for that turn past
        // flush_timeout_ms from their submission.
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let mut options = default_arrow_options();
        options.max_inflight_batches = 1;
        options.flush_timeout_ms = BOUNDED_ADMISSION_TIMEOUT_MS;
        let (sdk, stream) =
            create_ffi_stream_with(server_url, Arc::clone(&schema), empty_headers, options)
                .await
                .map_err(|(message, _, _)| message)?;
        let ipc = batch_ipc_bytes(&create_test_record_batch(schema, vec![1], vec![Some("a")]));
        let mut held = ingest_and_hold(stream, ipc.clone()).await?;
        let mut blocked = schedule_ingest_ipc_recorded(stream, &ipc);
        let mut flush = schedule_flush_recorded(stream);
        let mut wait = schedule_wait_recorded(stream, 0);

        expect_bool_err(&mut flush.receiver, ZEROBUS_ERROR_STREAM_CLOSED).await;
        let outcome = next_outcome(&mut wait.receiver).await;
        assert!(
            !outcome.success,
            "wait for a never-acked offset must time out"
        );
        assert_eq!(outcome.error_code, ZEROBUS_ERROR_STREAM_CLOSED);
        // The held batch never acks, and close has not been scheduled to wake ingest.
        assert_eq!(
            blocked.calls.load(Ordering::SeqCst),
            0,
            "blocked ingest callback ran before close"
        );

        // Close publishes without its turn, which wakes the blocked ingest.
        let mut close = schedule_close_recorded(stream);
        expect_bool_err(&mut close.receiver, ZEROBUS_ERROR_STREAM_CLOSED).await;
        expect_offset_err(&mut blocked.receiver, ZEROBUS_ERROR_INVALID_STATE).await;

        // Expired waiters leave later queue entries free to complete.
        let mut later = schedule_flush_recorded(stream);
        let outcome = next_outcome(&mut later.receiver).await;
        assert!(!outcome.success, "flush after close must fail, not wait");
        assert_eq!(outcome.error_code, ZEROBUS_ERROR_STREAM_CLOSED);
        let mut after_close = schedule_ingest_ipc_recorded(stream, &ipc);
        expect_offset_err(&mut after_close.receiver, ZEROBUS_ERROR_INVALID_STATE).await;

        held.release();
        free_ffi_handles(sdk, stream).await;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_wait_and_close_succeed_on_acked_batches_behind_a_held_turn(
    ) -> Result<(), Box<dyn std::error::Error>> {
        // A turn that never comes back still lets finished work succeed: a wait takes
        // no turn, and a close whose budget runs out succeeds when its batches are acked.
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let mut options = default_arrow_options();
        options.flush_timeout_ms = BOUNDED_ADMISSION_TIMEOUT_MS;
        let (sdk, stream) =
            create_ffi_stream_with(server_url, Arc::clone(&schema), empty_headers, options)
                .await
                .map_err(|(message, _, _)| message)?;
        let ipc = batch_ipc_bytes(&create_test_record_batch(schema, vec![1], vec![Some("a")]));
        let mut ingest = schedule_ingest_ipc_recorded(stream, &ipc);
        expect_offset_ok(&mut ingest.receiver, 0).await;
        // The FFI runtime keeps real time, so a loaded runner can run out of the short
        // flush budget before the ack arrives. A timed-out flush is retryable: flush again.
        let mut attempts = 0;
        loop {
            let mut acked = schedule_flush_recorded(stream);
            let outcome = next_outcome(&mut acked.receiver).await;
            if outcome.success {
                assert_eq!(outcome.value, ArrowAsyncValue::Bool(true));
                break;
            }
            // A flush timeout is a retryable STREAM_CLOSED (DEADLINE_EXCEEDED).
            assert_eq!(outcome.error_code, ZEROBUS_ERROR_STREAM_CLOSED);
            assert!(outcome.is_retryable);
            attempts += 1;
            assert!(attempts < 50, "setup flush never acked");
        }

        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
        let held = arrow_admission_ticket(stream_ref).wait().await;
        let mut wait = schedule_wait_recorded(stream, 0);
        expect_bool_ok(&mut wait.receiver, true).await;
        let mut close = schedule_close_recorded(stream);
        expect_bool_ok(&mut close.receiver, true).await;
        drop(held);

        free_ffi_handles(sdk, stream).await;
        Ok(())
    }

    /// Paused time. Ordered admission and its wait share one `flush_timeout_ms` budget
    /// counted from submission. The earlier turn is released at 75 ms, so the call must
    /// still end at the 100 ms budget, not 175 ms.
    const SHARED_BUDGET_MS: u64 = 100;
    const SHARED_BUDGET_RELEASE_MS: u64 = 75;

    /// Builds the stream in real time; each test controls when to pause time and ingest.
    async fn shared_budget_stream(
        responses: Vec<MockFlightResponse>,
        options: ArrowStreamConfigurationOptions,
    ) -> Result<(MockFlightServer, ZerobusSdk, ZerobusArrowStream), Box<dyn std::error::Error>>
    {
        let (mock_server, server_url) = start_mock_flight_server().await?;
        mock_server.inject_responses(TABLE_NAME, responses).await;
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("https://mock-uc.com")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;
        let stream = sdk
            .stream_builder()
            .table(TABLE_NAME)
            .headers_provider(Arc::new(crate::utils::TestHeadersProvider::default()))
            .arrow(create_test_arrow_schema())
            .max_inflight_batches(options.max_inflight_batches)
            .recovery(options.recovery)
            .recovery_backoff_ms(options.recovery_backoff_ms)
            .flush_timeout_ms(options.flush_timeout_ms)
            .build_arrow()
            .await?;
        Ok((mock_server, sdk, stream))
    }

    /// Holds the ack for one admitted batch while the test drives paused time.
    async fn held_ack_stream(
    ) -> Result<(MockFlightServer, ZerobusSdk, ZerobusArrowStream), Box<dyn std::error::Error>>
    {
        let mut options = ArrowStreamConfigurationOptions::default();
        options.flush_timeout_ms = SHARED_BUDGET_MS;
        let (mock_server, sdk, stream) = shared_budget_stream(
            vec![MockFlightResponse::BatchAck {
                ack_up_to_offset: 0,
                delay_ms: ORDER_ACK_HOLD_MS,
                ack_up_to_records: 1,
            }],
            options,
        )
        .await?;
        tokio::time::pause();
        let delayed_ack_armed = mock_server.delayed_ack_armed();
        let batch = create_test_record_batch(Arc::clone(stream.schema()), vec![1], vec![Some("a")]);
        assert_eq!(stream.ingest_batch(batch).await?, 0);
        delayed_ack_armed.notified().await;
        Ok((mock_server, sdk, stream))
    }

    /// Moves paused time one millisecond at a time until `op` completes, and returns
    /// its output. Stepping keeps each timer expiry visible to the runtime.
    async fn advance_until_done<F: std::future::Future>(
        mut op: std::pin::Pin<&mut F>,
        budget: Duration,
    ) -> F::Output {
        let start = tokio::time::Instant::now();
        loop {
            if let std::task::Poll::Ready(output) = futures::poll!(op.as_mut()) {
                return output;
            }
            assert!(
                start.elapsed() < budget,
                "operation outlived its {budget:?} guard"
            );
            tokio::time::advance(Duration::from_millis(1)).await;
        }
    }

    #[tokio::test]
    async fn ordered_flush_budget_includes_admission_wait() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::utils::run_with_paused_time_watchdog_timeout(
            async {
                let (_server, _sdk, stream) = held_ack_stream().await?;
                let start = tokio::time::Instant::now();
                let held = arrow_admission_ticket(&stream).wait().await;
                let later = arrow_admission_ticket_timed(&stream);
                let flush = flush_arrow_stream_ordered(&stream, later);
                tokio::pin!(flush);
                assert!(
                    futures::poll!(flush.as_mut()).is_pending(),
                    "flush must wait for the earlier turn"
                );
                tokio::time::advance(Duration::from_millis(SHARED_BUDGET_RELEASE_MS)).await;
                drop(held);
                let result = advance_until_done(
                    flush.as_mut(),
                    Duration::from_millis(SHARED_BUDGET_MS + 10),
                )
                .await;
                assert!(result.is_err(), "flush must time out while its ack is held");
                // Timers fire one tick after their deadline, so the budget ends at 101 ms.
                assert_eq!(
                    start.elapsed(),
                    Duration::from_millis(SHARED_BUDGET_MS + 1),
                    "admission wait must not restart the flush budget"
                );
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    /// A recovery error is transient while the stream has no published outcome. An
    /// expired flush turn reports its own timeout rather than that error.
    #[tokio::test]
    async fn ordered_flush_timeout_ignores_transient_recovery_error(
    ) -> Result<(), Box<dyn std::error::Error>> {
        flush_timeout_during_recovery_backoff(false).await
    }

    /// A user close that has started during the backoff publishes no outcome yet, so
    /// the expired flush still reports its own timeout.
    #[tokio::test]
    async fn ordered_flush_timeout_ignores_transient_error_during_user_close(
    ) -> Result<(), Box<dyn std::error::Error>> {
        flush_timeout_during_recovery_backoff(true).await
    }

    async fn flush_timeout_during_recovery_backoff(
        user_close: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        crate::utils::run_with_paused_time_watchdog_timeout(
            async {
                let mut options = ArrowStreamConfigurationOptions::default();
                options.max_inflight_batches = 1;
                options.flush_timeout_ms = SHARED_BUDGET_MS;
                options.recovery = true;
                options.recovery_backoff_ms = 60_000;
                let (server, _sdk, stream) = shared_budget_stream(
                    vec![MockFlightResponse::Error {
                        status: Status::unavailable("Transient failure"),
                        delay_ms: 0,
                    }],
                    options,
                )
                .await?;
                tokio::time::pause();
                let (backoff_started, backoff_elapsed) =
                    stream.arm_recovery_backoff_notifications().await;
                let batch = create_test_record_batch(
                    Arc::clone(stream.schema()), vec![1], vec![Some("a")],
                );
                assert_eq!(stream.ingest_batch(batch).await?, 0);
                backoff_started.notified().await;
                assert!(!stream.is_closed());
                assert!(stream.terminal_error().await.is_none());
                assert_eq!(server.connection_count(), 1);

                let held = arrow_admission_ticket(&stream).wait().await;
                let later = arrow_admission_ticket_timed(&stream);
                let flush = flush_arrow_stream_ordered(&stream, later);
                tokio::pin!(flush);
                assert!(futures::poll!(flush.as_mut()).is_pending());
                let mut close = None;
                if user_close {
                    // The flush deadline passes first, so the close can start while
                    // the supervisor has not yet seen it and published no outcome.
                    tokio::time::advance(Duration::from_millis(SHARED_BUDGET_MS + 10)).await;
                    let mut started = Box::pin(stream.close_concurrently_for_test());
                    assert!(futures::poll!(started.as_mut()).is_pending());
                    close = Some(started);
                }
                let err = advance_until_done(
                    flush.as_mut(), Duration::from_millis(SHARED_BUDGET_MS + 10),
                )
                .await
                .expect_err("flush must time out waiting for its turn");
                drop(held);
                if close.is_none() {
                    let elapsed = backoff_elapsed.notified();
                    tokio::pin!(elapsed);
                    assert!(futures::poll!(elapsed.as_mut()).is_pending());
                    assert!(!stream.is_closed());
                    assert!(stream.terminal_error().await.is_none());
                }
                assert!(
                    matches!(
                        &err,
                        databricks_zerobus_ingest_sdk::ZerobusError::StreamClosedError(status)
                            if status.code() == databricks_zerobus_ingest_sdk::GrpcCode::DeadlineExceeded
                                && status.message() == "Flush timed out"
                    ),
                    "expected the flush timeout, got: {err:?}"
                );
                assert!(err.is_retryable());
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    /// Paused time. A stream that already failed with a terminal error must report that
    /// error when its ordered flush times out waiting for its turn, not the retryable
    /// "Flush timed out" error.
    #[tokio::test]
    async fn ordered_flush_timeout_returns_terminal_error() -> Result<(), Box<dyn std::error::Error>>
    {
        const FLUSH_BUDGET_MS: u64 = 3000;
        crate::utils::run_with_paused_time_watchdog_timeout(
            async {
                let mut options = ArrowStreamConfigurationOptions::default();
                options.flush_timeout_ms = FLUSH_BUDGET_MS;
                options.recovery = false;
                let (_mock_server, _sdk, stream) = shared_budget_stream(
                    vec![MockFlightResponse::Error {
                        status: Status::invalid_argument("Permanent failure"),
                        delay_ms: 0,
                    }],
                    options,
                )
                .await?;
                let batch = create_test_record_batch(
                    Arc::clone(stream.schema()), vec![1], vec![Some("a")],
                );
                let offset = stream.ingest_batch(batch).await?;
                // Confirm the failure is published before the flush starts.
                let waited = stream
                    .wait_for_offset(offset)
                    .await
                    .expect_err("terminal failure must surface as an error");
                assert!(waited.to_string().contains("Permanent failure"));

                tokio::time::pause();
                let held = arrow_admission_ticket(&stream).wait().await;
                let later = arrow_admission_ticket_timed(&stream);
                let flush = flush_arrow_stream_ordered(&stream, later);
                tokio::pin!(flush);
                assert!(
                    futures::poll!(flush.as_mut()).is_pending(),
                    "flush must wait for the held turn"
                );
                tokio::time::advance(Duration::from_millis(FLUSH_BUDGET_MS + 1)).await;
                let result = flush.as_mut().await;
                drop(held);

                let err = result.expect_err("flush must fail when its turn times out");
                assert!(
                    !err.to_string().contains("Flush timed out"),
                    "flush must not hide the terminal error, got: {err}"
                );
                assert!(
                    err.to_string().contains("Permanent failure"),
                    "flush must return the real server error, got: {err}"
                );
                assert!(
                    matches!(
                        &err,
                        databricks_zerobus_ingest_sdk::ZerobusError::StreamClosedError(status)
                            if status.code() == databricks_zerobus_ingest_sdk::GrpcCode::InvalidArgument
                    ),
                    "flush must keep the terminal status code, got: {err:?}"
                );
                assert_eq!(err.to_string(), waited.to_string());
                assert_eq!(err.is_retryable(), waited.is_retryable());
                assert!(!err.is_retryable(), "terminal error must not be retryable");
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    /// The SDK drains for 500 ms after the close deadline before it finishes close.
    /// Copies the private `ROTATION_DRAIN_TIMEOUT_MS` in rust/sdk/src/stream/arrow/acks.rs.
    const CLOSE_DRAIN_MS: u64 = 500;

    #[tokio::test]
    async fn ordered_close_budget_includes_admission_wait() -> Result<(), Box<dyn std::error::Error>>
    {
        crate::utils::run_with_paused_time_watchdog_timeout(
            async {
                let (_server, _sdk, stream) = held_ack_stream().await?;
                let start = tokio::time::Instant::now();
                let held = arrow_admission_ticket(&stream).wait().await;
                let later = arrow_admission_ticket_timed(&stream);
                let close = close_arrow_stream_ordered(&stream, later);
                tokio::pin!(close);
                assert!(
                    futures::poll!(close.as_mut()).is_pending(),
                    "close must wait for the earlier turn"
                );
                tokio::time::advance(Duration::from_millis(SHARED_BUDGET_RELEASE_MS)).await;
                drop(held);
                let result =
                    advance_until_done(close.as_mut(), Duration::from_secs(1) - start.elapsed())
                        .await;
                assert!(result.is_err(), "close must fail while its ack is held");
                // The drain starts at the close deadline, so close ends one drain later.
                // A restarted budget would end about 75 ms later. Timer ticks add a few ms.
                let finished = start.elapsed();
                let expected = Duration::from_millis(SHARED_BUDGET_MS + CLOSE_DRAIN_MS);
                assert!(
                    finished >= expected && finished <= expected + Duration::from_millis(10),
                    "admission wait must not restart the close deadline, finished at {finished:?}"
                );
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    #[tokio::test]
    async fn ffi_async_close_covers_prior_ingests_and_rejected_call(
    ) -> Result<(), Box<dyn std::error::Error>> {
        crate::utils::run_with_paused_time_watchdog_timeout(
            async {
                let (server, sdk, stream, schema) = async_ipc_stream().await?;
                let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
                let (reached, proceed) = stream_ref.arm_ingest_admission_barrier().await;
                let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
                let ipc = batch_ipc_bytes(&batch);
                let mut c_data = CountedBatch::new(
                    batch,
                    Arc::new(AtomicUsize::new(0)),
                    Arc::new(AtomicUsize::new(0)),
                );
                let mut first = schedule_ingest_c_data_recorded(stream, &mut c_data);
                reached.notified().await;
                let mut result = async_scheduling_result();
                assert!(!zerobus_arrow_stream_ingest_batch_async(
                    stream as *mut _,
                    ipc.as_ptr(),
                    ipc.len(),
                    None,
                    ptr::null_mut(),
                    &mut result,
                ));
                assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_POINTER);
                zerobus_free_error_message(result.error_message);
                let mut pending: Vec<_> = (0..7)
                    .map(|_| schedule_ingest_ipc_recorded(stream, &ipc))
                    .collect();
                let mut close = schedule_close_recorded(stream);
                proceed.notify_one();
                expect_ordered(&mut first, ArrowAsyncValue::Offset(0), ZEROBUS_ERROR_NONE).await;
                for (index, recorder) in pending.iter_mut().enumerate() {
                    expect_ordered(
                        recorder,
                        ArrowAsyncValue::Offset(index as i64 + 1),
                        ZEROBUS_ERROR_NONE,
                    )
                    .await;
                }
                expect_ordered(&mut close, ArrowAsyncValue::Bool(true), ZEROBUS_ERROR_NONE).await;
                assert_eq!(server.get_batch_count().await, 8);
                assert!(stream_ref.get_unacked_batches().await?.is_empty());
                free_ffi_handles(sdk, stream).await;
                c_data.assert_releases(1, 1);
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    #[tokio::test]
    async fn ffi_async_flush_does_not_block_later_admission(
    ) -> Result<(), Box<dyn std::error::Error>> {
        crate::utils::run_with_paused_time_watchdog_timeout(
            async {
                let (_server, sdk, stream, schema) = async_ipc_stream().await?;
                let ipc =
                    batch_ipc_bytes(&create_test_record_batch(schema, vec![1], vec![Some("a")]));
                let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
                let (reached, proceed) = stream_ref
                    .arm_request_body_before_batch_poll_barrier()
                    .await;
                let mut gate = TestBarrierGuard(Some(proceed));
                let mut first = schedule_ingest_ipc_recorded(stream, &ipc);
                expect_ordered(&mut first, ArrowAsyncValue::Offset(0), ZEROBUS_ERROR_NONE).await;
                reached.notified().await;
                let mut wait = schedule_wait_recorded(stream, 0);
                let mut flush = schedule_flush_recorded(stream);
                let mut later = schedule_ingest_ipc_recorded(stream, &ipc);
                expect_ordered(&mut later, ArrowAsyncValue::Offset(1), ZEROBUS_ERROR_NONE).await;
                assert!(wait.receiver.try_recv().is_err());
                assert!(flush.receiver.try_recv().is_err());
                gate.release();
                expect_ordered(&mut wait, ArrowAsyncValue::Bool(true), ZEROBUS_ERROR_NONE).await;
                expect_ordered(&mut flush, ArrowAsyncValue::Bool(true), ZEROBUS_ERROR_NONE).await;
                let mut close = schedule_close_recorded(stream);
                expect_ordered(&mut close, ArrowAsyncValue::Bool(true), ZEROBUS_ERROR_NONE).await;
                free_ffi_handles(sdk, stream).await;
                Ok(())
            },
            Duration::from_secs(60),
        )
        .await
    }

    #[tokio::test]
    async fn ffi_async_ingest_batch_reports_each_offset() -> Result<(), Box<dyn std::error::Error>>
    {
        let (mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let mut options = default_arrow_options();
        options.max_inflight_batches = 1;
        let (sdk, stream) =
            create_ffi_stream_with(server_url, Arc::clone(&schema), empty_headers, options)
                .await
                .map_err(|(message, _, _)| message)?;
        let first = batch_ipc_bytes(&create_test_record_batch(
            Arc::clone(&schema),
            vec![1],
            vec![Some("a")],
        ));
        let mut gate = ingest_and_hold(stream, first).await?;
        let batch = create_test_record_batch(schema, vec![2], vec![Some("b")]);
        let mut ipc = batch_ipc_bytes(&batch);
        let mut ingest = schedule_ingest_ipc_recorded(stream, &ipc);
        ipc.fill(0);
        assert!(ingest.receiver.try_recv().is_err());
        gate.release();
        expect_offset_ok(&mut ingest.receiver, 1).await;
        assert_callback_count(&ingest.calls, 1, "ingest").await;
        flush_ffi_stream(stream).await?;
        assert_eq!(
            mock_server.get_decoded_utf8_columns().await,
            vec![vec![Some("a".into())], vec![Some("b".into())]]
        );

        free_ffi_handles(sdk, stream).await;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_wait_and_flush_drain_held_batch() -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, sdk, stream, schema) = async_ipc_stream().await?;
        let ipc = batch_ipc_bytes(&create_test_record_batch(schema, vec![1], vec![Some("a")]));
        let mut gate = ingest_and_hold(stream, ipc).await?;
        let mut wait = schedule_wait_recorded(stream, 0);
        let mut flush = schedule_flush_recorded(stream);
        assert_callback_count(&wait.calls, 0, "wait").await;
        assert_callback_count(&flush.calls, 0, "flush").await;
        gate.release();
        expect_bool_ok(&mut wait.receiver, true).await;
        expect_bool_ok(&mut flush.receiver, true).await;
        assert_callback_count(&wait.calls, 1, "wait").await;
        assert_callback_count(&flush.calls, 1, "flush").await;

        free_ffi_handles(sdk, stream).await;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_wait_respects_nonzero_offset() -> Result<(), Box<dyn std::error::Error>> {
        // Batch 0 is acked and batch 1 gets a terminal error, so each wait
        // reports the outcome of its own offset.
        let (mock_server, server_url) = start_mock_flight_server().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![
                    MockFlightResponse::BatchAck {
                        ack_up_to_offset: 0,
                        delay_ms: 0,
                        ack_up_to_records: 1,
                    },
                    MockFlightResponse::Error {
                        status: Status::invalid_argument("terminal error for batch 1"),
                        delay_ms: 50,
                    },
                ],
            )
            .await;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        let first = batch_ipc_bytes(&create_test_record_batch(
            Arc::clone(&schema),
            vec![1],
            vec![Some("a")],
        ));
        let second = batch_ipc_bytes(&create_test_record_batch(schema, vec![2], vec![Some("b")]));
        let mut gate = ingest_and_hold(stream, first).await?;
        assert_eq!(ingest_ffi_ipc_batch(stream, second).await?, 1);
        let mut wait_zero = schedule_wait_recorded(stream, 0);
        let mut wait_one = schedule_wait_recorded(stream, 1);
        assert_callback_count(&wait_zero.calls, 0, "wait 0").await;
        assert_callback_count(&wait_one.calls, 0, "wait 1").await;

        gate.release();
        expect_bool_ok(&mut wait_zero.receiver, true).await;
        let outcome = expect_bool_err(&mut wait_one.receiver, ZEROBUS_ERROR_STREAM_CLOSED).await;
        assert_eq!(outcome.grpc_code, GRPC_CODE_INVALID_ARGUMENT);
        assert!(!outcome.is_retryable);
        assert_callback_count(&wait_zero.calls, 1, "wait 0").await;
        assert_callback_count(&wait_one.calls, 1, "wait 1").await;

        free_ffi_handles(sdk, stream).await;
        assert!(wait_zero.receiver.try_recv().is_err());
        assert!(wait_one.receiver.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_close_drains_held_batch_then_closed_ingest_fails(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, sdk, stream, schema) = async_ipc_stream().await?;
        let ipc = batch_ipc_bytes(&create_test_record_batch(
            Arc::clone(&schema),
            vec![1],
            vec![Some("a")],
        ));
        let mut gate = ingest_and_hold(stream, ipc.clone()).await?;

        let mut close = schedule_close_recorded(stream);
        // The close must publish before this admission, but must not hold the
        // turn while waiting for the held batch to be acknowledged.
        let mut after_close = schedule_ingest_ipc_recorded(stream, &ipc);
        expect_offset_err(&mut after_close.receiver, ZEROBUS_ERROR_INVALID_STATE).await;
        assert!(close.receiver.try_recv().is_err());

        gate.release();
        expect_bool_ok(&mut close.receiver, true).await;
        assert_callback_count(&close.calls, 1, "close").await;
        assert!(
            zerobus_arrow_stream_is_closed(stream as *mut _),
            "close_async must close the stream"
        );

        // A second close still reports success.
        let mut second = schedule_close_recorded(stream);
        expect_bool_ok(&mut second.receiver, true).await;
        assert_callback_count(&second.calls, 1, "second close").await;

        // Scheduling succeeds even on a closed stream; the task reports the
        // use after close as a non-retryable INVALID_STATE without a gRPC status.
        let mut ingest = schedule_ingest_ipc_recorded(stream, &ipc);
        let outcome = expect_offset_err(&mut ingest.receiver, ZEROBUS_ERROR_INVALID_STATE).await;
        assert_eq!(outcome.grpc_code, -1);
        assert!(!outcome.is_retryable);
        assert_callback_count(&ingest.calls, 1, "ingest").await;

        free_ffi_handles(sdk, stream).await;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_server_error_reaches_pending_callbacks_with_pinned_values(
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
        let ipc = batch_ipc_bytes(&create_test_record_batch(
            Arc::clone(&schema),
            vec![1],
            vec![Some("a")],
        ));
        let (sdk, stream) = create_ffi_stream(server_url, schema).await?;

        // Hold the only batch so it is still in flight when flush and wait are
        // scheduled: the request body parks before the batch poll, so the
        // server error cannot land until the gate is released. This mirrors
        // the opaque-handle cast in arrow.rs and must change with it.
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
        let (reached, proceed) = stream_ref
            .arm_request_body_before_batch_poll_barrier()
            .await;
        let mut gate = TestBarrierGuard(Some(proceed));
        let mut ingest = schedule_ingest_ipc_recorded(stream, &ipc);
        tokio::time::timeout(Duration::from_secs(5), reached.notified())
            .await
            .expect("request body must park before consuming the queued batch");
        expect_offset_ok(&mut ingest.receiver, 0).await;
        assert_callback_count(&ingest.calls, 1, "ingest").await;

        let mut flush = schedule_flush_recorded(stream);
        let mut wait = schedule_wait_recorded(stream, 0);
        assert_callback_count(&flush.calls, 0, "flush").await;
        assert_callback_count(&wait.calls, 0, "wait").await;

        gate.release();
        for op in [&mut flush, &mut wait] {
            let outcome = expect_bool_err(&mut op.receiver, ZEROBUS_ERROR_STREAM_CLOSED).await;
            assert_eq!(
                outcome.grpc_code, GRPC_CODE_INVALID_ARGUMENT,
                "the server's InvalidArgument status must be preserved"
            );
            assert!(!outcome.is_retryable);
        }
        assert_callback_count(&flush.calls, 1, "flush").await;
        assert_callback_count(&wait.calls, 1, "wait").await;

        // Close only after the pending callbacks settled, so it is the only op
        // scheduled on the failed stream.
        let mut close = schedule_close_recorded(stream);
        let outcome = expect_bool_err(&mut close.receiver, ZEROBUS_ERROR_STREAM_CLOSED).await;
        assert_eq!(outcome.grpc_code, GRPC_CODE_INVALID_ARGUMENT);
        assert!(!outcome.is_retryable);
        assert_callback_count(&close.calls, 1, "close").await;

        free_ffi_handles(sdk, stream).await;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_c_data_import_consumes_before_return_and_the_task_rejects_mismatch(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use arrow_array::Int32Array;
        use arrow_schema::{DataType, Field, Schema};

        let (_mock_server, sdk, stream, stream_schema) = async_ipc_stream().await?;
        // A valid C Data batch whose schema does not match the stream schema.
        let mismatch_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&mismatch_schema),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )?;
        let mut mismatched = CountedBatch::new(
            batch,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );

        let mut ingest = schedule_ingest_c_data_recorded(stream, &mut mismatched);
        let outcome = expect_offset_err(&mut ingest.receiver, ZEROBUS_ERROR_INVALID_ARGUMENT).await;
        // The task drops the batch before it calls the callback.
        mismatched.assert_releases(1, 1);
        assert!(!outcome.is_retryable);
        assert_callback_count(&ingest.calls, 1, "ingest").await;

        // The stream still accepts a matching C Data batch afterwards: the
        // import consumes both release fields before return and releases the
        // schema at once, while the array owner stays pending until the ack.
        let batch = create_test_record_batch(stream_schema, vec![1], vec![Some("a")]);
        let mut valid = CountedBatch::new(
            batch,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
        let (reached, proceed) = stream_ref
            .arm_request_body_before_batch_poll_barrier()
            .await;
        let mut gate = TestBarrierGuard(Some(proceed));
        let mut second = schedule_ingest_c_data_recorded(stream, &mut valid);
        tokio::time::timeout(Duration::from_secs(5), reached.notified())
            .await
            .expect("request body must wait before the batch");
        let (array_consumed, schema_consumed) = valid.consumed();
        assert!(
            array_consumed,
            "the import must consume the array before return"
        );
        assert!(
            schema_consumed,
            "the import must consume the schema before return"
        );
        valid.assert_releases(0, 1);
        gate.release();

        expect_offset_ok(&mut second.receiver, 0).await;
        assert_callback_count(&second.calls, 1, "second ingest").await;

        valid.wait_for_array_release(1).await;
        free_ffi_handles(sdk, stream).await;
        valid.assert_releases(1, 1);
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_ipc_rejects_invalid_input_on_live_stream(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, sdk, stream, _schema) = async_ipc_stream().await?;
        for (bytes, len, code) in [
            (ptr::null(), 1, ZEROBUS_ERROR_INVALID_POINTER),
            (b"bad".as_ptr(), 3, ZEROBUS_ERROR_INVALID_ARGUMENT),
        ] {
            let recorder = Recorder::new();
            let mut result = async_scheduling_result();
            assert!(!zerobus_arrow_stream_ingest_batch_async(
                stream as *mut _,
                bytes,
                len,
                Some(record_arrow_offset_outcome),
                recorder.user_data,
                &mut result
            ));
            assert!(!result.success);
            assert_eq!(result.error_code, code);
            assert!(!result.is_retryable);
            zerobus_free_error_message(result.error_message);
            assert_eq!(recorder.calls.load(Ordering::SeqCst), 0);
        }
        free_ffi_handles(sdk, stream).await;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_result_out_param_is_validated_and_null_is_accepted(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, sdk, stream, schema) = async_ipc_stream().await?;
        let ipc = batch_ipc_bytes(&create_test_record_batch(schema, vec![1], vec![Some("a")]));

        // The shared size guard rejects the call before any op is scheduled.
        let rejected = Recorder::new();
        let mut result = async_scheduling_result();
        result.struct_size = 0;
        assert!(!zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            ipc.as_ptr(),
            ipc.len(),
            Some(record_arrow_offset_outcome),
            rejected.user_data,
            &mut result,
        ));
        assert_callback_count(&rejected.calls, 0, "rejected ingest").await;

        let rejected_flush = Recorder::new();
        let mut result = async_scheduling_result();
        result.struct_size = 0;
        assert!(!zerobus_arrow_stream_flush_async(
            stream as *mut _,
            Some(record_arrow_bool_outcome),
            rejected_flush.user_data,
            &mut result,
        ));
        assert_callback_count(&rejected_flush.calls, 0, "rejected flush").await;

        // A NULL result pointer is accepted and the callback still runs.
        let mut ingest = Recorder::new();
        assert!(zerobus_arrow_stream_ingest_batch_async(
            stream as *mut _,
            ipc.as_ptr(),
            ipc.len(),
            Some(record_arrow_offset_outcome),
            ingest.user_data,
            ptr::null_mut(),
        ));
        let mut flush = Recorder::new();
        assert!(zerobus_arrow_stream_flush_async(
            stream as *mut _,
            Some(record_arrow_bool_outcome),
            flush.user_data,
            ptr::null_mut(),
        ));
        expect_offset_ok(&mut ingest.receiver, 0).await;
        expect_bool_ok(&mut flush.receiver, true).await;
        assert_callback_count(&ingest.calls, 1, "ingest").await;
        assert_callback_count(&flush.calls, 1, "flush").await;

        free_ffi_handles(sdk, stream).await;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_import_failure_keeps_free_ipc_only() -> Result<(), Box<dyn std::error::Error>>
    {
        let (_mock_server, sdk, stream, schema) = async_ipc_stream().await?;
        let mut batch = CountedBatch::unimportable(
            Arc::clone(&schema),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );
        let rejected = Recorder::new();

        let mut result = async_scheduling_result();
        assert!(!zerobus_arrow_stream_ingest_c_data_async(
            stream as *mut _,
            batch.array_ptr(),
            batch.schema_ptr(),
            Some(record_arrow_offset_outcome),
            rejected.user_data,
            &mut result,
        ));
        assert!(!result.success);
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
        assert!(!result.is_retryable);
        zerobus_free_error_message(result.error_message);
        let (array_consumed, schema_consumed) = batch.consumed();
        assert!(
            array_consumed,
            "the failed import must still consume the array"
        );
        assert!(
            schema_consumed,
            "the failed import must still consume the schema"
        );
        batch.assert_releases(1, 1);
        assert_callback_count(&rejected.calls, 0, "rejected ingest").await;

        // The mark comes after the import, so an import failure leaves the
        // stream in IPC-only free mode even though a C Data call was made.
        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
        assert!(!arrow_stream_has_ingested_c_data(stream_ref));
        let ipc = batch_ipc_bytes(&create_test_record_batch(schema, vec![1], vec![Some("a")]));
        assert_eq!(ingest_ffi_ipc_batch(stream, ipc).await?, 0);
        let (_shutdown_reached, shutdown_proceed) =
            stream_ref.arm_free_shutdown_complete_barrier().await;
        let mut shutdown_guard = TestBarrierGuard(Some(shutdown_proceed));
        let mut free_done = free_stream_on_thread(stream);
        wait_free(
            &mut free_done,
            "IPC-only free must return while shutdown is held",
        )
        .await;
        shutdown_guard.release();
        free_sdk(sdk).await;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_ipc_only_free_returns_during_pending_ingest(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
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
        let ipc = batch_ipc_bytes(&create_test_record_batch(schema, vec![1], vec![Some("a")]));
        let mut gate = ingest_and_hold(stream, ipc.clone()).await?;
        let mut ingest = schedule_ingest_ipc_recorded(stream, &ipc);
        // The held first batch keeps the only inflight slot, so the second
        // ingest cannot finish until the gate opens.
        assert_eq!(ingest.calls.load(Ordering::SeqCst), 0, "second ingest");

        // The pending task owns a stream reference after free returns.
        let mut free_done = free_stream_on_thread(stream);
        wait_free(
            &mut free_done,
            "IPC-only free must return while the ingest is pending",
        )
        .await;
        assert_eq!(ingest.calls.load(Ordering::SeqCst), 0, "second ingest");

        gate.release();
        expect_offset_ok(&mut ingest.receiver, 1).await;
        assert_eq!(ingest.calls.load(Ordering::SeqCst), 1, "second ingest");
        free_sdk(sdk).await;
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_ipc_operations_keep_stream_alive_after_free(
    ) -> Result<(), Box<dyn std::error::Error>> {
        for op in ["wait", "flush", "close"] {
            let (_mock_server, sdk, stream, schema) = async_ipc_stream().await?;
            let ipc = batch_ipc_bytes(&create_test_record_batch(schema, vec![1], vec![Some("a")]));
            let mut gate = ingest_and_hold(stream, ipc).await?;
            let mut completion = match op {
                "wait" => schedule_wait_recorded(stream, 0),
                "flush" => schedule_flush_recorded(stream),
                "close" => schedule_close_recorded(stream),
                _ => unreachable!(),
            };
            assert_eq!(completion.calls.load(Ordering::SeqCst), 0, "{op}");
            let mut free_done = free_stream_on_thread(stream);
            wait_free(
                &mut free_done,
                "IPC-only free must return while the operation is pending",
            )
            .await;
            assert_eq!(completion.calls.load(Ordering::SeqCst), 0, "{op}");
            gate.release();
            expect_bool_ok(&mut completion.receiver, true).await;
            free_sdk(sdk).await;
            assert_eq!(completion.calls.load(Ordering::SeqCst), 1, "{op}");
            assert!(completion.receiver.try_recv().is_err(), "{op}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn ffi_async_c_data_free_waits_for_gated_release_then_fences_pending_ops(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_mock_server, server_url) = start_mock_flight_server().await?;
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
        let first_batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
        let mut first = CountedBatch::new(
            first_batch,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );

        let stream_ref = unsafe { &*(stream as *const ZerobusArrowStream) };
        let (body_reached, body_proceed) = stream_ref
            .arm_request_body_before_batch_poll_barrier()
            .await;
        let mut body_gate = TestBarrierGuard(Some(body_proceed));
        let (shutdown_reached, shutdown_proceed) =
            stream_ref.arm_free_shutdown_complete_barrier().await;
        let mut shutdown_gate = TestBarrierGuard(Some(shutdown_proceed));
        let mut ingest = schedule_ingest_c_data_recorded(stream, &mut first);
        tokio::time::timeout(Duration::from_secs(5), body_reached.notified())
            .await
            .expect("request body must wait before the first batch");
        expect_offset_ok(&mut ingest.receiver, 0).await;
        assert_eq!(ingest.calls.load(Ordering::SeqCst), 1);

        let mut flush = schedule_flush_recorded(stream);
        assert_callback_count(&flush.calls, 0, "flush").await;

        // Hold the second batch release to check the free fence.
        let (gate_tx, gate_rx) = std::sync::mpsc::sync_channel::<()>(0);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let batch = create_test_record_batch(schema, vec![2], vec![Some("b")]);
        let ipc = batch_ipc_bytes(&batch);
        let mut second = CountedBatch::with_gated_array_release(
            batch,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            gate_rx,
            entered_tx,
        );
        let mut second_ingest = schedule_ingest_c_data_recorded(stream, &mut second);
        let mut queued_ingest = schedule_ingest_ipc_recorded(stream, &ipc);
        assert_eq!(second_ingest.calls.load(Ordering::SeqCst), 0);
        second.assert_releases(0, 1);

        let mut free_done = free_stream_on_thread(stream);
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .expect("release callback must be entered")
            .expect("release sender dropped");
        assert!(
            free_done.try_recv().is_err(),
            "free must wait for the gated array release"
        );
        body_gate.release();
        tokio::time::timeout(Duration::from_secs(5), shutdown_reached.notified())
            .await
            .expect("shutdown must reach its completion barrier");
        assert!(free_done.try_recv().is_err());
        shutdown_gate.release();
        // While the gated release blocks the pending ingest task, that task still
        // holds its stream Arc clone, so free must keep waiting for a sole reference.
        assert!(
            free_done.try_recv().is_err(),
            "free must wait for the pending ingest"
        );
        drop(gate_tx);
        wait_free(
            &mut free_done,
            "free did not complete after the gate opened",
        )
        .await;

        // The tasks drop their batches before they call the callbacks, so free
        // returns once every release has run; the callbacks may still follow.
        first.assert_releases(1, 1);
        second.assert_releases(1, 1);
        // Abort finalization and close can publish different terminal errors.
        let flush_outcome = next_outcome(&mut flush.receiver).await;
        assert_eq!(flush_outcome.value, ArrowAsyncValue::Bool(false));
        assert!(
            !flush_outcome.success,
            "the pending flush must fail after free"
        );
        assert!(
            matches!(
                flush_outcome.error_code,
                ZEROBUS_ERROR_INVALID_STATE | ZEROBUS_ERROR_STREAM_CLOSED
            ),
            "unexpected flush error code: {}",
            flush_outcome.error_code
        );
        assert_eq!(flush.calls.load(Ordering::SeqCst), 1);
        expect_offset_err(&mut second_ingest.receiver, ZEROBUS_ERROR_INVALID_STATE).await;
        let queued = next_outcome(&mut queued_ingest.receiver).await;
        assert_eq!(queued.value, ArrowAsyncValue::Offset(-1));
        assert!(!queued.success);
        assert!(
            matches!(
                queued.error_code,
                ZEROBUS_ERROR_INVALID_STATE | ZEROBUS_ERROR_STREAM_CLOSED
            ),
            "unexpected queued ingest error code: {}",
            queued.error_code
        );
        assert_eq!(second_ingest.calls.load(Ordering::SeqCst), 1);

        free_sdk(sdk).await;
        first.assert_releases(1, 1);
        second.assert_releases(1, 1);
        Ok(())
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

    struct OffsetFreeInCallbackState {
        stream: usize,
        calls: Arc<AtomicUsize>,
        completed: tokio::sync::mpsc::UnboundedSender<ArrowAsyncOutcome>,
    }

    extern "C" fn free_stream_in_offset_callback(
        offset: i64,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        let state = unsafe { Box::from_raw(user_data as *mut OffsetFreeInCallbackState) };
        state.calls.fetch_add(1, Ordering::SeqCst);
        let stream = state.stream;
        let completed = state.completed.clone();
        let result = unsafe { &*result };
        let outcome = ArrowAsyncOutcome {
            value: ArrowAsyncValue::Offset(offset),
            success: result.success,
            error_code: result.error_code,
            grpc_code: result.grpc_code,
            is_retryable: result.is_retryable,
        };
        zerobus_arrow_stream_free(stream as *mut CArrowStream);
        // Return the callback state to the test for its final drop.
        std::mem::forget(state);
        let _ = completed.send(outcome);
    }

    /// A completion callback may free its stream without deadlock.
    #[tokio::test]
    async fn ffi_async_completion_callback_frees_its_own_stream(
    ) -> Result<(), Box<dyn std::error::Error>> {
        for c_data in [false, true] {
            let (_mock_server, sdk, stream, schema) = async_ipc_stream().await?;
            let record_batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
            let mut batch = CountedBatch::new(
                record_batch.clone(),
                Arc::new(AtomicUsize::new(0)),
                Arc::new(AtomicUsize::new(0)),
            );
            let ipc = batch_ipc_bytes(&record_batch);
            let (completed_tx, mut completed_rx) = tokio::sync::mpsc::unbounded_channel();
            let calls = Arc::new(AtomicUsize::new(0));
            let user_data = Box::into_raw(Box::new(OffsetFreeInCallbackState {
                stream,
                calls: Arc::clone(&calls),
                completed: completed_tx,
            }))
            .cast::<c_void>();
            let mut result = async_scheduling_result();
            let scheduled = if c_data {
                zerobus_arrow_stream_ingest_c_data_async(
                    stream as *mut _,
                    batch.array_ptr(),
                    batch.schema_ptr(),
                    Some(free_stream_in_offset_callback),
                    user_data,
                    &mut result,
                )
            } else {
                zerobus_arrow_stream_ingest_batch_async(
                    stream as *mut _,
                    ipc.as_ptr(),
                    ipc.len(),
                    Some(free_stream_in_offset_callback),
                    user_data,
                    &mut result,
                )
            };
            assert!(scheduled);
            assert!(result.success);
            let outcome = tokio::time::timeout(Duration::from_secs(20), completed_rx.recv())
                .await
                .expect("the ingest callback must free its own stream without deadlock")
                .expect("callback signal");
            assert_eq!(outcome.value, ArrowAsyncValue::Offset(0));
            assert!(outcome.success);
            assert_eq!(outcome.error_code, ZEROBUS_ERROR_NONE);
            assert!(!outcome.is_retryable);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert!(completed_rx.try_recv().is_err());
            if c_data {
                batch.assert_releases(1, 1);
            }
            free_sdk(sdk).await;
            drop(unsafe { Box::from_raw(user_data as *mut OffsetFreeInCallbackState) });
        }
        let (_mock_server, sdk, stream, schema) = async_ipc_stream().await?;
        let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
        let mut batch = CountedBatch::new(
            batch,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );
        let mut ingest = schedule_ingest_c_data_recorded(stream, &mut batch);
        expect_offset_ok(&mut ingest.receiver, 0).await;
        assert_callback_count(&ingest.calls, 1, "ingest").await;
        let (completed_tx, mut completed_rx) = tokio::sync::mpsc::unbounded_channel();
        let user_data = Box::into_raw(Box::new(BoolFreeInCallbackState {
            stream,
            completed: completed_tx,
        }))
        .cast::<c_void>();
        let mut result = async_scheduling_result();
        assert!(zerobus_arrow_stream_flush_async(
            stream as *mut _,
            Some(free_stream_in_bool_callback),
            user_data,
            &mut result,
        ));
        assert!(result.success);
        let flushed = tokio::time::timeout(Duration::from_secs(20), completed_rx.recv())
            .await
            .expect("the flush callback must free its own stream without deadlock")
            .expect("callback signal");
        assert!(flushed);
        batch.assert_releases(1, 1);
        free_sdk(sdk).await;
        Ok(())
    }

    // Arrow stats callback delivery and shared gate behavior.
    mod stats {
        use super::super::ffi_c_data_lifetime_tests::create_ffi_stream_with_auth;
        use super::*;
        use std::sync::atomic::AtomicBool;
        use std::sync::{Condvar, Mutex, MutexGuard};
        use std::time::Instant;
        use zerobus_ffi::{
            CArrowStreamConfigurationOptions, CHeaders, CReconnectReason, CStreamStat,
            CStreamStatKind,
        };

        fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
            mutex
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        }

        #[derive(Default)]
        struct Gate {
            parked: AtomicBool,
            open: Mutex<bool>,
            opened: Condvar,
        }

        impl Gate {
            fn park(&self) {
                let mut open = lock(&self.open);
                self.parked.store(true, Ordering::SeqCst);
                while !*open {
                    let (guard, timeout) = self
                        .opened
                        .wait_timeout(open, Duration::from_secs(60))
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    open = guard;
                    if timeout.timed_out() {
                        break;
                    }
                }
            }

            async fn wait_parked(&self, label: &str) {
                let deadline = Instant::now() + Duration::from_secs(20);
                while !self.parked.load(Ordering::SeqCst) {
                    assert!(
                        Instant::now() < deadline,
                        "{label}: callback did not park within 20 s"
                    );
                    tokio::task::yield_now().await;
                }
            }

            fn open(&self) {
                *lock(&self.open) = true;
                self.opened.notify_all();
            }
        }

        #[derive(Default)]
        struct StatsRecorder {
            events: Mutex<Vec<CStreamStat>>,
        }

        extern "C" fn record_stats_event(stat: *const CStreamStat, user_data: *mut c_void) {
            let recorder = unsafe { &*(user_data as *const StatsRecorder) };
            lock(&recorder.events).push(unsafe { ptr::read(stat) });
        }

        /// Arrow options wired to the recorder callback and its user data.
        fn stats_options(user_data: *mut c_void) -> CArrowStreamConfigurationOptions {
            let mut options = default_arrow_options();
            options.stats_callback = Some(record_stats_event);
            options.stats_user_data = user_data;
            options
        }

        fn count_kind(events: &[CStreamStat], kind: CStreamStatKind, offset: i64) -> usize {
            events
                .iter()
                .filter(|event| event.kind.0 == kind.0 && event.offset == offset)
                .count()
        }

        fn assert_struct_size(events: &[CStreamStat]) {
            assert!(
                events
                    .iter()
                    .all(|event| event.struct_size == std::mem::size_of::<CStreamStat>()),
                "every stat must carry the current struct_size"
            );
        }

        async fn recreate(
            sdk: usize,
            source: usize,
            asynchronous: bool,
        ) -> (usize, bool, bool, i32) {
            if !asynchronous {
                let (stream, success, retryable, code, _) = recreate_sync(sdk, source).await;
                return (stream, success, retryable, code);
            }
            let mut recorder = Recorder::new();
            let mut result = async_scheduling_result();
            assert!(zerobus_sdk_recreate_arrow_stream_async(
                sdk as *mut _,
                source as *mut _,
                Some(record_arrow_create_outcome),
                recorder.user_data,
                &mut result,
            ));
            assert_scheduled(&result);
            let outcome = next_outcome(&mut recorder.receiver).await;
            assert_eq!(recorder.calls.load(Ordering::SeqCst), 1);
            let ArrowAsyncValue::Stream(stream) = outcome.value else {
                panic!("expected stream")
            };
            (
                stream,
                outcome.success,
                outcome.is_retryable,
                outcome.error_code,
            )
        }

        /// Reports sent and acknowledged statistics for each batch.
        #[tokio::test]
        async fn ffi_stats_reports_each_batch_sent_and_acked(
        ) -> Result<(), Box<dyn std::error::Error>> {
            let (_mock_server, server_url) = start_mock_flight_server().await?;
            let schema = create_test_arrow_schema();
            let rec = Box::into_raw(Box::new(StatsRecorder::default()));
            let rec_ref = unsafe { &*rec };
            let (sdk, stream) = create_ffi_stream_with(
                server_url,
                Arc::clone(&schema),
                empty_headers,
                stats_options(rec.cast()),
            )
            .await
            .map_err(|e| e.0)?;
            let batch = create_test_record_batch(
                Arc::clone(&schema),
                vec![1, 2, 3, 4],
                vec![Some("a"), Some("b"), Some("c"), Some("d")],
            );
            let ipc = batch_ipc_bytes(&batch);
            // Ingest in a loop, then one flush.
            for _ in 0..3 {
                ingest_ffi_ipc_batch(stream, ipc.clone()).await?;
            }
            flush_ffi_stream(stream).await?;
            {
                let events = lock(&rec_ref.events);
                assert_eq!(events.len(), 6, "one sent and one acked stat per batch");
                assert_struct_size(&events);
                let mut sent: Vec<_> = events
                    .iter()
                    .filter(|e| e.kind.0 == CStreamStatKind::BATCH_SENT.0)
                    .collect();
                sent.sort_by_key(|e| e.offset);
                assert_eq!(
                    sent.iter()
                        .map(|e| (e.offset, e.attempt, e.records, e.reason.0))
                        .collect::<Vec<_>>(),
                    vec![
                        (0, 0, 4, CReconnectReason::NONE.0),
                        (1, 0, 4, CReconnectReason::NONE.0),
                        (2, 0, 4, CReconnectReason::NONE.0)
                    ]
                );
                assert!(sent
                    .iter()
                    .all(|e| e.approximate_wire_bytes > 0 && e.uncompressed_bytes > 0));
                let mut acked: Vec<_> = events
                    .iter()
                    .filter(|e| e.kind.0 == CStreamStatKind::BATCH_ACKED.0)
                    .map(|e| e.offset)
                    .collect();
                acked.sort();
                assert_eq!(acked, [0, 1, 2]);
                for offset in 0..3 {
                    let sent_at = events
                        .iter()
                        .position(|e| {
                            e.kind.0 == CStreamStatKind::BATCH_SENT.0 && e.offset == offset
                        })
                        .unwrap();
                    let ack_at = events
                        .iter()
                        .position(|e| {
                            e.kind.0 == CStreamStatKind::BATCH_ACKED.0 && e.offset == offset
                        })
                        .unwrap();
                    assert!(sent_at < ack_at);
                }
            }
            close_ffi_stream(stream).await?;
            free_ffi_handles(sdk, stream).await;
            drop(unsafe { Box::from_raw(rec) });
            Ok(())
        }

        #[tokio::test]
        async fn ffi_stats_reconnect_reports_transient_failure(
        ) -> Result<(), Box<dyn std::error::Error>> {
            let (mock, url) = start_mock_flight_server().await?;
            mock.inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: Status::unavailable("connection lost"),
                    delay_ms: 0,
                }],
            )
            .await;
            let schema = create_test_arrow_schema();
            let rec = Box::into_raw(Box::new(StatsRecorder::default()));
            let mut options = stats_options(rec.cast());
            options.recovery_backoff_ms = 0;
            let (sdk, stream) =
                create_ffi_stream_with(url, Arc::clone(&schema), empty_headers, options)
                    .await
                    .map_err(|e| e.0)?;
            let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
            ingest_ffi_ipc_batch(stream, batch_ipc_bytes(&batch)).await?;
            flush_ffi_stream(stream).await?;
            {
                let events = lock(&unsafe { &*rec }.events);
                let reconnects: Vec<_> = events
                    .iter()
                    .filter(|e| e.kind.0 == CStreamStatKind::RECONNECTED.0)
                    .collect();
                assert_eq!(reconnects.len(), 1);
                assert_eq!(
                    reconnects[0].reason.0,
                    CReconnectReason::TRANSIENT_FAILURE.0
                );
            }
            close_ffi_stream(stream).await?;
            free_ffi_handles(sdk, stream).await;
            drop(unsafe { Box::from_raw(rec) });
            Ok(())
        }

        #[tokio::test]
        async fn ffi_null_stats_callback_delivers_no_events(
        ) -> Result<(), Box<dyn std::error::Error>> {
            let (_mock, url) = start_mock_flight_server().await?;
            let schema = create_test_arrow_schema();
            let rec = Box::into_raw(Box::new(StatsRecorder::default()));
            let mut options = stats_options(rec.cast());
            options.stats_callback = None;
            let (sdk, stream) =
                create_ffi_stream_with(url, Arc::clone(&schema), empty_headers, options)
                    .await
                    .map_err(|e| e.0)?;
            let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
            ingest_ffi_ipc_batch(stream, batch_ipc_bytes(&batch)).await?;
            flush_ffi_stream(stream).await?;
            close_ffi_stream(stream).await?;
            free_ffi_handles(sdk, stream).await;
            assert!(lock(&unsafe { &*rec }.events).is_empty());
            drop(unsafe { Box::from_raw(rec) });
            Ok(())
        }

        /// Recreate shares the gate — the source free keeps it open, the last
        /// free closes it — on both the sync and the async recreate path.
        #[tokio::test]
        async fn ffi_stats_recreate_shares_gate_until_last_free(
        ) -> Result<(), Box<dyn std::error::Error>> {
            for asynchronous in [false, true] {
                let (mock_server, server_url) = start_mock_flight_server().await?;
                mock_server
                    .inject_responses(
                        TABLE_NAME,
                        vec![
                            MockFlightResponse::BatchAck {
                                ack_up_to_offset: 0,
                                delay_ms: 0,
                                ack_up_to_records: 1,
                            },
                            MockFlightResponse::Error {
                                status: Status::invalid_argument("invalid batch"),
                                delay_ms: 0,
                            },
                        ],
                    )
                    .await;
                let schema = create_test_arrow_schema();
                let rec = Box::into_raw(Box::new(StatsRecorder::default()));
                let rec_ref = unsafe { &*rec };
                let mut options = stats_options(rec.cast());
                options.recovery = false;
                let (sdk, source) = match create_ffi_stream_with(
                    server_url,
                    Arc::clone(&schema),
                    empty_headers,
                    options,
                )
                .await
                {
                    Ok(handles) => handles,
                    Err((message, _, _)) => panic!("create failed: {message}"),
                };
                let ipc = |id: i64, value: &str| {
                    batch_ipc_bytes(&create_test_record_batch(
                        Arc::clone(&schema),
                        vec![id],
                        vec![Some(value)],
                    ))
                };
                ingest_ffi_ipc_batch(source, ipc(1, "a")).await?;
                flush_ffi_stream(source).await?;
                // An open source must fail the recreate and leave the drain working.
                assert_eq!(
                    recreate(sdk, source, asynchronous).await,
                    (0, false, false, ZEROBUS_ERROR_INVALID_STATE)
                );
                ingest_ffi_ipc_batch(source, ipc(2, "b")).await?;
                assert!(
                    flush_ffi_stream(source).await.is_err(),
                    "the terminal error must fail flush"
                );
                assert!(
                    close_ffi_stream(source).await.is_err(),
                    "the terminal error must fail close at once"
                );
                // The good recreate hands the gate to the new stream.
                let (new_stream, success, retryable, code) =
                    recreate(sdk, source, asynchronous).await;
                assert!(success && !retryable && code == ZEROBUS_ERROR_NONE && new_stream != 0);
                // Freeing the source must keep the gate open for the new stream.
                tokio::task::spawn_blocking(move || {
                    zerobus_arrow_stream_free(source as *mut CArrowStream)
                })
                .await?;
                let before = lock(&rec_ref.events).len();
                let new_offset = ingest_ffi_ipc_batch(new_stream, ipc(3, "c")).await?;
                flush_ffi_stream(new_stream).await?;
                {
                    let events = lock(&rec_ref.events);
                    let fresh = &events[before..];
                    assert_struct_size(fresh);
                    assert_eq!(
                        count_kind(fresh, CStreamStatKind::BATCH_SENT, new_offset),
                        1,
                        "the new batch must report one sent stat after the source free"
                    );
                    assert_eq!(
                        count_kind(fresh, CStreamStatKind::BATCH_ACKED, new_offset),
                        1,
                        "the new batch must report one acked stat after the source free"
                    );
                }
                let mut free_done = free_stream_on_thread(new_stream);
                wait_free(&mut free_done, "free of recreated stream did not return").await;
                free_sdk(sdk).await;
                drop(unsafe { Box::from_raw(rec) });
            }
            Ok(())
        }

        // Blocks the recreate's second headers call.
        #[derive(Default)]
        struct HeadersGate {
            calls: AtomicUsize,
            gate: Gate,
        }

        extern "C" fn gated_headers(user_data: *mut c_void, out: *mut CHeaders) {
            let gate = unsafe { &*(user_data as *const HeadersGate) };
            let call = gate.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if call == 2 {
                gate.gate.park();
            }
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

        extern "C" fn free_headers_gate(user_data: *mut c_void) {
            drop(unsafe { Arc::from_raw(user_data as *const HeadersGate) });
        }

        /// A pending async recreate holds the stats gate after the source free,
        /// and the recreated stream keeps reporting stats.
        #[tokio::test]
        async fn ffi_stats_pending_async_recreate_holds_gate_after_source_free(
        ) -> Result<(), Box<dyn std::error::Error>> {
            let (_mock_server, server_url) = start_mock_flight_server().await?;
            let schema = create_test_arrow_schema();
            let rec = Box::into_raw(Box::new(StatsRecorder::default()));
            let rec_ref = unsafe { &*rec };
            let gate = Arc::new(HeadersGate::default());
            // The sync auth create also covers its stats wiring.
            let (sdk, source) = create_ffi_stream_with_auth(
                server_url,
                Arc::clone(&schema),
                gated_headers,
                Arc::into_raw(Arc::clone(&gate)) as usize,
                free_headers_gate,
                stats_options(rec.cast()),
            )
            .await
            .map_err(|e| e.0)?;
            assert_eq!(
                gate.calls.load(Ordering::SeqCst),
                1,
                "the source create must call the headers callback exactly once"
            );
            close_ffi_stream(source).await?;

            // The async recreate reuses the provider: its connection parks in the
            // headers callback while the test frees the source.
            let mut outcome = Recorder::new();
            let mut result = async_scheduling_result();
            assert!(zerobus_sdk_recreate_arrow_stream_async(
                sdk as *mut _,
                source as *mut _,
                Some(record_arrow_create_outcome),
                outcome.user_data,
                &mut result,
            ));
            gate.gate
                .wait_parked("the recreate must call the headers callback")
                .await;
            let mut free_done = free_stream_on_thread(source);
            wait_free(
                &mut free_done,
                "free of the source must return while the recreate is pending",
            )
            .await;
            gate.gate.open();
            assert_scheduled(&result);
            let created = next_outcome(&mut outcome.receiver).await;
            let ArrowAsyncValue::Stream(new_stream) = created.value else {
                panic!("expected stream")
            };
            assert!(created.success && created.error_code == ZEROBUS_ERROR_NONE && new_stream != 0);
            assert_eq!(outcome.calls.load(Ordering::SeqCst), 1);

            // The recreated stream still reports stats through the shared gate.
            let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("a")]);
            let offset = ingest_ffi_ipc_batch(new_stream, batch_ipc_bytes(&batch)).await?;
            flush_ffi_stream(new_stream).await?;
            {
                let events = lock(&rec_ref.events);
                assert_struct_size(&events);
                assert_eq!(count_kind(&events, CStreamStatKind::BATCH_SENT, offset), 1);
                assert_eq!(count_kind(&events, CStreamStatKind::BATCH_ACKED, offset), 1);
            }
            let mut free_done = free_stream_on_thread(new_stream);
            wait_free(
                &mut free_done,
                "free of the recreated stream did not return",
            )
            .await;
            free_sdk(sdk).await;
            drop(unsafe { Box::from_raw(rec) });
            Ok(())
        }

        /// Copy recreates keep the stats callback and return freeable handles.
        #[tokio::test]
        async fn ffi_stats_copy_recreate_reports_and_frees(
        ) -> Result<(), Box<dyn std::error::Error>> {
            for asynchronous in [false, true] {
                let (_mock_server, server_url) = start_mock_flight_server().await?;
                let schema = create_test_arrow_schema();
                let rec = Box::into_raw(Box::new(StatsRecorder::default()));
                let rec_ref = unsafe { &*rec };
                let (sdk, source) = create_ffi_stream_with(
                    server_url,
                    Arc::clone(&schema),
                    empty_headers,
                    stats_options(rec.cast()),
                )
                .await
                .map_err(|e| e.0)?;

                let foreign_batch =
                    create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("source")]);
                let (array, schema_ffi) = exported_counting_batch(
                    foreign_batch,
                    Arc::new(AtomicUsize::new(0)),
                    Arc::new(AtomicUsize::new(0)),
                );
                ingest_ffi_batch(source, array, schema_ffi).await?;
                flush_ffi_stream(source).await?;
                close_ffi_stream(source).await?;

                let recreated = if asynchronous {
                    let mut recorder = Recorder::new();
                    let mut result = async_scheduling_result();
                    assert!(zerobus_sdk_recreate_arrow_stream_with_copy_async(
                        sdk as *mut _,
                        source as *mut _,
                        Some(record_arrow_create_outcome),
                        recorder.user_data,
                        &mut result,
                    ));
                    assert_scheduled(&result);
                    let outcome = next_outcome(&mut recorder.receiver).await;
                    assert_eq!(recorder.calls.load(Ordering::SeqCst), 1);
                    assert!(outcome.success && !outcome.is_retryable);
                    assert_eq!(outcome.error_code, ZEROBUS_ERROR_NONE);
                    let ArrowAsyncValue::Stream(stream) = outcome.value else {
                        panic!("expected recreated stream")
                    };
                    stream
                } else {
                    let (stream, success, retryable, code, message) =
                        tokio::task::spawn_blocking(move || {
                            let mut result = async_scheduling_result();
                            let stream = zerobus_sdk_recreate_arrow_stream_with_copy(
                                sdk as *mut _,
                                source as *mut _,
                                &mut result,
                            );
                            let message = take_arrow_error_message(&mut result);
                            (
                                stream as usize,
                                result.success,
                                result.is_retryable,
                                result.error_code,
                                message,
                            )
                        })
                        .await?;
                    assert!(success, "{message:?}");
                    assert!(!retryable);
                    assert_eq!(code, ZEROBUS_ERROR_NONE);
                    assert_ne!(stream, 0);
                    stream
                };

                let mut source_free = free_stream_on_thread(source);
                wait_free(&mut source_free, "copy recreate source free failed").await;
                let before = lock(&rec_ref.events).len();
                let batch =
                    create_test_record_batch(Arc::clone(&schema), vec![2], vec![Some("recreated")]);
                let offset = ingest_ffi_ipc_batch(recreated, batch_ipc_bytes(&batch)).await?;
                flush_ffi_stream(recreated).await?;
                {
                    let events = lock(&rec_ref.events);
                    let recreated_events = &events[before..];
                    assert_struct_size(recreated_events);
                    assert_eq!(
                        count_kind(recreated_events, CStreamStatKind::BATCH_SENT, offset),
                        1,
                        "the copy-recreated stream must report a sent stat"
                    );
                    assert_eq!(
                        count_kind(recreated_events, CStreamStatKind::BATCH_ACKED, offset),
                        1,
                        "the copy-recreated stream must report an acked stat"
                    );
                }
                let mut recreated_free = free_stream_on_thread(recreated);
                wait_free(&mut recreated_free, "copy-recreated stream free failed").await;
                free_sdk(sdk).await;
                drop(unsafe { Box::from_raw(rec) });
            }
            Ok(())
        }
    }

    /// Schedules `zerobus_sdk_create_arrow_stream_with_auth_async` with a
    /// headers-provider auth and returns the recorder of its callback.
    fn schedule_create_with_auth_recorded(
        sdk: usize,
        schema: &arrow_schema::Schema,
        options: &zerobus_ffi::CArrowStreamConfigurationOptions,
    ) -> Recorder {
        let recorder = Recorder::new();
        let table = std::ffi::CString::new(TABLE_NAME).unwrap();
        let schema_bytes = schema_ipc_bytes(schema);
        let mut auth: CStreamAuth = unsafe { std::mem::zeroed() };
        auth.struct_size = std::mem::size_of::<CStreamAuth>();
        auth.kind = CStreamAuthKind::HEADERS_PROVIDER;
        auth.headers_callback = Some(empty_headers);
        let mut result = async_scheduling_result();
        assert!(zerobus_sdk_create_arrow_stream_with_auth_async(
            sdk as *mut _,
            table.as_ptr(),
            schema_bytes.as_ptr(),
            schema_bytes.len(),
            &auth,
            options,
            Some(record_arrow_create_outcome),
            recorder.user_data,
            &mut result,
        ));
        assert_scheduled(&result);
        recorder
    }

    #[tokio::test]
    async fn ffi_async_create_with_auth_returns_stream_that_ingests(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (server, url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let mut result = async_scheduling_result();
        let sdk = build_ffi_sdk(url, &mut result).map_err(|e| e.0)?;

        let mut create =
            schedule_create_with_auth_recorded(sdk, schema.as_ref(), &default_arrow_options());
        let outcome = next_outcome(&mut create.receiver).await;
        assert!(outcome.success && !outcome.is_retryable);
        assert_eq!(outcome.error_code, ZEROBUS_ERROR_NONE);
        let ArrowAsyncValue::Stream(stream) = outcome.value else {
            panic!("expected a stream")
        };
        assert_ne!(stream, 0);
        assert_callback_count(&create.calls, 1, "create").await;

        let batch = create_test_record_batch(schema, vec![1], vec![Some("a")]);
        assert_eq!(
            ingest_ffi_ipc_batch(stream, batch_ipc_bytes(&batch)).await?,
            0
        );
        flush_ffi_stream(stream).await?;
        close_ffi_stream(stream).await?;
        assert_eq!(server.get_batch_count().await, 1);
        free_ffi_handles(sdk, stream).await;
        Ok(())
    }

    /// What an unacked-batch callback saw. The callback frees the array, and
    /// the stream when set.
    struct UnackedRead {
        success: bool,
        error_code: i32,
        is_retryable: bool,
        null_pointers: bool,
        copies: Vec<Vec<u8>>,
    }

    struct UnackedReadState {
        free_stream: Option<usize>,
        sender: tokio::sync::mpsc::UnboundedSender<UnackedRead>,
    }

    extern "C" fn record_unacked_batches(
        batches: CArrowBatchArray,
        result: *const CResult,
        user_data: *mut c_void,
    ) {
        // One callback per schedule, so it takes the boxed state back.
        let state = unsafe { Box::from_raw(user_data as *mut UnackedReadState) };
        let result = unsafe { &*result };
        let copies = (0..batches.count)
            .map(|i| unsafe {
                std::slice::from_raw_parts(*batches.batches.add(i), *batches.lengths.add(i))
                    .to_vec()
            })
            .collect();
        let null_pointers = batches.batches.is_null() && batches.lengths.is_null();
        zerobus_arrow_free_batch_array(batches);
        if let Some(stream) = state.free_stream {
            zerobus_arrow_stream_free(stream as *mut _);
        }
        let _ = state.sender.send(UnackedRead {
            success: result.success,
            error_code: result.error_code,
            is_retryable: result.is_retryable,
            null_pointers,
            copies,
        });
    }

    fn decode_ipc_batch(bytes: &[u8]) -> RecordBatch {
        let mut reader =
            arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
        let batch = reader.next().expect("one batch").unwrap();
        assert!(reader.next().is_none(), "exactly one batch per IPC stream");
        batch
    }

    #[tokio::test]
    async fn ffi_async_unacked_batches_after_failure_returns_ipc_and_callback_frees_stream(
    ) -> Result<(), Box<dyn std::error::Error>> {
        for c_data in [false, true] {
            let (server, url) = start_mock_flight_server().await?;
            server
                .inject_responses(
                    TABLE_NAME,
                    vec![MockFlightResponse::Error {
                        status: Status::invalid_argument("invalid batch"),
                        delay_ms: 0,
                    }],
                )
                .await;
            let schema = create_test_arrow_schema();
            let mut options = default_arrow_options();
            options.recovery = false;
            let (sdk, stream) =
                create_ffi_stream_with(url, Arc::clone(&schema), empty_headers, options)
                    .await
                    .map_err(|e| e.0)?;
            // Read while the stream is still open, before any ingest can fail it.
            let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let user_data = Box::into_raw(Box::new(UnackedReadState {
                free_stream: None,
                sender,
            }));
            let mut result = async_scheduling_result();
            assert!(zerobus_arrow_stream_get_unacked_batches_async(
                stream as *mut _,
                Some(record_unacked_batches),
                user_data.cast(),
                &mut result,
            ));
            assert_scheduled(&result);
            let read = tokio::time::timeout(Duration::from_secs(20), receiver.recv())
                .await
                .expect("the unacked-batch callback must run")
                .expect("callback signal");
            assert_eq!(
                (read.success, read.is_retryable, read.error_code),
                (false, false, ZEROBUS_ERROR_INVALID_STATE),
                "c_data={c_data}"
            );
            assert!(
                read.copies.is_empty() && read.null_pointers,
                "c_data={c_data}"
            );

            let first_batch =
                create_test_record_batch(Arc::clone(&schema), vec![7], vec![Some("seven")]);
            let second_batch =
                create_test_record_batch(schema, vec![8, 9], vec![Some("eight"), Some("nine")]);
            let mut second_counted = c_data.then(|| {
                CountedBatch::new(
                    second_batch.clone(),
                    Arc::new(AtomicUsize::new(0)),
                    Arc::new(AtomicUsize::new(0)),
                )
            });
            let gate = ingest_and_hold(stream, batch_ipc_bytes(&first_batch)).await?;
            if let Some(second_counted) = second_counted.as_mut() {
                let mut second_ingest = schedule_ingest_c_data_recorded(stream, second_counted);
                expect_offset_ok(&mut second_ingest.receiver, 1).await;
            } else {
                assert_eq!(
                    ingest_ffi_ipc_batch(stream, batch_ipc_bytes(&second_batch)).await?,
                    1
                );
            }
            drop(gate);

            assert!(close_ffi_stream(stream).await.is_err(), "c_data={c_data}");

            let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let user_data = Box::into_raw(Box::new(UnackedReadState {
                free_stream: Some(stream),
                sender,
            }));
            let mut result = async_scheduling_result();
            assert!(zerobus_arrow_stream_get_unacked_batches_async(
                stream as *mut _,
                Some(record_unacked_batches),
                user_data.cast(),
                &mut result,
            ));
            assert_scheduled(&result);
            let read = tokio::time::timeout(Duration::from_secs(20), receiver.recv())
                .await
                .expect("the unacked-batch callback must run and free its stream")
                .expect("callback signal");
            assert!(read.success, "c_data={c_data}");
            assert_eq!(read.error_code, ZEROBUS_ERROR_NONE);
            assert_eq!(read.copies.len(), 2, "c_data={c_data}");
            assert_eq!(
                decode_ipc_batch(&read.copies[0]),
                first_batch,
                "first batch, c_data={c_data}"
            );
            assert_eq!(
                decode_ipc_batch(&read.copies[1]),
                second_batch,
                "second batch, c_data={c_data}"
            );
            if let Some(counted) = second_counted {
                // Freeing a C Data stream releases the imported buffers.
                counted.wait_for_array_release(1).await;
            }
            free_sdk(sdk).await;
        }
        Ok(())
    }

    /// Arrow stats through their own getter: the acked offset, the same
    /// values after close, and a recreated handle.
    #[tokio::test]
    async fn ffi_stats_arrow_getter_follows_ack_close_and_recreate(
    ) -> Result<(), Box<dyn std::error::Error>> {
        // The mock acks each batch on its own; the binding keeps it alive.
        let (_mock_server, server_url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let (sdk, source) = match create_ffi_stream_with(
            server_url,
            Arc::clone(&schema),
            empty_headers,
            default_arrow_options(),
        )
        .await
        {
            Ok(handles) => handles,
            Err((message, _, _)) => panic!("create failed: {message}"),
        };

        let mut result = async_scheduling_result();
        assert!(!zerobus_ffi::zerobus_arrow_stream_get_stats(
            source as *mut _,
            ptr::null_mut(),
            &mut result
        ));
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_POINTER);
        assert!(!result.is_retryable);
        zerobus_free_error_message(result.error_message);
        let mut short: zerobus_ffi::CStreamStats = unsafe { std::mem::zeroed() };
        short.struct_size = std::mem::size_of::<zerobus_ffi::CStreamStats>() - 1;
        short.records_in_flight = 123;
        let mut result = async_scheduling_result();
        assert!(!zerobus_ffi::zerobus_arrow_stream_get_stats(
            source as *mut _,
            &mut short,
            &mut result
        ));
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
        assert!(!result.is_retryable);
        assert_eq!(short.records_in_flight, 123);
        assert_eq!(
            short.struct_size,
            std::mem::size_of::<zerobus_ffi::CStreamStats>() - 1
        );
        zerobus_free_error_message(result.error_message);

        let batch =
            create_test_record_batch(Arc::clone(&schema), (0..10).collect(), vec![Some("x"); 10]);
        let offset = ingest_ffi_ipc_batch(source, batch_ipc_bytes(&batch)).await?;
        flush_ffi_stream(source).await?;
        let acked = arrow_stats(source).await;
        assert_eq!(acked, (0, true, offset, false));

        close_ffi_stream(source).await?;
        assert_eq!(arrow_stats(source).await, acked);

        // The recreated handle has its own reader and reports no error.
        let (new_stream, success, retryable, code, _) = recreate_sync(sdk, source).await;
        assert!(success && !retryable && code == ZEROBUS_ERROR_NONE && new_stream != 0);
        assert_eq!(arrow_stats(new_stream).await, (0, false, 0, false));

        tokio::task::spawn_blocking(move || {
            zerobus_ffi::zerobus_arrow_stream_free(new_stream as *mut CArrowStream)
        })
        .await?;
        free_ffi_handles(sdk, source).await;
        Ok(())
    }

    /// Reads (records in flight, has acked, last acked offset, has error).
    async fn arrow_stats(stream: usize) -> (u64, bool, i64, bool) {
        use zerobus_ffi::{zerobus_arrow_stream_get_stats, CStreamStats};
        tokio::task::spawn_blocking(move || {
            let mut stats: CStreamStats = unsafe { std::mem::zeroed() };
            stats.struct_size = std::mem::size_of::<CStreamStats>();
            let mut result = async_scheduling_result();
            let ok = zerobus_arrow_stream_get_stats(
                stream as *mut CArrowStream,
                &mut stats,
                &mut result,
            );
            assert!(ok, "get failed with error code {}", result.error_code);
            zerobus_ffi::zerobus_free_error_message(result.error_message);
            (
                stats.records_in_flight,
                stats.has_last_acked_offset,
                stats.last_acked_offset,
                stats.has_last_error,
            )
        })
        .await
        .unwrap()
    }
}
