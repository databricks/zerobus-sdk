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
    async fn ffi_arrow_stats_respects_output_size_before_and_after_flush(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::mem::{offset_of, size_of};
        use zerobus_ffi::{zerobus_arrow_stream_stats, CStreamStats};

        // Test a C caller that omits trailing padding as well as a full-size caller.
        const PREFIX: usize = offset_of!(CStreamStats, last_error_is_retryable) + size_of::<bool>();
        #[repr(C, align(16))]
        struct Buffer([u8; size_of::<CStreamStats>() + 1]);
        let (_server, url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("IPC")]);
        let (sdk, stream) = create_ffi_stream(url, schema).await?;
        for (size, expected_offset) in [(PREFIX, -1), (size_of::<CStreamStats>(), 0)] {
            if expected_offset == 0 {
                assert_eq!(
                    ingest_ffi_ipc_batch(stream, batch_ipc_bytes(&batch)).await?,
                    0
                );
                flush_ffi_stream(stream).await?;
            }
            let mut buffer = Buffer([0xa5; size_of::<CStreamStats>() + 1]);
            let out = buffer.0.as_mut_ptr().cast::<CStreamStats>();
            // SAFETY: Buffer has room and alignment for the entire struct.
            unsafe { out.cast::<usize>().write(size) };
            assert!(zerobus_arrow_stream_stats(stream as *mut _, out));
            // SAFETY: a successful write initializes every field through the final bool.
            let stats = unsafe { &*out };
            assert_eq!(stats.struct_size, size);
            assert_eq!(stats.records_in_flight, 0);
            assert_eq!(stats.last_acked_offset, expected_offset);
            assert!(stats.last_error_message.is_null());
            assert_eq!(buffer.0[size], 0xa5);
        }
        free_ffi_handles(sdk, stream).await;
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
    async fn ffi_failed_ipc_decode_does_not_break_admission(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (_server, url) = start_mock_flight_server().await?;
        let schema = create_test_arrow_schema();
        let batch = create_test_record_batch(Arc::clone(&schema), vec![1], vec![Some("IPC")]);
        let (sdk, stream) = create_ffi_stream(url, schema).await?;
        let error = ingest_ffi_ipc_batch(stream, b"bad".to_vec())
            .await
            .unwrap_err();
        assert!(error.contains("Invalid Arrow IPC bytes"), "{error}");
        assert_eq!(
            ingest_ffi_ipc_batch(stream, batch_ipc_bytes(&batch)).await?,
            0
        );
        close_ffi_stream(stream).await?;
        let error = ingest_ffi_ipc_batch(stream, b"bad".to_vec())
            .await
            .unwrap_err();
        assert!(error.contains("Stream is closed"), "{error}");
        free_ffi_handles(sdk, stream).await;
        Ok(())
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
            Some(create_arrow_callback),
            data,
            &mut result,
        ));
        assert!(result.success);
        let (stream, success, _) = rx.await?;
        assert!(success && stream != 0);
        let stream = stream as usize;

        let mut oversized = default_arrow_options();
        oversized.max_inflight_batches = tokio::sync::Semaphore::MAX_PERMITS as u64 + 1;
        let (rx, data) = callback_data();
        assert!(zerobus_sdk_create_arrow_stream_with_auth_async(
            sdk as *mut _,
            table.as_ptr(),
            schema_bytes.as_ptr(),
            schema_bytes.len(),
            &auth,
            &oversized,
            Some(create_arrow_callback),
            data,
            &mut result,
        ));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), rx).await??,
            (0, false, zerobus_ffi::ZEROBUS_ERROR_INVALID_ARGUMENT)
        );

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
            Some(offset_callback),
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
            Some(offset_callback),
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
            Some(bool_callback),
            data,
            &mut result
        ));
        assert_eq!(rx.await?, (1, true, 0));
        let (rx, data) = callback_data();
        assert!(zerobus_arrow_stream_wait_for_offset_async(
            stream as *mut _,
            1,
            Some(bool_callback),
            data,
            &mut result
        ));
        assert_eq!(rx.await?, (1, true, 0));
        let (rx, data) = callback_data();
        assert!(zerobus_arrow_stream_close_async(
            stream as *mut _,
            Some(bool_callback),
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
            Some(offset_callback),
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
                    Some(offset_callback),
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
                    Some(offset_callback),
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
            Some(bool_callback),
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
                Some(offset_callback),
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
            Some(bool_callback),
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
            Some(schedule_from_callback),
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
                Some(create_and_free_callback),
                Box::into_raw(Box::new(tx)).cast(),
                &mut result
            )
        );
        // Once scheduled, the task owns an SDK reference through stream creation.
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
        assert_eq!((count, success), (1, true));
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
        // An empty flush would succeed. A flush that includes this batch must
        // instead report the server's specific rejection.
        server
            .inject_responses(
                TABLE_NAME,
                vec![MockFlightResponse::Error {
                    status: Status::invalid_argument("ordered batch rejected"),
                    delay_ms: 0,
                }],
            )
            .await;
        let schema = create_test_arrow_schema();
        let (sdk, stream) = create_ffi_stream(server_url, Arc::clone(&schema)).await?;
        // SAFETY: the handle remains live until the test frees it.
        let core = unsafe { &*(stream as *const ZerobusArrowStream) };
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
            Some(offset_callback),
            data,
            &mut result
        ));
        tokio::time::timeout(Duration::from_secs(5), reached.notified()).await?;
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let mut flush = tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            let mut result = sized_result();
            let success = zerobus_arrow_stream_flush(stream as *mut _, &mut result);
            (success, take_result_error(&mut result))
        });
        started_rx.await?;
        let early = tokio::time::timeout(Duration::from_millis(100), &mut flush).await;
        barrier.release();
        assert!(early.is_err(), "flush finished before admission: {early:?}");
        let (success, error) = tokio::time::timeout(Duration::from_secs(5), flush).await??;
        assert!(!success);
        assert!(
            error
                .as_deref()
                .is_some_and(|s| s.contains("ordered batch rejected")),
            "{error:?}"
        );
        assert_eq!(rx.await?, (0, true, 0));
        assert_eq!(server.get_batch_count().await, 1);
        free_ffi_handles(sdk, stream).await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn source_free_cannot_clear_a_scheduled_replay() -> Result<(), Box<dyn std::error::Error>>
    {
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
                        delay_ms: 0,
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

        // SAFETY: both hooks are armed while the caller still owns the source.
        let source = unsafe { &*(old as *const ZerobusArrowStream) };
        let (reached, proceed) = source.arm_unacked_snapshot_barrier().await;
        let cleared = source.arm_retained_batches_cleared_notify().await;
        let mut barrier = TestBarrierGuard(Some(proceed));
        let (rx, data) = callback_data();
        let mut result = sized_result();
        assert!(
            zerobus_ffi::zerobus_sdk_recreate_arrow_stream_with_copy_async(
                sdk as *mut _,
                old as *mut _,
                Some(create_arrow_callback),
                data,
                &mut result
            )
        );
        tokio::time::timeout(Duration::from_secs(5), reached.notified()).await?;
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let free = tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            zerobus_arrow_stream_free(old as *mut _)
        });
        started_rx.await?;
        let early = tokio::time::timeout(Duration::from_millis(100), cleared.notified()).await;
        barrier.release();
        assert!(
            early.is_err(),
            "free cleared the source before replay took its snapshot"
        );
        let (replacement, success, _) = tokio::time::timeout(Duration::from_secs(5), rx).await??;
        assert!(success && replacement != 0);
        tokio::time::timeout(Duration::from_secs(5), free).await??;
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        flush_ffi_stream(replacement as usize).await?;
        assert_eq!(
            server.get_batch_count().await,
            2,
            "replacement missed the retained batch"
        );
        free_ffi_handles(sdk, replacement as usize).await;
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
            assert!(
                zerobus_ffi::zerobus_sdk_recreate_arrow_stream_with_copy_async(
                    sdk as *mut _,
                    old as *mut _,
                    Some(create_arrow_callback),
                    data,
                    &mut result
                )
            );
            let (stream, success, _) = tokio::time::timeout(Duration::from_secs(5), rx).await??;
            assert!(success && stream != 0);
            stream as usize
        } else {
            tokio::task::spawn_blocking(move || {
                let mut result = sized_result();
                let stream = zerobus_ffi::zerobus_sdk_recreate_arrow_stream_with_copy(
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
        let new_ref = unsafe { &*(new as *const ZerobusArrowStream) };
        assert!(!arrow_stream_has_ingested_c_data(new_ref));
        tokio::time::timeout(
            Duration::from_secs(5),
            server.delayed_ack_armed().notified(),
        )
        .await?;
        let duplicate = async_recreate(sdk, old).await.unwrap_err();
        assert!(
            duplicate
                == format!(
                    "recreate failed: {}",
                    zerobus_ffi::ZEROBUS_ERROR_INVALID_STATE
                ),
            "{duplicate}"
        );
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
            usize::from(old_first),
            "only the source may own foreign buffers"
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

    async fn async_recreate(sdk: usize, stream: usize) -> Result<usize, String> {
        let (rx, data) = callback_data();
        let mut result = sized_result();
        if !zerobus_ffi::zerobus_sdk_recreate_arrow_stream_with_copy_async(
            sdk as *mut _,
            stream as *mut _,
            Some(create_arrow_callback),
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
        unsafe { &*(old as *const ZerobusArrowStream) }.fail_replay_after_first_for_test();
        let mut result = sized_result();
        let (rx, data) = callback_data();
        assert!(
            zerobus_ffi::zerobus_sdk_recreate_arrow_stream_with_copy_async(
                sdk as *mut _,
                old as *mut _,
                Some(create_arrow_callback),
                data,
                &mut result
            )
        );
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
        assert!(
            zerobus_ffi::zerobus_sdk_recreate_arrow_stream_with_copy_async(
                sdk as *mut _,
                old as *mut _,
                Some(create_arrow_callback),
                data,
                &mut result
            )
        );
        let (new, success, _) = tokio::time::timeout(Duration::from_secs(10), rx).await??;
        assert!(success && new != 0);
        flush_ffi_stream(new as usize).await?;
        zerobus_arrow_stream_free(old as *mut _);
        free_ffi_handles(sdk, new as usize).await;
        assert_eq!(arrays.load(Ordering::SeqCst), 2);
        assert_eq!(schemas.load(Ordering::SeqCst), 2);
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

    use databricks_zerobus_ingest_sdk::internal::arrow_stream_has_ingested_c_data;
    use databricks_zerobus_ingest_sdk::ZerobusArrowStream;
    use tonic::Status;
    use zerobus_ffi::{
        zerobus_arrow_stream_close_async, zerobus_arrow_stream_flush_async,
        zerobus_arrow_stream_free, zerobus_arrow_stream_ingest_batch_async,
        zerobus_arrow_stream_ingest_c_data_async, zerobus_arrow_stream_is_closed,
        zerobus_arrow_stream_wait_for_offset_async, zerobus_free_error_message, zerobus_sdk_free,
        zerobus_sdk_recreate_arrow_stream, zerobus_sdk_recreate_arrow_stream_async, CArrowStream,
        CResult, ZEROBUS_ERROR_INVALID_ARGUMENT, ZEROBUS_ERROR_INVALID_POINTER,
        ZEROBUS_ERROR_INVALID_STATE, ZEROBUS_ERROR_NONE, ZEROBUS_ERROR_STREAM_CLOSED,
    };

    use super::ffi_c_data_lifetime_tests::{
        batch_ipc_bytes, bin_header_callback, close_ffi_stream, create_ffi_stream,
        create_ffi_stream_with, create_ffi_stream_with_user_data, default_arrow_options,
        empty_headers, exported_counting_batch, flush_ffi_stream, free_counter, free_ffi_handles,
        ingest_ffi_batch, ingest_ffi_ipc_batch, wait_for_release_count, CountedBatch,
        TestBarrierGuard,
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
            "Invalid argument: Cannot recreate an Arrow stream that imported C Data.";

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

        for closed in [false, true] {
            if closed {
                close_ffi_stream(stream).await?;
            }
            let before = (
                server.get_do_put_times().await.len(),
                array_releases.load(Ordering::SeqCst),
                schema_releases.load(Ordering::SeqCst),
            );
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
        free_ffi_handles(sdk, stream).await;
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
        assert_callback_count(&close.calls, 0, "close").await;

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
        let mut second = CountedBatch::with_gated_array_release(
            batch,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            gate_rx,
            entered_tx,
        );
        let mut second_ingest = schedule_ingest_c_data_recorded(stream, &mut second);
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
}
