use std::ops::Deref;
use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString};
use pyo3::{PyTraverseError, PyVisit};
use tokio::runtime::Runtime;
use tokio::sync::RwLock;

use databricks_zerobus_ingest_sdk::{
    PersistentStream as RustPersistentStream, StreamBuilder, ZerobusSdk as RustSdk,
    ZerobusStream as RustStream,
};

use crate::arrow;
use crate::arrow::{ArrowStreamConfigurationOptions, ZerobusArrowStream};
use crate::auth::{HeadersProviderWrapper, IdpSupplier};
use crate::common::{
    apply_grpc_options, encoded_record_to_pybytes, extract_record_payload, extract_record_payloads,
    map_error, RecordFormat, StreamConfigurationOptions, TableProperties, SDK_IDENTIFIER_PREFIX,
};
use crate::persistent::{PersistentConfig, PersistentStreamSettings};
use crate::unary::{build_unary_client, UnaryAuthArgs, UnaryClient, UnaryClientOptions};

/// A Tokio runtime that is shut down in the background on its last drop, never joined:
/// a joining drop panics on a runtime worker and can hang waiting for the GIL.
pub(crate) struct OwnedRuntime(Option<Runtime>);

impl Deref for OwnedRuntime {
    type Target = Runtime;

    fn deref(&self) -> &Runtime {
        self.0.as_ref().expect("runtime exists until drop")
    }
}

impl Drop for OwnedRuntime {
    fn drop(&mut self) {
        // A joining drop panics on a runtime worker (e.g. GC during a supplier call).
        // It can also hang if a worker is waiting for the GIL held by this thread.
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

// =============================================================================
// STREAM-BUILDER HELPERS
// =============================================================================

/// Apply table name + record-format selection (proto/avro/json) to the builder.
fn apply_table_and_format<'a>(
    builder: StreamBuilder<'a>,
    table_properties: &TableProperties,
) -> StreamBuilder<'a> {
    let builder = builder.table(table_properties.table_name.clone());
    match table_properties.descriptor_proto.clone() {
        Some(descriptor) => builder.compiled_proto(descriptor),
        None => {
            if let Some(schema) = table_properties.avro_schema.clone() {
                return builder.avro(schema);
            }
            builder.json()
        }
    }
}

// =============================================================================
// RECORD ACKNOWLEDGMENT (legacy, returned by deprecated ingest_record)
// =============================================================================

#[pyclass]
pub struct RecordAcknowledgment {
    stream: Arc<RwLock<RustStream>>,
    runtime: Arc<OwnedRuntime>,
    offset: i64,
    done: bool,
    /// For a federated or headers-provider stream, a strong reference to the
    /// callback holder (`IdpCallbackHolder` or `HeadersProviderHolder`), carried
    /// from the originating `ZerobusStream`. The acknowledgment keeps the native
    /// stream alive (via `stream` above) even after the caller releases the Python
    /// stream, so it must also keep the callback reachable: `wait_for_ack` can
    /// drive a recovery that needs fresh headers or a fresh IdP token. Exposed to
    /// the cyclic GC via `__traverse__`/`__clear__` so an `owner -> acknowledgment -> holder ->
    /// callback -> owner` cycle stays collectable. `None` for OAuth and PAT
    /// streams.
    auth_holder: Option<Py<PyAny>>,
}

#[pymethods]
impl RecordAcknowledgment {
    /// Let the cyclic GC see the strong reference to the callback holder.
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(holder) = &self.auth_holder {
            visit.call(holder)?;
        }
        Ok(())
    }

    /// Drop the strong reference when the GC breaks a cycle.
    fn __clear__(&mut self) {
        self.auth_holder = None;
    }

    /// Wait for the acknowledgment and return the offset ID.
    /// This method can only be called once.
    #[pyo3(signature = (_timeout_sec = None))]
    pub fn wait_for_ack(&mut self, py: Python, _timeout_sec: Option<f64>) -> PyResult<i64> {
        crate::runtime::check_not_in_callback()?;
        if self.done {
            return Err(PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                "wait_for_ack has already been called.",
            ));
        }
        let stream = self.stream.clone();
        let runtime = self.runtime.clone();
        let offset = self.offset;

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                guard.wait_for_offset(offset).await.map_err(map_error)
            })
        })?;

        self.done = true;
        Ok(offset)
    }

    /// Check if the acknowledgment is done
    pub fn is_done(&self) -> bool {
        self.done
    }
}

// =============================================================================
// ZEROBUS STREAM
// =============================================================================

#[pyclass]
pub struct ZerobusStream {
    inner: Arc<RwLock<RustStream>>,
    runtime: Arc<OwnedRuntime>,
    format: RecordFormat,
    /// For a federated or headers-provider stream, a strong reference to the
    /// callback holder (`IdpCallbackHolder` or `HeadersProviderHolder`; the
    /// native side holds only a weak one). Exposed to the cyclic GC via
    /// `__traverse__`/`__clear__` so an `owner -> stream -> holder -> callback ->
    /// owner` cycle is collectable. `None` for OAuth and PAT streams.
    auth_holder: Option<Py<PyAny>>,
}

#[pymethods]
#[allow(deprecated)]
impl ZerobusStream {
    /// Let the cyclic GC see the strong reference to the callback holder, so a
    /// self-referential owner/stream/callback cycle can be collected.
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(holder) = &self.auth_holder {
            visit.call(holder)?;
        }
        Ok(())
    }

    /// Drop the strong reference when the GC breaks a cycle (the native side's
    /// weak reference then resolves to `None`; the stream is being torn down).
    fn __clear__(&mut self) {
        self.auth_holder = None;
    }
    /// Ingest a single record and return RecordAcknowledgment (legacy API)
    #[deprecated(
        since = "0.3.0",
        note = "Use ingest_record_offset() instead for better performance"
    )]
    fn ingest_record(
        &self,
        py: Python,
        payload: &Bound<'_, PyAny>,
    ) -> PyResult<RecordAcknowledgment> {
        crate::runtime::check_not_in_callback()?;
        let record_payload = extract_record_payload(payload, self.format)?;
        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        // Stage 1: enqueue and get the offset.
        let offset = py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                guard
                    .ingest_record_offset(record_payload)
                    .await
                    .map_err(map_error)
            })
        })?;

        Ok(RecordAcknowledgment {
            stream: self.inner.clone(),
            runtime: self.runtime.clone(),
            offset,
            done: false,
            // Carry the callback holder (IdP callback or headers provider) so the
            // acknowledgment keeps it reachable for as long as it owns the native
            // stream: `wait_for_ack` may drive a recovery that needs fresh headers
            // or a fresh IdP token, even after the caller has released the Python
            // stream.
            auth_holder: self.auth_holder.as_ref().map(|h| h.clone_ref(py)),
        })
    }

    /// Ingest a single record and return the offset directly (optimized API)
    fn ingest_record_offset(&self, py: Python, payload: &Bound<'_, PyAny>) -> PyResult<i64> {
        crate::runtime::check_not_in_callback()?;
        let record_payload = extract_record_payload(payload, self.format)?;
        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                guard
                    .ingest_record_offset(record_payload)
                    .await
                    .map_err(map_error)
            })
        })
    }

    /// Ingest a single record without waiting for acknowledgment (fire-and-forget)
    fn ingest_record_nowait(&self, payload: &Bound<'_, PyAny>) -> PyResult<()> {
        let record_payload = extract_record_payload(payload, self.format)?;
        let stream = self.inner.clone();

        self.runtime.spawn(async move {
            let guard = stream.read().await;
            let _ = guard.ingest_record_offset(record_payload).await;
        });

        Ok(())
    }

    /// Ingest multiple records and return one offset for the whole batch (batch API)
    fn ingest_records_offset(
        &self,
        py: Python,
        payloads: &Bound<'_, PyAny>,
    ) -> PyResult<Option<i64>> {
        crate::runtime::check_not_in_callback()?;
        let record_payloads = extract_record_payloads(payloads, self.format)?;
        if record_payloads.is_empty() {
            return Ok(None);
        }

        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                guard
                    .ingest_records_offset(record_payloads)
                    .await
                    .map_err(map_error)
            })
        })
    }

    /// Ingest multiple records without waiting for acknowledgments (batch fire-and-forget)
    fn ingest_records_nowait(&self, payloads: &Bound<'_, PyAny>) -> PyResult<()> {
        let record_payloads = extract_record_payloads(payloads, self.format)?;
        let stream = self.inner.clone();

        self.runtime.spawn(async move {
            let guard = stream.read().await;
            let _ = guard.ingest_records_offset(record_payloads).await;
        });

        Ok(())
    }

    /// Wait for a specific offset to be acknowledged
    #[pyo3(signature = (offset, timeout_sec = None))]
    fn wait_for_offset(&self, py: Python, offset: i64, timeout_sec: Option<f64>) -> PyResult<()> {
        let _ = timeout_sec; // Timeout is handled internally by the Rust SDK
        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                guard.wait_for_offset(offset).await.map_err(map_error)
            })
        })
    }

    /// Flush the stream, waiting for all pending records to be acknowledged
    fn flush(&self, py: Python) -> PyResult<()> {
        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                guard.flush().await.map_err(map_error)
            })
        })
    }

    /// Close the stream gracefully
    fn close(&self, py: Python) -> PyResult<()> {
        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let mut guard = stream.write().await;
                guard.close().await.map_err(map_error)
            })
        })
    }

    /// Get unacknowledged records
    fn get_unacked_records(&self, py: Python) -> PyResult<Vec<Py<PyAny>>> {
        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                let records = guard.get_unacked_records().await.map_err(map_error)?;

                Python::attach(|py| {
                    let out: Vec<Py<PyAny>> = records
                        .map(|record| encoded_record_to_pybytes(py, record))
                        .collect::<PyResult<_>>()?;
                    Ok(out)
                })
            })
        })
    }

    /// Get unacknowledged batches
    fn get_unacked_batches(&self, py: Python) -> PyResult<Vec<Vec<Py<PyAny>>>> {
        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                let batches = guard.get_unacked_batches().await.map_err(map_error)?;

                Python::attach(|py| {
                    let out: Vec<Vec<Py<PyAny>>> = batches
                        .into_iter()
                        .map(|batch| {
                            batch
                                .into_iter()
                                .map(|r| encoded_record_to_pybytes(py, r))
                                .collect::<PyResult<_>>()
                        })
                        .collect::<PyResult<_>>()?;
                    Ok(out)
                })
            })
        })
    }
}

// =============================================================================
// PERSISTENT STREAM
// =============================================================================

#[pyclass(name = "PersistentStream")]
pub struct PersistentStream {
    inner: Arc<RwLock<RustPersistentStream>>,
    runtime: Arc<OwnedRuntime>,
    format: RecordFormat,
    /// Captured when the stream opens; neither value changes afterwards.
    stream_id: Option<String>,
    resume_watermark: Option<i64>,
    /// For a headers-provider stream, the strong reference to the provider's
    /// holder (the native side holds only a weak one), visible to the cyclic GC.
    auth_holder: Option<Py<PyAny>>,
}

#[pymethods]
impl PersistentStream {
    /// Let the cyclic GC see the strong reference to the provider's holder.
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(holder) = &self.auth_holder {
            visit.call(holder)?;
        }
        Ok(())
    }

    /// Drop the strong reference when the GC breaks a cycle.
    fn __clear__(&mut self) {
        self.auth_holder = None;
    }

    /// The durable stream identity. Persist it to resume the stream later.
    #[getter]
    fn stream_id(&self) -> Option<String> {
        self.stream_id.clone()
    }

    /// The offset the server had committed when the stream opened, or `None` if nothing was
    /// committed yet. A new stream created with an `offset_id_seed` above 0 reports
    /// `offset_id_seed - 1`, and so does a resume before its first commit.
    #[getter]
    fn resume_watermark(&self) -> Option<i64> {
        self.resume_watermark
    }

    /// Whether the stream is closed. A close that is in progress counts as closed.
    #[getter]
    fn is_closed(&self) -> bool {
        match self.inner.try_read() {
            Ok(guard) => guard.is_closed(),
            Err(_) => true,
        }
    }

    /// Ingest a single record and return its offset once queued
    fn ingest_record_offset(&self, py: Python, payload: &Bound<'_, PyAny>) -> PyResult<i64> {
        crate::runtime::check_not_in_callback()?;
        let record_payload = extract_record_payload(payload, self.format)?;
        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                guard
                    .ingest_record_offset(record_payload)
                    .await
                    .map_err(map_error)
            })
        })
    }

    /// Ingest multiple records and return one offset for the whole batch.
    /// Returns `None` for an empty batch.
    fn ingest_records_offset(
        &self,
        py: Python,
        payloads: &Bound<'_, PyAny>,
    ) -> PyResult<Option<i64>> {
        crate::runtime::check_not_in_callback()?;
        let record_payloads = extract_record_payloads(payloads, self.format)?;
        if record_payloads.is_empty() {
            return Ok(None);
        }

        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                guard
                    .ingest_records_offset(record_payloads)
                    .await
                    .map_err(map_error)
            })
        })
    }

    /// Wait for a specific offset to be acknowledged
    fn wait_for_offset(&self, py: Python, offset: i64) -> PyResult<()> {
        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                guard.wait_for_offset(offset).await.map_err(map_error)
            })
        })
    }

    /// Flush the stream, waiting for all pending records to be acknowledged
    fn flush(&self, py: Python) -> PyResult<()> {
        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = stream.read().await;
                guard.flush().await.map_err(map_error)
            })
        })
    }

    /// Close the stream gracefully
    fn close(&self, py: Python) -> PyResult<()> {
        let stream = self.inner.clone();
        let runtime = self.runtime.clone();

        py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let mut guard = stream.write().await;
                guard.close().await.map_err(map_error)
            })
        })
    }
}

// =============================================================================
// ZEROBUS SDK
// =============================================================================

#[pyclass]
pub struct ZerobusSdk {
    pub(crate) inner: Arc<RwLock<RustSdk>>,
    pub(crate) runtime: Arc<OwnedRuntime>,
}

#[pymethods]
impl ZerobusSdk {
    #[new]
    // `no_tls` is TESTING ONLY (conformance harness); see `testing` feature in Cargo.toml.
    #[pyo3(signature = (host, unity_catalog_url, application_name = None, connection_per_stream = true, no_tls = false, producer_id = None))]
    fn new(
        host: String,
        unity_catalog_url: String,
        application_name: Option<String>,
        connection_per_stream: bool,
        no_tls: bool,
        producer_id: Option<Bound<'_, PyString>>,
    ) -> PyResult<Self> {
        let runtime = Arc::new(OwnedRuntime(Some(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .map_err(|e| {
                    PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                        "Failed to create tokio runtime: {:?}",
                        e
                    ))
                })?,
        )));

        let py_version = env!("CARGO_PKG_VERSION");
        let sdk_identifier = format!("{}/{}", SDK_IDENTIFIER_PREFIX, py_version);

        let builder = RustSdk::builder()
            .endpoint(host)
            .unity_catalog_url(unity_catalog_url)
            .sdk_identifier(sdk_identifier)
            .connection_per_stream(connection_per_stream);
        let builder = match application_name {
            Some(application_name) => builder.application_name(application_name),
            None => builder,
        };
        let builder = match producer_id {
            Some(producer_id) => {
                // A lone surrogate becomes U+FFFD, which build() rejects, so a bad
                // id raises NonRetriableException instead of UnicodeEncodeError.
                builder.producer_id(producer_id.to_string_lossy().into_owned())
            }
            None => builder,
        };
        let builder = if no_tls {
            // TESTING ONLY: plaintext http:// to a local mock. Requires the `testing` feature.
            #[cfg(feature = "testing")]
            {
                builder.no_tls()
            }
            #[cfg(not(feature = "testing"))]
            {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "no_tls is testing-only; build the wheel with --features testing",
                ));
            }
        } else {
            builder
        };
        let inner = builder.build().map_err(map_error)?;

        Ok(Self {
            inner: Arc::new(RwLock::new(inner)),
            runtime,
        })
    }

    /// Set whether to use TLS (default: true).
    ///
    /// Kept as a no-op for backwards compatibility. Rust SDK 2.0.0 removed the
    /// underlying field; TLS is always controlled via the SDK builder. This
    /// method is retained so existing code keeps loading.
    fn set_use_tls(&self, _py: Python, _use_tls: bool) -> PyResult<()> {
        Ok(())
    }

    /// Open a new persistent (Eos) stream, or resume one when `resume_stream_id` is set
    #[pyo3(signature = (table_properties, settings, resume_stream_id = None))]
    fn open_persistent_stream(
        &self,
        py: Python,
        table_properties: &TableProperties,
        settings: &PersistentStreamSettings,
        resume_stream_id: Option<String>,
    ) -> PyResult<PersistentStream> {
        crate::runtime::check_not_in_callback()?;
        let mut config = PersistentConfig::resolve(py, settings, table_properties)?;
        let format = config.format();
        let auth_holder = config.take_auth_holder();
        let sdk = self.inner.clone();
        let runtime = self.runtime.clone();

        let stream = py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let sdk_guard = sdk.read().await;
                config
                    .open(&sdk_guard, resume_stream_id)
                    .await
                    .map_err(map_error)
            })
        })?;

        Ok(PersistentStream {
            stream_id: stream.stream_id().map(str::to_owned),
            resume_watermark: stream.resume_watermark(),
            inner: Arc::new(RwLock::new(stream)),
            runtime: self.runtime.clone(),
            format,
            auth_holder,
        })
    }

    /// Create a new stream with OAuth authentication
    #[pyo3(signature = (client_id, client_secret, table_properties, options = None))]
    fn create_stream(
        &self,
        py: Python,
        client_id: String,
        client_secret: String,
        table_properties: TableProperties,
        options: Option<StreamConfigurationOptions>,
    ) -> PyResult<ZerobusStream> {
        crate::runtime::check_not_in_callback()?;
        let opts = options.unwrap_or_default();
        opts.validate()?;

        let format = table_properties.resolve_format(opts.record_type)?;
        let sdk = self.inner.clone();
        let runtime = self.runtime.clone();
        let runtime_for_stream = self.runtime.clone();

        let stream = py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let sdk_guard = sdk.read().await;
                let builder = sdk_guard.stream_builder().oauth(client_id, client_secret);
                let builder = apply_table_and_format(builder, &table_properties);
                let builder = apply_grpc_options(builder, &opts)?;
                builder.build().await.map_err(map_error)
            })
        })?;

        Ok(ZerobusStream {
            inner: Arc::new(RwLock::new(stream)),
            runtime: runtime_for_stream,
            format,
            auth_holder: None,
        })
    }

    /// Create a new stream with custom headers provider
    #[pyo3(signature = (table_properties, headers_provider, options = None))]
    fn create_stream_with_headers_provider(
        &self,
        py: Python,
        table_properties: TableProperties,
        headers_provider: Py<PyAny>,
        options: Option<StreamConfigurationOptions>,
    ) -> PyResult<ZerobusStream> {
        crate::runtime::check_not_in_callback()?;
        let opts = options.unwrap_or_default();
        opts.validate()?;

        let format = table_properties.resolve_format(opts.record_type)?;
        let (provider, holder) = HeadersProviderWrapper::new(py, headers_provider)?;
        let provider = Arc::new(provider);
        let sdk = self.inner.clone();
        let runtime = self.runtime.clone();
        let runtime_for_stream = self.runtime.clone();

        let stream = py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let sdk_guard = sdk.read().await;
                let builder = sdk_guard.stream_builder().headers_provider(provider);
                let builder = apply_table_and_format(builder, &table_properties);
                let builder = apply_grpc_options(builder, &opts)?;
                builder.build().await.map_err(map_error)
            })
        })?;

        Ok(ZerobusStream {
            inner: Arc::new(RwLock::new(stream)),
            runtime: runtime_for_stream,
            format,
            auth_holder: Some(holder.into_any()),
        })
    }

    /// Create a new stream authenticated with a Databricks personal access token
    #[pyo3(signature = (table_properties, token, options = None))]
    fn create_stream_pat(
        &self,
        py: Python,
        table_properties: TableProperties,
        token: String,
        options: Option<StreamConfigurationOptions>,
    ) -> PyResult<ZerobusStream> {
        crate::runtime::check_not_in_callback()?;
        let opts = options.unwrap_or_default();
        opts.validate()?;

        let format = table_properties.resolve_format(opts.record_type)?;
        let sdk = self.inner.clone();
        let runtime = self.runtime.clone();
        let runtime_for_stream = self.runtime.clone();

        let stream = py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let sdk_guard = sdk.read().await;
                let builder = sdk_guard.stream_builder().personal_access_token(token);
                let builder = apply_table_and_format(builder, &table_properties);
                let builder = apply_grpc_options(builder, &opts)?;
                builder.build().await.map_err(map_error)
            })
        })?;

        Ok(ZerobusStream {
            inner: Arc::new(RwLock::new(stream)),
            runtime: runtime_for_stream,
            format,
            auth_holder: None,
        })
    }

    /// TESTING ONLY: create a stream with no authentication headers (`no_auth`).
    /// Always present; without the `testing` feature it raises `ValueError`.
    #[pyo3(signature = (table_properties, options = None))]
    fn create_stream_no_auth(
        &self,
        py: Python,
        table_properties: TableProperties,
        options: Option<StreamConfigurationOptions>,
    ) -> PyResult<ZerobusStream> {
        crate::runtime::check_not_in_callback()?;
        #[cfg(feature = "testing")]
        {
            let opts = options.unwrap_or_default();
            opts.validate()?;

            let format = table_properties.resolve_format(opts.record_type)?;
            let sdk = self.inner.clone();
            let runtime = self.runtime.clone();
            let runtime_for_stream = self.runtime.clone();

            let stream = py.detach(|| {
                crate::runtime::block_on(&runtime, async move {
                    let sdk_guard = sdk.read().await;
                    let builder = sdk_guard.stream_builder().no_auth();
                    let builder = apply_table_and_format(builder, &table_properties);
                    let builder = apply_grpc_options(builder, &opts)?;
                    builder.build().await.map_err(map_error)
                })
            })?;

            Ok(ZerobusStream {
                inner: Arc::new(RwLock::new(stream)),
                runtime: runtime_for_stream,
                format,
                auth_holder: None,
            })
        }
        #[cfg(not(feature = "testing"))]
        {
            let _ = (py, table_properties, options);
            Err(pyo3::exceptions::PyValueError::new_err(
                "no_auth is testing-only; build the wheel with --features testing",
            ))
        }
    }

    /// Create a new stream with external-IdP federation (RFC 8693 token
    /// exchange). `idp_supplier` is a fresh handle built per `create_stream`; its
    /// stable cache identity (not its `Arc`) partitions the account-level token
    /// cache, so reusing one `FederatedToken` shares its cached Databricks token.
    /// The stream takes the sole retained strong reference to the supplier's
    /// GC-visible `IdpCallbackHolder` (the native supplier holds only a weak one),
    /// so a self-referential owner/stream/callback cycle stays collectable.
    /// `databricks_client_id` is `Some` for workload identity federation and `None`
    /// for account-level.
    #[pyo3(signature = (table_properties, idp_supplier, databricks_client_id = None, options = None))]
    fn create_stream_federated(
        &self,
        py: Python,
        table_properties: TableProperties,
        idp_supplier: PyRef<'_, IdpSupplier>,
        databricks_client_id: Option<String>,
        options: Option<StreamConfigurationOptions>,
    ) -> PyResult<ZerobusStream> {
        crate::runtime::check_not_in_callback()?;
        let opts = options.unwrap_or_default();
        opts.validate()?;
        let format = table_properties.resolve_format(opts.record_type)?;
        let supplier = idp_supplier.supplier.clone();
        // Take the strong, GC-visible reference to the callback holder from the
        // supplier handle and move it onto the stream; the native supplier keeps
        // only its weak reference. `holder` is `Some` for any freshly built handle;
        // it is `None` only after the cyclic GC has cleared this handle.
        let auth_holder = idp_supplier
            .holder
            .as_ref()
            .ok_or_else(|| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                    "federated IdP supplier handle has already been cleared",
                )
            })?
            .clone_ref(py)
            .into_any();
        let sdk = self.inner.clone();
        let runtime = self.runtime.clone();
        let runtime_for_stream = self.runtime.clone();

        let stream = py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let sdk_guard = sdk.read().await;
                let builder = sdk_guard.stream_builder();
                let builder = builder.federated_auth(supplier, databricks_client_id);
                let builder = apply_table_and_format(builder, &table_properties);
                let builder = apply_grpc_options(builder, &opts)?;
                builder.build().await.map_err(map_error)
            })
        })?;

        Ok(ZerobusStream {
            inner: Arc::new(RwLock::new(stream)),
            runtime: runtime_for_stream,
            format,
            auth_holder: Some(auth_holder),
        })
    }

    /// Create a unary client. Exactly one authentication mode must be given:
    /// `client_id` with `client_secret`, `headers_provider`,
    /// `personal_access_token`, or `idp_supplier` (with `databricks_client_id`
    /// for workload identity federation). See `create_stream_federated` for the
    /// supplier handle.
    #[pyo3(signature = (
        table_name,
        options = None,
        *,
        client_id = None,
        client_secret = None,
        headers_provider = None,
        personal_access_token = None,
        idp_supplier = None,
        databricks_client_id = None
    ))]
    // One keyword argument per auth mode; the Python layer passes exactly one.
    #[allow(clippy::too_many_arguments)]
    fn create_unary_client(
        &self,
        py: Python,
        table_name: String,
        options: Option<UnaryClientOptions>,
        client_id: Option<String>,
        client_secret: Option<String>,
        headers_provider: Option<Py<PyAny>>,
        personal_access_token: Option<String>,
        idp_supplier: Option<Py<IdpSupplier>>,
        databricks_client_id: Option<String>,
    ) -> PyResult<UnaryClient> {
        build_unary_client(
            py,
            self.inner.clone(),
            self.runtime.clone(),
            table_name,
            options,
            UnaryAuthArgs {
                client_id,
                client_secret,
                headers_provider,
                personal_access_token,
                idp_supplier,
                databricks_client_id,
            },
        )
    }

    /// Create a new Arrow Flight stream with OAuth authentication.
    ///
    #[pyo3(signature = (table_name, schema_ipc_bytes, client_id, client_secret, options = None))]
    fn create_arrow_stream(
        &self,
        py: Python,
        table_name: String,
        schema_ipc_bytes: &Bound<'_, PyBytes>,
        client_id: String,
        client_secret: String,
        options: Option<&ArrowStreamConfigurationOptions>,
    ) -> PyResult<ZerobusArrowStream> {
        arrow::create_arrow_stream_sync(
            &self.inner,
            &self.runtime,
            py,
            table_name,
            schema_ipc_bytes.as_bytes(),
            client_id,
            client_secret,
            options,
        )
    }

    /// Create a new Arrow Flight stream with custom headers provider.
    #[pyo3(signature = (table_name, schema_ipc_bytes, headers_provider, options = None))]
    fn create_arrow_stream_with_headers_provider(
        &self,
        py: Python,
        table_name: String,
        schema_ipc_bytes: &Bound<'_, PyBytes>,
        headers_provider: Py<PyAny>,
        options: Option<&ArrowStreamConfigurationOptions>,
    ) -> PyResult<ZerobusArrowStream> {
        arrow::create_arrow_stream_with_headers_provider_sync(
            &self.inner,
            &self.runtime,
            py,
            table_name,
            schema_ipc_bytes.as_bytes(),
            headers_provider,
            options,
        )
    }

    /// Recreate a closed Arrow stream with the same configuration.
    fn recreate_arrow_stream(
        &self,
        py: Python,
        old_stream: &ZerobusArrowStream,
    ) -> PyResult<ZerobusArrowStream> {
        arrow::recreate_arrow_stream_sync(&self.inner, &self.runtime, py, old_stream)
    }

    /// Recreate a closed stream with the same configuration
    fn recreate_stream(&self, py: Python, old_stream: &ZerobusStream) -> PyResult<ZerobusStream> {
        crate::runtime::check_not_in_callback()?;
        let sdk = self.inner.clone();
        let old_stream_inner = old_stream.inner.clone();
        let runtime = self.runtime.clone();
        let runtime_for_stream = self.runtime.clone();

        let new_stream = py.detach(|| {
            crate::runtime::block_on(&runtime, async move {
                let guard = old_stream_inner.read().await;
                let sdk_guard = sdk.read().await;
                sdk_guard.recreate_stream(&*guard).await.map_err(map_error)
            })
        })?;

        Ok(ZerobusStream {
            inner: Arc::new(RwLock::new(new_stream)),
            runtime: runtime_for_stream,
            format: old_stream.format,
            // Carry the strong holder reference across recovery, or the native
            // side's weak reference would resolve to None on the new stream.
            auth_holder: old_stream.auth_holder.as_ref().map(|h| h.clone_ref(py)),
        })
    }
}
