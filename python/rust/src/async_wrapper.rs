use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use pyo3::prelude::*;
use pyo3::types::PyString;
use pyo3::IntoPyObjectExt;
use pyo3::{PyTraverseError, PyVisit};
use pyo3_async_runtimes::tokio::future_into_py;
use tokio::sync::RwLock;

use databricks_zerobus_ingest_sdk::{
    PersistentStream as RustPersistentStream, StreamBuilder, ZerobusSdk as RustSdk,
    ZerobusStream as RustStream,
};

use crate::arrow;
use crate::arrow::{ArrowStreamConfigurationOptions, AsyncZerobusArrowStream};
use crate::auth::{HeadersProviderWrapper, IdpCallbackHolder, IdpSupplier};
use crate::common::{
    apply_grpc_options, encoded_record_to_pybytes, extract_record_payload, extract_record_payloads,
    map_error, RecordFormat, StreamConfigurationOptions, TableProperties, SDK_IDENTIFIER_PREFIX,
};
use crate::persistent::{PersistentConfig, PersistentStreamSettings};
use crate::unary::{build_unary_client_async, UnaryAuthArgs, UnaryClientOptions};

// =============================================================================
// STREAM-BUILDER HELPERS
// =============================================================================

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
// ACK FUTURE FOR LEGACY API
// =============================================================================

type AckFutureInner = Pin<Box<dyn Future<Output = PyResult<i64>> + Send + 'static>>;

/// A future that resolves with the acknowledgment ID of an ingested record.
/// This future can only be awaited once.
#[pyclass(name = "RecordIngestionFuture")]
pub struct PyAckFuture {
    inner: Arc<Mutex<Option<AckFutureInner>>>,
}

impl PyAckFuture {
    pub fn new(future: impl Future<Output = PyResult<i64>> + Send + 'static) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Some(Box::pin(future)))),
        }
    }
}

#[pymethods]
impl PyAckFuture {
    fn __await__<'py>(slf: PyRef<'_, Self>, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner_clone = slf.inner.clone();

        let rust_future = async move {
            let future_opt = {
                let mut guard = inner_clone.lock().unwrap();
                guard.take()
            };
            if let Some(future) = future_opt {
                future.await
            } else {
                Err(PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                    "RecordIngestionFuture has already been awaited.",
                ))
            }
        };
        future_into_py(py, rust_future)
    }

    fn __repr__(&self) -> &'static str {
        "<RecordIngestionFuture (pending)>"
    }
}

// =============================================================================
// ZEROBUS STREAM (ASYNC)
// =============================================================================

#[pyclass]
pub struct ZerobusStream {
    pub(crate) inner: Arc<RwLock<RustStream>>,
    format: RecordFormat,
    /// For a federated stream, a strong reference to the IdP callback holder (the
    /// native supplier holds only a weak one). Exposed to the cyclic GC via
    /// `__traverse__`/`__clear__` so an `owner -> stream -> holder -> callback ->
    /// owner` cycle is collectable. `None` for OAuth / headers-provider streams.
    idp_holder: Option<Py<IdpCallbackHolder>>,
}

#[pymethods]
#[allow(deprecated)]
impl ZerobusStream {
    /// Let the cyclic GC see the strong reference to the IdP callback holder, so a
    /// self-referential owner/stream/callback cycle can be collected.
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(holder) = &self.idp_holder {
            visit.call(holder)?;
        }
        Ok(())
    }

    /// Drop the strong reference when the GC breaks a cycle (the native supplier's
    /// weak reference then resolves to `None`; the stream is being torn down).
    fn __clear__(&mut self) {
        self.idp_holder = None;
    }
    /// Ingest a record and return a future that can be awaited for acknowledgment (legacy API)
    #[deprecated(
        since = "0.3.0",
        note = "Use ingest_record_offset() instead for better performance"
    )]
    fn ingest_record<'py>(
        &self,
        py: Python<'py>,
        payload: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let record_payload = extract_record_payload(payload, self.format)?;
        let stream_clone = self.inner.clone();
        // For a federated stream, carry a strong reference to the callback holder
        // through both the enqueue and the returned ack future. Like the native
        // stream Arc, the returned awaitable outlives this call, and a recovery
        // driven by `wait_for_offset` may need to mint a fresh token; keeping the
        // holder alive means the IdP callback stays reachable even if the caller
        // has released the Python stream before awaiting.
        let idp_holder = self.idp_holder.as_ref().map(|h| h.clone_ref(py));

        // Stage 1: enqueue, get offset. Stage 2: lazy wait_for_offset.
        let outer_future = async move {
            let offset = {
                let stream_guard = stream_clone.read().await;
                stream_guard
                    .ingest_record_offset(record_payload)
                    .await
                    .map_err(map_error)?
            };

            let stream_for_ack = stream_clone.clone();
            let wait_future = async move {
                // Held for the whole ack wait so a recovery-driven mint can still
                // resolve the (weakly-held) IdP callback; dropped when the ack
                // future completes.
                let _idp_holder = idp_holder;
                let stream_guard = stream_for_ack.read().await;
                stream_guard
                    .wait_for_offset(offset)
                    .await
                    .map_err(map_error)?;
                Ok::<i64, PyErr>(offset)
            };
            Ok::<PyAckFuture, PyErr>(PyAckFuture::new(wait_future))
        };

        future_into_py(py, outer_future)
    }

    /// Ingest a single record and return the offset ID (async)
    fn ingest_record_offset<'py>(
        &self,
        py: Python<'py>,
        payload: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let record_payload = extract_record_payload(payload, self.format)?;
        let stream = self.inner.clone();

        future_into_py(py, async move {
            let guard = stream.read().await;
            let offset = guard
                .ingest_record_offset(record_payload)
                .await
                .map_err(map_error)?;
            Ok(offset)
        })
    }

    /// Ingest a single record without waiting (fire-and-forget async)
    fn ingest_record_nowait(&self, payload: &Bound<'_, PyAny>) -> PyResult<()> {
        let record_payload = extract_record_payload(payload, self.format)?;
        let stream = self.inner.clone();

        pyo3_async_runtimes::tokio::get_runtime().spawn(async move {
            let guard = stream.read().await;
            let _ = guard.ingest_record_offset(record_payload).await;
        });

        Ok(())
    }

    /// Ingest a batch of records and return one offset for the whole batch (async)
    fn ingest_records_offset<'py>(
        &self,
        py: Python<'py>,
        payloads: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let record_payloads = extract_record_payloads(payloads, self.format)?;
        let stream = self.inner.clone();

        future_into_py(py, async move {
            if record_payloads.is_empty() {
                return Ok(None);
            }
            let guard = stream.read().await;
            let offset = guard
                .ingest_records_offset(record_payloads)
                .await
                .map_err(map_error)?;
            Ok(offset)
        })
    }

    /// Ingest a batch of records without waiting (async)
    fn ingest_records_nowait(&self, payloads: &Bound<'_, PyAny>) -> PyResult<()> {
        let record_payloads = extract_record_payloads(payloads, self.format)?;
        let stream = self.inner.clone();

        pyo3_async_runtimes::tokio::get_runtime().spawn(async move {
            let guard = stream.read().await;
            let _ = guard.ingest_records_offset(record_payloads).await;
        });

        Ok(())
    }

    /// Wait for a specific offset to be acknowledged (async)
    fn wait_for_offset<'py>(&self, py: Python<'py>, offset: i64) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.inner.clone();
        future_into_py(py, async move {
            let guard = stream.read().await;
            guard.wait_for_offset(offset).await.map_err(map_error)?;
            Ok(())
        })
    }

    /// Flush the stream (async)
    fn flush<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.inner.clone();
        future_into_py(py, async move {
            let guard = stream.read().await;
            guard.flush().await.map_err(map_error)?;
            Ok(())
        })
    }

    /// Close the stream (async)
    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.inner.clone();
        future_into_py(py, async move {
            let mut guard = stream.write().await;
            guard.close().await.map_err(map_error)?;
            Ok(())
        })
    }

    /// Get unacknowledged records
    fn get_unacked_records<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.inner.clone();

        future_into_py(py, async move {
            let guard = stream.read().await;
            let records = guard.get_unacked_records().await.map_err(map_error)?;

            Python::attach(|py| {
                let out: Vec<Py<PyAny>> = records
                    .map(|r| encoded_record_to_pybytes(py, r))
                    .collect::<PyResult<_>>()?;
                Ok(out)
            })
        })
    }

    /// Get unacknowledged batches
    fn get_unacked_batches<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.inner.clone();

        future_into_py(py, async move {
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
    }
}

// =============================================================================
// PERSISTENT STREAM (ASYNC)
// =============================================================================

#[pyclass(name = "PersistentStream")]
pub struct PersistentStream {
    inner: Arc<RwLock<RustPersistentStream>>,
    format: RecordFormat,
    /// Captured when the stream opens; neither value changes afterwards.
    stream_id: Option<String>,
    resume_watermark: Option<i64>,
}

#[pymethods]
impl PersistentStream {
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

    /// Ingest a single record and return its offset once queued (async)
    fn ingest_record_offset<'py>(
        &self,
        py: Python<'py>,
        payload: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let record_payload = extract_record_payload(payload, self.format)?;
        let stream = self.inner.clone();

        future_into_py(py, async move {
            let guard = stream.read().await;
            let offset = guard
                .ingest_record_offset(record_payload)
                .await
                .map_err(map_error)?;
            Ok(offset)
        })
    }

    /// Ingest a batch of records and return one offset for the whole batch (async).
    /// Returns `None` for an empty batch.
    fn ingest_records_offset<'py>(
        &self,
        py: Python<'py>,
        payloads: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let record_payloads = extract_record_payloads(payloads, self.format)?;
        let stream = self.inner.clone();

        future_into_py(py, async move {
            if record_payloads.is_empty() {
                return Ok(None);
            }
            let guard = stream.read().await;
            guard
                .ingest_records_offset(record_payloads)
                .await
                .map_err(map_error)
        })
    }

    /// Wait for a specific offset to be acknowledged (async)
    fn wait_for_offset<'py>(&self, py: Python<'py>, offset: i64) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.inner.clone();
        future_into_py(py, async move {
            let guard = stream.read().await;
            guard.wait_for_offset(offset).await.map_err(map_error)?;
            Ok(())
        })
    }

    /// Flush the stream (async)
    fn flush<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.inner.clone();
        future_into_py(py, async move {
            let guard = stream.read().await;
            guard.flush().await.map_err(map_error)?;
            Ok(())
        })
    }

    /// Close the stream (async)
    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.inner.clone();
        future_into_py(py, async move {
            let mut guard = stream.write().await;
            guard.close().await.map_err(map_error)?;
            Ok(())
        })
    }
}

// =============================================================================
// ZEROBUS SDK (ASYNC)
// =============================================================================

#[pyclass]
pub struct ZerobusSdk {
    pub(crate) inner: Arc<RwLock<RustSdk>>,
}

#[pymethods]
impl ZerobusSdk {
    #[new]
    #[pyo3(signature = (host, unity_catalog_url, application_name = None, connection_per_stream = true, producer_id = None))]
    fn new(
        host: String,
        unity_catalog_url: String,
        application_name: Option<String>,
        connection_per_stream: bool,
        producer_id: Option<Bound<'_, PyString>>,
    ) -> PyResult<Self> {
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
        let sdk = builder.build().map_err(map_error)?;

        Ok(ZerobusSdk {
            inner: Arc::new(RwLock::new(sdk)),
        })
    }

    /// Set whether to use TLS (default: true).
    ///
    /// Kept as a no-op for backwards compatibility. Rust SDK 2.0.0 removed the
    /// underlying field; TLS is always controlled via the SDK builder.
    fn set_use_tls<'py>(&self, py: Python<'py>, _use_tls: bool) -> PyResult<Bound<'py, PyAny>> {
        future_into_py(py, async move { Ok(()) })
    }

    /// Create stream with client credentials (async)
    #[pyo3(signature = (client_id, client_secret, table_properties, options = None))]
    fn create_stream<'py>(
        &self,
        py: Python<'py>,
        client_id: String,
        client_secret: String,
        table_properties: &TableProperties,
        options: Option<StreamConfigurationOptions>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let sdk = self.inner.clone();
        let table_properties = table_properties.clone();
        let opts = options.unwrap_or_default();
        opts.validate()?;
        let format = table_properties.resolve_format(opts.record_type)?;

        future_into_py(py, async move {
            let sdk_guard = sdk.read().await;
            let builder = sdk_guard.stream_builder().oauth(client_id, client_secret);
            let builder = apply_table_and_format(builder, &table_properties);
            let builder = apply_grpc_options(builder, &opts)?;
            let stream = builder.build().await.map_err(map_error)?;
            Ok(ZerobusStream {
                inner: Arc::new(RwLock::new(stream)),
                format,
                idp_holder: None,
            })
        })
    }

    /// Create stream with custom headers provider (async)
    #[pyo3(signature = (table_properties, headers_provider, options = None))]
    fn create_stream_with_headers_provider<'py>(
        &self,
        py: Python<'py>,
        table_properties: &TableProperties,
        headers_provider: Py<PyAny>,
        options: Option<StreamConfigurationOptions>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let sdk = self.inner.clone();
        let table_properties = table_properties.clone();
        let opts = options.unwrap_or_default();
        opts.validate()?;
        let provider = Arc::new(HeadersProviderWrapper::new(headers_provider));
        let format = table_properties.resolve_format(opts.record_type)?;

        future_into_py(py, async move {
            let sdk_guard = sdk.read().await;
            let builder = sdk_guard.stream_builder().headers_provider(provider);
            let builder = apply_table_and_format(builder, &table_properties);
            let builder = apply_grpc_options(builder, &opts)?;
            let stream = builder.build().await.map_err(map_error)?;
            Ok(ZerobusStream {
                inner: Arc::new(RwLock::new(stream)),
                format,
                idp_holder: None,
            })
        })
    }

    /// Create stream authenticated with a Databricks personal access token (async)
    #[pyo3(signature = (table_properties, token, options = None))]
    fn create_stream_pat<'py>(
        &self,
        py: Python<'py>,
        table_properties: &TableProperties,
        token: String,
        options: Option<StreamConfigurationOptions>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let sdk = self.inner.clone();
        let table_properties = table_properties.clone();
        let opts = options.unwrap_or_default();
        opts.validate()?;
        let format = table_properties.resolve_format(opts.record_type)?;

        future_into_py(py, async move {
            let sdk_guard = sdk.read().await;
            let builder = sdk_guard.stream_builder().personal_access_token(token);
            let builder = apply_table_and_format(builder, &table_properties);
            let builder = apply_grpc_options(builder, &opts)?;
            let stream = builder.build().await.map_err(map_error)?;
            Ok(ZerobusStream {
                inner: Arc::new(RwLock::new(stream)),
                format,
                idp_holder: None,
            })
        })
    }

    /// Create a stream with external-IdP federation (RFC 8693 token exchange)
    /// (async). `idp_supplier` is a fresh handle built per `create_stream`; its
    /// stable cache identity (not its `Arc`) partitions the account-level token
    /// cache, so reusing one `FederatedToken` shares its cached Databricks token.
    /// The stream takes the sole retained strong reference to the supplier's
    /// GC-visible `IdpCallbackHolder` (the native supplier holds only a weak one),
    /// so a self-referential owner/stream/callback cycle stays collectable.
    /// `databricks_client_id` is `Some` for workload identity federation and `None`
    /// for account-level.
    #[pyo3(signature = (table_properties, idp_supplier, databricks_client_id = None, options = None))]
    fn create_stream_federated<'py>(
        &self,
        py: Python<'py>,
        table_properties: &TableProperties,
        idp_supplier: PyRef<'_, IdpSupplier>,
        databricks_client_id: Option<String>,
        options: Option<StreamConfigurationOptions>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let sdk = self.inner.clone();
        let table_properties = table_properties.clone();
        let opts = options.unwrap_or_default();
        opts.validate()?;
        let format = table_properties.resolve_format(opts.record_type)?;
        let supplier = idp_supplier.supplier.clone();
        // Take the strong, GC-visible reference to the callback holder from the
        // supplier handle and move it onto the stream; the native supplier keeps
        // only its weak reference. `holder` is `Some` for any freshly built handle;
        // it is `None` only after the cyclic GC has cleared this handle.
        let idp_holder = idp_supplier
            .holder
            .as_ref()
            .ok_or_else(|| {
                PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                    "federated IdP supplier handle has already been cleared",
                )
            })?
            .clone_ref(py);

        future_into_py(py, async move {
            let sdk_guard = sdk.read().await;
            let builder = sdk_guard.stream_builder();
            let builder = builder.federated_auth(supplier, databricks_client_id);
            let builder = apply_table_and_format(builder, &table_properties);
            let builder = apply_grpc_options(builder, &opts)?;
            let stream = builder.build().await.map_err(map_error)?;
            Ok(ZerobusStream {
                inner: Arc::new(RwLock::new(stream)),
                format,
                idp_holder: Some(idp_holder),
            })
        })
    }

    /// Create a unary client without opening a stream.
    #[pyo3(signature = (table_name, options = None, *, client_id = None, client_secret = None, headers_provider = None, personal_access_token = None, idp_supplier = None, databricks_client_id = None))]
    // One keyword argument per auth mode; the Python layer passes exactly one.
    #[allow(clippy::too_many_arguments)]
    fn create_unary_client<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        options: Option<UnaryClientOptions>,
        client_id: Option<String>,
        client_secret: Option<String>,
        headers_provider: Option<Py<PyAny>>,
        personal_access_token: Option<String>,
        idp_supplier: Option<Py<IdpSupplier>>,
        databricks_client_id: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        build_unary_client_async(
            py,
            self.inner.clone(),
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

    /// Open a new persistent (Eos) stream, or resume one when `resume_stream_id` is set (async)
    #[pyo3(signature = (table_properties, settings, resume_stream_id = None))]
    fn open_persistent_stream<'py>(
        &self,
        py: Python<'py>,
        table_properties: &TableProperties,
        settings: &PersistentStreamSettings,
        resume_stream_id: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let sdk = self.inner.clone();
        let config = PersistentConfig::resolve(py, settings, table_properties)?;
        let format = config.format();

        future_into_py(py, async move {
            let sdk_guard = sdk.read().await;
            let stream = config
                .open(&sdk_guard, resume_stream_id)
                .await
                .map_err(map_error)?;
            Ok(PersistentStream {
                stream_id: stream.stream_id().map(str::to_owned),
                resume_watermark: stream.resume_watermark(),
                inner: Arc::new(RwLock::new(stream)),
                format,
            })
        })
    }

    /// Create a new Arrow Flight stream with OAuth authentication (async).
    #[pyo3(signature = (table_name, schema_ipc_bytes, client_id, client_secret, options = None))]
    fn create_arrow_stream<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        schema_ipc_bytes: Vec<u8>,
        client_id: String,
        client_secret: String,
        options: Option<ArrowStreamConfigurationOptions>,
    ) -> PyResult<Bound<'py, PyAny>> {
        arrow::create_arrow_stream_async(
            &self.inner,
            py,
            table_name,
            schema_ipc_bytes,
            client_id,
            client_secret,
            options,
        )
    }

    /// Create a new Arrow Flight stream with custom headers provider (async).
    #[pyo3(signature = (table_name, schema_ipc_bytes, headers_provider, options = None))]
    fn create_arrow_stream_with_headers_provider<'py>(
        &self,
        py: Python<'py>,
        table_name: String,
        schema_ipc_bytes: Vec<u8>,
        headers_provider: Py<PyAny>,
        options: Option<ArrowStreamConfigurationOptions>,
    ) -> PyResult<Bound<'py, PyAny>> {
        arrow::create_arrow_stream_with_headers_provider_async(
            &self.inner,
            py,
            table_name,
            schema_ipc_bytes,
            headers_provider,
            options,
        )
    }

    /// Recreate a closed Arrow stream (async).
    ///
    /// `handoff` is internal: see `recreate_stream`.
    #[pyo3(signature = (old_stream, *, handoff = None))]
    fn recreate_arrow_stream<'py>(
        &self,
        py: Python<'py>,
        old_stream: &AsyncZerobusArrowStream,
        handoff: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        arrow::recreate_arrow_stream_async(&self.inner, py, old_stream, handoff)
    }

    /// Recreate a stream from an old stream (async)
    ///
    /// `handoff` is internal to `zerobus.sdk.aio`: an object whose `finish` is
    /// called when this recreate ends, with the new stream as soon as the core
    /// recreate returns, or with no stream when it fails or its future is
    /// dropped. If the awaiting task is cancelled first, the new stream stays in
    /// `handoff`, and a retry waits for `finish` instead of racing this recreate.
    #[pyo3(signature = (old_stream, *, handoff = None))]
    fn recreate_stream<'py>(
        &self,
        py: Python<'py>,
        old_stream: &ZerobusStream,
        handoff: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let sdk = self.inner.clone();
        let old_stream_inner = old_stream.inner.clone();
        let format = old_stream.format;
        // Carry the strong holder reference across recovery, or the native
        // supplier's weak reference would resolve to None on the new stream.
        let idp_holder = old_stream.idp_holder.as_ref().map(|h| h.clone_ref(py));

        recreate_into_py(py, handoff, async move {
            let guard = old_stream_inner.read().await;
            let sdk_guard = sdk.read().await;
            let new_stream = sdk_guard
                .recreate_stream(&*guard)
                .await
                .map_err(map_error)?;
            Ok(ZerobusStream {
                inner: Arc::new(RwLock::new(new_stream)),
                format,
                idp_holder,
            })
        })
    }
}

/// Runs a native recreate as an asyncio future that ends `handoff` (see
/// [`RecreateHandoff`]): `finish(stream)` before the new stream reaches the
/// event loop, or `finish()` when `recreate` fails or the future is dropped.
pub(crate) fn recreate_into_py<'py, F, T>(
    py: Python<'py>,
    handoff: Option<Py<PyAny>>,
    recreate: F,
) -> PyResult<Bound<'py, PyAny>>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: for<'a> IntoPyObject<'a> + Send + 'static,
{
    // Made outside the future, so dropping a future that never ran still ends
    // the handoff.
    let handoff = RecreateHandoff::new(handoff);

    future_into_py(py, async move {
        let stream = recreate.await?;
        Python::attach(|py| {
            let stream = stream.into_py_any(py)?;
            handoff.finish(py, &stream);
            Ok(stream)
        })
    })
}

/// TESTING ONLY: runs `handoff` through [`recreate_into_py`] with a fake core
/// recreate. It returns `stream`, or with `pending` it never ends, so a cancel
/// drops it. Python tests use it to check when the native recreate calls
/// `finish`.
#[cfg(feature = "testing")]
#[pyfunction]
#[pyo3(signature = (handoff, stream, *, pending = false))]
pub(crate) fn _recreate_with_handoff<'py>(
    py: Python<'py>,
    handoff: Py<PyAny>,
    stream: Py<PyAny>,
    pending: bool,
) -> PyResult<Bound<'py, PyAny>> {
    recreate_into_py(py, Some(handoff), async move {
        if pending {
            std::future::pending::<()>().await;
        }
        Ok(stream)
    })
}

/// Ends the caller's recreate handoff: `finish(stream)` once the core recreate
/// returns, or `finish()` when the recreate fails or its future is dropped, for
/// example after the awaiting task was cancelled. A retry waits for this, so it
/// never races the recreate it follows.
pub(crate) struct RecreateHandoff(Option<Py<PyAny>>);

impl RecreateHandoff {
    pub(crate) fn new(handoff: Option<Py<PyAny>>) -> Self {
        Self(handoff)
    }

    /// Gives the new stream to the handoff before the result reaches the event
    /// loop, so a cancel at that point does not drop the stream.
    pub(crate) fn finish(mut self, py: Python<'_>, stream: &Py<PyAny>) {
        if let Some(handoff) = self.0.take() {
            // A failed `finish` must not lose the stream: the caller still gets it.
            let _ = handoff.call_method1(py, "finish", (stream.clone_ref(py),));
        }
    }
}

impl Drop for RecreateHandoff {
    fn drop(&mut self) {
        if let Some(handoff) = self.0.take() {
            Python::attach(|py| {
                // Nothing to report to: the recreate failed or was dropped.
                let _ = handoff.call_method0(py, "finish");
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use pyo3::ffi::c_str;
    use pyo3::types::PyDict;

    use super::*;

    #[test]
    fn recreate_handoff_finishes_once_with_the_stream_or_on_drop() {
        Python::initialize();
        Python::attach(|py| {
            let locals = PyDict::new(py);
            py.run(
                c_str!(
                    r#"
class Handoff:
    def __init__(self):
        self.calls = []
    def finish(self, *args):
        self.calls.append(args)
finished = Handoff()
dropped = Handoff()
stream = object()
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
            let get = |name: &str| locals.get_item(name).unwrap().unwrap().unbind();
            let stream = get("stream");

            RecreateHandoff::new(Some(get("finished"))).finish(py, &stream);
            drop(RecreateHandoff::new(Some(get("dropped"))));
            // Without a handoff, neither path calls anything.
            RecreateHandoff::new(None).finish(py, &stream);
            drop(RecreateHandoff::new(None));

            let calls: (usize, bool, Vec<usize>) = py
                .eval(
                    c_str!(
                        "(len(finished.calls), finished.calls[0] == (stream,), [len(c) for c in dropped.calls])"
                    ),
                    Some(&locals),
                    Some(&locals),
                )
                .unwrap()
                .extract()
                .unwrap();
            // finish(stream) once after the core recreate; finish() once on drop.
            assert_eq!(calls, (1, true, vec![0]));
        });
    }
}
