//! Unary `InsertRecords` clients, options and result.

use std::future::Future;
use std::sync::Arc;

use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBool;
use pyo3::{PyTraverseError, PyVisit};
use pyo3_async_runtimes::tokio::future_into_py;
use tokio::runtime::Runtime;

use databricks_zerobus_ingest_sdk::stream_options::defaults;
use databricks_zerobus_ingest_sdk::{UnaryClient as RustUnaryClient, UnaryClientBuilder};

use crate::auth::{HeadersProviderWrapper, IdpCallbackHolder, IdpSupplier};
use crate::common::{
    extract_record_payload, extract_record_payloads, map_error, OverLimit, PayloadLimit,
    RecordFormat, RecordType,
};

/// `RecordType.JSON`; unary clients accept no other explicit format.
const RECORD_TYPE_JSON: i32 = 2;

/// Options for a unary client. The defaults are the Rust core's.
///
/// `server_lack_of_ack_timeout_ms` and `max_ingest_payload_bytes` must be greater
/// than 0 and `record_type` must be `UNSPECIFIED` or `JSON`; creating the client
/// raises `ValueError` otherwise. An integer option outside the 64-bit range
/// raises `ValueError` and one given a `bool` raises `TypeError`, both at once.
#[pyclass(from_py_object)]
#[derive(Clone, Debug)]
pub struct UnaryClientOptions {
    #[pyo3(get, set)]
    pub recovery: bool,
    #[pyo3(get)]
    pub recovery_retries: i64,
    #[pyo3(get)]
    pub recovery_backoff_ms: i64,
    #[pyo3(get)]
    pub server_lack_of_ack_timeout_ms: i64,
    #[pyo3(get)]
    pub max_ingest_payload_bytes: i64,
    #[pyo3(get, set)]
    pub record_type: RecordType,
}

impl Default for UnaryClientOptions {
    fn default() -> Self {
        Self {
            recovery: defaults::RECOVERY,
            recovery_retries: i64::from(defaults::RECOVERY_RETRIES),
            recovery_backoff_ms: defaults::RECOVERY_BACKOFF_MS as i64,
            server_lack_of_ack_timeout_ms: defaults::SERVER_LACK_OF_ACK_TIMEOUT_MS as i64,
            max_ingest_payload_bytes: defaults::MAX_INGEST_PAYLOAD_BYTES as i64,
            record_type: RecordType::default(),
        }
    }
}

/// Extract an integer option. `bool` is an `int` subclass in Python, so reject it
/// here: `True` would silently become 1. A value that doesn't fit in an `i64`
/// raises `ValueError` here; the other range checks happen at create.
fn int_option(name: &str, value: &Bound<'_, PyAny>) -> PyResult<i64> {
    let type_error = || {
        let type_name = value
            .get_type()
            .name()
            .map(|n| n.to_string())
            .unwrap_or_else(|_| "?".to_string());
        PyTypeError::new_err(format!("{name} must be an int, not {type_name}"))
    };
    if value.is_instance_of::<PyBool>() {
        return Err(type_error());
    }
    value.extract().map_err(|err: PyErr| {
        if err.is_instance_of::<PyOverflowError>(value.py()) {
            PyValueError::new_err(format!("{name} is out of range"))
        } else if err.is_instance_of::<PyTypeError>(value.py()) {
            type_error()
        } else {
            err
        }
    })
}

fn recovery_retries_arg(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    int_option("recovery_retries", value)
}

fn recovery_backoff_ms_arg(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    int_option("recovery_backoff_ms", value)
}

fn server_lack_of_ack_timeout_ms_arg(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    int_option("server_lack_of_ack_timeout_ms", value)
}

fn max_ingest_payload_bytes_arg(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    int_option("max_ingest_payload_bytes", value)
}

impl UnaryClientOptions {
    /// Check every value and return the ones the builder takes.
    fn validated(&self) -> PyResult<(u32, u64, u64, usize)> {
        let retries = u32::try_from(self.recovery_retries).map_err(|_| {
            PyValueError::new_err(format!(
                "recovery_retries must be between 0 and {}",
                u32::MAX
            ))
        })?;
        let backoff_ms = u64::try_from(self.recovery_backoff_ms)
            .map_err(|_| PyValueError::new_err("recovery_backoff_ms must be non-negative"))?;
        let timeout_ms = u64::try_from(self.server_lack_of_ack_timeout_ms)
            .ok()
            .filter(|v| *v > 0)
            .ok_or_else(|| {
                PyValueError::new_err("server_lack_of_ack_timeout_ms must be greater than 0")
            })?;
        let max_bytes = usize::try_from(self.max_ingest_payload_bytes)
            .ok()
            .filter(|v| *v > 0)
            .ok_or_else(|| {
                PyValueError::new_err("max_ingest_payload_bytes must be greater than 0")
            })?;
        match self.record_type.value {
            0 | RECORD_TYPE_JSON => {}
            1 => {
                return Err(PyValueError::new_err(
                    "record_type PROTO is not supported: unary clients accept only JSON records",
                ))
            }
            4 => {
                return Err(PyValueError::new_err(
                    "record_type AVRO is not supported: unary clients accept only JSON records",
                ))
            }
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown record_type {other}: unary clients accept only JSON records"
                )))
            }
        }
        Ok((retries, backoff_ms, timeout_ms, max_bytes))
    }
}

#[pymethods]
impl UnaryClientOptions {
    #[new]
    #[pyo3(signature = (
        *,
        recovery = defaults::RECOVERY,
        recovery_retries = i64::from(defaults::RECOVERY_RETRIES),
        recovery_backoff_ms = defaults::RECOVERY_BACKOFF_MS as i64,
        server_lack_of_ack_timeout_ms = defaults::SERVER_LACK_OF_ACK_TIMEOUT_MS as i64,
        max_ingest_payload_bytes = defaults::MAX_INGEST_PAYLOAD_BYTES as i64,
        record_type = RecordType { value: 0 },
    ))]
    fn new(
        recovery: bool,
        #[pyo3(from_py_with = recovery_retries_arg)] recovery_retries: i64,
        #[pyo3(from_py_with = recovery_backoff_ms_arg)] recovery_backoff_ms: i64,
        #[pyo3(from_py_with = server_lack_of_ack_timeout_ms_arg)]
        server_lack_of_ack_timeout_ms: i64,
        #[pyo3(from_py_with = max_ingest_payload_bytes_arg)] max_ingest_payload_bytes: i64,
        record_type: RecordType,
    ) -> Self {
        Self {
            recovery,
            recovery_retries,
            recovery_backoff_ms,
            server_lack_of_ack_timeout_ms,
            max_ingest_payload_bytes,
            record_type,
        }
    }

    #[setter]
    fn set_recovery_retries(&mut self, value: &Bound<'_, PyAny>) -> PyResult<()> {
        self.recovery_retries = recovery_retries_arg(value)?;
        Ok(())
    }

    #[setter]
    fn set_recovery_backoff_ms(&mut self, value: &Bound<'_, PyAny>) -> PyResult<()> {
        self.recovery_backoff_ms = recovery_backoff_ms_arg(value)?;
        Ok(())
    }

    #[setter]
    fn set_server_lack_of_ack_timeout_ms(&mut self, value: &Bound<'_, PyAny>) -> PyResult<()> {
        self.server_lack_of_ack_timeout_ms = server_lack_of_ack_timeout_ms_arg(value)?;
        Ok(())
    }

    #[setter]
    fn set_max_ingest_payload_bytes(&mut self, value: &Bound<'_, PyAny>) -> PyResult<()> {
        self.max_ingest_payload_bytes = max_ingest_payload_bytes_arg(value)?;
        Ok(())
    }

    fn __repr__(&self) -> String {
        format!(
            "UnaryClientOptions(recovery={}, recovery_retries={}, recovery_backoff_ms={}, \
             server_lack_of_ack_timeout_ms={}, max_ingest_payload_bytes={}, record_type={})",
            if self.recovery { "True" } else { "False" },
            self.recovery_retries,
            self.recovery_backoff_ms,
            self.server_lack_of_ack_timeout_ms,
            self.max_ingest_payload_bytes,
            self.record_type.__repr__(),
        )
    }
}

/// The result of a successful unary ingest call. It has no fields: the server
/// returns no data for `InsertRecords`.
#[pyclass]
pub struct UnaryIngestResult {}

/// How a unary client authenticates; exactly one is set.
pub(crate) struct UnaryAuthArgs {
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub headers_provider: Option<Py<PyAny>>,
    pub personal_access_token: Option<String>,
    pub idp_supplier: Option<Py<IdpSupplier>>,
    pub databricks_client_id: Option<String>,
}

/// Prepare one shared build future after validating arguments under the GIL.
fn prepare_unary_client(
    py: Python<'_>,
    sdk: Arc<tokio::sync::RwLock<databricks_zerobus_ingest_sdk::ZerobusSdk>>,
    table_name: String,
    options: Option<UnaryClientOptions>,
    auth: UnaryAuthArgs,
) -> PyResult<(
    impl Future<Output = PyResult<RustUnaryClient>> + Send + 'static,
    Option<Py<IdpCallbackHolder>>,
    usize,
)> {
    let options = options.unwrap_or_default();
    let (retries, backoff_ms, timeout_ms, max_bytes) = options.validated()?;

    let modes = [
        auth.client_id.is_some() || auth.client_secret.is_some(),
        auth.headers_provider.is_some(),
        auth.personal_access_token.is_some(),
        auth.idp_supplier.is_some(),
    ];
    if modes.iter().filter(|set| **set).count() != 1 {
        return Err(PyValueError::new_err(
            "exactly one authentication mode must be given",
        ));
    }

    // Take the strong reference to the IdP callback holder before detaching; the
    // native supplier holds only a weak one.
    let mut idp_holder = None;
    let mut supplier = None;
    if let Some(handle) = &auth.idp_supplier {
        let handle = handle.borrow(py);
        supplier = Some(handle.supplier.clone());
        idp_holder = Some(
            handle
                .holder
                .as_ref()
                .ok_or_else(|| {
                    pyo3::exceptions::PyRuntimeError::new_err(
                        "federated IdP supplier handle has already been cleared",
                    )
                })?
                .clone_ref(py),
        );
    }
    let provider = auth
        .headers_provider
        .map(|p| Arc::new(HeadersProviderWrapper::new(p)));
    let (client_id, client_secret) = (auth.client_id, auth.client_secret);
    let pat = auth.personal_access_token;
    let databricks_client_id = auth.databricks_client_id;

    let future = async move {
        let sdk_guard = sdk.read().await;
        let builder: UnaryClientBuilder = sdk_guard.unary_client_builder().table(table_name);
        let builder = if let Some(provider) = provider {
            builder.headers_provider(provider)
        } else if let Some(token) = pat {
            builder.personal_access_token(token)
        } else if let Some(supplier) = supplier {
            builder.federated_auth(supplier, databricks_client_id)
        } else {
            builder.oauth(
                client_id.ok_or_else(|| {
                    PyValueError::new_err("client_id and client_secret are required")
                })?,
                client_secret.ok_or_else(|| {
                    PyValueError::new_err("client_id and client_secret are required")
                })?,
            )
        };
        builder
            .json()
            .recovery(options.recovery)
            .recovery_retries(retries)
            .recovery_backoff_ms(backoff_ms)
            .server_lack_of_ack_timeout_ms(timeout_ms)
            .max_ingest_payload_bytes(max_bytes)
            .build()
            .await
            .map_err(map_error)
    };
    Ok((future, idp_holder, max_bytes))
}

/// Build the synchronous client without holding the GIL.
pub(crate) fn build_unary_client(
    py: Python<'_>,
    sdk: Arc<tokio::sync::RwLock<databricks_zerobus_ingest_sdk::ZerobusSdk>>,
    runtime: Arc<Runtime>,
    table_name: String,
    options: Option<UnaryClientOptions>,
    auth: UnaryAuthArgs,
) -> PyResult<UnaryClient> {
    let (future, idp_holder, max_ingest_payload_bytes) =
        prepare_unary_client(py, sdk, table_name, options, auth)?;
    let client = py.detach(|| runtime.block_on(future))?;
    Ok(UnaryClient {
        inner: Arc::new(client),
        runtime,
        idp_holder,
        max_ingest_payload_bytes,
    })
}

/// Build the async client and keep the callback alive throughout creation.
pub(crate) fn build_unary_client_async<'py>(
    py: Python<'py>,
    sdk: Arc<tokio::sync::RwLock<databricks_zerobus_ingest_sdk::ZerobusSdk>>,
    table_name: String,
    options: Option<UnaryClientOptions>,
    auth: UnaryAuthArgs,
) -> PyResult<Bound<'py, PyAny>> {
    let (future, idp_holder, max_ingest_payload_bytes) =
        prepare_unary_client(py, sdk, table_name, options, auth)?;
    future_into_py(py, async move {
        let client = future.await?;
        Ok(AsyncUnaryClient {
            inner: Arc::new(client),
            idp_holder,
            max_ingest_payload_bytes,
        })
    })
}

/// A client that ingests JSON records into one table without opening a stream.
///
/// Each call sends its batch in one request and returns once the server confirms
/// the records are durable. There are no offsets, `flush()` or `close()`.
/// One unary client can be shared across threads. Calls release the GIL while
/// sending and can run in parallel; record conversion happens under the GIL.
/// This thread-safety guarantee does not apply to synchronous streams.
/// An exception raised by `HeadersProvider.get_headers()` is not retried; the
/// call raises `NonRetriableException`.
#[pyclass]
pub struct UnaryClient {
    inner: Arc<RustUnaryClient>,
    runtime: Arc<Runtime>,
    /// For a federated client, the strong reference to the IdP callback holder (the
    /// native supplier holds only a weak one), visible to the cyclic GC.
    idp_holder: Option<Py<IdpCallbackHolder>>,
    max_ingest_payload_bytes: usize,
}

#[pymethods]
impl UnaryClient {
    /// Let the cyclic GC see the strong reference to the IdP callback holder.
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(holder) = &self.idp_holder {
            visit.call(holder)?;
        }
        Ok(())
    }

    /// Drop the strong reference when the GC breaks a cycle.
    fn __clear__(&mut self) {
        self.idp_holder = None;
    }

    /// Send the records in one call and return once they are durable.
    ///
    /// Each record is JSON text (`str`) or a JSON-serializable value. A retried
    /// batch can be written more than once (at-least-once).
    fn ingest_records(
        &self,
        py: Python,
        records: &Bound<'_, PyAny>,
    ) -> PyResult<UnaryIngestResult> {
        // Convert under the GIL; the detached call owns its data.
        let records = extract_record_payloads(
            records,
            RecordFormat::Json,
            PayloadLimit::JsonArray(self.max_ingest_payload_bytes),
            OverLimit::Raise,
        )?;
        let client = self.inner.clone();
        let runtime = self.runtime.clone();
        py.detach(|| {
            runtime.block_on(async move { client.ingest_records(records).await.map_err(map_error) })
        })?;
        Ok(UnaryIngestResult {})
    }

    /// Send one record and return once it is durable. For sparse traffic only:
    /// each call waits for the server.
    fn ingest_record(&self, py: Python, record: &Bound<'_, PyAny>) -> PyResult<UnaryIngestResult> {
        let record = extract_record_payload(record, RecordFormat::Json)?;
        let client = self.inner.clone();
        let runtime = self.runtime.clone();
        py.detach(|| {
            runtime.block_on(async move { client.ingest_record(record).await.map_err(map_error) })
        })?;
        Ok(UnaryIngestResult {})
    }
}

/// An async client that ingests JSON records into one table without opening a
/// stream. Each call sends its batch in one request and resolves once the server
/// confirms the records are durable. There are no offsets, `flush()` or `close()`.
/// An exception raised by `HeadersProvider.get_headers()` is not retried; the
/// call raises `NonRetriableException`.
#[pyclass(name = "UnaryClient")]
pub struct AsyncUnaryClient {
    inner: Arc<RustUnaryClient>,
    idp_holder: Option<Py<IdpCallbackHolder>>,
    max_ingest_payload_bytes: usize,
}

#[pymethods]
impl AsyncUnaryClient {
    /// Let the cyclic GC see the strong reference to the IdP callback holder.
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(holder) = &self.idp_holder {
            visit.call(holder)?;
        }
        Ok(())
    }

    /// Drop the strong reference when the GC breaks a cycle.
    fn __clear__(&mut self) {
        self.idp_holder = None;
    }

    /// Send the records in one call and resolve once they are durable. A retried
    /// batch can be written more than once (at-least-once).
    fn ingest_records<'py>(
        &self,
        py: Python<'py>,
        records: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let records = extract_record_payloads(
            records,
            RecordFormat::Json,
            PayloadLimit::JsonArray(self.max_ingest_payload_bytes),
            OverLimit::Raise,
        )?;
        let client = self.inner.clone();
        let holder = self.idp_holder.as_ref().map(|h| h.clone_ref(py));
        future_into_py(py, async move {
            let _holder = holder;
            client.ingest_records(records).await.map_err(map_error)?;
            Ok(UnaryIngestResult {})
        })
    }

    /// Send one record and resolve once it is durable. Use for sparse traffic.
    fn ingest_record<'py>(
        &self,
        py: Python<'py>,
        record: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let record = extract_record_payload(record, RecordFormat::Json)?;
        let client = self.inner.clone();
        let holder = self.idp_holder.as_ref().map(|h| h.clone_ref(py));
        future_into_py(py, async move {
            let _holder = holder;
            client.ingest_record(record).await.map_err(map_error)?;
            Ok(UnaryIngestResult {})
        })
    }
}
