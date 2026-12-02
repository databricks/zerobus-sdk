//! Shared plumbing for multiplexed streams (Beta), used by the sync and async wrappers.
//!
//! `create_multiplexed_stream*` opens several sub-streams to one table and distributes records
//! round-robin across them. Ingest calls return a message ID: an opaque `int` that packs the
//! sub-stream index and that sub-stream's offset. Message IDs of sub-streams 32-63 are
//! negative, so no return value is reserved as an error sentinel; failures are always raised.

use std::sync::Arc;

use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyTuple};

use databricks_zerobus_ingest_sdk::{
    AckCallback as RustAckCallback, IdpTokenSupplier, MessageId,
    MultiplexedStream as RustMultiplexedStream, ZerobusSdk as RustSdk,
};

use crate::auth::{HeadersProviderWrapper, IdpCallbackHolder, IdpSupplier};
use crate::common::{
    apply_grpc_options, map_error, report_callback_error, RecordFormat, StreamConfigurationOptions,
    TableProperties,
};
use crate::sync_wrapper::apply_table_and_format;

/// Base class for multiplexed stream (Beta) acknowledgment callbacks. One instance is shared
/// by every sub-stream, so its methods may be called concurrently.
///
/// Each method receives the message ID that the ingest call returned. A batch ingest is one
/// logical submission and produces one callback.
#[pyclass(subclass, skip_from_py_object)]
#[derive(Clone)]
pub struct MultiplexedAckCallback {
    _phantom: std::marker::PhantomData<()>,
}

#[pymethods]
impl MultiplexedAckCallback {
    #[new]
    #[pyo3(signature = (*_args, **_kwargs))]
    fn new(_args: &Bound<'_, PyTuple>, _kwargs: Option<&Bound<'_, PyDict>>) -> Self {
        // Accept and ignore any arguments to allow subclasses to use __init__
        Self {
            _phantom: std::marker::PhantomData,
        }
    }

    /// Called when a logical ingest submission is acknowledged by the server.
    fn on_ack(&self, py: Python, message_id: i64) -> PyResult<()> {
        let _ = (py, message_id);
        Ok(())
    }

    /// Called when a logical ingest submission encounters an error during ingestion.
    fn on_error(&self, py: Python, message_id: i64, error_message: &str) -> PyResult<()> {
        let _ = (py, message_id, error_message);
        Ok(())
    }
}

/// Bridges a Python `MultiplexedAckCallback` to the mux's `AckCallback<MessageId>`; the
/// Python methods receive `MessageId::raw()`.
struct MultiplexedAckCallbackWrapper {
    py_callback: Py<MultiplexedAckCallback>,
}

impl RustAckCallback<MessageId> for MultiplexedAckCallbackWrapper {
    fn on_ack(&self, message_id: MessageId) {
        Python::attach(|py| {
            if let Err(e) = self
                .py_callback
                .call_method1(py, "on_ack", (message_id.raw(),))
            {
                report_callback_error("MultiplexedAckCallback", "on_ack", &e);
            }
        });
    }

    fn on_error(&self, message_id: MessageId, error_message: &str) {
        Python::attach(|py| {
            if let Err(e) =
                self.py_callback
                    .call_method1(py, "on_error", (message_id.raw(), error_message))
            {
                report_callback_error("MultiplexedAckCallback", "on_error", &e);
            }
        });
    }
}

/// Options for a multiplexed stream (Beta): the `StreamConfigurationOptions` fields, where
/// `ack_callback` is a `MultiplexedAckCallback` shared by every sub-stream.
/// `max_inflight_records` is a budget for the whole stream: each sub-stream gets
/// `max_inflight_records // stream_count`, so it must be at least `stream_count`. Passed to
/// `create_stream` without `ack_callback`, it acts as a plain `StreamConfigurationOptions`;
/// with one, `create_stream` raises `ValueError`.
#[pyclass(extends = StreamConfigurationOptions, subclass)]
pub struct MultiplexedStreamOptions {
    /// Shadows the base class's `ack_callback`, which stays `None`.
    ack_callback: Option<Py<MultiplexedAckCallback>>,
}

/// Read an `ack_callback` value for `MultiplexedStreamOptions`.
fn extract_ack_callback(value: &Bound<'_, PyAny>) -> PyResult<Option<Py<MultiplexedAckCallback>>> {
    if value.is_none() {
        return Ok(None);
    }
    value
        .extract()
        .map(Some)
        .map_err(|_| PyTypeError::new_err("ack_callback must be a MultiplexedAckCallback or None"))
}

#[pymethods]
impl MultiplexedStreamOptions {
    /// Accept and ignore any arguments, as the base class does; `__init__` applies the
    /// options.
    #[new]
    #[pyo3(signature = (*_args, **_kwargs))]
    fn new(
        _args: &Bound<'_, PyTuple>,
        _kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyClassInitializer<Self> {
        PyClassInitializer::from(StreamConfigurationOptions::default())
            .add_subclass(Self { ack_callback: None })
    }

    /// Apply the options given as keyword arguments: `ack_callback` here, the others through
    /// the base class. A Python subclass with its own `__init__` calls this through
    /// `super().__init__(**kwargs)`.
    #[pyo3(signature = (**kwargs))]
    fn __init__(mut slf: PyRefMut<'_, Self>, kwargs: Option<&Bound<'_, PyDict>>) -> PyResult<()> {
        let py = slf.py();
        let base_kwargs = PyDict::new(py);
        let mut ack_callback = None;
        if let Some(kwargs) = kwargs {
            for (key, value) in kwargs.iter() {
                let key_str: String = key.extract()?;
                if key_str == "ack_callback" {
                    ack_callback = extract_ack_callback(&value)?;
                } else {
                    base_kwargs.set_item(key, value)?;
                }
            }
        }
        slf.as_super().__init__(Some(&base_kwargs))?;
        slf.ack_callback = ack_callback;
        Ok(())
    }

    #[getter]
    fn ack_callback(&self, py: Python<'_>) -> Option<Py<MultiplexedAckCallback>> {
        self.ack_callback.as_ref().map(|cb| cb.clone_ref(py))
    }

    #[setter]
    fn set_ack_callback(&mut self, value: &Bound<'_, PyAny>) -> PyResult<()> {
        self.ack_callback = extract_ack_callback(value)?;
        Ok(())
    }

    fn __repr__(slf: PyRef<'_, Self>) -> String {
        let has_ack_callback = slf.ack_callback.is_some();
        slf.as_super()
            .repr_as("MultiplexedStreamOptions", has_ack_callback)
    }
}

/// The options for an ordinary `create_stream*` call. A `MultiplexedStreamOptions` without
/// `ack_callback` acts as a plain `StreamConfigurationOptions`; with one it is rejected,
/// because a `MultiplexedAckCallback` takes message IDs, not offsets.
pub(crate) fn stream_options(
    options: Option<Bound<'_, StreamConfigurationOptions>>,
) -> PyResult<StreamConfigurationOptions> {
    let Some(options) = options else {
        return Ok(StreamConfigurationOptions::default());
    };
    if let Ok(multiplexed) = options.as_any().cast::<MultiplexedStreamOptions>() {
        if multiplexed.borrow().ack_callback.is_some() {
            return Err(PyValueError::new_err(
                "a MultiplexedAckCallback works only with create_multiplexed_stream",
            ));
        }
    }
    let options = options.borrow().clone();
    Ok(options)
}

/// How a multiplexed stream authenticates; one variant per `create_multiplexed_stream*`.
pub(crate) enum MuxAuth {
    OAuth {
        client_id: String,
        client_secret: String,
    },
    Headers(Arc<HeadersProviderWrapper>),
    PersonalAccessToken(String),
    /// `databricks_client_id` is `Some` for workload identity federation and `None` for
    /// account-level federation.
    Federated {
        supplier: IdpTokenSupplier,
        databricks_client_id: Option<String>,
    },
}

/// The arguments of one multiplexed open, read from Python while attached, so the open can
/// run off the GIL.
pub(crate) struct MuxConfig {
    auth: MuxAuth,
    table_properties: TableProperties,
    stream_count: usize,
    /// The options without `ack_callback`: the ordinary callback is never set on a mux.
    options: StreamConfigurationOptions,
    ack_callback: Option<Py<MultiplexedAckCallback>>,
    format: RecordFormat,
}

impl MuxConfig {
    /// Validate the options and split off the multiplexed callback.
    ///
    /// A plain `StreamConfigurationOptions` with `ack_callback` set is rejected: its callback
    /// would receive message IDs, not the offsets its type promises.
    pub(crate) fn new(
        auth: MuxAuth,
        table_properties: TableProperties,
        stream_count: usize,
        options: Option<&Bound<'_, StreamConfigurationOptions>>,
    ) -> PyResult<Self> {
        let (options, ack_callback) = match options {
            Some(opts) => {
                let ack_callback = match opts.as_any().cast::<MultiplexedStreamOptions>() {
                    Ok(multiplexed) => multiplexed
                        .borrow()
                        .ack_callback
                        .as_ref()
                        .map(|cb| cb.clone_ref(opts.py())),
                    Err(_) => None,
                };
                (opts.borrow().clone(), ack_callback)
            }
            None => (StreamConfigurationOptions::default(), None),
        };
        if options.ack_callback.is_some() {
            return Err(PyValueError::new_err(
                "ack_callback on StreamConfigurationOptions is not supported for multiplexed \
                 streams; pass it in MultiplexedStreamOptions",
            ));
        }
        options.validate()?;
        let format = table_properties.resolve_format(options.record_type)?;
        Ok(Self {
            auth,
            table_properties,
            stream_count,
            options,
            ack_callback,
            format,
        })
    }

    pub(crate) fn format(&self) -> RecordFormat {
        self.format
    }

    /// Open every sub-stream. Opening is atomic: if any sub-stream fails, the others are
    /// closed and the error is returned. The core validates the stream count and the
    /// in-flight budget.
    pub(crate) async fn open(self, sdk: &RustSdk) -> PyResult<RustMultiplexedStream> {
        let builder = sdk.stream_builder();
        let builder = match self.auth {
            MuxAuth::OAuth {
                client_id,
                client_secret,
            } => builder.oauth(client_id, client_secret),
            MuxAuth::Headers(provider) => builder.headers_provider(provider),
            MuxAuth::PersonalAccessToken(token) => builder.personal_access_token(token),
            MuxAuth::Federated {
                supplier,
                databricks_client_id,
            } => builder.federated_auth(supplier, databricks_client_id),
        };
        let builder = apply_table_and_format(builder, &self.table_properties);
        let mut builder = apply_grpc_options(builder, &self.options)?;
        if let Some(cb) = self.ack_callback {
            builder = builder.multiplexed_ack_callback(Arc::new(MultiplexedAckCallbackWrapper {
                py_callback: cb,
            }));
        }
        builder
            .multiplexed(self.stream_count)
            .build()
            .await
            .map_err(map_error)
    }
}

/// The strong reference to a federated supplier's callback holder, for the returned stream
/// to keep (the native supplier holds only a weak one), as `create_stream_federated` does.
pub(crate) fn idp_holder(
    py: Python<'_>,
    idp_supplier: &IdpSupplier,
) -> PyResult<Py<IdpCallbackHolder>> {
    idp_supplier
        .holder
        .as_ref()
        .map(|holder| holder.clone_ref(py))
        .ok_or_else(|| {
            PyRuntimeError::new_err("federated IdP supplier handle has already been cleared")
        })
}
