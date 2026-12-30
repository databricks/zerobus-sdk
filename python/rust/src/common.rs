use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use prost::Message;
use pyo3::exceptions::{PyException, PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyByteArray, PyBytes, PyDict, PyList, PyMemoryView, PyString, PyTuple};

use databricks_zerobus_ingest_sdk::stream_options::defaults;
use databricks_zerobus_ingest_sdk::{
    AckCallback as RustAckCallback, EncodedRecord, OffsetId, StreamBuilder, ZerobusError,
};

/// User-agent prefix emitted by this wrapper SDK. Combined with the wrapper
/// crate version via `env!("CARGO_PKG_VERSION")` at the call site.
pub(crate) const SDK_IDENTIFIER_PREFIX: &str = "zerobus-sdk-py";

/// Type of records to ingest into the stream. Defaults to `UNSPECIFIED` (0).
#[pyclass(from_py_object)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RecordType {
    #[pyo3(get)]
    pub value: i32,
}

#[pymethods]
impl RecordType {
    #[classattr]
    #[allow(non_snake_case)]
    fn UNSPECIFIED() -> Self {
        RecordType { value: 0 }
    }

    #[classattr]
    #[allow(non_snake_case)]
    fn PROTO() -> Self {
        RecordType { value: 1 }
    }

    #[classattr]
    #[allow(non_snake_case)]
    fn JSON() -> Self {
        RecordType { value: 2 }
    }

    #[classattr]
    #[allow(non_snake_case)]
    fn AVRO() -> Self {
        RecordType { value: 4 }
    }

    fn __int__(&self) -> i32 {
        self.value
    }

    fn __eq__(&self, other: &Self) -> bool {
        self.value == other.value
    }

    pub(crate) fn __repr__(&self) -> String {
        match self.value {
            0 => "RecordType.UNSPECIFIED".to_string(),
            1 => "RecordType.PROTO".to_string(),
            2 => "RecordType.JSON".to_string(),
            4 => "RecordType.AVRO".to_string(),
            _ => format!("RecordType({})", self.value),
        }
    }
}

/// Table properties for the stream
#[pyclass(from_py_object)]
#[derive(Debug, Clone)]
pub struct TableProperties {
    #[pyo3(get)]
    pub(crate) table_name: String,

    // Internal field - stores the parsed DescriptorProto
    pub(crate) descriptor_proto: Option<prost_types::DescriptorProto>,

    #[pyo3(get)]
    pub(crate) avro_schema: Option<String>,
}

#[pymethods]
impl TableProperties {
    #[new]
    #[pyo3(signature = (table_name, descriptor_proto=None, avro_schema=None))]
    fn new(
        table_name: String,
        descriptor_proto: Option<&Bound<'_, PyAny>>,
        avro_schema: Option<String>,
    ) -> PyResult<Self> {
        let rust_descriptor = if let Some(obj) = descriptor_proto {
            if obj.is_none() {
                None
            } else {
                // If a `google.protobuf.descriptor.Descriptor` was passed in,
                // remember its simple `name` so we can pick the correct
                // message out of the FileDescriptorProto below (instead of
                // blindly taking the first one — that mis-routes schemas in
                // proto files containing multiple messages).
                let descriptor_message_name: Option<String> = obj
                    .getattr("name")
                    .ok()
                    .and_then(|n| n.extract::<String>().ok());

                // Try to extract as bytes first
                let descriptor_bytes = if let Ok(bytes) = obj.extract::<Vec<u8>>() {
                    bytes
                } else if obj.hasattr("file")? {
                    let file = obj.getattr("file")?;
                    if file.hasattr("serialized_pb")? {
                        let serialized_pb = file.getattr("serialized_pb")?;
                        serialized_pb.extract::<Vec<u8>>().map_err(|_| {
                            PyValueError::new_err("Descriptor.file.serialized_pb must be bytes")
                        })?
                    } else {
                        return Err(PyValueError::new_err(
                            "Descriptor.file does not have serialized_pb attribute",
                        ));
                    }
                } else {
                    return Err(PyValueError::new_err(
                        "Descriptor must be bytes or a Descriptor object with file.serialized_pb",
                    ));
                };

                let file_descriptor_proto = prost_types::FileDescriptorProto::decode(
                    &descriptor_bytes[..],
                )
                .map_err(|e| {
                    PyValueError::new_err(format!("Invalid FileDescriptorProto bytes: {}", e))
                })?;

                if file_descriptor_proto.message_type.is_empty() {
                    return Err(PyValueError::new_err(
                        "No message types found in the provided file descriptor",
                    ));
                }

                // Prefer match-by-name when we got the descriptor object;
                // fall back to the first message for raw-bytes input.
                let descriptor = match descriptor_message_name {
                    Some(name) => file_descriptor_proto
                        .message_type
                        .into_iter()
                        .find(|m| m.name.as_deref() == Some(name.as_str()))
                        .ok_or_else(|| {
                            PyValueError::new_err(format!(
                                "Message '{}' not found in the provided file descriptor",
                                name
                            ))
                        })?,
                    None => file_descriptor_proto
                        .message_type
                        .into_iter()
                        .next()
                        .unwrap(),
                };

                Some(descriptor)
            }
        } else {
            None
        };

        if rust_descriptor.is_some() && avro_schema.is_some() {
            return Err(PyValueError::new_err(
                "descriptor_proto and avro_schema are mutually exclusive",
            ));
        }

        Ok(Self {
            table_name,
            descriptor_proto: rust_descriptor,
            avro_schema,
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "TableProperties(table_name='{}', descriptor_proto={}, avro_schema={})",
            self.table_name,
            if self.descriptor_proto.is_some() {
                "Some(...)"
            } else {
                "None"
            },
            if self.avro_schema.is_some() {
                "Some(...)"
            } else {
                "None"
            }
        )
    }

    /// Record format implied by the schema: "proto", "json", or "avro".
    #[getter]
    #[pyo3(name = "record_format")]
    fn record_format_str(&self) -> &'static str {
        self.inferred_format().as_str()
    }
}

/// The record encoding of a stream, fixed at creation.
#[derive(Clone, Copy, Debug)]
pub(crate) enum RecordFormat {
    Proto,
    Json,
    Avro,
}

impl RecordFormat {
    fn as_str(self) -> &'static str {
        match self {
            RecordFormat::Proto => "proto",
            RecordFormat::Json => "json",
            RecordFormat::Avro => "avro",
        }
    }

    /// The `RecordType` value a client sets to request this format.
    fn record_type_value(self) -> i32 {
        match self {
            RecordFormat::Proto => 1,
            RecordFormat::Json => 2,
            RecordFormat::Avro => 4,
        }
    }
}

impl TableProperties {
    /// The record format implied by the supplied schema.
    fn inferred_format(&self) -> RecordFormat {
        if self.descriptor_proto.is_some() {
            return RecordFormat::Proto;
        }
        if self.avro_schema.is_some() {
            return RecordFormat::Avro;
        }
        RecordFormat::Json
    }

    /// The stream's record format. `UNSPECIFIED` takes the schema's implied
    /// format; any other `record_type` must match it.
    pub(crate) fn resolve_format(&self, record_type: RecordType) -> PyResult<RecordFormat> {
        let inferred = self.inferred_format();
        if record_type.value == 0 || record_type.value == inferred.record_type_value() {
            Ok(inferred)
        } else {
            Err(PyValueError::new_err(format!(
                "record_type {} conflicts with the schema, which implies {}",
                record_type.__repr__(),
                inferred.as_str(),
            )))
        }
    }
}

/// Base class for logical ingest submission acknowledgment callbacks.
///
/// A batch ingest is one logical submission and produces one callback, not one
/// callback per record in the batch.
#[pyclass(subclass, skip_from_py_object)]
#[derive(Clone)]
pub struct AckCallback {
    _phantom: std::marker::PhantomData<()>,
}

#[pymethods]
impl AckCallback {
    #[new]
    #[pyo3(signature = (*_args, **_kwargs))]
    fn new(_args: &Bound<'_, PyTuple>, _kwargs: Option<&Bound<'_, PyDict>>) -> Self {
        // Accept and ignore any arguments to allow subclasses to use __init__
        Self {
            _phantom: std::marker::PhantomData,
        }
    }

    /// Called when a logical ingest submission is acknowledged by the server.
    fn on_ack(&self, py: Python, offset: i64) -> PyResult<()> {
        let _ = (py, offset);
        Ok(())
    }

    /// Called when a logical ingest submission encounters an error during ingestion.
    fn on_error(&self, py: Python, offset: i64, error_message: &str) -> PyResult<()> {
        let _ = (py, offset, error_message);
        Ok(())
    }
}

/// Bridges Python `AckCallback` subclasses to Rust's `AckCallback` trait.
pub(crate) struct AckCallbackWrapper {
    py_callback: Py<AckCallback>,
}

impl AckCallbackWrapper {
    pub fn new(py_callback: Py<AckCallback>) -> Self {
        Self { py_callback }
    }
}

impl RustAckCallback for AckCallbackWrapper {
    fn on_ack(&self, offset_id: OffsetId) {
        Python::attach(|py| {
            if let Err(e) = self.py_callback.call_method1(py, "on_ack", (offset_id,)) {
                eprintln!("Error invoking Python AckCallback.on_ack: {:?}", e);
            }
        });
    }

    fn on_error(&self, offset_id: OffsetId, error_message: &str) {
        Python::attach(|py| {
            if let Err(e) =
                self.py_callback
                    .call_method1(py, "on_error", (offset_id, error_message))
            {
                eprintln!("Error invoking Python AckCallback.on_error: {:?}", e);
            }
        });
    }
}

/// Configuration options for the stream
#[pyclass(from_py_object)]
pub struct StreamConfigurationOptions {
    /// Maximum number of records in flight before waiting for acknowledgment.
    /// Default: 1,000,000. On 32-bit targets, a value above 268,435,455 makes stream creation
    /// raise a non-retryable error. On any target, so does a value whose memory cannot be
    /// reserved. On Linux, the OS can still kill the process later if it overcommits memory.
    #[pyo3(get, set)]
    pub max_inflight_records: i32,

    #[pyo3(get, set)]
    pub recovery: bool,

    #[pyo3(get, set)]
    pub recovery_timeout_ms: i32,

    #[pyo3(get, set)]
    pub recovery_backoff_ms: i32,

    #[pyo3(get, set)]
    pub recovery_retries: i32,

    /// First-open retry count (`None` = unset, follow `recovery_retries`). Exposed through
    /// the `create_retries` getter/setter, which validate the range.
    pub create_retries: Option<u32>,

    #[pyo3(get, set)]
    pub server_lack_of_ack_timeout_ms: i32,

    #[pyo3(get, set)]
    pub flush_timeout_ms: i32,

    #[pyo3(get, set)]
    pub record_type: RecordType,

    #[pyo3(get, set)]
    pub stream_paused_max_wait_time_ms: Option<i32>,

    #[pyo3(get, set)]
    pub callback_max_wait_time_ms: Option<i32>,

    #[pyo3(get, set)]
    pub ack_callback: Option<Py<AckCallback>>,
}

// `Py<T>` is not unconditionally `Clone` in PyO3 0.29 — cloning a `Py` handle
// needs the interpreter attached to bump the refcount. Implement `Clone` by
// hand via `clone_ref` so the refcount is incremented under an attached
// interpreter, rather than enabling PyO3's `py-clone` feature (which panics at
// runtime when the interpreter is detached — exactly the case in the async
// stream-builder paths that clone these options).
impl Clone for StreamConfigurationOptions {
    fn clone(&self) -> Self {
        Python::attach(|py| Self {
            max_inflight_records: self.max_inflight_records,
            recovery: self.recovery,
            recovery_timeout_ms: self.recovery_timeout_ms,
            recovery_backoff_ms: self.recovery_backoff_ms,
            recovery_retries: self.recovery_retries,
            create_retries: self.create_retries,
            server_lack_of_ack_timeout_ms: self.server_lack_of_ack_timeout_ms,
            flush_timeout_ms: self.flush_timeout_ms,
            record_type: self.record_type,
            stream_paused_max_wait_time_ms: self.stream_paused_max_wait_time_ms,
            callback_max_wait_time_ms: self.callback_max_wait_time_ms,
            ack_callback: self.ack_callback.as_ref().map(|cb| cb.clone_ref(py)),
        })
    }
}

impl StreamConfigurationOptions {
    /// Validate that all numeric fields are non-negative before casting to unsigned types.
    pub fn validate(&self) -> PyResult<()> {
        if self.max_inflight_records < 0 {
            return Err(PyValueError::new_err(
                "max_inflight_records must be non-negative",
            ));
        }
        if self.recovery_timeout_ms < 0 {
            return Err(PyValueError::new_err(
                "recovery_timeout_ms must be non-negative",
            ));
        }
        if self.recovery_backoff_ms < 0 {
            return Err(PyValueError::new_err(
                "recovery_backoff_ms must be non-negative",
            ));
        }
        if self.recovery_retries < 0 {
            return Err(PyValueError::new_err(
                "recovery_retries must be non-negative",
            ));
        }
        if self.server_lack_of_ack_timeout_ms < 0 {
            return Err(PyValueError::new_err(
                "server_lack_of_ack_timeout_ms must be non-negative",
            ));
        }
        if self.flush_timeout_ms < 0 {
            return Err(PyValueError::new_err(
                "flush_timeout_ms must be non-negative",
            ));
        }
        if let Some(v) = self.stream_paused_max_wait_time_ms {
            if v < 0 {
                return Err(PyValueError::new_err(
                    "stream_paused_max_wait_time_ms must be non-negative",
                ));
            }
        }
        if let Some(v) = self.callback_max_wait_time_ms {
            if v < 0 {
                return Err(PyValueError::new_err(
                    "callback_max_wait_time_ms must be non-negative",
                ));
            }
        }
        Ok(())
    }
}

impl Default for StreamConfigurationOptions {
    fn default() -> Self {
        Self {
            max_inflight_records: 1_000_000,
            recovery: true,
            recovery_timeout_ms: 15_000,
            recovery_backoff_ms: 2_000,
            recovery_retries: 4,
            create_retries: None,
            server_lack_of_ack_timeout_ms: 60_000,
            flush_timeout_ms: 300_000,
            record_type: RecordType::default(), // UNSPECIFIED
            stream_paused_max_wait_time_ms: None,
            callback_max_wait_time_ms: Some(5_000),
            ack_callback: None,
        }
    }
}

/// `create_retries` as shown in `__repr__`: the number, or `None` when unset.
pub(crate) fn fmt_create_retries(value: Option<u32>) -> String {
    value.map_or_else(|| "None".to_string(), |v| v.to_string())
}

/// Validate a `create_retries` value: `None` (unset) or an integer in `0..=u32::MAX`.
/// A `bool` is rejected like any other wrong type, even though it is an `int` subclass.
pub(crate) fn checked_create_retries(value: &Bound<'_, PyAny>) -> PyResult<Option<u32>> {
    let range_error = || {
        PyValueError::new_err(format!(
            "create_retries must be an integer between 0 and {}",
            u32::MAX
        ))
    };
    let type_error = || PyTypeError::new_err("create_retries must be an int or None");
    if value.is_none() {
        return Ok(None);
    }
    if value.is_instance_of::<PyBool>() {
        return Err(type_error());
    }
    let value: i128 = value.extract().map_err(|err: PyErr| {
        if err.is_instance_of::<PyOverflowError>(value.py()) {
            range_error()
        } else {
            type_error()
        }
    })?;
    u32::try_from(value).map(Some).map_err(|_| range_error())
}

#[pymethods]
impl StreamConfigurationOptions {
    /// Maximum retries for a first open, including creation and recreation.
    /// `None` follows `recovery_retries` when `recovery` is enabled and otherwise
    /// means no retries. An integer in `0..=4294967295` permits up to that many
    /// retries regardless of `recovery`; other non-retryable errors are not retried.
    /// While the first open has at least one retry, one auth rejection is retried
    /// once after the credential is refreshed (not with a personal access token,
    /// which can't be refreshed), and that retry uses one of the retries; with `0`
    /// an auth rejection is not retried. The persistent builder's
    /// matching method applies to `build()` and `resume()`.
    #[getter(create_retries)]
    fn get_create_retries(&self) -> Option<u32> {
        self.create_retries
    }

    #[setter(create_retries)]
    fn set_create_retries(&mut self, value: &Bound<'_, PyAny>) -> PyResult<()> {
        self.create_retries = checked_create_retries(value)?;
        Ok(())
    }

    #[new]
    #[pyo3(signature = (**kwargs))]
    fn new(kwargs: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let mut options = Self::default();

        if let Some(kwargs) = kwargs {
            for (key, value) in kwargs.iter() {
                let key_str: String = key.extract()?;
                let key_str = key_str.as_str();
                match key_str {
                    "max_inflight_records" => options.max_inflight_records = value.extract()?,
                    "recovery" => options.recovery = value.extract()?,
                    "recovery_timeout_ms" => options.recovery_timeout_ms = value.extract()?,
                    "recovery_backoff_ms" => options.recovery_backoff_ms = value.extract()?,
                    "recovery_retries" => options.recovery_retries = value.extract()?,
                    "create_retries" => options.create_retries = checked_create_retries(&value)?,
                    "server_lack_of_ack_timeout_ms" => {
                        options.server_lack_of_ack_timeout_ms = value.extract()?
                    }
                    "flush_timeout_ms" => options.flush_timeout_ms = value.extract()?,
                    "record_type" => options.record_type = value.extract()?,
                    "stream_paused_max_wait_time_ms" => {
                        options.stream_paused_max_wait_time_ms = if value.is_none() {
                            None
                        } else {
                            Some(value.extract()?)
                        };
                    }
                    "callback_max_wait_time_ms" => {
                        options.callback_max_wait_time_ms = if value.is_none() {
                            None
                        } else {
                            Some(value.extract()?)
                        };
                    }
                    "ack_callback" => {
                        options.ack_callback = if value.is_none() {
                            None
                        } else {
                            Some(value.extract()?)
                        };
                    }
                    _ => {
                        return Err(PyValueError::new_err(format!(
                            "Unknown configuration option: {}",
                            key_str
                        )));
                    }
                }
            }
        }

        Ok(options)
    }

    fn __repr__(&self) -> String {
        format!(
            "StreamConfigurationOptions(max_inflight_records={}, recovery={}, recovery_timeout_ms={}, \
             recovery_backoff_ms={}, recovery_retries={}, create_retries={}, \
             server_lack_of_ack_timeout_ms={}, flush_timeout_ms={}, record_type={:?}, ack_callback={})",
            self.max_inflight_records,
            self.recovery,
            self.recovery_timeout_ms,
            self.recovery_backoff_ms,
            self.recovery_retries,
            fmt_create_retries(self.create_retries),
            self.server_lack_of_ack_timeout_ms,
            self.flush_timeout_ms,
            self.record_type,
            if self.ack_callback.is_some() { "Some(...)" } else { "None" }
        )
    }
}

// =============================================================================
// SHARED HELPERS (used by sync_wrapper and async_wrapper)
// =============================================================================

/// Coerce a Python record payload into an `EncodedRecord` according to the
/// stream's `RecordFormat`. Each format accepts its pre-encoded bytes form or
/// its native Python object; any other type is a `TypeError`.
pub(crate) fn extract_record_payload(
    payload: &Bound<'_, PyAny>,
    format: RecordFormat,
) -> PyResult<EncodedRecord> {
    match format {
        RecordFormat::Proto => Ok(EncodedRecord::Proto(extract_proto_bytes(payload)?)),
        RecordFormat::Json => Ok(EncodedRecord::Json(extract_json_string(payload)?)),
        RecordFormat::Avro => Ok(EncodedRecord::Avro(extract_avro_bytes(payload)?)),
    }
}

/// Proto: a protobuf message (serialized via `SerializeToString`) or bytes.
fn extract_proto_bytes(payload: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(bytes) = payload.cast::<PyBytes>() {
        Ok(bytes.as_bytes().to_vec())
    } else if payload.hasattr("SerializeToString")? {
        let serialized: Vec<u8> = payload.getattr("SerializeToString")?.call0()?.extract()?;
        Ok(serialized)
    } else if let Ok(bytes) = payload.extract::<Vec<u8>>() {
        Ok(bytes)
    } else {
        Err(PyErr::new::<pyo3::exceptions::PyTypeError, _>(
            "proto stream expects a protobuf message or bytes",
        ))
    }
}

/// JSON: a JSON string, or any JSON-serializable object encoded via `json.dumps`.
fn extract_json_string(payload: &Bound<'_, PyAny>) -> PyResult<String> {
    if let Ok(json_str) = payload.extract::<String>() {
        Ok(json_str)
    } else {
        let py = payload.py();
        let json_dumps = py.import("json")?.getattr("dumps")?;
        json_dumps.call1((payload,))?.extract()
    }
}

/// Avro: bytes pre-encoded by the Python layer (via fastavro against the schema).
fn extract_avro_bytes(payload: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(bytes) = payload.cast::<PyBytes>() {
        Ok(bytes.as_bytes().to_vec())
    } else if let Ok(bytes) = payload.extract::<Vec<u8>>() {
        Ok(bytes)
    } else {
        Err(PyErr::new::<pyo3::exceptions::PyTypeError, _>(
            "Avro payload must be bytes (pre-encoded by the Python layer)",
        ))
    }
}

/// Whether `payloads` is a single record (str, bytes-like, or a `Mapping`) rather
/// than a batch. Sequences iterate as a batch.
fn is_single_record(payloads: &Bound<'_, PyAny>) -> PyResult<bool> {
    if payloads.cast::<PyString>().is_ok()
        || payloads.cast::<PyBytes>().is_ok()
        || payloads.cast::<PyByteArray>().is_ok()
        || payloads.cast::<PyMemoryView>().is_ok()
    {
        return Ok(true);
    }
    let mapping = payloads
        .py()
        .import("collections.abc")?
        .getattr("Mapping")?;
    payloads.is_instance(&mapping)
}

/// The batch limit of a stream. `StreamConfigurationOptions` has no
/// `max_ingest_payload_bytes`, so streams keep the core's default; a stream that
/// gets the option must store its own value instead.
pub(crate) const STREAM_MAX_INGEST_PAYLOAD_BYTES: usize = defaults::MAX_INGEST_PAYLOAD_BYTES;

/// How a batch counts against `max_ingest_payload_bytes`. It counts the same bytes
/// and gives the same error as the Rust core. The core checks the same limit, but
/// only after this wrapper has built the whole `Vec`.
#[derive(Clone, Copy, Debug)]
pub(crate) enum PayloadLimit {
    /// A stream batch: the encoded records added up.
    Records(usize),
    /// A unary request: the records joined into a JSON array, so the brackets and
    /// commas count too.
    JsonArray(usize),
}

impl PayloadLimit {
    fn max_bytes(self) -> usize {
        match self {
            PayloadLimit::Records(max) | PayloadLimit::JsonArray(max) => max,
        }
    }

    /// The size of an empty batch.
    fn initial_bytes(self) -> usize {
        match self {
            PayloadLimit::Records(_) => 0,
            PayloadLimit::JsonArray(_) => 2,
        }
    }

    /// Adds record `index` (`bytes` long) to `total`, or fails if the batch is now
    /// over the limit.
    fn add(self, total: &mut usize, index: usize, bytes: usize) -> PyResult<()> {
        let separator = match self {
            PayloadLimit::Records(_) => 0,
            PayloadLimit::JsonArray(_) => usize::from(index > 0),
        };
        *total = total.saturating_add(bytes).saturating_add(separator);
        let max = self.max_bytes();
        if *total <= max {
            return Ok(());
        }
        let message = match self {
            PayloadLimit::Records(_) => format!(
                "Ingest payload too large: {total} bytes after record {index} exceeds the configured limit of {max} bytes"
            ),
            PayloadLimit::JsonArray(_) => format!(
                "Ingest payload too large: {total} bytes (the records joined into a JSON array) after record {index} exceeds the configured limit of {max} bytes"
            ),
        };
        Err(map_error(ZerobusError::InvalidArgument(message)))
    }

    /// How many records to reserve room for up front, capped as the core caps it,
    /// so a long list does not reserve memory for records past the limit.
    fn reserve_for(self, len: usize) -> usize {
        let cap = (self.max_bytes() / std::mem::size_of::<EncodedRecord>()).clamp(1024, 1 << 20);
        len.min(cap)
    }
}

/// What a batch call does with the first record that takes the batch over its
/// limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OverLimit {
    /// Raise the size error here. For calls whose core error would be lost, such as
    /// a nowait call, whose task drops it, and for unary calls.
    Raise,
    /// Stop reading and return the records so far plus that record. The core then
    /// checks the stream first, so a failed or closed stream raises its own error;
    /// an open stream raises the same size error at the same record.
    PassToCore,
}

fn encoded_len(record: &EncodedRecord) -> usize {
    match record {
        EncodedRecord::Proto(bytes) | EncodedRecord::Avro(bytes) => bytes.len(),
        EncodedRecord::Json(json) => json.len(),
        _ => 0,
    }
}

/// Converts a batch of records and stops at the first record that takes it over
/// `limit`, so an oversized or endless iterable is not read to its end.
/// `over_limit` says whether that record raises here or goes to the core.
pub(crate) fn extract_record_payloads(
    payloads: &Bound<'_, PyAny>,
    format: RecordFormat,
    limit: PayloadLimit,
    over_limit: OverLimit,
) -> PyResult<Vec<EncodedRecord>> {
    let mut out = Vec::new();
    let mut total = limit.initial_bytes();
    // Returns false once the batch is over the limit and the rest is not read.
    let mut push = |out: &mut Vec<EncodedRecord>, item: &Bound<'_, PyAny>| -> PyResult<bool> {
        let record = extract_record_payload(item, format)?;
        let within = limit.add(&mut total, out.len(), encoded_len(&record));
        match (within, over_limit) {
            (Ok(()), _) => {
                out.push(record);
                Ok(true)
            }
            (Err(_), OverLimit::PassToCore) => {
                out.push(record);
                Ok(false)
            }
            (Err(err), OverLimit::Raise) => Err(err),
        }
    };

    if let Ok(list) = payloads.cast::<PyList>() {
        out.reserve(limit.reserve_for(list.len()));
        for item in list.iter() {
            if !push(&mut out, &item)? {
                break;
            }
        }
    } else if is_single_record(payloads)? {
        // A single record iterates element-wise (str→chars, mapping→keys); reject it.
        return Err(PyErr::new::<pyo3::exceptions::PyTypeError, _>(
            "payloads must be a list of records",
        ));
    } else {
        // Any other sequence/iterable of records; each item is coerced by format.
        for item in payloads.try_iter()? {
            if !push(&mut out, &item?)? {
                break;
            }
        }
    }

    Ok(out)
}

/// TESTING ONLY: converts `payloads` as a stream batch call does, with
/// `max_ingest_payload_bytes` as the limit, and returns the record count. A
/// nowait call raises at the limit; an offset call (`pass_to_core`) returns the
/// records up to and including the one over it. Lets Python tests check the
/// limit without a server.
#[cfg(feature = "testing")]
#[pyfunction]
#[pyo3(signature = (payloads, record_format, max_ingest_payload_bytes, pass_to_core = false))]
pub(crate) fn _extract_record_payloads(
    payloads: &Bound<'_, PyAny>,
    record_format: &str,
    max_ingest_payload_bytes: usize,
    pass_to_core: bool,
) -> PyResult<usize> {
    let format = match record_format {
        "proto" => RecordFormat::Proto,
        "json" => RecordFormat::Json,
        "avro" => RecordFormat::Avro,
        _ => {
            return Err(PyValueError::new_err(
                "record_format must be proto, json or avro",
            ))
        }
    };
    extract_record_payloads(
        payloads,
        format,
        PayloadLimit::Records(max_ingest_payload_bytes),
        if pass_to_core {
            OverLimit::PassToCore
        } else {
            OverLimit::Raise
        },
    )
    .map(|records| records.len())
}

pub(crate) fn encoded_record_to_pybytes(py: Python, record: EncodedRecord) -> PyResult<Py<PyAny>> {
    let bytes = match record {
        EncodedRecord::Proto(bytes) => bytes,
        EncodedRecord::Json(json_str) => json_str.into_bytes(),
        EncodedRecord::Avro(bytes) => bytes,
        _ => {
            return Err(map_error(ZerobusError::InvalidStateError(
                "unacknowledged records include a record type the Python API does not support"
                    .to_string(),
            )))
        }
    };
    Ok(PyBytes::new(py, &bytes).into_any().unbind())
}

/// Apply a Python `StreamConfigurationOptions` to a `StreamBuilder` via the
/// builder's setters. Record format is applied separately by `apply_table_and_format`.
pub(crate) fn apply_grpc_options<'a>(
    builder: StreamBuilder<'a>,
    opts: &StreamConfigurationOptions,
) -> PyResult<StreamBuilder<'a>> {
    opts.validate()?;

    let mut b = builder
        .max_inflight_requests(opts.max_inflight_records as usize)
        .recovery(opts.recovery)
        .recovery_timeout_ms(opts.recovery_timeout_ms as u64)
        .recovery_backoff_ms(opts.recovery_backoff_ms as u64)
        .recovery_retries(opts.recovery_retries as u32)
        .server_lack_of_ack_timeout_ms(opts.server_lack_of_ack_timeout_ms as u64)
        .flush_timeout_ms(opts.flush_timeout_ms as u64)
        .stream_paused_max_wait_time_ms(opts.stream_paused_max_wait_time_ms.map(|v| v as u64))
        .callback_max_wait_time_ms(opts.callback_max_wait_time_ms.map(|v| v as u64));

    // Unset (`None`) leaves the core's default: the first open follows `recovery_retries`.
    if let Some(n) = opts.create_retries {
        b = b.create_retries(n);
    }

    if let Some(cb) = opts
        .ack_callback
        .as_ref()
        .map(|cb| Python::attach(|py| cb.clone_ref(py)))
    {
        b = b.ack_callback(Arc::new(AckCallbackWrapper::new(cb)) as Arc<dyn RustAckCallback>);
    }

    Ok(b)
}

// =============================================================================
// HEADER KEY INTERNER (shared by HeadersProviderWrapper in auth.rs)
// =============================================================================

/// Intern a header name string into a `&'static str`.
///
/// The Rust SDK's `HeadersProvider` trait requires header keys to have a
/// `'static` lifetime. To avoid leaking memory on every `get_headers()` call,
/// we maintain a process-wide interner that leaks each distinct header name
/// exactly once. Header values are not interned — they change per request
/// (e.g. OAuth tokens) and are passed through as `String`.
pub(crate) fn intern_header_name(name: String) -> &'static str {
    static INTERNER: OnceLock<Mutex<HashMap<String, &'static str>>> = OnceLock::new();
    let interner = INTERNER.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = interner.lock().expect("header interner mutex poisoned");
    if let Some(&existing) = guard.get(&name) {
        return existing;
    }
    let leaked: &'static str = Box::leak(name.clone().into_boxed_str());
    guard.insert(name, leaked);
    leaked
}

// Custom exception types
pyo3::create_exception!(
    _zerobus_core,
    ZerobusException,
    PyException,
    "Base class for all exceptions in the Zerobus SDK"
);
pyo3::create_exception!(
    _zerobus_core,
    NonRetriableException,
    ZerobusException,
    "Indicates a non-retriable error has occurred"
);

/// Map Rust SDK errors to Python exceptions using `ZerobusError::is_retryable()`.
pub fn map_error(err: ZerobusError) -> PyErr {
    let msg = err.to_string();
    if err.is_retryable() {
        ZerobusException::new_err(msg)
    } else {
        NonRetriableException::new_err(msg)
    }
}
