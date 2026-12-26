//! (Beta) Python views of a stream's counters.
//!
//! Each stream keeps the core's `StreamStatsReader`, taken when the Python stream object is
//! built, so `stats()` reads the counters without the stream's lock: it doesn't wait behind
//! `flush()` or `close()` and keeps working after the stream is closed.

use std::time::{Duration, SystemTime};

use pyo3::prelude::*;

use databricks_zerobus_ingest_sdk::{
    GrpcCode, LastStreamError as RustLastStreamError, StreamStats as RustStreamStats,
    StreamStatsReader,
};

/// (Beta) Point-in-time view of a stream's counters, returned by `stats()`.
#[pyclass(name = "StreamStats", module = "zerobus._zerobus_core", frozen)]
pub struct StreamStats {
    records_in_flight: u64,
    last_acked_offset: Option<i64>,
    reconnects: u64,
    last_error: Option<Py<LastStreamError>>,
}

#[pymethods]
impl StreamStats {
    /// Records accepted by ingest and not yet acknowledged, counted per record (per row for
    /// an Arrow stream), not per batch.
    #[getter]
    fn records_in_flight(&self) -> u64 {
        self.records_in_flight
    }

    /// Offset of the most recently acknowledged batch, or None before the first
    /// acknowledgment. Never decreases.
    #[getter]
    fn last_acked_offset(&self) -> Option<i64> {
        self.last_acked_offset
    }

    /// Automatic recoveries that completed since the stream was created. The initial stream
    /// creation is not counted.
    #[getter]
    fn reconnects(&self) -> u64 {
        self.reconnects
    }

    /// The most recent error the stream recorded, or None. It is kept after a successful
    /// recovery, and after a terminal failure it holds the terminal cause.
    #[getter]
    fn last_error(&self, py: Python<'_>) -> Option<Py<LastStreamError>> {
        self.last_error.as_ref().map(|error| error.clone_ref(py))
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let last_error = match &self.last_error {
            Some(error) => error.bind(py).repr()?.to_string(),
            None => "None".to_string(),
        };
        Ok(format!(
            "StreamStats(records_in_flight={}, last_acked_offset={}, reconnects={}, last_error={})",
            self.records_in_flight,
            optional(self.last_acked_offset),
            self.reconnects,
            last_error,
        ))
    }
}

/// (Beta) The most recent error a stream recorded.
#[pyclass(name = "LastStreamError", module = "zerobus._zerobus_core", frozen)]
pub struct LastStreamError {
    message: String,
    is_retryable: bool,
    timestamp: SystemTime,
    grpc_code: Option<i32>,
    retry_delay: Option<Duration>,
}

#[pymethods]
impl LastStreamError {
    /// The error message, the same text the matching exception carries. Don't parse it.
    #[getter]
    fn message(&self) -> &str {
        &self.message
    }

    /// Whether the error is retryable. A non-retryable error is raised as
    /// `NonRetriableException`.
    #[getter]
    fn is_retryable(&self) -> bool {
        self.is_retryable
    }

    /// When the stream recorded the error, as a timezone-aware UTC datetime.
    #[getter]
    fn timestamp(&self) -> SystemTime {
        self.timestamp
    }

    /// The numeric gRPC status code of the error, or None when the error keeps no gRPC
    /// status. None doesn't prove the error was local: some errors built from a server
    /// status keep no copy of it.
    #[getter]
    fn grpc_code(&self) -> Option<i32> {
        self.grpc_code
    }

    /// The retry delay the server sent with the error in a `RetryInfo` detail, or None. It
    /// is the server's hint, not the wait the SDK used.
    #[getter]
    fn retry_delay(&self) -> Option<Duration> {
        self.retry_delay
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let retry_delay = match self.retry_delay {
            Some(delay) => delay.into_pyobject(py)?.repr()?.to_string(),
            None => "None".to_string(),
        };
        Ok(format!(
            "LastStreamError(message={}, is_retryable={}, grpc_code={}, retry_delay={}, timestamp={})",
            self.message.as_str().into_pyobject(py)?.repr()?,
            if self.is_retryable { "True" } else { "False" },
            optional(self.grpc_code),
            retry_delay,
            self.timestamp.into_pyobject(py)?.repr()?,
        ))
    }
}

fn optional<T: std::fmt::Display>(value: Option<T>) -> String {
    value.map_or_else(|| "None".to_string(), |value| value.to_string())
}

/// The gRPC status code number (0-16). A code a newer core adds maps to 2 (UNKNOWN).
fn grpc_code_number(code: GrpcCode) -> i32 {
    match code {
        GrpcCode::Ok => 0,
        GrpcCode::Cancelled => 1,
        GrpcCode::Unknown => 2,
        GrpcCode::InvalidArgument => 3,
        GrpcCode::DeadlineExceeded => 4,
        GrpcCode::NotFound => 5,
        GrpcCode::AlreadyExists => 6,
        GrpcCode::PermissionDenied => 7,
        GrpcCode::ResourceExhausted => 8,
        GrpcCode::FailedPrecondition => 9,
        GrpcCode::Aborted => 10,
        GrpcCode::OutOfRange => 11,
        GrpcCode::Unimplemented => 12,
        GrpcCode::Internal => 13,
        GrpcCode::Unavailable => 14,
        GrpcCode::DataLoss => 15,
        GrpcCode::Unauthenticated => 16,
        _ => 2,
    }
}

fn last_error(error: &RustLastStreamError) -> LastStreamError {
    LastStreamError {
        message: error.message.clone(),
        is_retryable: error.is_retryable,
        timestamp: error.timestamp,
        grpc_code: error.grpc_code().map(grpc_code_number),
        retry_delay: error.retry_delay(),
    }
}

fn convert(py: Python<'_>, stats: RustStreamStats) -> PyResult<StreamStats> {
    let last_error = match &stats.last_error {
        Some(error) => Some(Py::new(py, last_error(error))?),
        None => None,
    };
    Ok(StreamStats {
        records_in_flight: stats.records_in_flight,
        last_acked_offset: stats.last_acked_offset,
        reconnects: stats.reconnects,
        last_error,
    })
}

/// Reads the stream's counters through its reader, without the stream's lock.
pub(crate) fn snapshot(py: Python<'_>, reader: &StreamStatsReader) -> PyResult<StreamStats> {
    convert(py, reader.stats())
}
