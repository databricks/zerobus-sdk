// Zerobus TypeScript SDK - NAPI-RS Bindings
//
// This file provides the Node.js/TypeScript bindings for the Rust Zerobus SDK
// using NAPI-RS. It exposes a TypeScript-friendly API while leveraging the
// high-performance Rust implementation underneath.
//
// The binding layer handles:
// - Type conversions between JavaScript and Rust types
// - Async/await bridging (Rust futures → JavaScript Promises)
// - Memory management and thread safety
// - Error propagation

#![deny(clippy::all)]

use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ErrorStrategy, ThreadsafeFunction};
use napi::{Env, JsFunction, JsGlobal, JsObject, JsString, JsUnknown, NapiRaw, ValueType};
use napi_derive::napi;

use async_trait::async_trait;
use databricks_zerobus_ingest_sdk::schema::SchemaFetchOptions;
use databricks_zerobus_ingest_sdk::{
    DefaultTokenFactory, EncodedRecord as RustRecordPayload,
    HeadersProvider as RustHeadersProvider, JsonString, StreamBuilder as RustStreamBuilder,
    UnaryClient as RustUnaryClient, ZerobusError as RustZerobusError,
    ZerobusResult as RustZerobusResult, ZerobusSdk as RustZerobusSdk,
    ZerobusStream as RustZerobusStream,
};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use tokio::sync::Mutex;

/// User-Agent header value for TypeScript SDK requests.
const TS_SDK_USER_AGENT: &str = concat!("zerobus-sdk-ts/", env!("CARGO_PKG_VERSION"));

/// Record serialization format.
///
/// Specifies how records should be encoded when ingested into the stream.
#[napi]
#[derive(PartialEq, Eq)]
pub enum RecordType {
    /// JSON encoding - records are JSON-encoded strings
    Json = 0,
    /// Protocol Buffers encoding - records are binary protobuf messages
    Proto = 1,
    /// Avro encoding - records are raw Avro binary datums (no framing)
    Avro = 2,
}

macro_rules! define_stream_configuration_options {
    ($($testing:tt)*) => {
        /// Configuration options for the Zerobus stream.
        ///
        /// These options control stream behavior including recovery, timeouts, and inflight limits.
        #[napi(object)]
        #[derive(Default)]
        pub struct StreamConfigurationOptions {
            /// Maximum number of unacknowledged requests that can be in flight.
            /// Use an integer from 1 through 4,294,967,295. The default is 1,000,000.
            /// Zero makes stream creation fail with a non-retryable error.
            /// On 32-bit targets, a value above 268,435,455 makes stream creation
            /// reject with a non-retryable error. On any target, so does a value whose memory
            /// cannot be reserved. On Linux, the OS can still kill the process later if it
            /// overcommits memory.
            pub max_inflight_requests: Option<f64>,

            /// Enable automatic stream recovery on transient failures.
            ///
            /// When false, a stream lost after it was established is not reconnected. If
            /// `createRetries` is unset, the first open also makes only one attempt. An
            /// explicit `createRetries` sets the first-open retry limit independently.
            /// Default: true
            pub recovery: Option<bool>,

            /// Timeout for recovery operations in milliseconds.
            /// Default: 15,000 (15 seconds)
            pub recovery_timeout_ms: Option<u32>,

            /// Base delay between stream creation and recovery retries in milliseconds. Each wait is this
            /// value plus random jitter of up to the same amount, so it lies between this value and twice
            /// this value. A longer server RetryInfo delay, or a token endpoint's `Retry-After` after a 408
            /// or 429 (honored up to 60 s), takes the place of this value in both, so a 60 s delay waits 60
            /// to 120 s. A value of 0 retries immediately unless the server sends such a delay.
            /// Default: 2,000 (2 seconds)
            pub recovery_backoff_ms: Option<u32>,

            /// Maximum number of recovery retries before giving up. Reconnects of a lost
            /// stream use this value, and so does the first open of the stream while
            /// `createRetries` is unset and `recovery` is true.
            /// Default: 4
            pub recovery_retries: Option<u32>,

            /// Maximum number of retries of the first open of a stream, even when `recovery`
            /// is false. This applies to `createStream`, `createStreamWithPersonalAccessToken`,
            /// and `recreateStream`, which opens a new stream using the original stream's
            /// options. Reconnects after the stream is established are unaffected and still
            /// follow `recovery` and `recoveryRetries`.
            ///
            /// With `0`, a retryable error on the first open fails at once, and an auth
            /// rejection fails without the one-time credential refresh.
            ///
            /// Must be an integer between 0 and 4294967295 inclusive; otherwise the create
            /// call rejects with an invalid-argument error.
            ///
            /// Default: undefined — the first open uses `recoveryRetries` when `recovery` is
            /// true and makes a single attempt when it is false.
            pub create_retries: Option<f64>,

            /// Timeout for flush operations in milliseconds.
            /// Default: 300,000 (5 minutes)
            pub flush_timeout_ms: Option<u32>,

            /// Timeout waiting for server acknowledgments in milliseconds.
            /// Default: 60,000 (1 minute). Minimum 1: 0 makes stream creation reject with a
            /// non-retryable error.
            pub server_lack_of_ack_timeout_ms: Option<u32>,

            /// Record serialization format: RecordType.Json, RecordType.Proto, or RecordType.Avro.
            /// Optional — the schema on TableProperties selects the format (avroSchema → Avro,
            /// descriptor → Proto); when set this must agree with it. Default: RecordType.Proto.
            pub record_type: Option<i32>,

            /// Maximum wait time during graceful stream close in milliseconds.
            /// When the server signals stream closure, this controls how long to wait
            /// for in-flight records to be acknowledged.
            /// - None (undefined): Wait for full server-specified duration
            /// - Some(0): Immediately trigger recovery without waiting
            /// - Some(x): Wait up to min(x, server_duration) milliseconds
            /// Default: None (wait for full server duration)
            pub stream_paused_max_wait_time_ms: Option<u32>,
            $($testing)*
        }
    };
}

#[cfg(feature = "testing")]
define_stream_configuration_options! {
    /// TESTING ONLY (conformance harness): send no authorization headers.
    /// Requires the Rust SDK `testing` feature. Do not use against production.
    /// Default: false
    pub no_auth: Option<bool>,
}

#[cfg(not(feature = "testing"))]
define_stream_configuration_options! {}

/// Properties of the target Delta table for ingestion.
///
/// Specifies which Unity Catalog table to write to and optionally the schema descriptor
/// for Protocol Buffers encoding.
#[napi(object)]
#[derive(Debug, Clone)]
pub struct TableProperties {
    /// Full table name in Unity Catalog (e.g., "catalog.schema.table")
    pub table_name: String,

    /// Optional Protocol Buffer descriptor as a base64-encoded string.
    /// Omitting this does not select JSON. The stream defaults to Protocol Buffers
    /// unless `record_type` is set to JSON.
    pub descriptor_proto: Option<String>,

    /// Optional Avro writer schema (JSON); selects the Avro record format.
    /// Mutually exclusive with `descriptor_proto`.
    pub avro_schema: Option<String>,
}

/// Configuration options for a unary client created with `createUnaryClient`.
///
/// Unset fields keep their defaults. A set number must be an integer in the
/// range its field names; any other value rejects the create call.
#[napi(object)]
#[derive(Default)]
pub struct UnaryClientOptions {
    /// Enable automatic retries of a failed call. With retries on, a batch may
    /// be written more than once (at-least-once); with retries off, never.
    /// Default: true
    pub recovery: Option<bool>,

    /// Maximum number of retries of a failed call.
    /// Range: integer, 0 to 4,294,967,295. Default: 4
    pub recovery_retries: Option<f64>,

    /// Base backoff time in milliseconds between retries of a failed call. Each
    /// wait is between a floor and twice the floor (random jitter). The floor is
    /// the larger of this value and the server's hint: a RetryInfo delay after a
    /// ResourceExhausted rejection (not capped) or a token endpoint's
    /// `Retry-After` after a 408 or 429 (capped at 60 s).
    /// Range: integer >= 0. Default: 2,000 (2 seconds)
    pub recovery_backoff_ms: Option<f64>,

    /// Timeout in milliseconds for each call attempt, from getting the headers
    /// until the server confirms the batch is durable.
    /// Range: integer >= 1. Default: 60,000 (1 minute)
    pub server_lack_of_ack_timeout_ms: Option<f64>,

    /// Maximum request body size in bytes allowed per call, including the
    /// brackets and commas of the JSON array. Calls exceeding this limit fail
    /// before anything is sent. The server accepts at most 10 MiB per request,
    /// so a higher value does not allow larger batches.
    /// Range: integer >= 1. Default: 10 MiB − 64 KiB (10,420,224 bytes)
    pub max_ingest_payload_bytes: Option<f64>,
}

/// Custom error type for Zerobus operations.
///
/// This error type includes information about whether the error is retryable,
/// which helps determine if automatic recovery can resolve the issue.
///
/// Errors thrown by the SDK are plain `Error` objects, not instances of this class, but a
/// rejection from an SDK call carries the same shape: a `message` and a boolean `isRetryable`
/// (see `sdk_error` and `wrapper.js`).
#[napi]
pub struct ZerobusError {
    message: String,
    is_retryable: bool,
}

#[napi]
impl ZerobusError {
    /// Returns true if this error can be automatically retried by the SDK.
    #[napi(getter)]
    pub fn is_retryable(&self) -> bool {
        self.is_retryable
    }

    /// Get the error message.
    #[napi(getter)]
    pub fn message(&self) -> String {
        self.message.clone()
    }
}

/// Marker for cold-path SDK errors, decoded by `wrapper.js` into `err.isRetryable`.
const RETRYABLE_MARKER_PREFIX: &str = "ZBRETRYABLE:";

/// Tags SDK errors passed directly through a future.
fn sdk_error(context: &str, err: &RustZerobusError) -> napi::Error {
    let flag = if err.is_retryable() { '1' } else { '0' };
    napi::Error::from_reason(format!("{RETRYABLE_MARKER_PREFIX}{flag} {context}: {err}"))
}

fn sdk_error_data(context: &str, err: &RustZerobusError) -> (bool, String) {
    (err.is_retryable(), format!("{context}: {err}"))
}

// Ingest callbacks attach retryability without an extra per-call promise.
fn ingest_result<T>(env: &Env, result: std::result::Result<T, (bool, String)>) -> Result<T> {
    match result {
        Ok(value) => Ok(value),
        Err((retryable, message)) => {
            let mut error = env.create_error(Error::from_reason(message))?;
            error.set_named_property("code", "GenericFailure")?;
            error.set_named_property("isRetryable", retryable)?;
            Err(Error::from(error.into_unknown()))
        }
    }
}

/// Convert a JS `BigInt` to `i64`, erroring if it can't be represented losslessly.
/// Used by `waitForOffset` to avoid the precision loss of the old
/// `Number(bigint)` round-trip past 2^53.
fn bigint_to_i64(value: BigInt) -> Result<i64> {
    let (n, lossless) = value.get_i64();
    if !lossless {
        return Err(Error::from_reason(
            "offsetId exceeds i64 range; cannot be represented without loss",
        ));
    }
    Ok(n)
}

/// Largest integer a JS `number` can represent exactly; a larger value has
/// already lost precision before it reaches Rust.
const MAX_SAFE_JS_INTEGER: f64 = 9_007_199_254_740_991.0;

/// Largest value of an unsigned 32-bit option.
const MAX_U32: f64 = 4_294_967_295.0;

/// Minimum per-attempt timeout in milliseconds. A value of 0 would time out every
/// attempt at once. The core rejects it too; the binding checks first so that the
/// error names the TS option.
const MIN_SERVER_LACK_OF_ACK_TIMEOUT_MS: f64 = 1.0;

/// Minimum request body limit in bytes. A value of 0 would reject every batch
/// (the JSON array brackets alone exceed it). The core rejects it too; the
/// binding checks first so that the error names the TS option.
const MIN_MAX_INGEST_PAYLOAD_BYTES: f64 = 1.0;

/// Checks a numeric option while it still holds the original JS `number`.
/// napi's own integer conversions wrap silently (ToUint32 turns -1 into
/// 4294967295 and 1.9 into 1), so the value must be checked here: it has to be
/// a finite integer within `min..=max`. The error names the TS option.
fn checked_number_option(value: f64, name: &str, min: f64, max: f64) -> Result<u64> {
    if !value.is_finite() || value.fract() != 0.0 || value < min || value > max {
        return Err(Error::from_reason(format!(
            "{name} must be an integer between {min} and {max}"
        )));
    }
    Ok(value as u64)
}

fn validate_inflight_limit(value: Option<f64>, name: &str) -> Result<Option<usize>> {
    value
        .map(|v| {
            checked_number_option(v, name, 1.0, MAX_U32)
                .map(|n| n as usize)
                .map_err(|e| {
                    sdk_error(
                        "Failed to create stream",
                        &RustZerobusError::InvalidArgument(e.reason),
                    )
                })
        })
        .transpose()
}

/// Validate before casting so JavaScript's number conversion cannot truncate or wrap retries.
fn validate_create_retries(value: Option<f64>) -> Result<Option<u32>> {
    value
        .map(|v| {
            if !v.is_finite() || v.fract() != 0.0 || !(0.0..=u32::MAX as f64).contains(&v) {
                return Err(Error::from_reason(
                    "Invalid argument: createRetries must be an integer between 0 and 4294967295",
                ));
            }
            Ok(v as u32)
        })
        .transpose()
}

#[cfg(test)]
mod stream_option_tests {
    use super::{validate_create_retries, validate_inflight_limit, MAX_U32};

    #[test]
    fn preserves_inflight_limits_without_allocating_a_stream() {
        let validate = |value| validate_inflight_limit(value, "maxInflightRequests");
        assert_eq!(validate(None).unwrap(), None);
        assert!(validate(Some(0.0)).is_err());
        assert_eq!(validate(Some(1.0)).unwrap(), Some(1));
        assert_eq!(validate(Some(MAX_U32)).unwrap(), Some(u32::MAX as usize));
        assert!(validate(Some(-1.0)).is_err());
        assert!(validate(Some(MAX_U32 + 1.0)).is_err());
    }

    #[test]
    fn validates_u32_boundaries() {
        assert_eq!(validate_create_retries(None).unwrap(), None);
        assert_eq!(validate_create_retries(Some(0.0)).unwrap(), Some(0));
        assert_eq!(
            validate_create_retries(Some(u32::MAX as f64)).unwrap(),
            Some(u32::MAX)
        );
        for value in [-1.0, f64::NAN, f64::INFINITY, 1.9, u32::MAX as f64 + 1.0] {
            assert!(validate_create_retries(Some(value)).is_err());
        }
    }
}

/// Returns the protobuf message class of a record object and its `encode` function:
/// the record's `constructor`, when that is a function whose `encode` property is a
/// function. A `constructor` that is a data field (any other value) or missing (a
/// null-prototype object) means a plain object, which both record converters send
/// as JSON. Each lookup runs once per record, so callers use the returned `encode`.
fn protobuf_constructor(obj: &JsObject) -> Result<Option<(JsObject, JsFunction)>> {
    let constructor: JsUnknown = obj.get_named_property("constructor")?;
    if constructor.get_type()? != ValueType::Function {
        return Ok(None);
    }
    let constructor_obj = JsObject::from_unknown(constructor)?;
    let encode: JsUnknown = constructor_obj.get_named_property("encode")?;
    if encode.get_type()? != ValueType::Function {
        return Ok(None);
    }
    Ok(Some((constructor_obj, JsFunction::from_unknown(encode)?)))
}

/// Calls the global `JSON.stringify` on `value` and returns its result.
fn json_stringify(env: &Env, value: JsUnknown) -> Result<JsUnknown> {
    let global: JsGlobal = env.get_global()?;
    let json_obj: JsObject = global.get_named_property("JSON")?;
    let stringify: JsFunction = json_obj.get_named_property("stringify")?;
    stringify.call::<JsUnknown>(Some(&json_obj), &[value])
}

/// Copies a JavaScript string into a Rust `String`, once: from_napi_value moves
/// the UTF-8 buffer straight into the `String`; into_utf8 + to_string would copy
/// it twice.
fn js_string_to_string(env: &Env, js_string: JsString) -> Result<String> {
    // SAFETY: js_string is a live JS string value from this env.
    unsafe { String::from_napi_value(env.raw(), js_string.raw()) }
}

/// Converts a JavaScript value to a RustRecordPayload per the stream's `record_type`.
/// Avro streams take a Buffer (objects are encoded to bytes by the JS wrapper first);
/// Proto/JSON take a Buffer, string, protobuf message, or plain object.
fn convert_js_to_record_payload(
    env: &Env,
    payload: Unknown,
    record_type: RecordType,
) -> Result<RustRecordPayload> {
    if record_type == RecordType::Avro {
        #[cfg(feature = "avro")]
        {
            if payload.is_buffer()? {
                let buffer: Buffer = Buffer::from_unknown(payload)?;
                return Ok(RustRecordPayload::Avro(buffer.to_vec()));
            }
            return Err(Error::from_reason(
                "Avro stream expects pre-encoded bytes (Buffer); encode record objects via the SDK (requires `avsc`)",
            ));
        }
        #[cfg(not(feature = "avro"))]
        {
            return Err(Error::from_reason(
                "Avro support is not compiled in this build",
            ));
        }
    }

    let value_type = payload.get_type()?;

    match value_type {
        ValueType::Object => {
            if payload.is_buffer()? {
                let buffer: Buffer = Buffer::from_unknown(payload)?;
                return Ok(RustRecordPayload::Proto(buffer.to_vec()));
            }

            let obj: JsObject = JsObject::from_unknown(payload)?;

            if let Some((constructor_obj, encode_fn)) = protobuf_constructor(&obj)? {
                let obj_as_unknown = obj.into_unknown();
                let encode_result: JsUnknown =
                    encode_fn.call::<JsUnknown>(Some(&constructor_obj), &[obj_as_unknown])?;
                let encode_obj = JsObject::from_unknown(encode_result)?;

                if encode_obj.has_named_property("finish")? {
                    let finish_fn: JsFunction = encode_obj.get_named_property("finish")?;
                    let buffer_result: JsUnknown =
                        finish_fn.call::<JsUnknown>(Some(&encode_obj), &[])?;
                    let buffer: Buffer = Buffer::from_unknown(buffer_result)?;
                    Ok(RustRecordPayload::Proto(buffer.to_vec()))
                } else {
                    Err(Error::from_reason(
                        "Protobuf message .encode() must return an object with .finish() method",
                    ))
                }
            } else {
                let str_result = json_stringify(env, obj.into_unknown())?;
                let js_string = JsString::from_unknown(str_result)?;
                Ok(RustRecordPayload::Json(js_string_to_string(
                    env, js_string,
                )?))
            }
        }
        ValueType::String => {
            let js_string = JsString::from_unknown(payload)?;
            Ok(RustRecordPayload::Json(js_string_to_string(
                env, js_string,
            )?))
        }
        _ => Err(Error::from_reason(
            "Payload must be a Buffer, string, protobuf message object, or plain JavaScript object",
        )),
    }
}

/// Converts one record of a unary ingest call to JSON text. Unary clients accept
/// only JSON: a string is taken as JSON text as-is and a plain object is
/// JSON.stringify'd, the same way JSON streams treat them. A Buffer and a
/// protobuf message (an object whose constructor has .encode()) are rejected
/// with a message naming the method, instead of the core's generic
/// "accept only JSON records" error that does not name them.
fn convert_unary_record(env: &Env, record: Unknown, method: &str) -> Result<String> {
    let value_type = record.get_type()?;

    match value_type {
        ValueType::String => js_string_to_string(env, JsString::from_unknown(record)?),
        ValueType::Object => {
            if record.is_buffer()? {
                return Err(Error::from_reason(format!(
                    "{method} accepts only JSON records: a Buffer is not supported; pass a JSON string or a plain object"
                )));
            }

            let obj: JsObject = JsObject::from_unknown(record)?;
            if protobuf_constructor(&obj)?.is_some() {
                return Err(Error::from_reason(format!(
                    "{method} accepts only JSON records: a protobuf message is not supported; pass a JSON string or a plain object"
                )));
            }

            let str_result: JsUnknown = match json_stringify(env, obj.into_unknown()) {
                Ok(result) => result,
                // JSON.stringify runs user code (toJSON); napi has already
                // cleared the thrown JS exception, so name it ourselves.
                Err(e) => {
                    return Err(Error::from_reason(format!(
                        "{method} could not JSON.stringify the record: {}",
                        e.reason
                    )));
                }
            };
            if str_result.get_type()? != ValueType::String {
                return Err(Error::from_reason(format!(
                    "{method} accepts only JSON records: JSON.stringify returned undefined"
                )));
            }
            js_string_to_string(env, JsString::from_unknown(str_result)?)
        }
        _ => Err(Error::from_reason(format!(
            "{method} accepts only JSON records: pass a JSON string or a plain object"
        ))),
    }
}

/// Converts an unacknowledged record to a Buffer (JSON strings become UTF-8 bytes).
fn record_payload_to_buffer(record: RustRecordPayload) -> Result<Buffer> {
    match record {
        RustRecordPayload::Proto(vec) => Ok(vec.into()),
        RustRecordPayload::Json(s) => Ok(s.into_bytes().into()),
        #[cfg(feature = "avro")]
        RustRecordPayload::Avro(vec) => Ok(vec.into()),
        _ => Err(Error::from_reason(
            "unacknowledged records include a record type the TypeScript API does not support",
        )),
    }
}

/// A stream for ingesting data into a Databricks Delta table.
///
/// The stream manages JSON or Protocol Buffer ingestion over a bidirectional
/// gRPC connection, handles acknowledgments, and provides automatic recovery
/// on transient failures.
///
/// # Example
///
/// ```typescript
/// const stream = await sdk.createStream(tableProps, clientId, clientSecret, options);
/// const offset = await stream.ingestRecordOffset(Buffer.from([1, 2, 3]));
/// await stream.flush();
/// await stream.close();
/// ```
#[napi]
pub struct ZerobusStream {
    inner: Arc<Mutex<Option<RustZerobusStream>>>,
    /// Record format, used to coerce ingest payloads; preserved across recovery.
    record_type: RecordType,
}

#[napi]
impl ZerobusStream {
    /// Ingests a single record into the stream.
    ///
    /// **@deprecated** Use `ingestRecordOffset()` instead, which returns the offset directly
    /// after queuing. Then use `waitForOffset()` to wait for acknowledgment when needed.
    ///
    /// This method accepts either:
    /// - A Protocol Buffer encoded record as a Buffer (Vec<u8>)
    /// - A JSON string
    ///
    /// This method BLOCKS until the record is sent to the SDK's internal landing zone,
    /// then returns a Promise for the server acknowledgment. This allows you to send
    /// many records immediately without waiting for acknowledgments:
    ///
    /// ```typescript
    /// let lastAckPromise;
    /// for (let i = 0; i < 1000; i++) {
    ///     // This call blocks until record is sent (in SDK)
    ///     lastAckPromise = stream.ingestRecord(record);
    /// }
    /// // All 1000 records are now in the SDK's internal queue
    /// // Wait for the last acknowledgment
    /// await lastAckPromise;
    /// // Flush to ensure all records are acknowledged
    /// await stream.flush();
    /// ```
    ///
    /// # Arguments
    ///
    /// * `payload` - The record data. Accepts:
    ///   - Buffer (low-level proto bytes)
    ///   - string (low-level JSON string)
    ///   - Protobuf message object with .encode() method (high-level, auto-serializes)
    ///   - Plain JavaScript object (high-level, auto-stringifies to JSON)
    ///
    /// # Returns
    ///
    /// A Promise that resolves to the offset ID when the server acknowledges the record.
    #[napi(ts_return_type = "Promise<bigint>")]
    #[allow(deprecated)]
    pub fn ingest_record(&self, env: Env, payload: Unknown) -> Result<JsObject> {
        let record_payload = convert_js_to_record_payload(&env, payload, self.record_type)?;
        let stream = self.inner.clone();

        env.execute_tokio_future(
            async move {
                let offset = {
                    let mut guard = stream.lock().await;
                    let stream_ref = guard
                        .as_mut()
                        .ok_or_else(|| napi::Error::from_reason("Stream has been closed"))?;
                    match stream_ref.ingest_record_offset(record_payload).await {
                        Ok(offset) => offset,
                        Err(e) => return Ok(Err(sdk_error_data("Failed to ingest record", &e))),
                    }
                };
                let guard = stream.lock().await;
                let stream_ref = guard
                    .as_ref()
                    .ok_or_else(|| napi::Error::from_reason("Stream has been closed"))?;
                Ok(stream_ref
                    .wait_for_offset(offset)
                    .await
                    .map(|_| offset)
                    .map_err(|e| sdk_error_data("Acknowledgment failed", &e)))
            },
            |env, result| {
                let offset_id = ingest_result(env, result)?;
                let global: JsGlobal = env.get_global()?;
                let bigint_ctor: JsFunction = global.get_named_property("BigInt")?;
                let js_str = env.create_string(&offset_id.to_string())?;
                bigint_ctor.call(None, &[js_str.into_unknown()])
            },
        )
    }

    /// Ingests multiple records as a single atomic batch.
    ///
    /// **@deprecated** Use `ingestRecordsOffset()` instead, which returns the offset directly
    /// after queuing. Then use `waitForOffset()` to wait for acknowledgment when needed.
    ///
    /// This method accepts an array of records (Protocol Buffer buffers or JSON strings)
    /// and ingests them as a batch. The batch receives a single acknowledgment from
    /// the server with all-or-nothing semantics.
    ///
    /// Similar to ingestRecord(), this BLOCKS until the batch is sent to the SDK's
    /// internal landing zone, then returns a Promise for the server acknowledgment.
    ///
    /// # Arguments
    ///
    /// * `records` - Array of record data (Buffer for protobuf, string for JSON)
    ///
    /// # Returns
    ///
    /// Promise resolving to:
    /// - `bigint`: offset ID for non-empty batches
    /// - `null`: for empty batches, while the stream is open. On a closed or
    ///   failed stream the promise rejects instead, even for an empty batch.
    ///
    /// # Example
    ///
    /// ```typescript
    /// const buffers = records.map(r => Buffer.from(encode(r)));
    /// const offsetId = await stream.ingestRecords(buffers);
    ///
    /// if (offsetId !== null) {
    ///   console.log('Batch acknowledged at offset:', offsetId);
    /// }
    /// ```
    #[napi(ts_return_type = "Promise<bigint | null>")]
    #[allow(deprecated)]
    pub fn ingest_records(&self, env: Env, records: Vec<Unknown>) -> Result<JsObject> {
        // Rust SDK 2.0 removed the blocking `ingest_records`. v1 semantics
        // (Promise resolves after server ack; `null` for empty batches) are
        // preserved via `ingest_records_offset` + `wait_for_offset`.
        let record_type = self.record_type;
        let record_payloads: Result<Vec<RustRecordPayload>> = records
            .into_iter()
            .map(|payload| convert_js_to_record_payload(&env, payload, record_type))
            .collect();
        let record_payloads = record_payloads?;
        let stream = self.inner.clone();

        env.execute_tokio_future(
            async move {
                let offset_opt = {
                    let mut guard = stream.lock().await;
                    let stream_ref = guard
                        .as_mut()
                        .ok_or_else(|| napi::Error::from_reason("Stream has been closed"))?;
                    match stream_ref.ingest_records_offset(record_payloads).await {
                        Ok(offset) => offset,
                        Err(e) => return Ok(Err(sdk_error_data("Failed to ingest batch", &e))),
                    }
                };
                if let Some(offset) = offset_opt {
                    let guard = stream.lock().await;
                    let stream_ref = guard
                        .as_ref()
                        .ok_or_else(|| napi::Error::from_reason("Stream has been closed"))?;
                    if let Err(e) = stream_ref.wait_for_offset(offset).await {
                        return Ok(Err(sdk_error_data("Batch acknowledgment failed", &e)));
                    }
                }
                Ok(Ok(offset_opt))
            },
            |env, result| match ingest_result(env, result)? {
                Some(offset_id) => {
                    let global: JsGlobal = env.get_global()?;
                    let bigint_ctor: JsFunction = global.get_named_property("BigInt")?;
                    let js_str = env.create_string(&offset_id.to_string())?;
                    let bigint = bigint_ctor.call(None, &[js_str.into_unknown()])?;
                    Ok(bigint.into_unknown())
                }
                None => env.get_null().map(|v| v.into_unknown()),
            },
        )
    }

    /// Ingests a single record and returns a future that resolves to the offset ID after queuing.
    ///
    /// Unlike `ingestRecord()`, this method's Promise resolves immediately after
    /// the record is queued, without waiting for server acknowledgment. Use
    /// `waitForOffset()` to wait for acknowledgment when needed.
    ///
    /// This is the recommended API for high-throughput scenarios where you want to
    /// decouple record ingestion from acknowledgment tracking.
    ///
    /// **Acknowledgments:** the idiomatic flow is to ingest in a loop and then `flush()`
    /// once to confirm everything queued so far. The returned offset, together with
    /// `waitForOffset()`, lets you confirm a specific record when you need it (acks are
    /// ordered, so the last offset confirms the whole run) — prefer `flush()` for bulk.
    /// Avoid calling `waitForOffset()` after every record in a tight loop, since that
    /// limits throughput to one record per round-trip.
    ///
    /// # Arguments
    ///
    /// * `payload` - The record data (Buffer, string, protobuf message, or plain object)
    ///
    /// # Returns
    ///
    /// `Promise<bigint>` - Resolves to the offset ID immediately after the record is queued
    /// (does not wait for server acknowledgment).
    ///
    /// # Example
    ///
    /// ```typescript
    /// // High-throughput pattern: ingest in a loop, wait once at the end.
    /// let lastOffset: bigint | null = null;
    /// for (const record of records) {
    ///   lastOffset = await stream.ingestRecordOffset(record); // resolves on queue, no round-trip
    /// }
    /// // The ack watermark is monotonic: waiting on the last offset confirms all prior records.
    /// if (lastOffset !== null) await stream.waitForOffset(lastOffset);
    /// // Or simply: await stream.flush();
    /// ```
    #[napi(ts_return_type = "Promise<bigint>")]
    pub fn ingest_record_offset(&self, env: Env, payload: Unknown) -> Result<JsObject> {
        let record_payload = convert_js_to_record_payload(&env, payload, self.record_type)?;

        let stream = self.inner.clone();

        env.execute_tokio_future(
            async move {
                let mut guard = stream.lock().await;
                let stream_ref = guard
                    .as_mut()
                    .ok_or_else(|| napi::Error::from_reason("Stream has been closed"))?;

                Ok(stream_ref
                    .ingest_record_offset(record_payload)
                    .await
                    .map_err(|e| sdk_error_data("Failed to ingest record", &e)))
            },
            |env, result| {
                let offset_id = ingest_result(env, result)?;
                let offset_str = offset_id.to_string();
                let global: JsGlobal = env.get_global()?;
                let bigint_ctor: JsFunction = global.get_named_property("BigInt")?;
                let js_str = env.create_string(&offset_str)?;
                bigint_ctor.call(None, &[js_str.into_unknown()])
            },
        )
    }

    /// Ingests multiple records as a batch and returns a future that resolves to the offset ID after queuing.
    ///
    /// Unlike `ingestRecords()`, this method's Promise resolves immediately after
    /// the batch is queued, without waiting for server acknowledgment. Use
    /// `waitForOffset()` to wait for acknowledgment when needed.
    ///
    /// **Acknowledgments:** the idiomatic flow is to ingest your batches in a loop and
    /// then `flush()` once to confirm. The returned offset, together with `waitForOffset()`,
    /// confirms a specific batch when you need it (acks are ordered, so the last offset
    /// confirms the whole run) — prefer `flush()` for bulk. Avoid calling `waitForOffset()`
    /// after every batch in a tight loop, since that limits throughput to one round-trip per batch.
    ///
    /// # Arguments
    ///
    /// * `records` - Array of record data
    ///
    /// # Returns
    ///
    /// `Promise<bigint | null>` - Resolves to the offset ID immediately after the batch
    /// is queued (does not wait for server acknowledgment). Returns null for empty
    /// batches while the stream is open; on a closed or failed stream the promise
    /// rejects instead, even for an empty batch.
    ///
    /// # Example
    ///
    /// ```typescript
    /// // Ingest many batches without waiting, then flush once.
    /// let lastOffset = null;
    /// for (const batch of batches) {
    ///   const offset = await stream.ingestRecordsOffset(batch); // resolves on queue
    ///   if (offset !== null) lastOffset = offset;
    /// }
    /// if (lastOffset !== null) await stream.waitForOffset(lastOffset);
    /// // Or simply: await stream.flush();
    /// ```
    #[napi(ts_return_type = "Promise<bigint | null>")]
    pub fn ingest_records_offset(&self, env: Env, records: Vec<Unknown>) -> Result<JsObject> {
        let record_type = self.record_type;
        let record_payloads: Result<Vec<RustRecordPayload>> = records
            .into_iter()
            .map(|payload| convert_js_to_record_payload(&env, payload, record_type))
            .collect();

        let record_payloads = record_payloads?;

        let stream = self.inner.clone();

        env.execute_tokio_future(
            async move {
                let mut guard = stream.lock().await;
                let stream_ref = guard
                    .as_mut()
                    .ok_or_else(|| napi::Error::from_reason("Stream has been closed"))?;

                Ok(stream_ref
                    .ingest_records_offset(record_payloads)
                    .await
                    .map_err(|e| sdk_error_data("Failed to ingest batch", &e)))
            },
            |env, result| match ingest_result(env, result)? {
                Some(offset_id) => {
                    let offset_str = offset_id.to_string();
                    let global: JsGlobal = env.get_global()?;
                    let bigint_ctor: JsFunction = global.get_named_property("BigInt")?;
                    let js_str = env.create_string(&offset_str)?;
                    let bigint = bigint_ctor.call(None, &[js_str.into_unknown()])?;
                    Ok(bigint.into_unknown())
                }
                None => env.get_null().map(|v| v.into_unknown()),
            },
        )
    }

    /// Waits for a specific offset to be acknowledged by the server.
    ///
    /// Use this method with `ingestRecordOffset()` and `ingestRecordsOffset()` to confirm
    /// a specific record before continuing. Acks are ordered, so waiting on the LAST offset
    /// confirms every prior record too — you never need to wait on intermediate offsets.
    /// For confirming a bulk run, `flush()` is usually simpler; reach for `waitForOffset()`
    /// when one particular record must be confirmed. Avoid calling it after every record in
    /// a tight loop, since that limits throughput to one record per round-trip.
    ///
    /// # Arguments
    ///
    /// * `offset_id` - The offset ID to wait for (returned by ingestRecordOffset/ingestRecordsOffset)
    ///
    /// # Errors
    ///
    /// - Timeout if acknowledgment takes too long
    /// - Server errors propagated immediately (no waiting for timeout)
    ///
    /// # Example
    ///
    /// ```typescript
    /// let lastOffset: bigint | null = null;
    /// for (const record of records) {
    ///   lastOffset = await stream.ingestRecordOffset(record); // no per-record wait
    /// }
    /// // Wait for the last offset only (implies all previous are also acknowledged).
    /// if (lastOffset !== null) await stream.waitForOffset(lastOffset);
    /// ```
    #[napi(ts_return_type = "Promise<void>")]
    pub fn wait_for_offset(&self, env: Env, offset_id: BigInt) -> Result<JsObject> {
        let offset = bigint_to_i64(offset_id)?;

        let stream = self.inner.clone();

        env.execute_tokio_future(
            async move {
                let guard = stream.lock().await;
                let stream_ref = guard
                    .as_ref()
                    .ok_or_else(|| napi::Error::from_reason("Stream has been closed"))?;

                stream_ref
                    .wait_for_offset(offset)
                    .await
                    .map_err(|e| sdk_error("Failed to wait for offset", &e))
            },
            |_env, _| Ok(()),
        )
    }

    /// Flushes all pending records and waits for acknowledgments.
    ///
    /// This method ensures all previously ingested records have been sent to the server
    /// and acknowledged. It's useful for checkpointing or ensuring data durability.
    ///
    /// This is the idiomatic way to confirm records ingested via `ingestRecordOffset()` /
    /// `ingestRecordsOffset()`: ingest in a loop, then `flush()` once (for a bounded batch,
    /// or periodically for a long-running stream). It resolves once everything queued so
    /// far is acknowledged.
    ///
    /// # Errors
    ///
    /// - Timeout errors if flush takes longer than configured timeout
    /// - Network errors if the connection fails during flush
    #[napi]
    pub async fn flush(&self) -> Result<()> {
        let guard = self.inner.lock().await;
        let stream = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("Stream has been closed"))?;

        stream
            .flush()
            .await
            .map_err(|e| sdk_error("Failed to flush stream", &e))
    }

    /// Closes the stream gracefully.
    ///
    /// This method flushes all pending records, waits for acknowledgments, and then
    /// closes the underlying gRPC connection. Always call this method when done with
    /// the stream to ensure data integrity.
    ///
    /// # Errors
    ///
    /// - Returns an error if some records could not be acknowledged
    /// - Network errors during the close operation
    #[napi]
    pub async fn close(&self) -> Result<()> {
        let mut guard = self.inner.lock().await;
        if let Some(mut stream) = guard.take() {
            stream
                .close()
                .await
                .map_err(|e| sdk_error("Failed to close stream", &e))?;
        }
        Ok(())
    }

    /// Gets the list of unacknowledged records.
    ///
    /// Call after a terminal stream failure and before `close()` releases the native handle.
    /// To replay JSON records, convert the returned Buffers to UTF-8 strings; protobuf and
    /// Avro Buffers can be replayed directly.
    ///
    /// # Returns
    ///
    /// An array of Buffers containing the unacknowledged record payloads.
    #[napi]
    pub async fn get_unacked_records(&self) -> Result<Vec<Buffer>> {
        let guard = self.inner.lock().await;
        let stream = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("Stream has been closed"))?;

        let unacked = stream
            .get_unacked_records()
            .await
            .map_err(|e| sdk_error("Failed to get unacked records", &e))?;

        unacked.into_iter().map(record_payload_to_buffer).collect()
    }

    /// Gets unacknowledged records grouped by their original batches.
    ///
    /// This preserves the batch structure from ingestion:
    /// - Each ingestRecord() call → 1-element batch
    /// - Each ingestRecords() call → N-element batch
    ///
    /// Should only be called after terminal stream failure and before `close()` releases the
    /// native handle. All records are returned as Buffers (JSON strings become UTF-8 bytes).
    /// To replay JSON records, convert the Buffers to UTF-8 strings; protobuf and Avro Buffers
    /// can be replayed directly.
    ///
    /// # Returns
    ///
    /// Array of batches, where each batch is an array of Buffers
    ///
    /// # Example
    ///
    /// ```typescript
    /// try {
    ///   await stream.ingestRecordsOffset(batch1);
    ///   await stream.ingestRecordsOffset(batch2);
    ///   await stream.flush();
    /// } catch (error) {
    ///   const unackedBatches = await stream.getUnackedBatches();
    ///   console.log(`Batches available for recovery: ${unackedBatches.length}`);
    /// }
    /// ```
    #[napi]
    pub async fn get_unacked_batches(&self) -> Result<Vec<Vec<Buffer>>> {
        let guard = self.inner.lock().await;
        let stream = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("Stream has been closed"))?;

        let unacked_batches = stream
            .get_unacked_batches()
            .await
            .map_err(|e| sdk_error("Failed to get unacked batches", &e))?;

        unacked_batches
            .into_iter()
            .map(|batch| {
                batch
                    .into_iter()
                    .map(record_payload_to_buffer)
                    .collect::<Result<_>>()
            })
            .collect()
    }
}

/// The result of a successful unary ingest call.
///
/// The object has no fields today: the server returns no data for
/// `InsertRecords`. The Rust core's `UnaryIngestResult` is `#[non_exhaustive]`,
/// so fields may be added later without a breaking change.
#[napi(object)]
#[derive(Default)]
pub struct UnaryIngestResult {}

/// Native unary client. The public class and its docs are in wrapper.d.ts:
/// wrapper.js wraps it so that every error is a rejection.
#[napi]
pub struct UnaryClient {
    inner: Arc<RustUnaryClient>,
}

#[napi]
impl UnaryClient {
    /// Sends a single record in one unary call and resolves once the server
    /// confirms it durable. Same as `ingestRecords()` with one record, including
    /// what a rejection means.
    ///
    /// The record must be one JSON object: a JSON object string, or a plain
    /// object (JSON.stringify'd). Buffers and protobuf messages are rejected.
    #[napi(
        ts_args_type = "record: string | object",
        ts_return_type = "Promise<UnaryIngestResult>"
    )]
    pub fn ingest_record(&self, env: Env, record: Unknown) -> Result<JsObject> {
        // Records are converted before the future: a Js value is not Send and
        // cannot cross into the tokio runtime.
        let record = convert_unary_record(&env, record, "ingestRecord")?;
        let client = self.inner.clone();
        env.execute_tokio_future(
            async move {
                client
                    .ingest_record(JsonString(record))
                    .await
                    .map(|_| UnaryIngestResult::default())
                    .map_err(|e| sdk_error("Failed to ingest record", &e))
            },
            |_env, result| Ok(result),
        )
    }

    /// Sends all records in one unary call and resolves once the server
    /// confirms they are durable. All-or-nothing: one invalid record rejects
    /// the whole batch. An empty batch resolves at once without sending
    /// anything.
    ///
    /// Each record must be one JSON object: a JSON object string, or a plain
    /// object (JSON.stringify'd). An array or a scalar such as `'42'` rejects
    /// the batch. Buffers and protobuf messages are rejected.
    ///
    /// A rejection for a bad record or a batch over the payload limit comes
    /// before anything is sent, so nothing was written. For a bad record, the
    /// message names its 0-based index. For a batch over
    /// `maxIngestPayloadBytes`, the message names the 0-based index where the
    /// running size of the whole request went over the limit, and the size up
    /// to it: split the batch and resend all of it, not only the records from
    /// that index on. After the request was sent (for example a timeout or an
    /// unavailable server), it is unknown whether the batch was written.
    #[napi(
        ts_args_type = "records: Array<string | object>",
        ts_return_type = "Promise<UnaryIngestResult>"
    )]
    pub fn ingest_records(&self, env: Env, records: Vec<Unknown>) -> Result<JsObject> {
        // Records are converted before the future: a Js value is not Send and
        // cannot cross into the tokio runtime.
        let records = records
            .into_iter()
            .enumerate()
            .map(|(index, record)| {
                convert_unary_record(&env, record, "ingestRecords").map_err(|mut e| {
                    e.reason = format!("{} (record {index})", e.reason);
                    e
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let client = self.inner.clone();
        env.execute_tokio_future(
            async move {
                client
                    .ingest_records(records.into_iter().map(JsonString))
                    .await
                    .map(|_| UnaryIngestResult::default())
                    .map_err(|e| sdk_error("Failed to ingest records", &e))
            },
            |_env, result| Ok(result),
        )
    }
}

/// OAuth 2.0 client credentials of a Databricks service principal:
/// `{ clientId, clientSecret }`.
#[napi(object)]
pub struct OAuthCredentials {
    /// OAuth 2.0 client ID of the Databricks service principal.
    #[napi(ts_type = "string")]
    pub client_id: Unknown,
    /// OAuth 2.0 client secret of the Databricks service principal.
    #[napi(ts_type = "string")]
    pub client_secret: Unknown,
}

/// Native shape of the unary auth object. The public type is the union of the
/// same name in wrapper.d.ts, which documents each variant; wrapper.js calls a
/// headers callback before it reaches this struct.
#[napi(object)]
#[derive(Default)]
pub struct UnaryClientAuth {
    /// OAuth client credentials: `{ oauth: { clientId, clientSecret } }`.
    pub oauth: Option<OAuthCredentials>,

    /// Custom headers provider: `{ headersProvider: { getHeadersCallback } }`.
    pub headers_provider: Option<JsHeadersProvider>,

    /// Personal access token (Private Preview); needs the `pat-auth` Cargo feature.
    #[napi(ts_type = "string")]
    pub personal_access_token: Option<Unknown>,
}

/// The auth variant selected by a `UnaryClientAuth`, resolved before any async
/// work so a bad auth object rejects without touching the core. The headers
/// callback is already wrapped in a threadsafe function here: a `JsFunction`
/// is not `Send` and cannot cross into the tokio future.
enum UnaryAuth {
    OAuth {
        client_id: String,
        client_secret: String,
    },
    HeadersProvider(ThreadsafeFunction<(), ErrorStrategy::CalleeHandled>),
    #[cfg(feature = "pat-auth")]
    PersonalAccessToken(String),
}

/// Checks that a `UnaryClientAuth` sets exactly one variant and validates it.
/// Every message names the TS properties: the core's `build()` errors name Rust
/// methods (`.table()`, `.json()`, `.personal_access_token()`), which a
/// TypeScript user must not see.
// napi::Error is large; the napi entry points return it as is.
#[allow(clippy::result_large_err)]
fn resolve_unary_auth(auth: UnaryClientAuth) -> Result<UnaryAuth> {
    let set_variants = auth.oauth.is_some() as u32
        + auth.headers_provider.is_some() as u32
        + auth.personal_access_token.is_some() as u32;
    if set_variants != 1 {
        return Err(Error::from_reason(
            "auth must set exactly one of oauth, headersProvider, or personalAccessToken",
        ));
    }

    if let Some(oauth) = auth.oauth {
        return Ok(UnaryAuth::OAuth {
            client_id: oauth_credential_from_js(oauth.client_id, "auth.oauth.clientId")?,
            client_secret: oauth_credential_from_js(
                oauth.client_secret,
                "auth.oauth.clientSecret",
            )?,
        });
    }

    if let Some(provider) = auth.headers_provider {
        let headers_tsfn = create_headers_tsfn(provider.get_headers_callback)?;
        return Ok(UnaryAuth::HeadersProvider(headers_tsfn));
    }

    #[cfg(feature = "pat-auth")]
    if let Some(token) = auth.personal_access_token {
        // The core rejects an empty or whitespace-only token when the client is
        // built; checking it here too keeps the rejection before any async work and
        // names the TS property. Like the core, only this check trims: the token is
        // sent as given.
        let token = secret_string_from_js(token, "auth.personalAccessToken")?;
        if token.trim().is_empty() {
            return Err(Error::from_reason(
                "auth.personalAccessToken must be a non-empty string",
            ));
        }
        return Ok(UnaryAuth::PersonalAccessToken(token));
    }

    #[cfg(not(feature = "pat-auth"))]
    if auth.personal_access_token.is_some() {
        return Err(Error::from_reason(
            "Personal access token authentication is not compiled in this build: rebuild with the `pat-auth` Cargo feature",
        ));
    }

    unreachable!("exactly one auth variant was set")
}

/// Reads one unary OAuth credential without echoing a non-string value.
// napi::Error is large; the napi entry points return it as is.
#[allow(clippy::result_large_err)]
fn oauth_credential_from_js(value: Unknown, field: &str) -> Result<String> {
    let value = secret_string_from_js(value, field)?;
    if value.is_empty() {
        return Err(Error::from_reason(format!(
            "{field} must be a non-empty string"
        )));
    }
    Ok(value)
}

/// JavaScript headers provider callback wrapper.
///
/// Allows TypeScript code to provide custom authentication headers
/// by implementing a getHeadersCallback() function. A `user-agent` value
/// returned by a `JsHeadersProvider` is sent before the SDK value in the
/// same header.
/// A `user-agent` from a headers provider must be ASCII: the SDK does not
/// check it, and the server drops a non-ASCII `user-agent`. If it holds a
/// `producer/` token, the server uses that token, not the one set with
/// `producerId`.
#[napi(object)]
pub struct JsHeadersProvider {
    /// JavaScript function: () => Array<[string, string]> | Promise<Array<[string, string]>>
    pub get_headers_callback: JsFunction,
}

/// Internal adapter that wraps static headers as a HeadersProvider
/// This is used for custom authentication in the TypeScript SDK
struct StaticHeadersProvider {
    headers: HashMap<&'static str, String>,
}

/// Returns a `&'static str` for a header name, which the core's
/// `HeadersProvider` needs. Each distinct name is leaked once for the life of
/// the process, so repeated stream and unary-client creates with the same
/// names do not grow memory.
fn intern_header_name(name: String) -> &'static str {
    static NAMES: OnceLock<StdMutex<HashSet<&'static str>>> = OnceLock::new();
    // A poisoned lock still holds valid names, so keep using it.
    let mut names = NAMES
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(&existing) = names.get(name.as_str()) {
        return existing;
    }
    let leaked: &'static str = Box::leak(name.into_boxed_str());
    names.insert(leaked);
    leaked
}

impl StaticHeadersProvider {
    fn new(headers: Vec<(String, String)>) -> RustZerobusResult<Self> {
        let mut map = HashMap::new();
        for (k, v) in headers {
            map.insert(intern_header_name(k), v);
        }

        if !map.contains_key("authorization") {
            return Err(RustZerobusError::InvalidArgument(
                "HeadersProvider must include 'authorization' header with Bearer token".to_string(),
            ));
        }
        if !map.contains_key("x-databricks-zerobus-table-name") {
            return Err(RustZerobusError::InvalidArgument(
                "HeadersProvider must include 'x-databricks-zerobus-table-name' header".to_string(),
            ));
        }

        Ok(Self { headers: map })
    }
}

#[async_trait]
impl RustHeadersProvider for StaticHeadersProvider {
    async fn get_headers(&self) -> RustZerobusResult<HashMap<&'static str, String>> {
        Ok(self.headers.clone())
    }
}

#[cfg(test)]
mod header_name_tests {
    use super::{intern_header_name, StaticHeadersProvider};

    #[test]
    fn interns_each_header_name_once() {
        let first = intern_header_name("x-test-intern-header".to_string());
        let second = intern_header_name("x-test-intern-header".to_string());
        assert_eq!(first, "x-test-intern-header");
        assert!(std::ptr::eq(first, second));

        let other = intern_header_name("x-test-intern-other".to_string());
        assert_eq!(other, "x-test-intern-other");
        assert!(!std::ptr::eq(first, other));
    }

    fn provider(token: &str) -> StaticHeadersProvider {
        StaticHeadersProvider::new(vec![
            ("authorization".to_string(), format!("Bearer {token}")),
            (
                "x-databricks-zerobus-table-name".to_string(),
                "main.default.t".to_string(),
            ),
        ])
        .unwrap()
    }

    fn name_key(provider: &StaticHeadersProvider, name: &str) -> &'static str {
        *provider.headers.keys().find(|key| **key == name).unwrap()
    }

    #[test]
    fn providers_with_the_same_names_share_them() {
        let first = provider("first");
        let first_key = name_key(&first, "authorization");
        drop(first);

        let second = provider("second");

        assert!(std::ptr::eq(first_key, name_key(&second, "authorization")));
        assert_eq!(second.headers["authorization"], "Bearer second");
    }
}

/// Static headers for a unary client. Unlike `StaticHeadersProvider`, it
/// reports that it cannot refresh its credential: the headers never change, so
/// the core's one auth retry would only resend the rejected headers after a
/// backoff. Streams keep `StaticHeadersProvider` as it is.
struct UnaryStaticHeadersProvider(StaticHeadersProvider);

#[async_trait]
impl RustHeadersProvider for UnaryStaticHeadersProvider {
    async fn get_headers(&self) -> RustZerobusResult<HashMap<&'static str, String>> {
        self.0.get_headers().await
    }

    fn can_refresh(&self) -> bool {
        false
    }
}

/// Helper to create a threadsafe function from JavaScript callback.
///
/// `CalleeHandled` hands a throw or a wrong return value back to the caller as
/// an `Err`; `Fatal` would abort the process on either.
fn create_headers_tsfn(
    js_func: JsFunction,
) -> Result<ThreadsafeFunction<(), ErrorStrategy::CalleeHandled>> {
    js_func.create_threadsafe_function(0, |ctx| Ok(vec![ctx.value]))
}

const INVALID_HEADERS_MESSAGE: &str =
    "getHeadersCallback must return an array of [name, value] string pairs, or a Promise of one";

/// The `[name, value]` pairs a headers callback returned.
struct HeaderPairs(Vec<Vec<String>>);

impl FromNapiValue for HeaderPairs {
    unsafe fn from_napi_value(env: sys::napi_env, value: sys::napi_value) -> Result<Self> {
        Vec::<Vec<String>>::from_napi_value(env, value)
            .map(Self)
            .map_err(|_| Error::new(Status::InvalidArg, INVALID_HEADERS_MESSAGE))
    }
}

/// A headers callback's return value: the pairs, or a Promise of them.
enum HeadersCallbackResult {
    Pairs(HeaderPairs),
    Promise(Promise<HeaderPairs>),
}

impl FromNapiValue for HeadersCallbackResult {
    unsafe fn from_napi_value(env: sys::napi_env, value: sys::napi_value) -> Result<Self> {
        let mut is_promise = false;
        check_status!(sys::napi_is_promise(env, value, &mut is_promise))?;
        if is_promise {
            Promise::from_napi_value(env, value).map(Self::Promise)
        } else {
            HeaderPairs::from_napi_value(env, value).map(Self::Pairs)
        }
    }
}

/// A thrown value that can't be converted to a string gives an empty reason.
fn with_thrown_reason(e: Error) -> Error {
    if e.reason.is_empty() {
        Error::new(e.status, "the thrown value cannot be converted to a string")
    } else {
        e
    }
}

/// Calls the headers callback, awaits it if it returns a Promise, and returns
/// its pairs. The error's reason is the thrown or rejected value as a string.
async fn call_headers_tsfn(
    tsfn: ThreadsafeFunction<(), ErrorStrategy::CalleeHandled>,
) -> Result<Vec<(String, String)>> {
    let returned = tsfn
        .call_async::<HeadersCallbackResult>(Ok(()))
        .await
        .map_err(with_thrown_reason)?;
    let HeaderPairs(raw_headers) = match returned {
        HeadersCallbackResult::Pairs(pairs) => pairs,
        HeadersCallbackResult::Promise(promise) => promise.await.map_err(with_thrown_reason)?,
    };

    let headers: Vec<(String, String)> = raw_headers
        .into_iter()
        .filter_map(|pair| {
            if pair.len() >= 2 {
                Some((pair[0].clone(), pair[1].clone()))
            } else {
                None
            }
        })
        .collect();

    Ok(headers)
}

/// OAuth headers provider for TypeScript SDK.
/// Uses the Rust SDK's token factory but with the TS user agent.
struct TsOAuthHeadersProvider {
    client_id: String,
    client_secret: String,
    table_name: String,
    workspace_id: String,
    unity_catalog_url: String,
}

impl TsOAuthHeadersProvider {
    fn new(
        client_id: String,
        client_secret: String,
        table_name: String,
        workspace_id: String,
        unity_catalog_url: String,
    ) -> Self {
        Self {
            client_id,
            client_secret,
            table_name,
            workspace_id,
            unity_catalog_url,
        }
    }
}

#[async_trait]
impl RustHeadersProvider for TsOAuthHeadersProvider {
    async fn get_headers(&self) -> RustZerobusResult<HashMap<&'static str, String>> {
        let token = DefaultTokenFactory::get_token(
            &self.unity_catalog_url,
            &self.table_name,
            &self.client_id,
            &self.client_secret,
            &self.workspace_id,
        )
        .await?;

        let mut headers = HashMap::new();
        headers.insert("authorization", format!("Bearer {}", token));
        headers.insert("x-databricks-zerobus-table-name", self.table_name.clone());
        Ok(headers)
    }
}

/// Native result of `getToken`; `wrapper.js` exposes it as the `OAuthToken` class.
#[napi(object, js_name = "OAuthToken")]
pub struct NativeOAuthToken {
    pub access_token: String,
    /// Milliseconds since the Unix epoch; absent if the server reported no lifetime.
    pub expires_at_ms: Option<f64>,
}

/// Native `getToken`; `wrapper.js` wraps it to return an `OAuthToken`.
#[napi]
pub async fn get_token(
    workspace_url: String,
    table_name: String,
    client_id: String,
    client_secret: String,
    workspace_id: String,
) -> Result<NativeOAuthToken> {
    let token = DefaultTokenFactory::get_token_with_expiry(
        &workspace_url,
        &table_name,
        &client_id,
        &client_secret,
        &workspace_id,
        &SchemaFetchOptions::default(),
    )
    .await
    .map_err(|e| sdk_error("Failed to get token", &e))?;
    let expires_at_ms = token
        .expires_at
        .and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as f64);
    Ok(NativeOAuthToken {
        access_token: token.access_token,
        expires_at_ms,
    })
}

macro_rules! define_zerobus_sdk_options {
    ($($testing:tt)*) => {
        #[napi(object)]
        #[derive(Default)]
        pub struct ZerobusSdkOptions {
            /// Identifier appended to the `user-agent` header
            pub application_name: Option<String>,
            /// Name of the application or component that writes the data.
            /// Unlike `applicationName`, which names the client software and
            /// its version (for example `my-app/1.0`), the producer id is a
            /// stable name for the writer, with no version. The SDK sends it
            /// as a `producer/<id>` token in the `user-agent` header, after
            /// the SDK prefix and before the application name. A blank value
            /// means no producer id. After trimming, it must be at most 128
            /// bytes of ASCII letters, digits and ``!#$%&'*+-.^_`|~/``;
            /// otherwise the constructor throws. It also throws if a producer
            /// id is set and the application name is not ASCII. A `user-agent`
            /// from a headers provider must be ASCII: the SDK does not check
            /// it, and the server drops a non-ASCII `user-agent`. If it holds a
            /// `producer/` token, the server uses that token, not the one set
            /// with `producerId`. A `user-agent` value returned by a headers
            /// provider is sent before the SDK value in the same header.
            pub producer_id: Option<String>,
            /// Whether every JSON/protobuf stream gets a dedicated gRPC connection.
            /// Defaults to true.
            pub connection_per_stream: Option<bool>,
            $($testing)*
        }
    };
}

#[cfg(feature = "testing")]
define_zerobus_sdk_options! {
    /// TESTING ONLY (conformance harness): plaintext `http://` transport, no TLS.
    /// Requires the Rust SDK `testing` feature. Do not use against production.
    /// Default: false
    pub no_tls: Option<bool>,
}

#[cfg(not(feature = "testing"))]
define_zerobus_sdk_options! {}

/// The main SDK for interacting with the Databricks Zerobus service.
///
/// This is the entry point for creating ingestion streams to Delta tables.
///
/// # Example
///
/// ```typescript
/// const sdk = new ZerobusSdk(
///   process.env.ZEROBUS_SERVER_ENDPOINT!,
///   process.env.DATABRICKS_WORKSPACE_URL!,
///   { applicationName: "my-app/1.0", producerId: "orders-writer" }
/// );
///
/// const stream = await sdk.createStream(
///   { tableName: "catalog.schema.table" },
///   "client-id",
///   "client-secret",
///   { recordType: RecordType.Json }
/// );
/// ```
#[napi]
pub struct ZerobusSdk {
    inner: Arc<RustZerobusSdk>,
    /// Stored for creating TsOAuthHeadersProvider
    workspace_id: String,
    /// Stored for creating TsOAuthHeadersProvider
    unity_catalog_url: String,
}

#[napi]
impl ZerobusSdk {
    /// Creates a new Zerobus SDK instance.
    ///
    /// # Arguments
    ///
    /// * `zerobus_endpoint` - The Zerobus API endpoint URL. See the repository's
    ///   [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id).
    /// * `unity_catalog_url` - The Databricks workspace URL used for Unity Catalog.
    /// * `options` - Optional SDK configuration (see `ZerobusSdkOptions`),
    ///   including `applicationName` for server-side attribution,
    ///   `producerId` to name the component that writes the data, and
    ///   `connectionPerStream` for connection ownership.
    ///
    /// # Errors
    ///
    /// - Invalid endpoint URLs
    /// - Failed to extract workspace ID from the endpoint
    /// - Invalid `producerId`
    /// - A `producerId` with a non-ASCII `applicationName`
    #[napi(constructor)]
    pub fn new(
        zerobus_endpoint: String,
        unity_catalog_url: String,
        options: Option<ZerobusSdkOptions>,
    ) -> Result<Self> {
        let workspace_id = zerobus_endpoint
            .strip_prefix("https://")
            .or_else(|| zerobus_endpoint.strip_prefix("http://"))
            .and_then(|s| s.split('.').next())
            .map(|s| s.to_string())
            .ok_or_else(|| {
                Error::from_reason(
                    "Failed to extract workspace_id from zerobus_endpoint".to_string(),
                )
            })?;

        let options = options.unwrap_or_default();

        let builder = RustZerobusSdk::builder()
            .endpoint(&zerobus_endpoint)
            .unity_catalog_url(&unity_catalog_url)
            .sdk_identifier(TS_SDK_USER_AGENT);
        let builder = match options.connection_per_stream {
            Some(enabled) => builder.connection_per_stream(enabled),
            None => builder,
        };
        let builder = match options.application_name {
            Some(name) => builder.application_name(name),
            None => builder,
        };
        let builder = match options.producer_id {
            Some(id) => builder.producer_id(id),
            None => builder,
        };
        // TESTING ONLY: see ZerobusSdkOptions::no_tls.
        #[cfg(feature = "testing")]
        let builder = if options.no_tls.unwrap_or(false) {
            builder.no_tls()
        } else {
            builder
        };
        let inner = builder
            .build()
            .map_err(|e| Error::from_reason(format!("Failed to create SDK: {}", e)))?;

        Ok(ZerobusSdk {
            inner: Arc::new(inner),
            workspace_id,
            unity_catalog_url,
        })
    }

    /// Creates a new ingestion stream to a Delta table.
    ///
    /// This method opens a JSON or Protocol Buffer stream to the Zerobus service
    /// and prepares it for data ingestion. By default, it uses OAuth 2.0 Client Credentials
    /// authentication. For other authentication, provide a custom headers_provider; with the
    /// `pat-auth` feature, use `createStreamWithPersonalAccessToken` for a personal access token.
    ///
    /// # Arguments
    ///
    /// * `table_properties` - Properties of the target table including name and optional schema
    /// * `client_id` - OAuth client ID (ignored if headers_provider is provided).
    ///   Must be a string even with a headers provider, or rejects with `clientId must be a string` without the value.
    /// * `client_secret` - OAuth client secret (ignored if headers_provider is provided).
    ///   Must be a string even with a headers provider, or rejects with `clientSecret must be a string` without the value.
    /// * `options` - Optional stream configuration (timeouts, recovery settings, etc.)
    /// * `headers_provider` - Optional custom headers provider for authentication.
    ///   If not provided, uses OAuth with client_id and client_secret.
    ///
    /// # Returns
    ///
    /// A Promise that resolves to a ZerobusStream ready for data ingestion.
    ///
    /// # Errors
    ///
    /// - Authentication failures (invalid credentials)
    /// - Invalid table name or insufficient permissions
    /// - Network connectivity issues
    /// - Schema validation errors
    ///
    /// # Example
    ///
    /// ```typescript
    /// // OAuth authentication (default)
    /// const stream = await sdk.createStream(
    ///   { tableName: "catalog.schema.table" },
    ///   "client-id",
    ///   "client-secret",
    ///   { recordType: RecordType.Json }
    /// );
    ///
    /// // Custom authentication with headers provider
    /// const stream = await sdk.createStream(
    ///   { tableName: "catalog.schema.table" },
    ///   "", // ignored
    ///   "", // ignored
    ///   { recordType: RecordType.Json },
    ///   {
    ///     getHeadersCallback: () => [
    ///       ["authorization", `Bearer ${myToken}`],
    ///       ["x-databricks-zerobus-table-name", tableName]
    ///     ]
    ///   }
    /// );
    /// ```
    #[napi(ts_return_type = "Promise<ZerobusStream>")]
    pub fn create_stream(
        &self,
        env: Env,
        table_properties: TableProperties,
        #[napi(ts_arg_type = "string")] client_id: Unknown,
        #[napi(ts_arg_type = "string")] client_secret: Unknown,
        options: Option<StreamConfigurationOptions>,
        headers_provider: Option<JsHeadersProvider>,
    ) -> Result<JsObject> {
        let client_id = secret_string_from_js(client_id, "clientId")?;
        let client_secret = secret_string_from_js(client_secret, "clientSecret")?;
        let request = StreamRequest::new(table_properties, options)?;

        let headers_tsfn = match headers_provider {
            Some(JsHeadersProvider {
                get_headers_callback,
            }) => Some(create_headers_tsfn(get_headers_callback)?),
            None => None,
        };

        let sdk = self.inner.clone();
        let workspace_id = self.workspace_id.clone();
        let unity_catalog_url = self.unity_catalog_url.clone();
        let table_name = request.table_name.clone();

        env.execute_tokio_future(
            async move {
                let builder = request.validated_builder(&sdk)?;
                let headers_provider_arc: Arc<dyn RustHeadersProvider> = if let Some(tsfn) =
                    headers_tsfn
                {
                    // For a direct native caller, a thrown value stays referenced by the
                    // native layer. The package entry (wrapper.js) catches it first.
                    let headers = call_headers_tsfn(tsfn).await.map_err(|e| {
                        napi::Error::from_reason(format!("Headers callback failed: {}", e.reason))
                    })?;
                    let static_provider = StaticHeadersProvider::new(headers)
                        .map_err(|e| napi::Error::from_reason(format!("Invalid headers: {}", e)))?;
                    Arc::new(static_provider)
                } else {
                    Arc::new(TsOAuthHeadersProvider::new(
                        client_id,
                        client_secret,
                        table_name,
                        workspace_id,
                        unity_catalog_url,
                    ))
                };

                request
                    .open(builder.headers_provider(headers_provider_arc))
                    .await
            },
            |_env, stream| Ok(stream),
        )
    }

    /// Recreates a stream with the same configuration and re-ingests unacknowledged batches.
    ///
    /// This method is the recommended approach for recovering from stream failures. It:
    /// 1. Retrieves all unacknowledged batches from the failed stream
    /// 2. Creates a new stream with identical configuration
    /// 3. Re-ingests all unacknowledged batches in order
    /// 4. Returns the new stream ready for continued ingestion
    ///
    /// # Arguments
    ///
    /// * `stream` - The terminally failed stream to recreate. The TypeScript wrapper
    ///   must not have been closed because `close()` releases its native handle.
    ///
    /// # Returns
    ///
    /// A Promise that resolves to a new ZerobusStream with all unacknowledged batches re-ingested.
    ///
    /// # Errors
    ///
    /// - Failed to retrieve unacknowledged batches from the original stream
    /// - Authentication failures when creating the new stream
    /// - Network connectivity issues during re-ingestion
    /// - The stream was already recreated (`isRetryable: false`). A recreate that
    ///   starts while another runs waits for it first. Each stream can be recreated
    ///   once, so its records are not replayed twice; recreate the returned stream
    ///   instead. A recreate whose new stream fails to open or to take the replay can
    ///   be retried; a failed replay may already have re-sent records, so a retry can
    ///   write them twice.
    ///
    /// # Examples
    ///
    /// ```typescript
    /// try {
    ///   await stream.ingestRecordsOffset(batch);
    ///   await stream.flush();
    /// } catch (error) {
    ///   try {
    ///     const newStream = await sdk.recreateStream(stream);
    ///     try {
    ///       await newStream.flush();
    ///     } finally {
    ///       await newStream.close();
    ///     }
    ///   } finally {
    ///     try {
    ///       await stream.close();
    ///     } catch (closeError) {
    ///       console.error("Failed stream released:", closeError);
    ///     }
    ///   }
    /// }
    /// ```
    #[napi]
    pub async fn recreate_stream(&self, stream: &ZerobusStream) -> Result<ZerobusStream> {
        let inner_guard = stream.inner.lock().await;
        let rust_stream = inner_guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("Stream has been closed"))?;

        let new_rust_stream = self
            .inner
            .recreate_stream(rust_stream)
            .await
            .map_err(|e| sdk_error("Failed to recreate stream", &e))?;

        Ok(ZerobusStream {
            inner: Arc::new(Mutex::new(Some(new_rust_stream))),
            record_type: stream.record_type,
        })
    }

    /// Native entry point of `createUnaryClient`. The public signature and its
    /// docs are in wrapper.d.ts: wrapper.js calls a headers callback first and
    /// wraps the returned client so that every error is a rejection.
    #[napi(ts_return_type = "Promise<UnaryClient>")]
    pub fn create_unary_client(
        &self,
        env: Env,
        table_name: String,
        auth: UnaryClientAuth,
        options: Option<UnaryClientOptions>,
    ) -> Result<JsObject> {
        // Everything the core would reject at build() time is checked here, with
        // TS names, before the async work: the core's messages name Rust methods.
        if table_name.is_empty() {
            return Err(Error::from_reason("tableName must be a non-empty string"));
        }
        let auth = resolve_unary_auth(auth)?;
        let options = options.unwrap_or_default();
        let recovery_retries = match options.recovery_retries {
            Some(v) => Some(checked_number_option(v, "recoveryRetries", 0.0, MAX_U32)? as u32),
            None => None,
        };
        let recovery_backoff_ms = match options.recovery_backoff_ms {
            Some(v) => Some(checked_number_option(
                v,
                "recoveryBackoffMs",
                0.0,
                MAX_SAFE_JS_INTEGER,
            )?),
            None => None,
        };
        let server_lack_of_ack_timeout_ms = match options.server_lack_of_ack_timeout_ms {
            Some(v) => Some(checked_number_option(
                v,
                "serverLackOfAckTimeoutMs",
                MIN_SERVER_LACK_OF_ACK_TIMEOUT_MS,
                MAX_SAFE_JS_INTEGER,
            )?),
            None => None,
        };
        let max_ingest_payload_bytes = match options.max_ingest_payload_bytes {
            Some(v) => Some(checked_number_option(
                v,
                "maxIngestPayloadBytes",
                MIN_MAX_INGEST_PAYLOAD_BYTES,
                MAX_SAFE_JS_INTEGER,
            )? as usize),
            None => None,
        };

        let sdk = self.inner.clone();
        env.execute_tokio_future(
            async move {
                let builder = match auth {
                    UnaryAuth::OAuth {
                        client_id,
                        client_secret,
                    } => sdk.unary_client_builder().oauth(client_id, client_secret),
                    UnaryAuth::HeadersProvider(headers_tsfn) => {
                        // For a direct native caller, a thrown value stays referenced by
                        // the native layer. The package entry (wrapper.js) catches it first.
                        let headers = call_headers_tsfn(headers_tsfn).await.map_err(|e| {
                            Error::from_reason(format!("Headers callback failed: {}", e.reason))
                        })?;
                        let static_provider = StaticHeadersProvider::new(headers)
                            .map_err(|e| Error::from_reason(format!("Invalid headers: {}", e)))?;
                        sdk.unary_client_builder()
                            .headers_provider(Arc::new(UnaryStaticHeadersProvider(static_provider)))
                    }
                    #[cfg(feature = "pat-auth")]
                    UnaryAuth::PersonalAccessToken(token) => {
                        sdk.unary_client_builder().personal_access_token(token)
                    }
                };
                let mut builder = builder.table(table_name).json();
                // Unset options keep the core's defaults; only set fields call a setter.
                if let Some(v) = options.recovery {
                    builder = builder.recovery(v);
                }
                if let Some(v) = recovery_retries {
                    builder = builder.recovery_retries(v);
                }
                if let Some(v) = recovery_backoff_ms {
                    builder = builder.recovery_backoff_ms(v);
                }
                if let Some(v) = server_lack_of_ack_timeout_ms {
                    builder = builder.server_lack_of_ack_timeout_ms(v);
                }
                if let Some(v) = max_ingest_payload_bytes {
                    builder = builder.max_ingest_payload_bytes(v);
                }

                let client = builder
                    .build()
                    .await
                    .map_err(|e| sdk_error("Failed to create unary client", &e))?;
                Ok(UnaryClient {
                    inner: Arc::new(client),
                })
            },
            |_env, client| Ok(client),
        )
    }
}

// Each PAT variant sits in its own cfg-gated impl block: napi generates TypeScript
// declarations from everything inside an `#[napi] impl`, including methods whose own
// `#[cfg]` is false, so a per-method cfg would declare both variants in every build.
#[cfg(feature = "pat-auth")]
#[napi]
impl ZerobusSdk {
    /// Creates a new ingestion stream authenticated with a Databricks personal access
    /// token (PAT).
    ///
    /// **Private Preview:** PAT authentication for Zerobus requires server-side
    /// enablement and the `pat-auth` Cargo feature. Published packages and
    /// `npm run build:all` include it; source builds can pass `--features pat-auth`.
    ///
    /// Takes the same table properties and options as `createStream`. The PAT must be
    /// created with the `zerobus` API scope in the workspace that the Zerobus endpoint
    /// belongs to. The SDK sends it as a bearer token when it creates or recovers a
    /// stream, and never exchanges, caches, or refreshes it. Once the token expires or
    /// is revoked, the SDK does not retry the authentication failure: stream creation
    /// rejects, or the stream fails during recovery.
    /// The SDK's workspace URL (Unity Catalog endpoint) is not used in this mode.
    /// Arrow Flight streams (`createArrowStream`) do not support PAT authentication yet.
    ///
    /// For token rotation after an authentication failure, `recreateStream()` reuses the
    /// original token. Instead, replay a terminally failed JSON stream using a new PAT. Here
    /// `failed` is the failed stream, `tableProperties` and `options` are the values used to
    /// create it (including `recordType: RecordType.Json`), and `newToken` is the replacement
    /// PAT. Read batches before `failed.close()`, which releases the native handle either way
    /// and can reject with the failure that was just handled.
    ///
    /// ```typescript
    /// const batches = await failed.getUnackedBatches();
    /// const next = await sdk.createStreamWithPersonalAccessToken(tableProperties, newToken, options);
    /// for (const batch of batches) {
    ///   await next.ingestRecordsOffset(batch.map((record) => record.toString('utf8')));
    /// }
    /// await next.flush();
    /// try {
    ///   await failed.close();
    /// } catch (closeError) {
    ///   console.error('Failed stream released:', closeError);
    /// }
    /// ```
    ///
    /// JSON records are returned as UTF-8 Buffers and must be converted back to strings for replay.
    /// For protobuf and Avro, pass each batch of Buffers directly to `ingestRecordsOffset()` instead.
    /// Keep `next` open for further ingestion and close it when done. Unacknowledged records may
    /// already have reached the server, so replay can duplicate them.
    ///
    /// # Arguments
    ///
    /// * `table_properties` - Properties of the target table including name and optional schema
    /// * `token` - The personal access token. Must not be empty or whitespace-only. The
    ///   SDK does not trim it.
    /// * `options` - Optional stream configuration (timeouts, recovery settings, etc.)
    ///
    /// # Returns
    ///
    /// A Promise that resolves to a ZerobusStream ready for data ingestion.
    ///
    /// # Errors
    ///
    /// - An empty or whitespace-only token, rejected before connecting
    /// - A token that is not a valid HTTP header value (for example, one containing CR
    ///   or LF), rejected before connecting with a fixed message that omits the token
    /// - The token is expired, revoked, lacks the `zerobus` scope, or PAT
    ///   authentication is not enabled for the workspace
    /// - Invalid table name or insufficient permissions
    /// - Network connectivity issues
    ///
    /// # Example
    ///
    /// ```typescript
    /// const stream = await sdk.createStreamWithPersonalAccessToken(
    ///   { tableName: "catalog.schema.table" },
    ///   process.env.DATABRICKS_TOKEN!,
    ///   { recordType: RecordType.Json }
    /// );
    /// ```
    #[napi(ts_return_type = "Promise<ZerobusStream>")]
    pub fn create_stream_with_personal_access_token(
        &self,
        env: Env,
        table_properties: TableProperties,
        #[napi(ts_arg_type = "string")] token: Unknown,
        options: Option<StreamConfigurationOptions>,
    ) -> Result<JsObject> {
        let token = secret_string_from_js(token, "token")?;
        let request = StreamRequest::new(table_properties, options)?;
        let sdk = self.inner.clone();

        // The core rejects an empty or whitespace-only token when the stream is built,
        // before connecting.
        env.execute_tokio_future(
            async move {
                let builder = request.validated_builder(&sdk)?;
                request.open(builder.personal_access_token(token)).await
            },
            |_env, stream| Ok(stream),
        )
    }
}

#[cfg(not(feature = "pat-auth"))]
#[napi]
impl ZerobusSdk {
    /// Personal access token authentication (Private Preview) is not compiled in this
    /// build, so this method always throws. Rebuild with the `pat-auth` Cargo feature
    /// (`npm run build:all` includes it) to use it.
    #[napi(ts_return_type = "Promise<ZerobusStream>")]
    pub fn create_stream_with_personal_access_token(
        &self,
        _table_properties: TableProperties,
        #[napi(ts_arg_type = "string")] _token: Unknown,
        _options: Option<StreamConfigurationOptions>,
    ) -> Result<JsObject> {
        Err(Error::from_reason(
            "Personal access token authentication is not compiled in this build: rebuild with the `pat-auth` Cargo feature",
        ))
    }
}

/// The table, record format, and options of a `createStream*` call, checked before any
/// async work so that every authentication variant opens its stream the same way.
struct StreamRequest {
    table_name: String,
    record_type: RecordType,
    descriptor_proto: Option<prost_types::DescriptorProto>,
    #[cfg(feature = "avro")]
    avro_schema: Option<String>,
    options: StreamConfigurationOptions,
}

impl StreamRequest {
    fn new(
        table_properties: TableProperties,
        options: Option<StreamConfigurationOptions>,
    ) -> Result<Self> {
        // Decode the optional protobuf descriptor up-front so we can hand it
        // to the builder's `.compiled_proto()` setter; the builder constructs
        // the (now-private) `TableProperties` itself.
        let descriptor_proto: Option<prost_types::DescriptorProto> = if let Some(ref desc_str) =
            table_properties.descriptor_proto
        {
            let bytes = base64_decode(desc_str)
                .map_err(|e| Error::from_reason(format!("Failed to decode descriptor: {}", e)))?;
            let dp: prost_types::DescriptorProto =
                prost::Message::decode(&bytes[..]).map_err(|e| {
                    Error::from_reason(format!("Failed to parse descriptor proto: {}", e))
                })?;
            Some(dp)
        } else {
            None
        };

        let options = options.unwrap_or_default();

        // The schema selects the format (descriptor -> Proto, avro_schema -> Avro,
        // neither -> JSON/Proto); an explicit record_type must agree with it.
        let record_type = if table_properties.avro_schema.is_some() {
            if descriptor_proto.is_some() {
                return Err(Error::from_reason(
                    "TableProperties.descriptorProto and avroSchema are mutually exclusive",
                ));
            }
            match options.record_type {
                None | Some(2) => RecordType::Avro,
                _ => {
                    return Err(Error::from_reason(
                        "avroSchema is set but recordType is not RecordType.Avro",
                    ))
                }
            }
        } else {
            match options.record_type {
                Some(0) => RecordType::Json,
                Some(2) => {
                    return Err(Error::from_reason(
                        "recordType is RecordType.Avro but no avroSchema was provided on TableProperties",
                    ))
                }
                _ => RecordType::Proto,
            }
        };

        Ok(Self {
            table_name: table_properties.table_name,
            record_type,
            descriptor_proto,
            #[cfg(feature = "avro")]
            avro_schema: table_properties.avro_schema,
            options,
        })
    }

    /// Validate the options before either authentication path can make a request.
    fn validated_builder<'a>(&self, sdk: &'a RustZerobusSdk) -> Result<RustStreamBuilder<'a>> {
        let mut builder = sdk.stream_builder();
        if let Some(v) = validate_create_retries(self.options.create_retries)? {
            builder = builder.create_retries(v);
        }
        if let Some(v) =
            validate_inflight_limit(self.options.max_inflight_requests, "maxInflightRequests")?
        {
            builder = builder.max_inflight_requests(v);
        }
        Ok(builder)
    }

    /// Apply the remaining options and open the authenticated stream.
    async fn open(self, builder: RustStreamBuilder<'_>) -> Result<ZerobusStream> {
        let opts = self.options;
        let mut builder = builder.table(self.table_name);
        // TESTING ONLY: `no_auth()` overrides the auth set by the caller (last wins).
        #[cfg(feature = "testing")]
        if opts.no_auth.unwrap_or(false) {
            builder = builder.no_auth();
        }

        if let Some(v) = opts.recovery {
            builder = builder.recovery(v);
        }
        if let Some(v) = opts.recovery_timeout_ms {
            builder = builder.recovery_timeout_ms(v as u64);
        }
        if let Some(v) = opts.recovery_backoff_ms {
            builder = builder.recovery_backoff_ms(v as u64);
        }
        if let Some(v) = opts.recovery_retries {
            builder = builder.recovery_retries(v);
        }
        if let Some(v) = opts.flush_timeout_ms {
            builder = builder.flush_timeout_ms(v as u64);
        }
        if let Some(v) = opts.server_lack_of_ack_timeout_ms {
            builder = builder.server_lack_of_ack_timeout_ms(v as u64);
        }
        if let Some(v) = opts.stream_paused_max_wait_time_ms {
            builder = builder.stream_paused_max_wait_time_ms(Some(v as u64));
        }

        let builder = match self.record_type {
            RecordType::Json => builder.json(),
            #[cfg(feature = "avro")]
            RecordType::Avro => {
                let schema = self.avro_schema.ok_or_else(|| {
                    napi::Error::from_reason(
                        "Avro record type requires avroSchema on TableProperties",
                    )
                })?;
                builder.avro(schema)
            }
            #[cfg(not(feature = "avro"))]
            RecordType::Avro => {
                return Err(napi::Error::from_reason(
                    "Avro support is not compiled in this build",
                ))
            }
            RecordType::Proto => {
                let desc = self.descriptor_proto.ok_or_else(|| {
                    napi::Error::from_reason(
                        "Proto record type requires descriptor_proto on TableProperties",
                    )
                })?;
                builder.compiled_proto(desc)
            }
        };

        let stream = builder
            .build()
            .await
            .map_err(|e| sdk_error("Failed to create stream", &e))?;

        Ok(ZerobusStream {
            inner: Arc::new(Mutex::new(Some(stream))),
            record_type: self.record_type,
        })
    }
}

/// Reads a string argument that can hold a secret. napi's own `String` conversion echoes a
/// non-string value in its error, so the type is checked here to keep a mistyped secret (for
/// example one wrapped in a config object) out of the message, which names only `name`.
fn secret_string_from_js(value: Unknown, name: &str) -> Result<String> {
    if value.get_type()? != ValueType::String {
        return Err(Error::new(
            Status::StringExpected,
            format!("{name} must be a string"),
        ));
    }
    JsString::from_unknown(value)?.into_utf8()?.into_owned()
}

/// Helper function to decode base64 strings.
fn base64_decode(input: &str) -> std::result::Result<Vec<u8>, String> {
    use base64::{engine::general_purpose::STANDARD, Engine};
    STANDARD
        .decode(input)
        .map_err(|e| format!("Base64 decode error: {}", e))
}

// =============================================================================
// Arrow Flight support
// Behind the arrow-flight feature. Enable with: npm run build:arrow
// =============================================================================

#[cfg(feature = "arrow-flight")]
use databricks_zerobus_ingest_sdk::arrow_ipc::writer::StreamWriter;
// The SDK's re-exports keep this binding on the SDK's Arrow version.
#[cfg(feature = "arrow-flight")]
use bytes::Bytes;
#[cfg(feature = "arrow-flight")]
use databricks_zerobus_ingest_sdk::{arrow_ipc, arrow_schema};
#[cfg(feature = "arrow-flight")]
use databricks_zerobus_ingest_sdk::{
    ArrowCompression, ArrowSchema as RustArrowSchema, DataType as RustDataType, Field as RustField,
    RecordBatch as RustRecordBatch, ZerobusArrowStream as RustZerobusArrowStream,
};
#[cfg(feature = "arrow-flight")]
use std::sync::atomic::{AtomicBool, Ordering};

/// IPC compression type for Arrow Flight streams.
///
#[cfg(feature = "arrow-flight")]
#[napi]
pub enum IpcCompressionType {
    /// No compression - send uncompressed payloads
    None = -1,
    /// LZ4 frame compression - fast compression with moderate ratio
    Lz4Frame = 0,
    /// Zstandard compression - better compression ratio, slightly slower. This is the default.
    Zstd = 1,
}

#[cfg(feature = "arrow-flight")]
macro_rules! define_arrow_stream_configuration_options {
    ($($testing:tt)*) => {
        /// Configuration options for Arrow Flight streams.
        ///
        #[napi(object)]
        #[derive(Debug, Clone)]
        pub struct ArrowStreamConfigurationOptions {
            /// Maximum number of batches that can be in-flight (sent but not acknowledged).
            /// The value must be an integer from 1 through 4,294,967,295.
            /// Default: 1,000. On 32-bit targets, a value above 536,870,911 makes stream creation
            /// reject with a non-retryable error.
            pub max_inflight_batches: Option<f64>,

            /// Whether to enable automatic stream recovery on failure.
            ///
            /// When false, a stream lost after it was established is not reconnected. If
            /// `createRetries` is unset, the first open also makes only one attempt. An
            /// explicit `createRetries` sets the first-open retry limit independently.
            /// Default: true
            pub recovery: Option<bool>,

            /// Timeout for recovery operations in milliseconds.
            /// Default: 15,000 (15 seconds)
            pub recovery_timeout_ms: Option<u32>,

            /// Base delay between stream creation and recovery retries in milliseconds. Each wait is this
            /// value plus random jitter of up to the same amount, so it lies between this value and twice
            /// this value. A longer server RetryInfo delay, or a token endpoint's `Retry-After` after a 408
            /// or 429 (honored up to 60 s), takes the place of this value in both, so a 60 s delay waits 60
            /// to 120 s. A value of 0 retries immediately unless the server sends such a delay. A
            /// server-initiated stream rotation is not a failure: its reconnect waits only a random 0 to
            /// 250 ms, at most this value.
            /// Default: 2,000 (2 seconds)
            pub recovery_backoff_ms: Option<u32>,

            /// Maximum number of recovery retries before giving up. Reconnects of a lost
            /// stream use this value, and so does the first open of the stream while
            /// `createRetries` is unset and `recovery` is true.
            /// Default: 4
            pub recovery_retries: Option<u32>,

            /// Maximum number of retries of the first open of a stream, even when `recovery`
            /// is false. This applies to `createArrowStream` and to `recreateArrowStream`, which
            /// opens a new stream using the original stream's options. Reconnects after the stream
            /// is established are unaffected and still follow `recovery` and `recoveryRetries`.
            ///
            /// With `0`, a retryable error on the first open fails at once, and an auth
            /// rejection fails without the one-time credential refresh.
            ///
            /// Must be an integer between 0 and 4294967295 inclusive; otherwise the create
            /// call rejects with an invalid-argument error.
            ///
            /// Default: undefined — the first open uses `recoveryRetries` when `recovery` is
            /// true and makes a single attempt when it is false.
            pub create_retries: Option<f64>,

            /// Timeout waiting for server acknowledgments in milliseconds.
            /// Default: 60,000 (1 minute). Minimum 1: 0 makes stream creation reject with a
            /// non-retryable error.
            pub server_lack_of_ack_timeout_ms: Option<u32>,

            /// Timeout for flush operations in milliseconds.
            /// Default: 300,000 (5 minutes)
            pub flush_timeout_ms: Option<u32>,

            /// Timeout for connection establishment in milliseconds.
            /// Default: 30,000 (30 seconds)
            pub connection_timeout_ms: Option<u32>,

            /// IPC compression type (-1 = None, 0 = Lz4Frame, 1 = Zstd).
            /// Default: Zstd
            pub ipc_compression: Option<i32>,
            $($testing)*
        }
    };
}

#[cfg(feature = "arrow-flight")]
#[cfg(feature = "testing")]
define_arrow_stream_configuration_options! {
    /// TESTING ONLY (conformance harness): send no authorization headers.
    /// When true, `clientId`/`clientSecret` are ignored. Requires the Rust SDK `testing`
    /// feature. Do not use against production.
    /// Default: false
    pub no_auth: Option<bool>,
}

#[cfg(feature = "arrow-flight")]
#[cfg(not(feature = "testing"))]
define_arrow_stream_configuration_options! {}

// Rust SDK 2.0 `ArrowStreamConfigurationOptions` is `#[non_exhaustive]` and
// cannot be constructed via struct literal from this crate. Arrow options are
// applied via setters on `sdk.stream_builder()` inside `create_arrow_stream`
// below.

#[cfg(feature = "arrow-flight")]
fn map_ipc_compression(value: Option<i32>) -> ArrowCompression {
    match value {
        Some(-1) => ArrowCompression::Uncompressed,
        Some(0) => ArrowCompression::IpcLz4,
        _ => ArrowCompression::IpcZstd,
    }
}

/// Arrow data type enum for schema definition.
///
#[cfg(feature = "arrow-flight")]
#[napi]
pub enum ArrowDataType {
    /// Boolean type
    Boolean = 0,
    /// Signed 8-bit integer
    Int8 = 1,
    /// Signed 16-bit integer
    Int16 = 2,
    /// Signed 32-bit integer
    Int32 = 3,
    /// Signed 64-bit integer
    Int64 = 4,
    /// Unsigned 8-bit integer
    UInt8 = 5,
    /// Unsigned 16-bit integer
    UInt16 = 6,
    /// Unsigned 32-bit integer
    UInt32 = 7,
    /// Unsigned 64-bit integer
    UInt64 = 8,
    /// 32-bit floating point
    Float32 = 9,
    /// 64-bit floating point
    Float64 = 10,
    /// UTF-8 encoded string
    Utf8 = 11,
    /// Large UTF-8 encoded string (64-bit offsets)
    LargeUtf8 = 12,
    /// Binary data
    Binary = 13,
    /// Large binary data (64-bit offsets)
    LargeBinary = 14,
    /// Date (32-bit days since epoch)
    Date32 = 15,
    /// Date (64-bit milliseconds since epoch)
    Date64 = 16,
    /// Timestamp with microsecond precision (UTC)
    TimestampMicros = 17,
    /// Timestamp with nanosecond precision (UTC)
    TimestampNanos = 18,
}

#[cfg(feature = "arrow-flight")]
fn convert_arrow_data_type(dt: i32) -> Result<RustDataType> {
    Ok(match dt {
        0 => RustDataType::Boolean,
        1 => RustDataType::Int8,
        2 => RustDataType::Int16,
        3 => RustDataType::Int32,
        4 => RustDataType::Int64,
        5 => RustDataType::UInt8,
        6 => RustDataType::UInt16,
        7 => RustDataType::UInt32,
        8 => RustDataType::UInt64,
        9 => RustDataType::Float32,
        10 => RustDataType::Float64,
        11 => RustDataType::Utf8,
        12 => RustDataType::LargeUtf8,
        13 => RustDataType::Binary,
        14 => RustDataType::LargeBinary,
        15 => RustDataType::Date32,
        16 => RustDataType::Date64,
        17 => RustDataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
        18 => RustDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, Some("UTC".into())),
        _ => {
            return Err(Error::new(
                Status::InvalidArg,
                format!("Unknown Arrow dataType: {dt}"),
            ))
        }
    })
}

/// Arrow field definition for schema.
///
#[cfg(feature = "arrow-flight")]
#[napi(object)]
#[derive(Debug, Clone)]
pub struct ArrowField {
    /// Field name
    pub name: String,
    /// Field data type (ArrowDataType enum value)
    pub data_type: i32,
    /// Whether the field is nullable
    pub nullable: Option<bool>,
}

/// Properties of the target Delta table for Arrow Flight ingestion.
///
/// Set exactly one of `schemaFields` (scalar types) or `schemaIpc` (a schema-only
/// Arrow IPC stream). Each batch schema must equal the stream schema. See the
/// README section "Option 4: Using Arrow Flight" for table compatibility rules.
#[cfg(feature = "arrow-flight")]
#[napi(object)]
#[derive(Clone)]
pub struct ArrowTableProperties {
    /// Full table name in Unity Catalog (e.g., "catalog.schema.table")
    pub table_name: String,
    /// Arrow schema fields for scalar types
    pub schema_fields: Option<Vec<ArrowField>>,
    /// A schema-only Arrow IPC stream, including nested types
    pub schema_ipc: Option<Buffer>,
}

// Rust SDK 2.0 made `ArrowTableProperties` private; its builder accepts the table
// name and Arrow schema separately.
#[cfg(feature = "arrow-flight")]
fn build_arrow_schema(
    fields: Option<&[ArrowField]>,
    ipc: Option<&[u8]>,
) -> Result<Arc<RustArrowSchema>> {
    match (fields, ipc) {
        (Some(fields), None) => {
            let rust_fields = fields
                .iter()
                .map(|f| {
                    Ok(RustField::new(
                        &f.name,
                        convert_arrow_data_type(f.data_type)?,
                        f.nullable.unwrap_or(true),
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(RustArrowSchema::new(rust_fields)))
        }
        (None, Some(ipc)) => {
            let reader = arrow_ipc::reader::StreamReader::try_new(ipc, None).map_err(|e| {
                Error::new(
                    Status::InvalidArg,
                    format!("Invalid schemaIpc Arrow IPC stream: {e}"),
                )
            })?;
            Ok(reader.schema())
        }
        _ => Err(Error::new(
            Status::InvalidArg,
            "Exactly one of schemaFields and schemaIpc must be set".to_string(),
        )),
    }
}

/// An Arrow Flight stream for ingesting Arrow RecordBatches into a Delta table.
///
/// This stream provides a high-performance interface for streaming Arrow data
/// to Databricks Delta tables using the Arrow Flight protocol.
///
/// # Lifecycle
///
/// 1. Create a stream via `sdk.createArrowStream()`
/// 2. Ingest Arrow IPC buffers with `ingestBatch()`
/// 3. Use `waitForOffset()` to wait for acknowledgments
/// 4. Call `flush()` to ensure all batches are persisted
/// 5. Close the stream with `close()`
///
/// # Example
///
/// ```typescript
/// import { tableToIPC } from 'apache-arrow';
///
/// const arrowStream = await sdk.createArrowStream(
///   arrowTableProps,
///   clientId,
///   clientSecret,
///   options
/// );
///
/// const ipcBuffer = tableToIPC(arrowTable, 'stream');
/// const offset = await arrowStream.ingestBatch(Buffer.from(ipcBuffer));
/// await arrowStream.waitForOffset(offset);
/// await arrowStream.close();
/// ```
#[cfg(feature = "arrow-flight")]
#[napi]
pub struct ZerobusArrowStream {
    inner: Arc<Mutex<Option<RustZerobusArrowStream>>>,
    schema: Arc<RustArrowSchema>,
    /// Set by `close()` before it waits for `inner`. `isClosed` reads this flag first,
    /// then only tries the mutex, so it never waits for another call.
    closing: AtomicBool,
}

/// Helper to serialize RecordBatch to Arrow IPC buffer
#[cfg(feature = "arrow-flight")]
fn serialize_batch_to_ipc(batch: &RustRecordBatch) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut buffer, batch.schema().as_ref())
            .map_err(|e| Error::from_reason(format!("Failed to create Arrow IPC writer: {}", e)))?;
        writer
            .write(batch)
            .map_err(|e| Error::from_reason(format!("Failed to write batch to IPC: {}", e)))?;
        writer
            .finish()
            .map_err(|e| Error::from_reason(format!("Failed to finish IPC stream: {}", e)))?;
    }
    Ok(buffer)
}

#[cfg(feature = "arrow-flight")]
#[napi]
impl ZerobusArrowStream {
    /// Ingests a single Arrow IPC buffer into the stream.
    ///
    /// The buffer should be an Arrow IPC stream format containing one or more RecordBatches.
    /// You can create this using `tableToIPC(table, 'stream')` from the apache-arrow package.
    ///
    /// # Arguments
    ///
    /// * `ipc_buffer` - Arrow IPC stream format buffer
    ///
    /// # Returns
    ///
    /// The offset ID (bigint) assigned to this batch.
    ///
    /// Rejects with "Arrow stream has been closed" once `close()` has been called.
    ///
    /// # Example
    ///
    /// ```typescript
    /// const table = tableFromArrays({
    ///   device_name: ['sensor-1'],
    ///   temp: [25],
    ///   humidity: [60]
    /// });
    /// const ipcBuffer = tableToIPC(table, 'stream');
    /// const offset = await stream.ingestBatch(Buffer.from(ipcBuffer));
    /// await stream.waitForOffset(offset);
    /// ```
    #[napi(ts_return_type = "Promise<bigint>")]
    pub fn ingest_batch(&self, env: Env, ipc_buffer: Buffer) -> Result<JsObject> {
        // The Rust SDK's `ingest_ipc_batch` materialises the bytes into a
        // `RecordBatch`, rejects multi-batch streams, and validates the schema
        // against the stream's schema. No need to duplicate any of that here.
        let stream = self.inner.clone();
        let buffer_vec = ipc_buffer.to_vec();
        // Read in the call: once `close()` was called, its future may not hold
        // the mutex yet, so this ingest could otherwise run before it.
        let closing = self.closing.load(Ordering::Acquire);

        env.execute_tokio_future(
            async move {
                if closing {
                    return Err(napi::Error::from_reason("Arrow stream has been closed"));
                }
                let mut guard = stream.lock().await;
                let stream_ref = guard
                    .as_mut()
                    .ok_or_else(|| napi::Error::from_reason("Arrow stream has been closed"))?;

                Ok(stream_ref
                    .ingest_ipc_batch(Bytes::from(buffer_vec))
                    .await
                    .map_err(|e| sdk_error_data("Failed to ingest batch", &e)))
            },
            |env, result| {
                let offset_id = ingest_result(env, result)?;
                let global: JsGlobal = env.get_global()?;
                let bigint_ctor: JsFunction = global.get_named_property("BigInt")?;
                let js_str = env.create_string(&offset_id.to_string())?;
                bigint_ctor.call(None, &[js_str.into_unknown()])
            },
        )
    }

    /// Waits for a specific offset to be acknowledged by the server.
    ///
    /// Use this method with `ingestBatch()` to selectively wait for acknowledgments.
    ///
    /// # Arguments
    ///
    /// * `offset_id` - The offset ID to wait for (returned by ingestBatch)
    ///
    /// Rejects with "Arrow stream has been closed" once `close()` has been called.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn wait_for_offset(&self, env: Env, offset_id: BigInt) -> Result<JsObject> {
        let offset = bigint_to_i64(offset_id)?;

        let stream = self.inner.clone();
        // Read in the call, as `flush` does: a wait called after `close()` must
        // not take the mutex before close does and hold it for the flush timeout.
        let closing = self.closing.load(Ordering::Acquire);

        env.execute_tokio_future(
            async move {
                if closing {
                    return Err(napi::Error::from_reason("Arrow stream has been closed"));
                }
                let guard = stream.lock().await;
                let stream_ref = guard
                    .as_ref()
                    .ok_or_else(|| napi::Error::from_reason("Arrow stream has been closed"))?;

                stream_ref
                    .wait_for_offset(offset)
                    .await
                    .map_err(|e| sdk_error("Failed to wait for offset", &e))
            },
            |_env, _| Ok(()),
        )
    }

    /// Flushes all pending batches and waits for acknowledgments.
    ///
    /// Rejects with "Arrow stream has been closed" once `close()` has been called.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn flush(&self, env: Env) -> Result<JsObject> {
        let stream = self.inner.clone();
        // Read in the call, as `ingest_batch` does: a flush called before
        // `close()` must not see the flag that `close()` sets later.
        let closing = self.closing.load(Ordering::Acquire);

        env.execute_tokio_future(
            async move {
                if closing {
                    return Err(Error::from_reason("Arrow stream has been closed"));
                }
                let guard = stream.lock().await;
                let stream_ref = guard
                    .as_ref()
                    .ok_or_else(|| Error::from_reason("Arrow stream has been closed"))?;

                stream_ref
                    .flush()
                    .await
                    .map_err(|e| sdk_error("Failed to flush arrow stream", &e))
            },
            |_env, _| Ok(()),
        )
    }

    /// Closes the stream gracefully.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn close(&self, env: Env) -> Result<JsObject> {
        // Set in the call itself, not in the spawned future, so `isClosed` is
        // `true` as soon as `close()` returns its promise.
        let was_closing = self.closing.swap(true, Ordering::AcqRel);
        let stream = self.inner.clone();

        let promise = env.execute_tokio_future(
            async move {
                let mut guard = stream.lock().await;
                if let Some(mut stream) = guard.take() {
                    stream
                        .close()
                        .await
                        .map_err(|e| sdk_error("Failed to close arrow stream", &e))?;
                }
                Ok(())
            },
            |_env, _| Ok(()),
        );
        if promise.is_err() && !was_closing {
            // No close was started, so the stream stays open.
            self.closing.store(false, Ordering::Release);
        }
        promise
    }

    /// Returns whether the stream is closed. A close that is in progress counts as closed,
    /// and so does a stream that failed for good. While another call on the stream runs,
    /// a failed stream reads `false`.
    #[napi(getter)]
    pub fn is_closed(&self) -> bool {
        // Only `close()` takes the stream out of `inner`, and it sets the flag first.
        if self.closing.load(Ordering::Acquire) {
            return true;
        }
        // Never wait for `inner`. While another call holds it, report the stream as
        // open; most calls then return its terminal error, but `getUnackedBatches`
        // and `recreateArrowStream` succeed on a failed stream.
        match self.inner.try_lock() {
            Ok(guard) => guard.as_ref().is_none_or(|stream| stream.is_closed()),
            Err(_) => false,
        }
    }

    /// Returns the table name for this stream.
    #[napi(getter)]
    pub fn table_name(&self) -> Result<String> {
        let guard = self
            .inner
            .try_lock()
            .map_err(|_| Error::from_reason("Stream is busy"))?;
        let stream = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("Stream has been closed"))?;
        Ok(stream.table_name().to_string())
    }

    /// Gets unacknowledged batches as Arrow IPC buffers.
    ///
    /// This method should only be called after a stream failure to retrieve batches
    /// that were sent but not acknowledged. These can be re-ingested into a new stream.
    ///
    /// # Returns
    ///
    /// An array of Buffers containing the unacknowledged batches in Arrow IPC format.
    #[napi]
    pub async fn get_unacked_batches(&self) -> Result<Vec<Buffer>> {
        let guard = self.inner.lock().await;
        let stream = guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("Stream has been closed"))?;

        let batches = stream
            .get_unacked_batches()
            .await
            .map_err(|e| sdk_error("Failed to get unacked batches", &e))?;

        // Convert each RecordBatch back to IPC format
        batches
            .iter()
            .map(|batch| {
                let ipc_bytes = serialize_batch_to_ipc(batch)?;
                Ok(ipc_bytes.into())
            })
            .collect()
    }
}

// Add Arrow stream methods to ZerobusSdk
#[cfg(feature = "arrow-flight")]
#[napi]
impl ZerobusSdk {
    /// Creates a new Arrow Flight stream to a Delta table.
    ///
    /// This method establishes an Arrow Flight connection to the Zerobus service
    /// for high-performance columnar data ingestion. It authenticates with OAuth only;
    /// personal access tokens are not supported for Arrow Flight streams yet.
    /// See `ArrowTableProperties` for schema requirements.
    ///
    /// # Arguments
    ///
    /// * `table_properties` - Properties of the target table including name and Arrow schema
    /// * `client_id` - OAuth client ID. Must be a string, or rejects with `clientId must be a string` without the value.
    /// * `client_secret` - OAuth client secret. Must be a string, or rejects with `clientSecret must be a string` without the value.
    /// * `options` - Optional stream configuration
    ///
    /// # Returns
    ///
    /// A Promise that resolves to a ZerobusArrowStream ready for data ingestion.
    ///
    /// # Example
    ///
    /// ```typescript
    /// const tableProps = {
    ///   tableName: 'catalog.schema.table',
    ///   schemaFields: [
    ///     { name: 'device_name', dataType: ArrowDataType.Utf8 },
    ///     { name: 'temp', dataType: ArrowDataType.Int32 },
    ///     { name: 'humidity', dataType: ArrowDataType.Int64 }
    ///   ]
    /// };
    ///
    /// const arrowStream = await sdk.createArrowStream(
    ///   tableProps,
    ///   clientId,
    ///   clientSecret,
    ///   { maxInflightBatches: 100 }
    /// );
    /// ```
    #[napi(ts_return_type = "Promise<ZerobusArrowStream>")]
    pub fn create_arrow_stream(
        &self,
        env: Env,
        table_properties: ArrowTableProperties,
        #[napi(ts_arg_type = "string")] client_id: Unknown,
        #[napi(ts_arg_type = "string")] client_secret: Unknown,
        options: Option<ArrowStreamConfigurationOptions>,
    ) -> Result<JsObject> {
        let client_id = secret_string_from_js(client_id, "clientId")?;
        let client_secret = secret_string_from_js(client_secret, "clientSecret")?;
        let schema = build_arrow_schema(
            table_properties.schema_fields.as_deref(),
            table_properties.schema_ipc.as_deref(),
        )?;
        let table_name = table_properties.table_name.clone();
        let opts = options.unwrap_or(ArrowStreamConfigurationOptions {
            max_inflight_batches: None,
            recovery: None,
            recovery_timeout_ms: None,
            recovery_backoff_ms: None,
            recovery_retries: None,
            create_retries: None,
            server_lack_of_ack_timeout_ms: None,
            flush_timeout_ms: None,
            connection_timeout_ms: None,
            ipc_compression: None,
            #[cfg(feature = "testing")]
            no_auth: None,
        });
        let ipc_compression = map_ipc_compression(opts.ipc_compression);
        let schema_for_stream = schema.clone();

        let sdk = self.inner.clone();

        env.execute_tokio_future(
            async move {
                // Rust SDK 2.0 removed `create_arrow_stream`; use the stream builder instead.
                let create_retries = validate_create_retries(opts.create_retries)?;
                let builder = sdk.stream_builder().table(table_name);
                // TESTING ONLY: `no_auth()` replaces `oauth()`.
                #[cfg(feature = "testing")]
                let builder = if opts.no_auth.unwrap_or(false) {
                    builder.no_auth()
                } else {
                    builder.oauth(client_id, client_secret)
                };
                #[cfg(not(feature = "testing"))]
                let builder = builder.oauth(client_id, client_secret);
                let mut builder = builder.arrow(schema.clone());

                if let Some(v) =
                    validate_inflight_limit(opts.max_inflight_batches, "maxInflightBatches")?
                {
                    builder = builder.max_inflight_batches(v);
                }
                if let Some(v) = opts.recovery {
                    builder = builder.recovery(v);
                }
                if let Some(v) = opts.recovery_timeout_ms {
                    builder = builder.recovery_timeout_ms(v as u64);
                }
                if let Some(v) = opts.recovery_backoff_ms {
                    builder = builder.recovery_backoff_ms(v as u64);
                }
                if let Some(v) = opts.recovery_retries {
                    builder = builder.recovery_retries(v);
                }
                if let Some(v) = create_retries {
                    builder = builder.create_retries(v);
                }
                if let Some(v) = opts.server_lack_of_ack_timeout_ms {
                    builder = builder.server_lack_of_ack_timeout_ms(v as u64);
                }
                if let Some(v) = opts.flush_timeout_ms {
                    builder = builder.flush_timeout_ms(v as u64);
                }
                if let Some(v) = opts.connection_timeout_ms {
                    builder = builder.connection_timeout_ms(v as u64);
                }
                builder = builder.compression(ipc_compression);

                let stream = builder
                    .build_arrow()
                    .await
                    .map_err(|e| sdk_error("Failed to create arrow stream", &e))?;

                Ok(ZerobusArrowStream {
                    inner: Arc::new(Mutex::new(Some(stream))),
                    schema: schema_for_stream,
                    closing: AtomicBool::new(false),
                })
            },
            |_env, stream| Ok(stream),
        )
    }

    /// Recreates an Arrow stream with the same configuration and re-ingests unacknowledged batches.
    ///
    /// # Arguments
    ///
    /// * `stream` - The terminally failed Arrow stream to recreate. The TypeScript wrapper
    ///   must not have been closed because `close()` releases its native handle. A stream
    ///   that failed for good can be recreated even though `isClosed` is `true`.
    ///
    /// # Returns
    ///
    /// A Promise that resolves to a new ZerobusArrowStream with all unacknowledged batches re-ingested.
    ///
    /// # Errors
    ///
    /// Each stream can be recreated once, so its batches are not replayed twice. A second
    /// recreate of the same stream rejects with `isRetryable: false`; recreate the
    /// returned stream instead. A recreate that starts while another runs waits for it,
    /// then rejects the same way if the first one succeeded. A recreate whose new stream
    /// fails to open or to take the replay can be retried; a failed replay may already
    /// have re-sent batches, so a retry can write them twice.
    #[napi]
    pub async fn recreate_arrow_stream(
        &self,
        stream: &ZerobusArrowStream,
    ) -> Result<ZerobusArrowStream> {
        let inner_guard = stream.inner.lock().await;
        let rust_stream = inner_guard
            .as_ref()
            .ok_or_else(|| Error::from_reason("Arrow stream has been closed"))?;

        let new_rust_stream = self
            .inner
            .recreate_arrow_stream(rust_stream)
            .await
            .map_err(|e| sdk_error("Failed to recreate arrow stream", &e))?;

        Ok(ZerobusArrowStream {
            inner: Arc::new(Mutex::new(Some(new_rust_stream))),
            schema: stream.schema.clone(),
            closing: AtomicBool::new(false),
        })
    }
}

/// Marker exported only by the `testing` build. The conformance harness checks for it at startup
/// so a plain build fails fast instead of failing later inside a test run.
#[cfg(feature = "testing")]
#[napi]
pub fn testing_build() -> bool {
    true
}

#[cfg(all(test, feature = "arrow-flight"))]
mod arrow_schema_tests {
    use super::*;
    use arrow_ipc::reader::StreamReader;

    #[test]
    fn schema_inputs_are_exclusive_and_unknown_types_fail() {
        let valid = [ArrowField {
            name: "a".into(),
            data_type: ArrowDataType::Int32 as i32,
            nullable: None,
        }];
        let schema = build_arrow_schema(Some(&valid), None).unwrap();
        assert_eq!(schema.field(0).data_type(), &RustDataType::Int32);
        assert!(schema.field(0).is_nullable());
        for data_type in 0..=18 {
            assert!(convert_arrow_data_type(data_type).is_ok());
        }
        let nonnullable = [ArrowField {
            nullable: Some(false),
            ..valid[0].clone()
        }];
        assert!(!build_arrow_schema(Some(&nonnullable), None)
            .unwrap()
            .field(0)
            .is_nullable());
        for result in [
            build_arrow_schema(None, None),
            build_arrow_schema(Some(&valid), Some(&[])),
        ] {
            let err = result.unwrap_err();
            assert_eq!(err.status, Status::InvalidArg);
            assert!(err.reason.contains("schemaFields") && err.reason.contains("schemaIpc"));
        }
        let invalid = [ArrowField {
            data_type: 999,
            ..valid[0].clone()
        }];
        let err = build_arrow_schema(Some(&invalid), None).unwrap_err();
        assert_eq!(err.status, Status::InvalidArg);
        assert!(err.reason.contains("999"));
    }

    #[test]
    fn malformed_ipc_is_invalid_argument() {
        let err = build_arrow_schema(None, Some(b"not an arrow stream")).unwrap_err();
        assert_eq!(err.status, Status::InvalidArg);
        assert!(err.reason.contains("schemaIpc"));
    }

    #[test]
    fn javascript_nested_schema_matches_batch_schema() {
        let schema_bytes = include_bytes!("../test/fixtures/nested-schema.ipc");
        let batch_bytes = include_bytes!("../test/fixtures/nested-batch.ipc");
        let schema = build_arrow_schema(None, Some(schema_bytes)).unwrap();
        let mut schema_reader = StreamReader::try_new(&schema_bytes[..], None).unwrap();
        assert!(schema_reader.next().is_none());
        let mut batch_reader = StreamReader::try_new(&batch_bytes[..], None).unwrap();
        let batch = batch_reader.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.schema(), schema);
        assert!(batch_reader.next().is_none());
        for i in [1, 2] {
            let RustDataType::List(child) = schema.field(i).data_type() else {
                panic!("expected list")
            };
            assert_eq!(child.name(), "item");
            assert_eq!(child.is_nullable(), i == 1);
        }
        let RustDataType::Map(entries, keys_sorted) = schema.field(3).data_type() else {
            panic!("expected map")
        };
        assert_eq!(entries.name(), "entries");
        assert!(!keys_sorted);
        assert!(!schema.field(0).is_nullable());
        assert!(schema.field(4).is_nullable());
    }
}

// =============================================================================
// VARIANT column encoding
// Behind the variant feature. Enable with: npm run build:variant
// =============================================================================

/// Encoded VARIANT bytes for a batch of JSON texts, ready for Arrow variable-length
/// buffers.
///
/// Row i holds `metadataOffsets[i + 1] - metadataOffsets[i]` bytes of variant metadata
/// starting at `metadataOffsets[i]`, and `valueOffsets[i + 1] - valueOffsets[i]` bytes of
/// variant value starting at `valueOffsets[i]`. A null row (SQL NULL) has empty bytes and
/// its validity bit cleared; `validity` is undefined when no row is null.
#[cfg(feature = "variant")]
#[napi(object)]
pub struct VariantJsonEncoding {
    /// Concatenated variant metadata bytes, row-major.
    pub metadata: Buffer,
    /// Concatenated variant value bytes, row-major.
    pub value: Buffer,
    /// Metadata byte offsets per row, length n + 1.
    pub metadata_offsets: Int32Array,
    /// Value byte offsets per row, length n + 1.
    pub value_offsets: Int32Array,
    /// LSB-first validity bitmap (bit set = row holds a variant); undefined when no row
    /// is a JS null or undefined.
    pub validity: Option<Uint8Array>,
    /// Number of null rows.
    pub null_count: u32,
}

/// Encodes an array of JSON texts as parquet VARIANT bytes, one variant per row.
///
/// This is the native layer behind `buildVariantColumn`; call it directly only to build
/// variant columns with your own apache-arrow code. Each entry is JSON text (as produced
/// by `JSON.stringify`) or null/undefined for a SQL NULL. A variant null is the JSON text
/// `null` (the JS string `'null'`). All rows are encoded in one call so a batch crosses the FFI boundary once.
/// The call runs synchronously on the JS thread: roughly 2.4 µs per row for small
/// objects and 49 µs per row for 2.5 KB objects.
///
/// Numbers follow parquet-variant-json: integers that fit i64 take the narrowest of
/// i8/i16/i32/i64, any fraction or exponent becomes a double (never a decimal, unlike
/// Databricks SQL `parse_json`), integers outside the signed 64-bit range become doubles,
/// and duplicate JSON object keys are last-wins.
///
/// # Errors
///
/// Returns InvalidArg naming the row index for text that is not valid JSON, or when a
/// column's bytes would exceed the Int32 Arrow offset limit.
#[cfg(feature = "variant")]
#[napi]
pub fn encode_variant_json(jsons: Vec<Option<String>>) -> Result<VariantJsonEncoding> {
    let encoded = variant_json_encoding(jsons)?;
    Ok(VariantJsonEncoding {
        metadata: encoded.metadata.into(),
        value: encoded.value.into(),
        metadata_offsets: encoded.metadata_offsets.into(),
        value_offsets: encoded.value_offsets.into(),
        validity: if encoded.validity.is_empty() {
            None
        } else {
            Some(encoded.validity.into())
        },
        null_count: encoded.null_count,
    })
}

/// The encoding logic on plain Rust types, split from the `#[napi]` wrapper so tests can
/// call it without linking the Node API symbols that `Buffer` and the wrapper reference.
#[cfg(feature = "variant")]
fn variant_json_encoding(
    jsons: Vec<Option<String>>,
) -> std::result::Result<VariantJsonBytes, napi::Error> {
    use parquet_variant::VariantBuilder;
    use parquet_variant_json::JsonToVariant;

    let row_count = jsons.len();
    // Variant bytes roughly track the input length: value bytes for the structure and
    // metadata bytes for the string dictionary.
    let input_bytes: usize = jsons
        .iter()
        .map(|j| j.as_ref().map_or(0, String::len))
        .sum();
    let mut metadata = Vec::with_capacity(input_bytes);
    let mut value = Vec::with_capacity(input_bytes);
    let mut metadata_offsets = Vec::with_capacity(row_count + 1);
    let mut value_offsets = Vec::with_capacity(row_count + 1);
    metadata_offsets.push(0i32);
    value_offsets.push(0i32);
    // LSB-first Arrow validity bitmap, allocated at the first null row. Bits for the
    // valid rows before it are backfilled once.
    let mut validity: Vec<u8> = Vec::new();
    let mut null_count: u32 = 0;
    for (row, json) in jsons.into_iter().enumerate() {
        let is_null = json.is_none();
        let (row_metadata, row_value) = match json {
            Some(json) => {
                let mut builder = VariantBuilder::new();
                builder.append_json(&json).map_err(|e| {
                    Error::new(
                        Status::InvalidArg,
                        format!("Invalid JSON at row {row}: {e}"),
                    )
                })?;
                builder.finish()
            }
            None => {
                null_count += 1;
                if validity.is_empty() {
                    validity = vec![0; row_count.div_ceil(8)];
                    for bit_index in 0..row {
                        validity[bit_index / 8] |= 1 << (bit_index % 8);
                    }
                }
                (Vec::new(), Vec::new())
            }
        };
        let metadata_offset = next_offset(metadata_offsets[row], row_metadata.len(), row)?;
        let value_offset = next_offset(value_offsets[row], row_value.len(), row)?;
        metadata_offsets.push(metadata_offset);
        value_offsets.push(value_offset);
        metadata.extend_from_slice(&row_metadata);
        value.extend_from_slice(&row_value);
        if !validity.is_empty() && !is_null {
            validity[row / 8] |= 1 << (row % 8);
        }
    }
    Ok(VariantJsonBytes {
        metadata,
        value,
        metadata_offsets,
        value_offsets,
        validity,
        null_count,
    })
}

/// The next Int32 offset after `current` and `row_bytes`, checked against the Arrow
/// variable-length buffer limit.
#[cfg(feature = "variant")]
fn next_offset(current: i32, row_bytes: usize, row: usize) -> Result<i32> {
    let next = current as i64 + row_bytes as i64;
    if next > i32::MAX as i64 {
        return Err(Error::new(
            Status::InvalidArg,
            format!("Variant column at row {row} exceeds the Int32 Arrow offset limit of 2 GiB"),
        ));
    }
    Ok(next as i32)
}

#[cfg(feature = "variant")]
struct VariantJsonBytes {
    metadata: Vec<u8>,
    value: Vec<u8>,
    metadata_offsets: Vec<i32>,
    value_offsets: Vec<i32>,
    validity: Vec<u8>,
    null_count: u32,
}

#[cfg(all(test, feature = "variant"))]
mod variant_tests {
    use super::*;
    use parquet_variant::{Variant, VariantBuilder};
    use parquet_variant_json::JsonToVariant;

    fn expected_variant_bytes(json: &str) -> (Vec<u8>, Vec<u8>) {
        let mut builder = VariantBuilder::new();
        builder.append_json(json).unwrap();
        builder.finish()
    }

    fn row_slice<'a>(bytes: &'a [u8], offsets: &[i32], row: usize) -> &'a [u8] {
        &bytes[offsets[row] as usize..offsets[row + 1] as usize]
    }

    #[test]
    fn encodes_each_row_against_variant_builder() {
        let rows = [
            r#"{"a":1,"b":[true,null,"x"]}"#,
            r#"[1,2,3]"#,
            "42",
            "3.14",
            r#""hello""#,
            "null",
        ];
        let encoding =
            variant_json_encoding(rows.iter().map(|r| Some(r.to_string())).collect()).unwrap();
        assert_eq!(encoding.null_count, 0);
        assert!(encoding.validity.is_empty());
        assert_eq!(encoding.metadata_offsets.len(), rows.len() + 1);
        for (row, json) in rows.iter().enumerate() {
            let (em, ev) = expected_variant_bytes(json);
            assert_eq!(
                row_slice(&encoding.metadata, &encoding.metadata_offsets, row),
                em.as_slice()
            );
            assert_eq!(
                row_slice(&encoding.value, &encoding.value_offsets, row),
                ev.as_slice()
            );
        }
        assert_eq!(
            *encoding.metadata_offsets.last().unwrap() as usize,
            encoding.metadata.len()
        );
        assert_eq!(
            *encoding.value_offsets.last().unwrap() as usize,
            encoding.value.len()
        );
    }

    #[test]
    fn null_rows_hold_empty_bytes_and_stay_invalid() {
        let encoding = variant_json_encoding(vec![None, Some("1".to_string()), None]).unwrap();
        assert_eq!(encoding.null_count, 2);
        assert_eq!(encoding.validity, vec![0b010]);
        assert_eq!(encoding.metadata_offsets, vec![0, 0, 3, 3]);
        let (em, ev) = expected_variant_bytes("1");
        assert_eq!(encoding.metadata.len(), em.len());
        assert_eq!(encoding.value.len(), ev.len());
        // A variant null is the JSON text "null", not a null row.
        let (nm, nv) = expected_variant_bytes("null");
        let text_null = variant_json_encoding(vec![Some("null".to_string())]).unwrap();
        assert_eq!(text_null.metadata_offsets, vec![0, nm.len() as i32]);
        assert_eq!(text_null.value_offsets, vec![0, nv.len() as i32]);
        assert_eq!(text_null.null_count, 0);
        assert!(text_null.validity.is_empty());
    }

    #[test]
    fn invalid_json_names_the_row_index() {
        let err = variant_json_encoding(vec![Some("1".to_string()), Some("{oops".to_string())])
            .err()
            .expect("expected invalid JSON to fail");
        assert_eq!(err.status, Status::InvalidArg);
        assert!(
            err.reason.starts_with("Invalid JSON at row 1: "),
            "{}",
            err.reason
        );
    }

    #[test]
    fn hard_doubles_round_trip_bit_for_bit() {
        // Without serde_json's float_roundtrip, serde_json parses these about 1 ULP off.
        let rows = [
            "0.42484113445988636",
            "1.2345678901234567e-10",
            "3.141592653589793",
        ];
        let encoding =
            variant_json_encoding(rows.iter().map(|r| Some(r.to_string())).collect()).unwrap();
        for (row, json) in rows.iter().enumerate() {
            let expected = json.parse::<f64>().unwrap().to_bits();
            let metadata = row_slice(&encoding.metadata, &encoding.metadata_offsets, row);
            let value = row_slice(&encoding.value, &encoding.value_offsets, row);
            match Variant::try_new(metadata, value).unwrap() {
                Variant::Double(actual) => assert_eq!(actual.to_bits(), expected, "row {row}"),
                other => panic!("row {row}: expected a double, got {other:?}"),
            }
        }
    }

    #[test]
    fn integers_take_the_narrowest_type_and_fractions_become_doubles() {
        let rows = [
            "127",
            "128",
            "-129",
            "32768",
            "2147483648",
            "9223372036854775807",
            "9223372036854775808",
            "1.0",
            "1e2",
        ];
        let encoding =
            variant_json_encoding(rows.iter().map(|r| Some(r.to_string())).collect()).unwrap();
        let decoded: Vec<Variant> = (0..rows.len())
            .map(|row| {
                let metadata = row_slice(&encoding.metadata, &encoding.metadata_offsets, row);
                let value = row_slice(&encoding.value, &encoding.value_offsets, row);
                Variant::try_new(metadata, value).unwrap()
            })
            .collect();
        assert_eq!(
            decoded,
            [
                Variant::Int8(127),
                Variant::Int16(128),
                Variant::Int16(-129),
                Variant::Int32(32768),
                Variant::Int64(2_147_483_648),
                Variant::Int64(i64::MAX),
                Variant::Double(9_223_372_036_854_775_808.0),
                Variant::Double(1.0),
                Variant::Double(100.0),
            ]
        );
    }

    #[test]
    fn duplicate_object_keys_keep_the_last_value() {
        let encoding = variant_json_encoding(vec![Some(r#"{"a":1,"a":2}"#.to_string())]).unwrap();
        let Variant::Object(object) =
            Variant::try_new(&encoding.metadata, &encoding.value).unwrap()
        else {
            panic!("expected an object");
        };
        assert_eq!(object.len(), 1);
        assert_eq!(object.get("a"), Some(Variant::Int8(2)));
    }

    #[test]
    fn offsets_stop_at_the_int32_limit() {
        assert_eq!(next_offset(i32::MAX - 1, 1, 0).unwrap(), i32::MAX);
        let error = next_offset(i32::MAX, 1, 7).unwrap_err();
        assert_eq!(error.status, Status::InvalidArg);
        assert_eq!(
            error.reason,
            "Variant column at row 7 exceeds the Int32 Arrow offset limit of 2 GiB"
        );
    }
}
