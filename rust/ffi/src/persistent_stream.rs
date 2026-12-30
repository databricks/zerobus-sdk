//! Persistent (Eos) stream FFI surface.
//!
//! Beta: the persistent stream API in the Rust core can change in a minor release.
//!
//! A persistent stream has its own handle, because the core's `PersistentStream`
//! is a separate type from `ZerobusStream`. The stream ID and the resume
//! watermark are captured when the stream opens. A NULL `resume_stream_id`
//! creates a new stream. A non-NULL one resumes that stream.
//!
//! Only JSON and compiled protobuf records are supported. Avro and any other
//! record type are rejected when the stream opens.
//!
//! Exported only when the library is built with the `eos` Cargo feature; define
//! `ZEROBUS_EOS` before including `zerobus.h` to declare these items.

use crate::common::*;
use crate::stream::{begin_stream_auth, clone_sdk_arc, StreamAuthOwner, StreamCreateAuth};
use databricks_zerobus_ingest_sdk::{
    EncodedRecord, HeadersProvider, OffsetId, PersistentStream, PersistentStreamBuilder,
    StreamStatsReader, ZerobusError, ZerobusResult, ZerobusSdk,
};
use prost::Message;
use std::ffi::CString;
use std::os::raw::c_char;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;

/// Record type code for Avro records. Rejected for persistent streams.
const RECORD_TYPE_AVRO: i32 = 4;

/// Rejection message for federated auth. Both the early reject and the
/// defensive `StreamCreateAuth::Federated` arm use it.
const FEDERATED_UNSUPPORTED: &str = "federated auth is not supported for persistent streams";

/// Opaque handle to a persistent stream. Rust owns the memory; free it with
/// `zerobus_persistent_stream_free`.
///
/// Exported only when the library is built with the `eos` Cargo feature;
/// define `ZEROBUS_EOS` before including `zerobus.h` to declare it and the
/// `zerobus_*persistent_stream*` functions.
#[repr(C)]
pub struct CZerobusPersistentStream {
    _private: [u8; 0],
}

/// Native state behind a `CZerobusPersistentStream`.
pub(crate) struct NativePersistentStream {
    // Ingest, flush, and wait take the read lock. Close takes the write lock,
    // because the core's `close` takes `&mut self`.
    stream: RwLock<PersistentStream>,
    // Set before close waits for the write lock, so `is_closed` reports true
    // while a close is pending or running.
    closing: AtomicBool,
    stream_id: CString,
    resume_watermark: Option<OffsetId>,
    // Read without taking the lock held by close.
    stats_reader: StreamStatsReader,
    // Set when the stream has an ack callback; free closes it.
    ack_gate: Option<Arc<AckGate>>,
}

/// Authentication for a persistent stream open.
enum PersistentAuth {
    OAuth {
        client_id: String,
        client_secret: String,
    },
    HeadersProvider(Arc<dyn HeadersProvider>),
    #[cfg(feature = "pat-auth")]
    PersonalAccessToken(String),
}

/// Parsed inputs for a persistent stream open.
struct PersistentOpenRequest {
    table_name: String,
    descriptor_proto: Option<prost_types::DescriptorProto>,
    options: Option<CStreamConfigurationOptions>,
    resume_stream_id: Option<String>,
}

fn invalid_argument(e: &str) -> ZerobusError {
    ZerobusError::InvalidArgument(e.to_string())
}

/// Validates a persistent stream pointer, returning a shared reference to it.
pub(crate) fn validate_persistent_ptr<'a>(
    stream: *mut CZerobusPersistentStream,
) -> Result<&'a NativePersistentStream, &'static str> {
    if stream.is_null() {
        return Err("Stream pointer is null");
    }
    unsafe { Ok(&*(stream as *const NativePersistentStream)) }
}

/// Applies the C stream options to a persistent builder. Also returns the ack
/// gate when the options set an ack callback.
///
/// `stream_paused_max_wait_time_ms` has no effect on a persistent stream. After a
/// server close signal, a persistent stream reconnects at once and resumes from
/// the committed offset. A set value is ignored, and the SDK logs a warning.
fn apply_persistent_options<'a>(
    builder: PersistentStreamBuilder<'a>,
    c: &CStreamConfigurationOptions,
) -> ZerobusResult<(PersistentStreamBuilder<'a>, Option<Arc<AckGate>>)> {
    if c.has_stream_paused_max_wait_time_ms {
        tracing::warn!(
            stream_paused_max_wait_time_ms = c.stream_paused_max_wait_time_ms,
            "stream_paused_max_wait_time_ms is ignored for persistent streams: after a \
             server close signal, a persistent stream reconnects at once and resumes \
             from the committed offset"
        );
    }

    let builder = builder
        .max_inflight_requests(c.max_inflight_requests_usize()?)
        .recovery(c.recovery)
        .recovery_timeout_ms(c.recovery_timeout_ms)
        .recovery_backoff_ms(c.recovery_backoff_ms)
        .recovery_retries(c.recovery_retries)
        .server_lack_of_ack_timeout_ms(c.server_lack_of_ack_timeout_ms)
        .flush_timeout_ms(c.flush_timeout_ms)
        .callback_max_wait_time_ms(if c.has_callback_max_wait_time_ms {
            Some(c.callback_max_wait_time_ms)
        } else {
            None
        });
    let builder = match c.max_ingest_payload_bytes_usize()? {
        Some(bytes) => builder.max_ingest_payload_bytes(bytes),
        None => builder,
    };
    // A resume never gets here with a seed: open_persistent_stream rejects it first.
    let builder = match c.offset_id_seed() {
        Some(seed) => builder.offset_id_seed(seed),
        None => builder,
    };

    let builder = match optional_create_retries(c.has_create_retries, c.create_retries) {
        Some(retries) => builder.create_retries(retries),
        None => builder,
    };

    if c.ack_on_ack.is_some() || c.ack_on_error.is_some() {
        let callback = CallbackAckCallback::new(c.ack_on_ack, c.ack_on_error, c.ack_user_data);
        let gate = Arc::clone(callback.gate());
        Ok((builder.ack_callback(Arc::new(callback)), Some(gate)))
    } else {
        Ok((builder, None))
    }
}

impl NativePersistentStream {
    /// Wraps an opened stream and captures its identity and resume watermark.
    /// Fails if the core returns no stream ID, because a stream without one
    /// cannot be resumed.
    fn into_raw(
        stream: PersistentStream,
        ack_gate: Option<Arc<AckGate>>,
    ) -> ZerobusResult<*mut CZerobusPersistentStream> {
        let stream_id = stream.stream_id().map(str::to_owned).ok_or_else(|| {
            ZerobusError::InvalidStateError(
                "persistent stream opened without a stream_id".to_string(),
            )
        })?;
        let stream_id = CString::new(stream_id).map_err(|_| {
            ZerobusError::InvalidStateError("persistent stream_id contains a NUL byte".to_string())
        })?;
        let resume_watermark = stream.resume_watermark();
        let stats_reader = stream.stats_reader();
        let native = NativePersistentStream {
            stream: RwLock::new(stream),
            closing: AtomicBool::new(false),
            stream_id,
            resume_watermark,
            stats_reader,
            ack_gate,
        };
        Ok(Box::into_raw(Box::new(native)) as *mut CZerobusPersistentStream)
    }
}

/// Opens a new persistent stream, or resumes one when `resume_stream_id` is set.
async fn open_persistent_stream(
    sdk: &ZerobusSdk,
    request: PersistentOpenRequest,
    auth: PersistentAuth,
) -> ZerobusResult<*mut CZerobusPersistentStream> {
    // Checked here, not left to the core's resume(), whose message names build(),
    // which the bindings do not expose.
    if request.resume_stream_id.is_some()
        && request
            .options
            .as_ref()
            .is_some_and(|c| c.offset_id_seed().is_some())
    {
        return Err(invalid_argument(
            "has_offset_id_seed must be false on a resume: a resumed stream continues after its committed offset",
        ));
    }
    let record_type = request
        .options
        .as_ref()
        .map_or(ZEROBUS_RECORD_TYPE_PROTO, |c| c.record_type);

    let base = sdk.persistent_stream_builder().table(request.table_name);
    let base = match auth {
        PersistentAuth::OAuth {
            client_id,
            client_secret,
        } => base.oauth(client_id, client_secret),
        PersistentAuth::HeadersProvider(provider) => base.headers_provider(provider),
        #[cfg(feature = "pat-auth")]
        PersistentAuth::PersonalAccessToken(token) => base.personal_access_token(token),
    };

    let builder = match record_type {
        ZEROBUS_RECORD_TYPE_PROTO => {
            let descriptor = request.descriptor_proto.ok_or_else(|| {
                invalid_argument("Proto descriptor is required for Proto record type")
            })?;
            base.compiled_proto(descriptor)
        }
        ZEROBUS_RECORD_TYPE_JSON => base.json(),
        RECORD_TYPE_AVRO => {
            return Err(invalid_argument(
                "Avro record type is not supported for persistent streams",
            ))
        }
        other => {
            return Err(ZerobusError::InvalidArgument(format!(
                "Unsupported record type {other} for persistent streams; use \
                 ZEROBUS_RECORD_TYPE_PROTO (1) or ZEROBUS_RECORD_TYPE_JSON (2)"
            )))
        }
    };

    let (builder, ack_gate) = match request.options.as_ref() {
        Some(c) => apply_persistent_options(builder, c)?,
        None => (builder, None),
    };

    let stream = match request.resume_stream_id {
        Some(id) => builder.resume(id).await?,
        None => builder.build().await?,
    };
    NativePersistentStream::into_raw(stream, ack_gate)
}

/// Parses inputs shared by the persistent create entry points.
unsafe fn parse_open_request(
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    resume_stream_id: *const c_char,
    options: *const CStreamConfigurationOptions,
) -> Result<PersistentOpenRequest, CResult> {
    let table_name = required_c_str(table_name)?;

    let descriptor_proto = if !descriptor_proto_bytes.is_null() && descriptor_proto_len > 0 {
        let bytes = std::slice::from_raw_parts(descriptor_proto_bytes, descriptor_proto_len);
        Some(
            prost_types::DescriptorProto::decode(bytes)
                .map_err(|e| CResult::error(ZerobusError::InvalidArgument(e.to_string())))?,
        )
    } else {
        None
    };

    let resume_stream_id = if resume_stream_id.is_null() {
        None
    } else {
        let id =
            c_str_to_string(resume_stream_id).map_err(|e| CResult::error(invalid_argument(e)))?;
        if id.is_empty() {
            return Err(CResult::error(invalid_argument(
                "resume_stream_id must not be empty",
            )));
        }
        Some(id)
    };

    let options = read_stream_configuration_options(options).map_err(CResult::error)?;

    Ok(PersistentOpenRequest {
        table_name,
        descriptor_proto,
        options,
        resume_stream_id,
    })
}

/// Writes the open result and returns the new handle, or null on failure.
fn finish_open(
    result: *mut CResult,
    res: Result<*mut CZerobusPersistentStream, CResult>,
) -> *mut CZerobusPersistentStream {
    match res {
        Ok(stream_ptr) => {
            write_success_result(result);
            stream_ptr
        }
        Err(err) => {
            write_result(result, err);
            ptr::null_mut()
        }
    }
}

/// Creates or resumes a persistent stream using `auth`.
///
/// Blocks until the stream opens. A FEDERATED auth fails with non-retryable
/// `ZEROBUS_ERROR_INVALID_ARGUMENT`; its `user_data` follows the `CStreamAuth`
/// ownership rules. See `zerobus_sdk_create_persistent_stream` for
/// the other arguments. The SDK handle must be valid during this call; free
/// must not race it. Non-null input pointers must be valid.
///
/// Returns NULL on error; see `result`. Free the handle with
/// `zerobus_persistent_stream_free`.
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_persistent_stream_with_auth(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    auth: *const CStreamAuth,
    resume_stream_id: *const c_char,
    options: *const CStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CZerobusPersistentStream {
    let auth_is_null = auth.is_null();
    let auth = unsafe { StreamAuthOwner::read(auth) };
    ffi_guard(result, ptr::null_mut(), move || {
        if blocking_call_in_ffi_callback(result) {
            return ptr::null_mut();
        }
        let Some((auth_owner, auth)) = (unsafe {
            begin_stream_auth(
                auth,
                auth_is_null,
                result,
                |auth| (auth.kind == CStreamAuthKind::FEDERATED).then_some(FEDERATED_UNSUPPORTED),
                false,
            )
        }) else {
            return ptr::null_mut();
        };
        let auth = match auth {
            StreamCreateAuth::OAuth {
                client_id,
                client_secret,
            } => PersistentAuth::OAuth {
                client_id,
                client_secret,
            },
            StreamCreateAuth::HeadersProvider { headers_provider } => {
                PersistentAuth::HeadersProvider(headers_provider)
            }
            #[cfg(feature = "pat-auth")]
            StreamCreateAuth::PersonalAccessToken { token } => {
                PersistentAuth::PersonalAccessToken(token)
            }
            StreamCreateAuth::Federated(_) => {
                write_invalid_argument(result, FEDERATED_UNSUPPORTED, false);
                return ptr::null_mut();
            }
        };
        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };
        let res = RUNTIME.block_on(async {
            let request = unsafe {
                parse_open_request(
                    table_name,
                    descriptor_proto_bytes,
                    descriptor_proto_len,
                    resume_stream_id,
                    options,
                )
            }?;
            drop(auth_owner);
            open_persistent_stream(&sdk_ref, request, auth)
                .await
                .map_err(CResult::error)
        });
        finish_open(result, res)
    })
}

/// Creates a persistent stream with OAuth client credentials, or resumes one.
///
/// Blocks until the stream opens. A NULL `resume_stream_id` creates a new stream
/// with `build()`. A non-NULL one resumes that stream with `resume()`; an empty
/// string is rejected. Creating a stream fails if the server returns no stream
/// ID.
///
/// `descriptor_proto_bytes` is a protobuf-encoded `DescriptorProto`. It is
/// required for protobuf records and may be NULL for JSON. `options` may be NULL
/// for defaults. `stream_paused_max_wait_time_ms` has no effect on a persistent
/// stream. A set value is ignored, and the SDK logs a warning.
///
/// `create_retries` bounds both the create and the resume. A retried create is
/// not idempotent: the request carries no client-supplied ID, so a lost response
/// can leave an orphaned stream. Set `has_create_retries = true` and
/// `create_retries = 0` to keep create to one attempt; a resume retry reuses the
/// stream ID and is safe.
///
/// Returns NULL on error; see `result`. Free the handle with
/// `zerobus_persistent_stream_free`.
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_persistent_stream(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    client_id: *const c_char,
    client_secret: *const c_char,
    resume_stream_id: *const c_char,
    options: *const CStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CZerobusPersistentStream {
    ffi_guard(result, ptr::null_mut(), move || {
        if blocking_call_in_ffi_callback(result) {
            return ptr::null_mut();
        }
        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };

        let res = RUNTIME.block_on(async {
            let client_id = unsafe { required_c_str(client_id)? };
            let client_secret = unsafe { required_c_str(client_secret)? };
            let request = unsafe {
                parse_open_request(
                    table_name,
                    descriptor_proto_bytes,
                    descriptor_proto_len,
                    resume_stream_id,
                    options,
                )
            }?;
            open_persistent_stream(
                &sdk_ref,
                request,
                PersistentAuth::OAuth {
                    client_id,
                    client_secret,
                },
            )
            .await
            .map_err(CResult::error)
        });

        finish_open(result, res)
    })
}

/// Creates a persistent stream with a custom headers provider callback, or resumes one.
///
/// Blocks until the stream opens. Parameters and errors match
/// `zerobus_sdk_create_persistent_stream`.
///
/// Ownership of `user_data` follows `zerobus_sdk_create_stream_with_headers_provider`:
/// once this function is called, the FFI owns `user_data`. When `free_user_data`
/// is set it runs exactly once, on every path, including failure, which can be
/// after this call returns. The caller must not free `user_data` itself.
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_persistent_stream_with_headers_provider(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    headers_callback: HeadersProviderCallback,
    user_data: *mut std::ffi::c_void,
    // Written inline (not via HeadersProviderFreeCallback) so cbindgen emits a
    // nullable C function pointer instead of an opaque struct.
    free_user_data: Option<extern "C" fn(user_data: *mut std::ffi::c_void)>,
    resume_stream_id: *const c_char,
    options: *const CStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CZerobusPersistentStream {
    if !result_size_valid(result) {
        if let Some(free) = free_user_data {
            free(user_data);
        }
        return ptr::null_mut();
    }
    ffi_guard(result, ptr::null_mut(), move || {
        // INVARIANT: construct the provider before any fallible work, so its Drop
        // frees `user_data` on every error path below. See
        // `zerobus_sdk_create_stream_with_headers_provider`.
        let headers_provider: Arc<dyn HeadersProvider> = Arc::new(CallbackHeadersProvider::new(
            headers_callback,
            user_data,
            free_user_data,
        ));
        if blocking_call_in_ffi_callback(result) {
            return ptr::null_mut();
        }

        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };

        let res = RUNTIME.block_on(async {
            let request = unsafe {
                parse_open_request(
                    table_name,
                    descriptor_proto_bytes,
                    descriptor_proto_len,
                    resume_stream_id,
                    options,
                )
            }?;
            open_persistent_stream(
                &sdk_ref,
                request,
                PersistentAuth::HeadersProvider(headers_provider),
            )
            .await
            .map_err(CResult::error)
        });

        finish_open(result, res)
    })
}

/// Writes the offset result for a single ingest and returns the offset, or -1 on error.
fn ingest_one(stream: &NativePersistentStream, record: EncodedRecord, result: *mut CResult) -> i64 {
    let res = RUNTIME.block_on(async {
        let guard = stream.stream.read().await;
        guard.ingest_record_offset(record).await
    });

    match res {
        Ok(offset) => {
            write_success_result(result);
            offset
        }
        Err(err) => {
            write_result(result, CResult::error(err));
            -1
        }
    }
}

/// Queues a batch and returns its offset, -2 for an empty batch, or -1 on error.
fn ingest_batch(
    stream: &NativePersistentStream,
    records: Vec<EncodedRecord>,
    result: *mut CResult,
) -> i64 {
    let res = RUNTIME.block_on(async {
        let guard = stream.stream.read().await;
        guard.ingest_records_offset(records).await
    });

    match res {
        Ok(Some(offset)) => {
            write_success_result(result);
            offset
        }
        Ok(None) => {
            write_success_result(result);
            -2 // Empty batch
        }
        Err(err) => {
            write_result(result, CResult::error(err));
            -1
        }
    }
}

/// Ingest a protobuf record. Returns the offset once queued, or -1 on error.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_ingest_proto_record(
    stream: *mut CZerobusPersistentStream,
    data: *const u8,
    data_len: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, -1, move || {
        if data.is_null() {
            write_error_code(
                result,
                "Invalid data pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return -1;
        }
        let stream_ref = match validate_persistent_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return -1;
            }
        };
        let data_vec = unsafe { std::slice::from_raw_parts(data, data_len) }.to_vec();
        ingest_one(stream_ref, EncodedRecord::Proto(data_vec), result)
    })
}

/// Ingest a JSON record. Returns the offset once queued, or -1 on error.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_ingest_json_record(
    stream: *mut CZerobusPersistentStream,
    json_data: *const c_char,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, -1, move || {
        let stream_ref = match validate_persistent_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return -1;
            }
        };
        let json_str = match unsafe { c_str_to_string(json_data) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(json_data.is_null()));
                return -1;
            }
        };
        ingest_one(stream_ref, EncodedRecord::Json(json_str), result)
    })
}

/// Ingest a batch of protobuf records. The core assigns one offset to the whole
/// batch. Returns that offset, -2 for an empty batch, or -1 on error.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_ingest_proto_records(
    stream: *mut CZerobusPersistentStream,
    records: *const *const u8,
    record_lens: *const usize,
    num_records: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, -1, move || {
        if records.is_null() || record_lens.is_null() {
            write_error_code(
                result,
                "Invalid records pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return -1;
        }
        if num_records == 0 {
            write_success_result(result);
            return -2; // Empty batch
        }
        let stream_ref = match validate_persistent_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return -1;
            }
        };

        let payloads: Vec<EncodedRecord> = unsafe {
            let records_slice = std::slice::from_raw_parts(records, num_records);
            let lens_slice = std::slice::from_raw_parts(record_lens, num_records);
            records_slice
                .iter()
                .zip(lens_slice.iter())
                .map(|(ptr, len)| EncodedRecord::Proto(record_bytes(*ptr, *len).to_vec()))
                .collect()
        };
        ingest_batch(stream_ref, payloads, result)
    })
}

/// Ingest a batch of JSON records. The core assigns one offset to the whole
/// batch. Returns that offset, -2 for an empty batch, or -1 on error.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_ingest_json_records(
    stream: *mut CZerobusPersistentStream,
    json_records: *const *const c_char,
    num_records: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, -1, move || {
        if json_records.is_null() {
            write_error_code(
                result,
                "Invalid records pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return -1;
        }
        if num_records == 0 {
            write_success_result(result);
            return -2; // Empty batch
        }
        let stream_ref = match validate_persistent_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return -1;
            }
        };

        let json_vec: Result<Vec<EncodedRecord>, (&'static str, bool)> = unsafe {
            let json_slice = std::slice::from_raw_parts(json_records, num_records);
            json_slice
                .iter()
                .map(|ptr| {
                    c_str_to_string(*ptr)
                        .map(EncodedRecord::Json)
                        .map_err(|e| (e, ptr.is_null()))
                })
                .collect()
        };
        match json_vec {
            Ok(payloads) => ingest_batch(stream_ref, payloads, result),
            Err((e, is_null)) => {
                write_error_code(result, e, false, input_error_code(is_null));
                -1
            }
        }
    })
}

/// Waits until the server acknowledges `offset`. Returns true once acknowledged.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_wait_for_offset(
    stream: *mut CZerobusPersistentStream,
    offset: i64,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream_ref = match validate_persistent_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };

        let res = RUNTIME.block_on(async {
            let guard = stream_ref.stream.read().await;
            guard.wait_for_offset(offset).await
        });

        match res {
            Ok(()) => {
                write_success_result(result);
                true
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                false
            }
        }
    })
}

/// Flushes all pending records and waits for their acknowledgments.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_flush(
    stream: *mut CZerobusPersistentStream,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream_ref = match validate_persistent_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };

        let res = RUNTIME.block_on(async {
            let guard = stream_ref.stream.read().await;
            guard.flush().await
        });

        match res {
            Ok(()) => {
                write_success_result(result);
                true
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                false
            }
        }
    })
}

/// Closes the stream after flushing all pending records. The handle stays valid
/// until `zerobus_persistent_stream_free`. Returns true on success.
///
/// Close waits for the calls that already hold the stream, then flushes. A
/// `zerobus_persistent_stream_flush` or `zerobus_persistent_stream_wait_for_offset`
/// call can run for up to `flush_timeout_ms`, and the flush in close can take up
/// to `flush_timeout_ms` more. With acknowledgments stalled, close can therefore
/// take up to twice `flush_timeout_ms`. An ingest that is waiting for in-flight
/// capacity also delays close, until an acknowledgment frees capacity or the
/// stream fails. Return from the other calls before you call close to keep the
/// bound at one `flush_timeout_ms`.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_close(
    stream: *mut CZerobusPersistentStream,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream_ref = match validate_persistent_ptr(stream) {
            Ok(s) => s,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };

        stream_ref.closing.store(true, Ordering::SeqCst);
        let res = RUNTIME.block_on(async {
            let mut guard = stream_ref.stream.write().await;
            guard.close().await
        });

        match res {
            Ok(()) => {
                write_success_result(result);
                true
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                false
            }
        }
    })
}

/// Returns whether the stream is closed. A close that has started counts as
/// closed. An invalid handle counts as closed.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_is_closed(
    stream: *mut CZerobusPersistentStream,
) -> bool {
    // No CResult out-param; on a caught panic return `true` (treat as closed).
    ffi_guard(ptr::null_mut(), true, move || {
        match validate_persistent_ptr(stream) {
            Ok(s) => {
                if s.closing.load(Ordering::SeqCst) {
                    return true;
                }
                // Only close takes the write lock, so a failed try_read means
                // close is pending. It cannot mean the stream is open.
                match s.stream.try_read() {
                    Ok(guard) => guard.is_closed(),
                    Err(_) => true,
                }
            }
            Err(_) => true,
        }
    })
}

/// Returns the durable stream ID, or NULL for an invalid handle.
///
/// The string is owned by the handle. It stays valid until
/// `zerobus_persistent_stream_free`, and the caller must not free it.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_id(
    stream: *mut CZerobusPersistentStream,
) -> *const c_char {
    ffi_guard(
        ptr::null_mut(),
        ptr::null(),
        move || match validate_persistent_ptr(stream) {
            Ok(s) => s.stream_id.as_ptr(),
            Err(_) => ptr::null(),
        },
    )
}

/// Writes the resume watermark to `out` and returns true when one exists.
///
/// On a resume, the watermark is the committed offset when the stream opened.
/// On a create with `offset_id_seed` above 0, it is `offset_id_seed - 1`, also
/// on a resume before the first commit of that stream. Otherwise the stream has
/// no watermark and the function returns false. A stream numbers its next
/// offsets from watermark + 1. Returns false if `stream` or `out` is NULL.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_resume_watermark(
    stream: *mut CZerobusPersistentStream,
    out: *mut i64,
) -> bool {
    ffi_guard(ptr::null_mut(), false, move || {
        if out.is_null() {
            return false;
        }
        match validate_persistent_ptr(stream) {
            Ok(s) => match s.resume_watermark {
                Some(watermark) => {
                    unsafe {
                        *out = watermark;
                    }
                    true
                }
                None => false,
            },
            Err(_) => false,
        }
    })
}

/// (Beta) Writes a snapshot of persistent stream counters to `out`.
///
/// See `zerobus_stream_get_stats` for the output and error contract. Safe to
/// call from any thread, including during close, but not during free.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_get_stats(
    stream: *mut CZerobusPersistentStream,
    out: *mut CStreamStats,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let stream = match validate_persistent_ptr(stream) {
            Ok(stream) => stream,
            Err(message) => {
                write_error_code(result, message, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        write_stream_stats(out, result, || stream.stats_reader.stats())
    })
}

/// Frees a persistent stream handle. Close the stream first, so that pending
/// records are flushed. No other call on this handle may still be running.
/// If an ack callback runs now, free waits until it returns; no ack callback
/// runs after free returns. A free called from inside the ack callback does
/// not wait for that callback. Free does not wait for a headers-provider
/// callback: one can still be running when free returns, and `free_user_data`
/// runs after it returns.
#[no_mangle]
pub extern "C" fn zerobus_persistent_stream_free(stream: *mut CZerobusPersistentStream) {
    ffi_guard(ptr::null_mut(), (), move || {
        if !stream.is_null() {
            let native = unsafe { Box::from_raw(stream as *mut NativePersistentStream) };
            // Close the ack gate first: the stream's Drop aborts the callback
            // task but does not wait for a running callback.
            if let Some(gate) = &native.ack_gate {
                gate.release_handle_blocking();
            }
            drop(native);
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{zerobus_sdk_builder_build, zerobus_sdk_builder_disable_tls};
    use crate::{zerobus_sdk_builder_endpoint, zerobus_sdk_builder_new, zerobus_sdk_free};
    use std::sync::mpsc;
    use std::time::Duration;
    use zerobus_test_support::grpc::start_mock_server;

    extern "C" fn empty_headers(_user_data: *mut std::ffi::c_void, out: *mut CHeaders) {
        unsafe {
            *out = CHeaders {
                struct_size: std::mem::size_of::<CHeaders>(),
                headers: ptr::null_mut(),
                count: 0,
                error_message: ptr::null_mut(),
            };
        }
    }

    /// A get_stats call returns while another thread holds the lock that close
    /// holds, so a stats read never waits for a close.
    #[test]
    fn get_stats_returns_while_close_lock_is_held() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (_server, url) = rt.block_on(start_mock_server()).unwrap();
        let endpoint = CString::new(url).unwrap();
        let builder = zerobus_sdk_builder_new();
        zerobus_sdk_builder_endpoint(builder, endpoint.as_ptr());
        zerobus_sdk_builder_disable_tls(builder);
        let mut result = CResult::success();
        let sdk = zerobus_sdk_builder_build(builder, &mut result);
        assert!(result.success);

        let mut opts = crate::tests::default_config();
        opts.record_type = 2;
        let table = CString::new("catalog.schema.table").unwrap();
        let mut result = CResult::success();
        let stream = zerobus_sdk_create_persistent_stream_with_headers_provider(
            sdk,
            table.as_ptr(),
            ptr::null(),
            0,
            empty_headers,
            ptr::null_mut(),
            None,
            ptr::null(),
            &opts,
            &mut result,
        );
        assert!(!stream.is_null(), "create failed");

        let native = validate_persistent_ptr(stream).unwrap();
        let close_lock = native.stream.try_write().unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let stream_address = stream as usize;
        let getter = std::thread::spawn(move || {
            let mut stats: CStreamStats = unsafe { std::mem::zeroed() };
            stats.struct_size = std::mem::size_of::<CStreamStats>();
            let mut result = CResult::success();
            let ok = zerobus_persistent_stream_get_stats(
                stream_address as *mut CZerobusPersistentStream,
                &mut stats,
                &mut result,
            );
            done_tx.send((ok, stats.records_in_flight)).unwrap();
        });
        // A long watchdog: a getter that waits for the lock fails here instead of hanging.
        let outcome = done_rx.recv_timeout(Duration::from_secs(30));
        drop(close_lock);
        getter.join().unwrap();
        assert_eq!(
            outcome,
            Ok((true, 0)),
            "get_stats waited for the close lock"
        );

        let mut result = CResult::success();
        assert!(zerobus_persistent_stream_close(stream, &mut result));
        zerobus_persistent_stream_free(stream);
        zerobus_sdk_free(sdk);
    }
}
