//! Avro record format (Beta) FFI surface.
//!
//! The writer schema crosses once at creation; records are pre-encoded Avro
//! datums. Exported with the `avro` feature and declared under `ZEROBUS_AVRO`.

use crate::common::*;
use crate::stream::{
    apply_c_stream_options, begin_stream_auth, catch_create_panic, clone_sdk_arc, clone_stream_arc,
    invoke_create_stream_async_callback, invoke_offset_async_callback, SendPtr, StreamAuthOwner,
    StreamCreateAuth,
};
use databricks_zerobus_ingest_sdk::internal::grpc_admission_ticket;
use databricks_zerobus_ingest_sdk::{EncodedRecord, ZerobusError, ZerobusSdk};
use std::os::raw::c_char;
use std::ptr;
use std::sync::Arc;

async fn build_avro_stream(
    sdk: &ZerobusSdk,
    table: String,
    schema: String,
    auth: StreamCreateAuth,
    options: Option<CStreamConfigurationOptions>,
) -> Result<*mut CZerobusStream, ZerobusError> {
    // Test-only hook: see `build_stream_from_parts`. Keyed to the table name.
    #[cfg(test)]
    if table == "panic.test.create" {
        panic!("test-injected async create panic");
    }

    let mut builder = auth
        .apply_to_builder(sdk.stream_builder().table(table))
        .avro(schema);
    if let Some(c) = options.as_ref() {
        builder = apply_c_stream_options(builder, c)?;
    }
    let stream = builder.build().await?;
    Ok(Arc::into_raw(Arc::new(stream)) as *mut CZerobusStream)
}

/// Creates an ephemeral Avro stream (Beta) using `auth`.
///
/// The JSON writer schema is parsed before connecting. Records are pre-encoded
/// Avro datums; the schema is retained across recreation. The stream is always
/// Avro; `options->record_type` is ignored. See `CStreamAuth` for callback
/// ownership. The SDK must remain valid throughout this call.
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including the header.
///
/// # Safety
/// `sdk` must be a valid handle. `table_name` and `avro_schema_json` must be
/// valid NUL-terminated UTF-8 strings. Non-null `auth`, `options`, and `result`
/// must point to valid sized structs.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_avro_stream_with_auth(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    avro_schema_json: *const c_char,
    auth: *const CStreamAuth,
    options: *const CStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CZerobusStream {
    let auth_is_null = auth.is_null();
    let auth = unsafe { StreamAuthOwner::read(auth) };
    ffi_guard(result, ptr::null_mut(), move || {
        if blocking_call_in_ffi_callback(result) {
            return ptr::null_mut();
        }
        let (auth_owner, auth) =
            match unsafe { begin_stream_auth(auth, auth_is_null, result, |_| None, false) } {
                Some(auth) => auth,
                None => return ptr::null_mut(),
            };
        let sdk = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };
        let res = RUNTIME.block_on(async {
            let table = unsafe { required_c_str(table_name)? };
            let schema = unsafe { required_c_str(avro_schema_json)? };
            let options =
                unsafe { read_stream_configuration_options(options) }.map_err(CResult::error)?;
            drop(auth_owner);
            build_avro_stream(&sdk, table, schema, auth, options)
                .await
                .map_err(CResult::error)
        });
        match res {
            Ok(stream) => {
                write_success_result(result);
                stream
            }
            Err(err) => {
                write_result(result, err);
                ptr::null_mut()
            }
        }
    })
}

/// Schedules an Avro stream create (Beta). If accepted, invokes `callback`
/// exactly once with a stream or an error. See `CStreamAuth` for ownership.
/// Inputs are copied before return. The stream is always Avro;
/// `options->record_type` is ignored. A malformed schema is reported through
/// the callback. The SDK handle must be valid during this call; the pending
/// create holds its own reference. Keep callback user data valid until it runs.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including the header.
///
/// # Safety
/// Input pointers must be valid for the duration of this call. The callback
/// and its user data must remain valid until it is invoked.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_avro_stream_with_auth_async(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    avro_schema_json: *const c_char,
    auth: *const CStreamAuth,
    options: *const CStreamConfigurationOptions,
    callback: CreateStreamAsyncCallback,
    callback_user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    let auth_is_null = auth.is_null();
    let auth = unsafe { StreamAuthOwner::read(auth) };
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        let (auth_owner, auth) =
            match unsafe { begin_stream_auth(auth, auth_is_null, result, |_| None, false) } {
                Some(auth) => auth,
                None => return false,
            };
        if let Err(msg) = validate_sdk_ptr(sdk) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }
        let sdk = unsafe { clone_sdk_arc(sdk) };
        let table = match unsafe { c_str_to_string(table_name) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(table_name.is_null()));
                return false;
            }
        };
        let schema = match unsafe { c_str_to_string(avro_schema_json) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(
                    result,
                    e,
                    false,
                    input_error_code(avro_schema_json.is_null()),
                );
                return false;
            }
        };
        let options = match unsafe { read_stream_configuration_options(options) } {
            Ok(options) => options,
            Err(err) => {
                write_result(result, CResult::error(err));
                return false;
            }
        };
        drop(auth_owner);
        let user_data = SendPtr::new(callback_user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            let (stream, result) =
                match catch_create_panic(build_avro_stream(&sdk, table, schema, auth, options))
                    .await
                {
                    Ok(stream) => (stream, CResult::success()),
                    Err(err) => (ptr::null_mut(), err),
                };
            invoke_create_stream_async_callback(callback, stream, result, user_data.get());
        });
        true
    })
}

unsafe fn copy_records(
    records: *const *const u8,
    record_lens: *const usize,
    num_records: usize,
) -> Option<Vec<Vec<u8>>> {
    let records = std::slice::from_raw_parts(records, num_records);
    let lens = std::slice::from_raw_parts(record_lens, num_records);
    if records
        .iter()
        .zip(lens)
        .any(|(ptr, len)| ptr.is_null() && *len > 0)
    {
        return None;
    }
    Some(
        records
            .iter()
            .zip(lens)
            .map(|(ptr, len)| record_bytes(*ptr, *len).to_vec())
            .collect(),
    )
}

/// Ingest a pre-encoded Avro datum (Beta).
/// Returns the offset directly. Returns -1 on error.
///
/// `data` is one binary datum the caller encoded against the stream's writer
/// schema; it is copied before this function returns. Ingesting into a stream
/// of another record format fails with a non-retryable error and sends
/// nothing.
///
/// Once this call has taken its stream reference, `zerobus_stream_free` drops
/// only the caller's reference and this call finishes normally. The caller must
/// not free the handle while this call is starting.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// `stream` must be a valid, unfreed stream handle. A null `data` is rejected
/// with an error; otherwise `data` must point to `data_len` readable bytes.
/// `result` must point to a writable `CResult` with `struct_size` set and
/// `error_message` NULL.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_avro_record(
    stream: *mut CZerobusStream,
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

        let stream_ref = match validate_stream_ptr(stream) {
            Ok(()) => unsafe { clone_stream_arc(stream) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return -1;
            }
        };

        let data_vec = unsafe { std::slice::from_raw_parts(data, data_len) }.to_vec();

        // Queue the record and get the offset directly
        let offset_res = RUNTIME.block_on(async {
            stream_ref
                .ingest_record_offset(EncodedRecord::Avro(data_vec))
                .await
        });

        match offset_res {
            Ok(offset) => {
                write_success_result(result);
                offset
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                -1
            }
        }
    })
}

/// Ingest a pre-encoded Avro datum on a background task and report the assigned
/// offset via callback (Beta).
///
/// Sequential async ingest and flush calls on one stream are admitted in submission
/// order: a call is ordered after every such call on the same stream that returned
/// before it started, on any thread. Callbacks may run in a different order. The
/// callback offset means the record is queued, not durable; flush or wait for its
/// acknowledgment.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// `stream` must be a valid, unfreed stream handle. A null `data` is rejected
/// with an error; otherwise `data` must point to `data_len` readable bytes.
/// `result` must point to a writable `CResult` with `struct_size` set and
/// `error_message` NULL.
/// `user_data` is passed to `callback` unchanged; keeping it valid is the
/// caller's responsibility.
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_avro_record_async(
    stream: *mut CZerobusStream,
    data: *const u8,
    data_len: usize,
    callback: OffsetAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if data.is_null() {
            write_error_code(
                result,
                "Invalid data pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return false;
        }
        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }

        let data_vec = unsafe { std::slice::from_raw_parts(data, data_len) }.to_vec();
        let stream_arc = unsafe { clone_stream_arc(stream) };
        let ticket = grpc_admission_ticket(&stream_arc);
        let callback_user_data = SendPtr::new(user_data);
        let panic_user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            catch_task_panic(
                async {
                    let admission = ticket.wait().await;
                    let outcome = stream_arc
                        .ingest_record_offset(EncodedRecord::Avro(data_vec))
                        .await;
                    drop(admission);
                    match outcome {
                        Ok(offset) => invoke_offset_async_callback(
                            callback,
                            offset,
                            CResult::success(),
                            callback_user_data.get(),
                        ),
                        Err(err) => invoke_offset_async_callback(
                            callback,
                            -1,
                            CResult::error(err),
                            callback_user_data.get(),
                        ),
                    }
                },
                |panic_result| {
                    invoke_offset_async_callback(callback, -1, panic_result, panic_user_data.get())
                },
            )
            .await
        });

        true
    })
}

/// Ingest a batch of pre-encoded Avro datums (Beta).
/// Returns the logical offset of the batch submission, or -1 on error.
/// The core assigns one offset to the entire batch, not one per record.
/// Returns -2 if batch is empty
///
/// Each record is one binary datum encoded against the stream's writer schema;
/// they are copied before this function returns. A NULL entry pointer with a
/// length of 0 is an empty datum. Ingesting into a stream of another record
/// format fails with a non-retryable error and sends nothing.
///
/// Once this call has taken its stream reference, `zerobus_stream_free` drops
/// only the caller's reference and this call finishes normally. The caller must
/// not free the handle while this call is starting.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// `stream` must be a valid, unfreed stream handle. `records` and `record_lens`
/// must point to `num_records` elements each, where every `records[i]` with
/// `record_lens[i] > 0` points to that many readable bytes. `result` must point
/// to a writable `CResult` with `struct_size` set and `error_message` NULL.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_avro_records(
    stream: *mut CZerobusStream,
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

        let stream_ref = match validate_stream_ptr(stream) {
            Ok(()) => unsafe { clone_stream_arc(stream) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return -1;
            }
        };

        let records_vec = match unsafe { copy_records(records, record_lens, num_records) } {
            Some(records) => records,
            None => {
                write_error_code(
                    result,
                    "Invalid record data pointer",
                    false,
                    ZEROBUS_ERROR_INVALID_POINTER,
                );
                return -1;
            }
        };

        // Queue the records and get the offset
        let offset_res = RUNTIME.block_on(async {
            let payloads: Vec<EncodedRecord> =
                records_vec.into_iter().map(EncodedRecord::Avro).collect();
            stream_ref.ingest_records_offset(payloads).await
        });

        match offset_res {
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
    })
}

/// Ingest a batch of pre-encoded Avro datums on a background task and report
/// the batch submission offset via callback (Beta).
///
/// Sequential async ingest and flush calls on one stream are admitted in submission
/// order: a call is ordered after every such call on the same stream that returned
/// before it started, on any thread. Callbacks may run in a different order. The
/// callback offset means the batch is queued, not durable; flush or wait for its
/// acknowledgment.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// `stream` must be a valid, unfreed stream handle. `records` and `record_lens`
/// must point to `num_records` elements each, where every `records[i]` with
/// `record_lens[i] > 0` points to that many readable bytes. `result` must point
/// to a writable `CResult` with `struct_size` set and `error_message` NULL. `user_data` is passed
/// to `callback` unchanged; keeping it valid is the caller's responsibility.
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_avro_records_async(
    stream: *mut CZerobusStream,
    records: *const *const u8,
    record_lens: *const usize,
    num_records: usize,
    callback: OffsetAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if records.is_null() || record_lens.is_null() {
            write_error_code(
                result,
                "Invalid records pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return false;
        }

        let callback_user_data = SendPtr::new(user_data);
        if num_records == 0 {
            write_success_result(result);
            RUNTIME.spawn(async move {
                invoke_offset_async_callback(
                    callback,
                    -2,
                    CResult::success(),
                    callback_user_data.get(),
                );
            });
            return true;
        }

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }

        let records_vec = match unsafe { copy_records(records, record_lens, num_records) } {
            Some(records) => records,
            None => {
                write_error_code(
                    result,
                    "Invalid record data pointer",
                    false,
                    ZEROBUS_ERROR_INVALID_POINTER,
                );
                return false;
            }
        };

        let stream_arc = unsafe { clone_stream_arc(stream) };
        let ticket = grpc_admission_ticket(&stream_arc);
        let panic_user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            catch_task_panic(
                async {
                    let payloads: Vec<EncodedRecord> =
                        records_vec.into_iter().map(EncodedRecord::Avro).collect();
                    let admission = ticket.wait().await;
                    let outcome = stream_arc.ingest_records_offset(payloads).await;
                    drop(admission);
                    match outcome {
                        Ok(Some(offset)) => invoke_offset_async_callback(
                            callback,
                            offset,
                            CResult::success(),
                            callback_user_data.get(),
                        ),
                        Ok(None) => invoke_offset_async_callback(
                            callback,
                            -2,
                            CResult::success(),
                            callback_user_data.get(),
                        ),
                        Err(err) => invoke_offset_async_callback(
                            callback,
                            -1,
                            CResult::error(err),
                            callback_user_data.get(),
                        ),
                    }
                },
                |panic_result| {
                    invoke_offset_async_callback(callback, -1, panic_result, panic_user_data.get())
                },
            )
            .await
        });

        true
    })
}
