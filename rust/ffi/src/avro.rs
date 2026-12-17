//! Avro record format (Beta) FFI surface.
//!
//! The writer schema (JSON) is passed once at creation. Records cross as
//! pre-encoded Avro binary datums — the FFI holds no JSON→Avro encoder, so a
//! wrapper that offers a record-object API encodes to a datum in its own
//! language and passes the bytes. Ephemeral streams only; persistent streams
//! reject Avro.
//!
//! Exported only when the library is built with the `avro` Cargo feature;
//! define `ZEROBUS_AVRO` before including `zerobus.h` to declare these items.

use crate::common::*;
use crate::stream::{
    apply_c_stream_options, base_stream_builder, clone_sdk_arc, clone_stream_arc,
    invoke_create_stream_async_callback, invoke_offset_async_callback, SendPtr, StreamCreateAuth,
};
use databricks_zerobus_ingest_sdk::{EncodedRecord, HeadersProvider, ZerobusError};
use std::os::raw::c_char;
use std::ptr;
use std::sync::Arc;

/// Builds an Avro stream. The core parses the writer schema in `build()`
/// before any connection opens, so a malformed schema fails non-retryably.
async fn build_avro_stream(
    sdk_ref: &databricks_zerobus_ingest_sdk::ZerobusSdk,
    table_name: String,
    avro_schema_json: String,
    auth: StreamCreateAuth,
    options: Option<CStreamConfigurationOptions>,
) -> Result<*mut CZerobusStream, ZerobusError> {
    let mut builder = base_stream_builder(sdk_ref, table_name, auth).avro(avro_schema_json);
    if let Some(c) = options.as_ref() {
        builder = apply_c_stream_options(builder, c);
    }

    let stream = builder.build().await?;
    Ok(Arc::into_raw(Arc::new(stream)) as *mut CZerobusStream)
}

/// Create an Avro stream with OAuth authentication (Beta).
///
/// `avro_schema_json` is the Avro writer schema as a JSON string. It is
/// validated before any connection opens: a null, non-UTF-8, or malformed
/// schema fails with a non-retryable error. The schema is copied before this
/// function returns and set once at creation; `zerobus_sdk_recreate_stream`
/// carries it over. Ingest with `zerobus_stream_ingest_avro_record[_records]`;
/// the proto and JSON ingest functions fail on an Avro stream.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// `sdk` must be a valid, unfreed SDK handle. `table_name`,
/// `avro_schema_json`, `client_id`, and `client_secret` must be NUL-terminated
/// UTF-8 strings (null is rejected with an error). When non-null, `options`
/// must point to a valid `CStreamConfigurationOptions`, and `result` to a
/// writable `CResult` whose `error_message` is NULL (for example
/// `CResult r = {0};`).
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_avro_stream(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    avro_schema_json: *const c_char,
    client_id: *const c_char,
    client_secret: *const c_char,
    options: *const CStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CZerobusStream {
    ffi_guard(result, ptr::null_mut(), move || {
        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_result(result, msg, false);
                return ptr::null_mut();
            }
        };

        let res = RUNTIME.block_on(async {
            let table_name_str = unsafe {
                c_str_to_string(table_name)
                    .map_err(|e| ZerobusError::InvalidArgument(e.to_string()))?
            };
            let schema_str = unsafe {
                c_str_to_string(avro_schema_json)
                    .map_err(|e| ZerobusError::InvalidArgument(e.to_string()))?
            };
            let client_id_str = unsafe {
                c_str_to_string(client_id)
                    .map_err(|e| ZerobusError::InvalidArgument(e.to_string()))?
            };
            let client_secret_str = unsafe {
                c_str_to_string(client_secret)
                    .map_err(|e| ZerobusError::InvalidArgument(e.to_string()))?
            };

            let c_opts = if !options.is_null() {
                Some(unsafe { *options })
            } else {
                None
            };

            build_avro_stream(
                &sdk_ref,
                table_name_str,
                schema_str,
                StreamCreateAuth::OAuth {
                    client_id: client_id_str,
                    client_secret: client_secret_str,
                },
                c_opts,
            )
            .await
        });

        match res {
            Ok(stream_ptr) => {
                write_success_result(result);
                stream_ptr
            }
            Err(err) => {
                if !result.is_null() {
                    unsafe {
                        *result = CResult::error(err);
                    }
                }
                ptr::null_mut()
            }
        }
    })
}

/// Create an Avro stream with OAuth authentication on a background task (Beta).
///
/// Returns `true` once the request has been validated and scheduled. The
/// callback is invoked exactly once with either a non-null stream pointer and a
/// success result, or a null stream pointer and a failure result. The SDK
/// handle must be valid during this call; free must not race its start. Free
/// does not cancel pending creates, which may still return a stream. The caller
/// must keep callback `user_data` valid until the callback runs.
///
/// The schema follows `zerobus_sdk_create_avro_stream`.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// `sdk` must be a valid, unfreed SDK handle during this call. `table_name`,
/// `avro_schema_json`, `client_id`, and `client_secret` must be NUL-terminated
/// UTF-8 strings (null is rejected with an error). When non-null, `options`
/// must point to a valid `CStreamConfigurationOptions`, and `result` to a
/// writable `CResult` whose `error_message` is NULL. `user_data` is passed to
/// `callback` unchanged; keeping it valid is the caller's responsibility.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_avro_stream_async(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    avro_schema_json: *const c_char,
    client_id: *const c_char,
    client_secret: *const c_char,
    options: *const CStreamConfigurationOptions,
    callback: CreateStreamAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_result(result, msg, false);
                return false;
            }
        };

        let table_name_str = match unsafe { c_str_to_string(table_name) } {
            Ok(s) => s,
            Err(e) => {
                write_error_result(result, e, false);
                return false;
            }
        };
        let schema_str = match unsafe { c_str_to_string(avro_schema_json) } {
            Ok(s) => s,
            Err(e) => {
                write_error_result(result, e, false);
                return false;
            }
        };
        let client_id_str = match unsafe { c_str_to_string(client_id) } {
            Ok(s) => s,
            Err(e) => {
                write_error_result(result, e, false);
                return false;
            }
        };
        let client_secret_str = match unsafe { c_str_to_string(client_secret) } {
            Ok(s) => s,
            Err(e) => {
                write_error_result(result, e, false);
                return false;
            }
        };

        let c_opts = if !options.is_null() {
            Some(unsafe { *options })
        } else {
            None
        };

        let callback_user_data = SendPtr::new(user_data);
        // Written before the spawn: the callback can run on a runtime thread
        // before this function returns, and the caller may release `result` in it.
        write_success_result(result);
        RUNTIME.spawn(async move {
            let callback_result = match build_avro_stream(
                &sdk_ref,
                table_name_str,
                schema_str,
                StreamCreateAuth::OAuth {
                    client_id: client_id_str,
                    client_secret: client_secret_str,
                },
                c_opts,
            )
            .await
            {
                Ok(stream_ptr) => {
                    invoke_create_stream_async_callback(
                        callback,
                        stream_ptr,
                        CResult::success(),
                        callback_user_data.get(),
                    );
                    return;
                }
                Err(err) => CResult::error(err),
            };

            invoke_create_stream_async_callback(
                callback,
                ptr::null_mut(),
                callback_result,
                callback_user_data.get(),
            );
        });
        true
    })
}

/// Create an Avro stream with a custom headers provider callback (Beta).
///
/// Ownership of `user_data` follows
/// `zerobus_sdk_create_stream_with_headers_provider`: once this function is
/// called the FFI owns `user_data`, and when `free_user_data` is set it runs
/// exactly once on every path (success or failure). Never free `user_data`
/// yourself. The schema follows `zerobus_sdk_create_avro_stream`.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// `sdk` must be a valid, unfreed SDK handle. `table_name` and
/// `avro_schema_json` must be NUL-terminated UTF-8 strings (null is rejected
/// with an error). When non-null, `options` must point to a valid
/// `CStreamConfigurationOptions`, and `result` to a writable `CResult` whose
/// `error_message` is NULL. `headers_callback` and `free_user_data` must not
/// unwind across the FFI boundary.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_avro_stream_with_headers_provider(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    avro_schema_json: *const c_char,
    headers_callback: HeadersProviderCallback,
    user_data: *mut std::ffi::c_void,
    // Written inline (not via HeadersProviderFreeCallback) so cbindgen emits a
    // nullable C function pointer instead of an opaque struct.
    free_user_data: Option<extern "C" fn(user_data: *mut std::ffi::c_void)>,
    options: *const CStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CZerobusStream {
    ffi_guard(result, ptr::null_mut(), move || {
        // INVARIANT: construct the provider Arc *before* any fallible work. It
        // owns `user_data`, so on every error path below its Drop invokes
        // `free_user_data` exactly once. Guarded by
        // `test_create_stream_with_headers_provider_frees_user_data_on_failure`.
        let headers_provider: Arc<dyn HeadersProvider> = Arc::new(CallbackHeadersProvider::new(
            headers_callback,
            user_data,
            free_user_data,
        ));

        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_result(result, msg, false);
                return ptr::null_mut();
            }
        };

        let res = RUNTIME.block_on(async {
            let table_name_str = unsafe {
                c_str_to_string(table_name)
                    .map_err(|e| ZerobusError::InvalidArgument(e.to_string()))?
            };
            let schema_str = unsafe {
                c_str_to_string(avro_schema_json)
                    .map_err(|e| ZerobusError::InvalidArgument(e.to_string()))?
            };

            let c_opts = if !options.is_null() {
                Some(unsafe { *options })
            } else {
                None
            };

            build_avro_stream(
                &sdk_ref,
                table_name_str,
                schema_str,
                StreamCreateAuth::HeadersProvider { headers_provider },
                c_opts,
            )
            .await
        });

        match res {
            Ok(stream_ptr) => {
                write_success_result(result);
                stream_ptr
            }
            Err(err) => {
                if !result.is_null() {
                    unsafe {
                        *result = CResult::error(err);
                    }
                }
                ptr::null_mut()
            }
        }
    })
}

/// Create an Avro stream with a custom headers provider callback on a
/// background task (Beta).
///
/// Returns `true` once the request has been validated and scheduled. The
/// callback is invoked exactly once with either a non-null stream pointer and a
/// success result, or a null stream pointer and a failure result. The SDK
/// handle must be valid during this call; free must not race its start. Free
/// does not cancel pending creates, which may still return a stream. The caller
/// must keep `callback_user_data` valid until the callback runs.
///
/// Ownership of `user_data` follows the synchronous
/// `zerobus_sdk_create_avro_stream_with_headers_provider`: the FFI owns it and
/// `free_user_data` runs exactly once on every path, including a synchronous
/// scheduling failure and an asynchronous creation failure. Never free
/// `user_data` yourself. The schema follows `zerobus_sdk_create_avro_stream`.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// `sdk` must be a valid, unfreed SDK handle during this call. `table_name` and
/// `avro_schema_json` must be NUL-terminated UTF-8 strings (null is rejected
/// with an error). When non-null, `options` must point to a valid
/// `CStreamConfigurationOptions`, and `result` to a writable `CResult` whose
/// `error_message` is NULL. `headers_callback` and `free_user_data` must not
/// unwind across the FFI boundary. `callback_user_data` is passed to `callback`
/// unchanged; keeping it valid is the caller's responsibility.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_avro_stream_with_headers_provider_async(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    avro_schema_json: *const c_char,
    headers_callback: HeadersProviderCallback,
    user_data: *mut std::ffi::c_void,
    // Written inline (not via HeadersProviderFreeCallback) so cbindgen emits a
    // nullable C function pointer instead of an opaque struct.
    free_user_data: Option<extern "C" fn(user_data: *mut std::ffi::c_void)>,
    options: *const CStreamConfigurationOptions,
    callback: CreateStreamAsyncCallback,
    callback_user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        // INVARIANT: construct the provider Arc *before* any fallible work (as
        // the synchronous path does), so its Drop invokes `free_user_data`
        // exactly once on every path, including the synchronous early-returns
        // below and the asynchronous failure in the spawned task.
        let headers_provider: Arc<dyn HeadersProvider> = Arc::new(CallbackHeadersProvider::new(
            headers_callback,
            user_data,
            free_user_data,
        ));

        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_result(result, msg, false);
                return false;
            }
        };

        let table_name_str = match unsafe { c_str_to_string(table_name) } {
            Ok(s) => s,
            Err(e) => {
                write_error_result(result, e, false);
                return false;
            }
        };
        let schema_str = match unsafe { c_str_to_string(avro_schema_json) } {
            Ok(s) => s,
            Err(e) => {
                write_error_result(result, e, false);
                return false;
            }
        };

        let c_opts = if !options.is_null() {
            Some(unsafe { *options })
        } else {
            None
        };

        let callback_user_data = SendPtr::new(callback_user_data);
        // Before the spawn; see `zerobus_sdk_create_stream_async`.
        write_success_result(result);
        RUNTIME.spawn(async move {
            let callback_result = match build_avro_stream(
                &sdk_ref,
                table_name_str,
                schema_str,
                StreamCreateAuth::HeadersProvider { headers_provider },
                c_opts,
            )
            .await
            {
                Ok(stream_ptr) => {
                    invoke_create_stream_async_callback(
                        callback,
                        stream_ptr,
                        CResult::success(),
                        callback_user_data.get(),
                    );
                    return;
                }
                Err(err) => CResult::error(err),
            };

            invoke_create_stream_async_callback(
                callback,
                ptr::null_mut(),
                callback_result,
                callback_user_data.get(),
            );
        });
        true
    })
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
/// `result` must point to a writable `CResult` whose `error_message` is NULL.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_avro_record(
    stream: *mut CZerobusStream,
    data: *const u8,
    data_len: usize,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, -1, move || {
        if data.is_null() {
            write_error_result(result, "Invalid data pointer", false);
            return -1;
        }

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_result(result, msg, false);
            return -1;
        }
        let stream_arc = unsafe { clone_stream_arc(stream) };

        let data_vec = unsafe { std::slice::from_raw_parts(data, data_len) }.to_vec();

        // Queue the record and get the offset directly
        let offset_res = RUNTIME.block_on(async {
            stream_arc
                .ingest_record_offset(EncodedRecord::Avro(data_vec))
                .await
        });

        match offset_res {
            Ok(offset) => {
                write_success_result(result);
                offset
            }
            Err(err) => {
                if !result.is_null() {
                    unsafe {
                        *result = CResult::error(err);
                    }
                }
                -1
            }
        }
    })
}

/// Ingest a pre-encoded Avro datum on a background task and report the assigned
/// offset via callback (Beta).
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// `stream` must be a valid, unfreed stream handle. A null `data` is rejected
/// with an error; otherwise `data` must point to `data_len` readable bytes.
/// `result` must point to a writable `CResult` whose `error_message` is NULL.
/// `user_data` is passed to `callback` unchanged; keeping it valid is the
/// caller's responsibility.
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
        if data.is_null() {
            write_error_result(result, "Invalid data pointer", false);
            return false;
        }
        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_result(result, msg, false);
            return false;
        }

        let data_vec = unsafe { std::slice::from_raw_parts(data, data_len) }.to_vec();
        let stream_arc = unsafe { clone_stream_arc(stream) };
        let callback_user_data = SendPtr::new(user_data);
        RUNTIME.spawn(async move {
            match stream_arc
                .ingest_record_offset(EncodedRecord::Avro(data_vec))
                .await
            {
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
        });

        write_success_result(result);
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
/// to a writable `CResult` whose `error_message` is NULL.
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
            write_error_result(result, "Invalid records pointer", false);
            return -1;
        }

        if num_records == 0 {
            write_success_result(result);
            return -2; // Empty batch
        }

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_result(result, msg, false);
            return -1;
        }
        let stream_arc = unsafe { clone_stream_arc(stream) };

        // Convert array of C pointers to Vec<Vec<u8>>
        let records_vec: Vec<Vec<u8>> = unsafe {
            let records_slice = std::slice::from_raw_parts(records, num_records);
            let lens_slice = std::slice::from_raw_parts(record_lens, num_records);

            records_slice
                .iter()
                .zip(lens_slice.iter())
                .map(|(ptr, len)| record_bytes(*ptr, *len).to_vec())
                .collect()
        };

        // Queue the records and get the offset
        let offset_res = RUNTIME.block_on(async {
            let payloads: Vec<EncodedRecord> =
                records_vec.into_iter().map(EncodedRecord::Avro).collect();
            stream_arc.ingest_records_offset(payloads).await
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
                if !result.is_null() {
                    unsafe {
                        *result = CResult::error(err);
                    }
                }
                -1
            }
        }
    })
}

/// Ingest a batch of pre-encoded Avro datums on a background task and report
/// the batch submission offset via callback (Beta).
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// `stream` must be a valid, unfreed stream handle. `records` and `record_lens`
/// must point to `num_records` elements each, where every `records[i]` with
/// `record_lens[i] > 0` points to that many readable bytes. `result` must point
/// to a writable `CResult` whose `error_message` is NULL. `user_data` is passed
/// to `callback` unchanged; keeping it valid is the caller's responsibility.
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
        if records.is_null() || record_lens.is_null() {
            write_error_result(result, "Invalid records pointer", false);
            return false;
        }

        let callback_user_data = SendPtr::new(user_data);
        if num_records == 0 {
            RUNTIME.spawn(async move {
                invoke_offset_async_callback(
                    callback,
                    -2,
                    CResult::success(),
                    callback_user_data.get(),
                );
            });
            write_success_result(result);
            return true;
        }

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_result(result, msg, false);
            return false;
        }

        let records_vec: Vec<Vec<u8>> = unsafe {
            let records_slice = std::slice::from_raw_parts(records, num_records);
            let lens_slice = std::slice::from_raw_parts(record_lens, num_records);
            records_slice
                .iter()
                .zip(lens_slice.iter())
                .map(|(ptr, len)| record_bytes(*ptr, *len).to_vec())
                .collect()
        };

        let stream_arc = unsafe { clone_stream_arc(stream) };
        RUNTIME.spawn(async move {
            let payloads: Vec<EncodedRecord> =
                records_vec.into_iter().map(EncodedRecord::Avro).collect();
            match stream_arc.ingest_records_offset(payloads).await {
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
        });

        write_success_result(result);
        true
    })
}

/// Ingest a pre-encoded Avro datum without waiting (fire-and-forget; Beta).
///
/// Spawns a background task to queue the record and returns immediately.
/// The result only reflects argument validation errors; ingestion errors are silently ignored.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// The stream must remain valid until all background tasks spawned by this function complete.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_avro_record_nowait(
    stream: *mut CZerobusStream,
    data: *const u8,
    data_len: usize,
    result: *mut CResult,
) {
    ffi_guard(result, (), move || {
        if data.is_null() {
            write_error_result(result, "Invalid data pointer", false);
            return;
        }

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_result(result, msg, false);
            return;
        }

        let data_vec = unsafe { std::slice::from_raw_parts(data, data_len) }.to_vec();
        let stream_arc = unsafe { clone_stream_arc(stream) };

        RUNTIME.spawn(async move {
            let payload = EncodedRecord::Avro(data_vec);
            let _ = stream_arc.ingest_record_offset(payload).await;
        });

        write_success_result(result);
    })
}

/// Ingest a batch of pre-encoded Avro datums without waiting
/// (fire-and-forget; Beta).
///
/// Copies all record data before spawning the background task, so the caller's
/// memory is safe to release immediately after this function returns.
///
/// Exported only when the library is built with the `avro` Cargo feature;
/// define `ZEROBUS_AVRO` before including `zerobus.h` to declare it.
///
/// # Safety
/// The stream must remain valid until all background tasks spawned by this
/// function complete. `records` and `record_lens` must point to `num_records`
/// elements each, where every `records[i]` with `record_lens[i] > 0` points to
/// that many readable bytes.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_avro_records_nowait(
    stream: *mut CZerobusStream,
    records: *const *const u8,
    record_lens: *const usize,
    num_records: usize,
    result: *mut CResult,
) {
    ffi_guard(result, (), move || {
        if records.is_null() || record_lens.is_null() {
            write_error_result(result, "Invalid records pointer", false);
            return;
        }

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_result(result, msg, false);
            return;
        }

        if num_records == 0 {
            write_success_result(result);
            return;
        }

        let records_vec: Vec<Vec<u8>> = unsafe {
            let records_slice = std::slice::from_raw_parts(records, num_records);
            let lens_slice = std::slice::from_raw_parts(record_lens, num_records);
            records_slice
                .iter()
                .zip(lens_slice.iter())
                .map(|(ptr, len)| record_bytes(*ptr, *len).to_vec())
                .collect()
        };

        let stream_arc = unsafe { clone_stream_arc(stream) };

        RUNTIME.spawn(async move {
            let payloads: Vec<EncodedRecord> =
                records_vec.into_iter().map(EncodedRecord::Avro).collect();
            let _ = stream_arc.ingest_records_offset(payloads).await;
        });

        write_success_result(result);
    })
}
