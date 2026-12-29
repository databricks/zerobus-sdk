//! Stream creation and record ingestion FFI surface.

use crate::arrow::{
    build_arrow_stream_from_parts, clone_arrow_stream_arc, copy_record_batch_through_ipc,
    ipc_bytes_to_schema, read_arrow_stream_configuration_options, spawn_arrow,
    validate_arrow_stream_ptr, ArrowStreamHandle, CArrowStream, CArrowStreamConfigurationOptions,
    CDataCopyGuard, StatsOwner,
};
use crate::common::*;
use crate::federated::{
    federated_auth, CallbackIdpTokenSupplier, FederatedAuth, IdpTokenSupplierCallback,
};
use databricks_zerobus_ingest_sdk::internal::{
    arrow_stream_has_ingested_c_data, capture_arrow_recreate_source, close_stream,
    flush_grpc_stream_ordered, grpc_admission_ticket, grpc_admission_ticket_timed,
    recreate_arrow_stream_from_source,
};
use databricks_zerobus_ingest_sdk::{
    EncodedRecord, HeadersProvider, RecordBatch, StreamBuilder, ZerobusArrowStream, ZerobusError,
    ZerobusResult, ZerobusSdk, ZerobusStream,
};
use prost::Message;
use std::ffi::CString;
use std::future::Future;
use std::mem::ManuallyDrop;
use std::os::raw::{c_char, c_void};
use std::ptr;
use std::sync::Arc;

// Builder option application helpers

pub(crate) fn apply_c_stream_options<'a>(
    builder: StreamBuilder<'a>,
    c: &CStreamConfigurationOptions,
) -> ZerobusResult<StreamBuilder<'a>> {
    let builder = builder
        .max_inflight_requests(c.max_inflight_requests_usize()?)
        .recovery(c.recovery)
        .recovery_timeout_ms(c.recovery_timeout_ms)
        .recovery_backoff_ms(c.recovery_backoff_ms)
        .recovery_retries(c.recovery_retries)
        .server_lack_of_ack_timeout_ms(c.server_lack_of_ack_timeout_ms)
        .flush_timeout_ms(c.flush_timeout_ms)
        .stream_paused_max_wait_time_ms(if c.has_stream_paused_max_wait_time_ms {
            Some(c.stream_paused_max_wait_time_ms)
        } else {
            None
        })
        .callback_max_wait_time_ms(if c.has_callback_max_wait_time_ms {
            Some(c.callback_max_wait_time_ms)
        } else {
            None
        });
    let builder = match c.max_ingest_payload_bytes_usize()? {
        Some(bytes) => builder.max_ingest_payload_bytes(bytes),
        None => builder,
    };
    if c.offset_id_seed().is_some() {
        return Err(ZerobusError::InvalidArgument(
            "offset_id_seed applies only to persistent streams".to_string(),
        ));
    }

    let builder = match optional_create_retries(c.has_create_retries, c.create_retries) {
        Some(retries) => builder.create_retries(retries),
        None => builder,
    };

    // Register the ack callback only when the caller supplied a function pointer.
    if c.ack_on_ack.is_some() || c.ack_on_error.is_some() {
        Ok(builder.ack_callback(Arc::new(CallbackAckCallback::new(
            c.ack_on_ack,
            c.ack_on_error,
            c.ack_user_data,
        ))))
    } else {
        Ok(builder)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct SendPtr<T>(*mut T);

impl<T> SendPtr<T> {
    pub(crate) const fn new(ptr: *mut T) -> Self {
        Self(ptr)
    }

    pub(crate) const fn get(self) -> *mut T {
        self.0
    }
}

// Safety: this wrapper carries an opaque FFI pointer across task boundaries.
// The pointee's lifetime and synchronization remain the caller's contract.
unsafe impl<T> Send for SendPtr<T> {}

pub(crate) enum StreamCreateAuth {
    OAuth {
        client_id: String,
        client_secret: String,
    },
    #[cfg(feature = "pat-auth")]
    PersonalAccessToken {
        token: String,
    },
    HeadersProvider {
        // A fully-constructed provider. It is built by the FFI entry point
        // *before* any fallible work so that it owns `user_data`/`free_user_data`
        // and its Drop frees them on every error path (the UAF fix). Carrying
        // the Arc here — rather than the raw callback + pointer — keeps that
        // guarantee while still routing through the shared builder below.
        headers_provider: Arc<dyn HeadersProvider>,
    },
    // External-IdP token federation. The supplier owns the C callback's
    // `user_data`, so, like the headers provider, it is built before any
    // fallible work.
    Federated(FederatedAuth),
}

// This owner is created immediately after the sized read, before `ffi_guard`
// checks the result buffer. Providers take the free hook when constructed.
pub(crate) struct StreamAuthOwner(CStreamAuth);

fn free_stream_auth_user_data(free: HeadersProviderFreeCallback, user_data: *mut std::ffi::c_void) {
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| free(user_data))).is_err() {
        tracing::error!("stream auth free callback panicked; contained at FFI boundary");
    }
}

impl Drop for StreamAuthOwner {
    fn drop(&mut self) {
        if let Some(free) = self.0.free_user_data.take() {
            free_stream_auth_user_data(free, self.0.user_data);
        }
    }
}

impl StreamAuthOwner {
    pub(crate) unsafe fn read(auth: *const CStreamAuth) -> Result<Self, &'static str> {
        match read_stream_auth(auth) {
            Ok(auth) => Ok(Self(auth)),
            Err(error) => {
                if !auth.is_null() {
                    let struct_size = ptr::addr_of!((*auth).struct_size).read_unaligned();
                    if (C_STREAM_AUTH_MIN_SIZE..=MAX_STRUCT_SIZE).contains(&struct_size) {
                        let auth_bytes = auth.cast::<u8>();
                        let user_data = auth_bytes
                            .add(std::mem::offset_of!(CStreamAuth, user_data))
                            .cast::<*mut std::ffi::c_void>()
                            .read_unaligned();
                        let free = auth_bytes
                            .add(std::mem::offset_of!(CStreamAuth, free_user_data))
                            .cast::<Option<HeadersProviderFreeCallback>>()
                            .read_unaligned();
                        if let Some(free) = free {
                            free_stream_auth_user_data(free, user_data);
                        }
                    }
                }
                Err(error)
            }
        }
    }

    unsafe fn prepare_auth(
        &mut self,
        mux_headers_callback: bool,
    ) -> Result<StreamCreateAuth, CResult> {
        let invalid = |msg: &str| CResult::error(ZerobusError::InvalidArgument(msg.to_string()));
        let null = |msg: &str| CResult::message(msg, false, ZEROBUS_ERROR_INVALID_POINTER);
        let string = |ptr: *const c_char, null_message: &str| {
            if ptr.is_null() {
                return Err(null(null_message));
            }
            c_str_to_string(ptr).map_err(invalid)
        };
        let auth = self.0;
        match auth.kind {
            CStreamAuthKind::HEADERS_PROVIDER => {
                let callback = auth.headers_callback.ok_or_else(|| null(
                    "CStreamAuth headers_callback must not be NULL for CStreamAuthKind_HEADERS_PROVIDER",
                ))?;
                let free_user_data = self.0.free_user_data.take();
                let provider = if mux_headers_callback {
                    CallbackHeadersProvider::new_for_multiplexed(
                        callback,
                        auth.user_data,
                        free_user_data,
                    )
                } else {
                    CallbackHeadersProvider::new(callback, auth.user_data, free_user_data)
                };
                Ok(StreamCreateAuth::HeadersProvider {
                    headers_provider: Arc::new(provider),
                })
            }
            CStreamAuthKind::OAUTH => {
                let client_id = string(
                    auth.client_id,
                    "CStreamAuth client_id must not be NULL for CStreamAuthKind_OAUTH",
                )?;
                let client_secret = string(
                    auth.client_secret,
                    "CStreamAuth client_secret must not be NULL for CStreamAuthKind_OAUTH",
                )?;
                Ok(StreamCreateAuth::OAuth {
                    client_id,
                    client_secret,
                })
            }
            #[cfg(feature = "pat-auth")]
            CStreamAuthKind::PAT => {
                if auth.headers_callback.is_some()
                    || !auth.client_id.is_null()
                    || !auth.client_secret.is_null()
                    || auth.idp_token_callback.is_some()
                    || !auth.cache_identity.is_null()
                {
                    return Err(invalid("CStreamAuth headers_callback, client_id, client_secret, idp_token_callback and cache_identity must be NULL for CStreamAuthKind_PAT"));
                }
                let token = string(
                    auth.token,
                    "CStreamAuth token must not be NULL for CStreamAuthKind_PAT",
                )?;
                Ok(StreamCreateAuth::PersonalAccessToken { token })
            }
            CStreamAuthKind::FEDERATED => {
                if auth.headers_callback.is_some()
                    || !auth.client_secret.is_null()
                    || !auth.token.is_null()
                {
                    return Err(invalid("CStreamAuth headers_callback, client_secret and token must be NULL for CStreamAuthKind_FEDERATED"));
                }
                let callback = auth.idp_token_callback.ok_or_else(|| {
                    null("CStreamAuth idp_token_callback must not be NULL for CStreamAuthKind_FEDERATED")
                })?;
                let owner = CallbackIdpTokenSupplier::new(
                    callback,
                    auth.user_data,
                    self.0.free_user_data.take(),
                );
                federated_auth(owner, auth.client_id, auth.cache_identity)
                    .map(StreamCreateAuth::Federated)
                    .map_err(|err| CResult::input_error(err, auth.cache_identity.is_null()))
            }
            _ => Err(invalid(
                "CStreamAuth kind is not a CStreamAuthKind this library supports",
            )),
        }
    }
}

pub(crate) unsafe fn begin_stream_auth(
    auth: Result<StreamAuthOwner, &'static str>,
    auth_is_null: bool,
    result: *mut CResult,
    reject: impl FnOnce(&CStreamAuth) -> Option<&'static str>,
    mux_headers_callback: bool,
) -> Option<(StreamAuthOwner, StreamCreateAuth)> {
    let mut owner = match auth {
        Ok(auth) => auth,
        Err(msg) => {
            write_error_code(result, msg, false, input_error_code(auth_is_null));
            return None;
        }
    };
    if let Some(msg) = reject(&owner.0) {
        write_invalid_argument(result, msg, false);
        return None;
    }
    match owner.prepare_auth(mux_headers_callback) {
        Ok(auth) => Some((owner, auth)),
        Err(err) => {
            write_result(result, err);
            None
        }
    }
}

impl StreamCreateAuth {
    pub(crate) fn apply_to_builder(self, builder: StreamBuilder<'_>) -> StreamBuilder<'_> {
        match self {
            StreamCreateAuth::OAuth {
                client_id,
                client_secret,
            } => builder.oauth(client_id, client_secret),
            #[cfg(feature = "pat-auth")]
            StreamCreateAuth::PersonalAccessToken { token } => builder.personal_access_token(token),
            StreamCreateAuth::HeadersProvider { headers_provider } => {
                builder.headers_provider(headers_provider)
            }
            StreamCreateAuth::Federated(FederatedAuth {
                idp_token_supplier,
                client_id,
            }) => builder.federated_auth(idp_token_supplier, client_id),
        }
    }
}

async fn build_stream_from_parts(
    sdk_ref: &databricks_zerobus_ingest_sdk::ZerobusSdk,
    table_name: String,
    descriptor_proto: Option<prost_types::DescriptorProto>,
    auth: StreamCreateAuth,
    options: Option<CStreamConfigurationOptions>,
) -> Result<*mut CZerobusStream, ZerobusError> {
    // Test-only hook: a create for this table name panics inside the guarded
    // future, so a test can prove the completion callback still runs. Keyed to
    // the table name so concurrent tests' creates cannot trigger it.
    #[cfg(test)]
    if table_name == "panic.test.create" {
        panic!("test-injected async create panic");
    }

    let record_type = match options.as_ref() {
        Some(c) => c_record_type(c.record_type)?,
        None => CRecordType::Proto,
    };

    let base = auth.apply_to_builder(sdk_ref.stream_builder().table(table_name));

    let mut builder = match record_type {
        CRecordType::Proto => {
            let desc = descriptor_proto.ok_or_else(|| {
                ZerobusError::InvalidArgument(
                    "Proto descriptor is required for Proto record type".to_string(),
                )
            })?;
            base.compiled_proto(desc)
        }
        CRecordType::Json => base.json(),
    };

    if let Some(c) = options.as_ref() {
        builder = apply_c_stream_options(builder, c)?;
    }

    let stream = builder.build().await?;
    Ok(Arc::into_raw(Arc::new(stream)) as *mut CZerobusStream)
}

/// Runs an async create to completion, catching a panic inside it. See
/// [`catch_task_panic`].
pub(crate) async fn catch_create_panic<T>(
    create: impl std::future::Future<Output = ZerobusResult<T>>,
) -> Result<T, CResult> {
    catch_task_panic(async move { create.await.map_err(CResult::error) }, Err).await
}

pub(crate) fn invoke_create_stream_async_callback<T>(
    callback: extern "C" fn(*mut T, *const CResult, *mut c_void),
    stream: *mut T,
    result: CResult,
    user_data: *mut std::ffi::c_void,
) {
    invoke_owned_async_callback("create_stream", callback, stream, result, user_data);
}

pub(crate) fn invoke_offset_async_callback(
    callback: extern "C" fn(i64, *const CResult, *mut std::ffi::c_void),
    offset: i64,
    result: CResult,
    user_data: *mut std::ffi::c_void,
) {
    let callback_result = result;
    let callback_result_ptr = &callback_result as *const CResult;

    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _scope = FfiCallbackScope::enter();
        callback(offset, callback_result_ptr, user_data)
    }))
    .is_err()
    {
        tracing::error!(
            offset,
            "async offset callback panicked; contained at FFI boundary"
        );
    }

    if !callback_result.error_message.is_null() {
        unsafe {
            let _ = CString::from_raw(callback_result.error_message);
        }
    }
}

pub(crate) fn invoke_bool_async_callback(
    callback: extern "C" fn(bool, *const CResult, *mut std::ffi::c_void),
    value: bool,
    result: CResult,
    user_data: *mut std::ffi::c_void,
) {
    let callback_result = result;
    let callback_result_ptr = &callback_result as *const CResult;

    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _scope = FfiCallbackScope::enter();
        callback(value, callback_result_ptr, user_data)
    }))
    .is_err()
    {
        tracing::error!(
            value,
            "async bool callback panicked; contained at FFI boundary"
        );
    }

    if !callback_result.error_message.is_null() {
        unsafe {
            let _ = CString::from_raw(callback_result.error_message);
        }
    }
}

pub(crate) fn invoke_record_array_async_callback(
    callback: extern "C" fn(CRecordArray, *const CResult, *mut std::ffi::c_void),
    records: CRecordArray,
    result: CResult,
    user_data: *mut std::ffi::c_void,
) {
    let callback_result = result;
    let callback_result_ptr = &callback_result as *const CResult;
    let callback_records = ManuallyDrop::new(records);

    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
        let _scope = FfiCallbackScope::enter();
        callback(
            ptr::read(&*callback_records),
            callback_result_ptr,
            user_data,
        )
    }))
    .is_err();
    if panicked {
        tracing::error!("async record-array callback panicked; contained at FFI boundary");
        zerobus_free_record_array(ManuallyDrop::into_inner(callback_records));
    }

    if !callback_result.error_message.is_null() {
        unsafe {
            let _ = CString::from_raw(callback_result.error_message);
        }
    }
}

/// Fails on a record type the C API cannot represent. Every record is checked before any
/// buffer is handed to C, so the error path leaks nothing.
pub(crate) fn encoded_records_to_c_array(
    records_vec: Vec<EncodedRecord>,
) -> ZerobusResult<CRecordArray> {
    let records = records_vec
        .into_iter()
        .map(|record| match record {
            EncodedRecord::Proto(data) => Ok((false, data)),
            EncodedRecord::Json(json_str) => Ok((true, json_str.into_bytes())),
            #[cfg(feature = "avro")]
            EncodedRecord::Avro(data) => Ok((false, data)),
            _ => Err(ZerobusError::InvalidStateError(
                "unacknowledged records include a record type the C API does not support"
                    .to_string(),
            )),
        })
        .collect::<ZerobusResult<Vec<_>>>()?;
    let len = records.len();

    let c_records: Vec<CRecord> = records
        .into_iter()
        .map(|(is_json, data)| {
            let data_len = data.len();
            let data_ptr = Box::into_raw(data.into_boxed_slice()) as *mut u8;
            CRecord {
                is_json,
                data: data_ptr,
                data_len,
            }
        })
        .collect();

    let records_ptr = Box::into_raw(c_records.into_boxed_slice()) as *mut CRecord;

    Ok(CRecordArray {
        records: records_ptr,
        len,
    })
}

/// Create a stream with OAuth authentication
/// descriptor_proto_bytes: protobuf-encoded DescriptorProto (can be NULL for JSON streams)
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_stream(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    client_id: *const c_char,
    client_secret: *const c_char,
    options: *const CStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CZerobusStream {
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
            let table_name_str = unsafe { required_c_str(table_name)? };
            let client_id_str = unsafe { required_c_str(client_id)? };
            let client_secret_str = unsafe { required_c_str(client_secret)? };

            let descriptor_proto =
                if !descriptor_proto_bytes.is_null() && descriptor_proto_len > 0 {
                    let bytes = unsafe {
                        std::slice::from_raw_parts(descriptor_proto_bytes, descriptor_proto_len)
                    };
                    Some(prost_types::DescriptorProto::decode(bytes).map_err(|e| {
                        CResult::error(ZerobusError::InvalidArgument(e.to_string()))
                    })?)
                } else {
                    None
                };

            let c_opts =
                unsafe { read_stream_configuration_options(options) }.map_err(CResult::error)?;

            build_stream_from_parts(
                &sdk_ref,
                table_name_str,
                descriptor_proto,
                StreamCreateAuth::OAuth {
                    client_id: client_id_str,
                    client_secret: client_secret_str,
                },
                c_opts,
            )
            .await
            .map_err(CResult::error)
        });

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
    })
}

/// Create a stream with OAuth authentication on a background task.
///
/// Returns `true` once the request has been validated and scheduled. The
/// callback is invoked exactly once with either a non-null stream pointer and a
/// success result, or a null stream pointer and a failure result — including
/// when the create task panics, which surfaces as a non-retryable
/// `ZEROBUS_ERROR_PANIC` failure. The SDK
/// handle must be valid during this call; free must not race its start. Free
/// does not cancel pending creates, which may still return a stream. The caller
/// must keep callback `user_data` valid until the callback runs.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_stream_async(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    client_id: *const c_char,
    client_secret: *const c_char,
    options: *const CStreamConfigurationOptions,
    callback: CreateStreamAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };

        let table_name_str = match unsafe { c_str_to_string(table_name) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(table_name.is_null()));
                return false;
            }
        };
        let client_id_str = match unsafe { c_str_to_string(client_id) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(client_id.is_null()));
                return false;
            }
        };
        let client_secret_str = match unsafe { c_str_to_string(client_secret) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(client_secret.is_null()));
                return false;
            }
        };

        let descriptor_proto = if !descriptor_proto_bytes.is_null() && descriptor_proto_len > 0 {
            let bytes =
                unsafe { std::slice::from_raw_parts(descriptor_proto_bytes, descriptor_proto_len) };
            match prost_types::DescriptorProto::decode(bytes) {
                Ok(desc) => Some(desc),
                Err(e) => {
                    write_invalid_argument(result, &e.to_string(), false);
                    return false;
                }
            }
        } else {
            None
        };

        let c_opts = match unsafe { read_stream_configuration_options(options) } {
            Ok(c_opts) => c_opts,
            Err(err) => {
                write_result(result, CResult::error(err));
                return false;
            }
        };

        let callback_user_data = SendPtr::new(user_data);
        // Written before the spawn: the callback can run on a runtime thread
        // before this function returns, and the caller may release `result` in it.
        write_success_result(result);
        RUNTIME.spawn(async move {
            let callback_result = match catch_create_panic(build_stream_from_parts(
                &sdk_ref,
                table_name_str,
                descriptor_proto,
                StreamCreateAuth::OAuth {
                    client_id: client_id_str,
                    client_secret: client_secret_str,
                },
                c_opts,
            ))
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
                Err(callback_result) => callback_result,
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

/// Creates a JSON or protobuf stream using `auth`. For JSON, select JSON in
/// `options` and pass a null descriptor. See `CStreamAuth` for ownership.
/// The SDK handle must be valid during this call; free must not race it.
/// Non-null input pointers must be valid.
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_stream_with_auth(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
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
        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };
        let res = RUNTIME.block_on(async {
            let table_name = unsafe { required_c_str(table_name)? };
            let descriptor =
                if !descriptor_proto_bytes.is_null() && descriptor_proto_len > 0 {
                    let bytes = unsafe {
                        std::slice::from_raw_parts(descriptor_proto_bytes, descriptor_proto_len)
                    };
                    Some(prost_types::DescriptorProto::decode(bytes).map_err(|e| {
                        CResult::error(ZerobusError::InvalidArgument(e.to_string()))
                    })?)
                } else {
                    None
                };
            let options =
                unsafe { read_stream_configuration_options(options) }.map_err(CResult::error)?;
            drop(auth_owner);
            build_stream_from_parts(&sdk_ref, table_name, descriptor, auth, options)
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

/// Schedules stream creation using `auth`. Returns `true` once the request has
/// been validated and scheduled; then calls `callback` exactly once on an
/// internal thread, including when the create task panics, which surfaces as a
/// non-retryable `ZEROBUS_ERROR_PANIC` failure. The SDK handle must be valid
/// during this call; free must not race its start. Free does not cancel
/// pending creates, which may still return a stream. Non-null input pointers
/// must be valid until this call returns. The callback and its user data must
/// remain valid until invoked. See `CStreamAuth` for ownership.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_stream_with_auth_async(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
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
        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let table_name_str = match unsafe { c_str_to_string(table_name) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(table_name.is_null()));
                return false;
            }
        };
        let descriptor = if !descriptor_proto_bytes.is_null() && descriptor_proto_len > 0 {
            let bytes =
                unsafe { std::slice::from_raw_parts(descriptor_proto_bytes, descriptor_proto_len) };
            match prost_types::DescriptorProto::decode(bytes) {
                Ok(desc) => Some(desc),
                Err(e) => {
                    write_invalid_argument(result, &e.to_string(), false);
                    return false;
                }
            }
        } else {
            None
        };
        let options = match unsafe { read_stream_configuration_options(options) } {
            Ok(options) => options,
            Err(err) => {
                write_result(result, CResult::error(err));
                return false;
            }
        };
        drop(auth_owner);
        let callback_user_data = SendPtr::new(callback_user_data);
        // Written before the spawn: the callback can run on a runtime thread
        // before this function returns, and the caller may release `result` in it.
        write_success_result(result);
        RUNTIME.spawn(async move {
            let callback_result = match catch_create_panic(build_stream_from_parts(
                &sdk_ref,
                table_name_str,
                descriptor,
                auth,
                options,
            ))
            .await
            {
                Ok(stream) => {
                    invoke_create_stream_async_callback(
                        callback,
                        stream,
                        CResult::success(),
                        callback_user_data.get(),
                    );
                    return;
                }
                Err(callback_result) => callback_result,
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

/// Create a stream with personal access token (PAT) authentication
/// descriptor_proto_bytes: protobuf-encoded DescriptorProto (can be NULL for JSON streams)
///
/// Private Preview: PAT authentication for Zerobus requires server-side
/// enablement. The PAT must be created with the `zerobus` API scope in the
/// workspace the Zerobus endpoint belongs to. It is sent as a bearer token and
/// cannot be refreshed, so once it expires or is revoked, creating or recovering
/// the stream fails with a non-retryable authentication error
/// (`is_retryable == false`). That failure is immediate: the one-shot
/// credential-refresh retry available to OAuth streams when first-open retries
/// are enabled is skipped, because a PAT cannot be refreshed. The workspace URL
/// is not used for PAT streams; `zerobus_sdk_builder_unity_catalog_url` can
/// be omitted (or NULL passed as `zerobus_sdk_new`'s `unity_catalog_url`). Not
/// available for Arrow
/// Flight streams yet; use `zerobus_sdk_create_arrow_stream` or
/// `zerobus_sdk_create_arrow_stream_with_headers_provider` for those.
///
/// Exported only when the library is built with the `pat-auth` Cargo feature;
/// define `ZEROBUS_PAT_AUTH` before including `zerobus.h` to declare it.
///
/// `token` is copied before this function returns; the caller keeps ownership
/// of it. An empty or whitespace-only token fails with a non-retryable error.
///
/// # Safety
/// `sdk` must be a valid, unfreed SDK handle. `table_name` and `token` must be
/// NUL-terminated UTF-8 strings (null is rejected with an error). When non-null,
/// `descriptor_proto_bytes` must point to `descriptor_proto_len` readable bytes,
/// `options` to a valid `CStreamConfigurationOptions`, and `result` to a
/// writable `CResult` whose `error_message` is NULL (for example
/// `CResult r = { .struct_size = sizeof(CResult) };`).
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[cfg(feature = "pat-auth")]
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_stream_with_pat(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    token: *const c_char,
    options: *const CStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CZerobusStream {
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
            let table_name_str = unsafe { required_c_str(table_name)? };
            let token_str = unsafe { required_c_str(token)? };

            let descriptor_proto =
                if !descriptor_proto_bytes.is_null() && descriptor_proto_len > 0 {
                    let bytes = unsafe {
                        std::slice::from_raw_parts(descriptor_proto_bytes, descriptor_proto_len)
                    };
                    Some(prost_types::DescriptorProto::decode(bytes).map_err(|e| {
                        CResult::error(ZerobusError::InvalidArgument(e.to_string()))
                    })?)
                } else {
                    None
                };

            let c_opts =
                unsafe { read_stream_configuration_options(options) }.map_err(CResult::error)?;

            build_stream_from_parts(
                &sdk_ref,
                table_name_str,
                descriptor_proto,
                StreamCreateAuth::PersonalAccessToken { token: token_str },
                c_opts,
            )
            .await
            .map_err(CResult::error)
        });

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
    })
}

/// Create a stream with personal access token (PAT) authentication on a
/// background task.
///
/// Returns `true` once the request has been validated and scheduled. The
/// callback is invoked exactly once with either a non-null stream pointer and a
/// success result, or a null stream pointer and a failure result — including
/// when the create task panics, which surfaces as a non-retryable
/// `ZEROBUS_ERROR_PANIC` failure. The SDK
/// handle must be valid during this call; free must not race its start. Free
/// does not cancel pending creates, which may still return a stream. The caller
/// must keep callback `user_data` valid until the callback runs.
///
/// Private Preview: PAT authentication for Zerobus requires server-side
/// enablement. The PAT must be created with the `zerobus` API scope in the
/// workspace the Zerobus endpoint belongs to. It is sent as a bearer token and
/// cannot be refreshed, so once it expires or is revoked, creating or recovering
/// the stream fails with a non-retryable authentication error
/// (`is_retryable == false`). That failure is immediate: the one-shot
/// credential-refresh retry available to OAuth streams when first-open retries
/// are enabled is skipped, because a PAT cannot be refreshed. The workspace URL
/// is not used for PAT streams; `zerobus_sdk_builder_unity_catalog_url` can
/// be omitted (or NULL passed as `zerobus_sdk_new`'s `unity_catalog_url`). Not
/// available for Arrow
/// Flight streams yet; use `zerobus_sdk_create_arrow_stream` or
/// `zerobus_sdk_create_arrow_stream_with_headers_provider` for those.
///
/// Exported only when the library is built with the `pat-auth` Cargo feature;
/// define `ZEROBUS_PAT_AUTH` before including `zerobus.h` to declare it.
///
/// `token` is copied before this function returns; the caller keeps ownership
/// of it. An empty or whitespace-only token is reported through the callback as
/// a non-retryable error.
///
/// # Safety
/// `sdk` must be a valid, unfreed SDK handle during this call.
/// `table_name` and `token` must be NUL-terminated UTF-8 strings (null is
/// rejected with an error). When non-null, `descriptor_proto_bytes` must point
/// to `descriptor_proto_len` readable bytes, `options` to a valid
/// `CStreamConfigurationOptions`, and `result` to a writable `CResult` whose
/// `error_message` is NULL (for example
/// `CResult r = { .struct_size = sizeof(CResult) };`). `user_data` is passed to
/// `callback` unchanged; keeping it valid is the caller's responsibility.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[cfg(feature = "pat-auth")]
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_stream_with_pat_async(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    token: *const c_char,
    options: *const CStreamConfigurationOptions,
    callback: CreateStreamAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };

        let table_name_str = match unsafe { c_str_to_string(table_name) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(table_name.is_null()));
                return false;
            }
        };
        let token_str = match unsafe { c_str_to_string(token) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(token.is_null()));
                return false;
            }
        };

        let descriptor_proto = if !descriptor_proto_bytes.is_null() && descriptor_proto_len > 0 {
            let bytes =
                unsafe { std::slice::from_raw_parts(descriptor_proto_bytes, descriptor_proto_len) };
            match prost_types::DescriptorProto::decode(bytes) {
                Ok(desc) => Some(desc),
                Err(e) => {
                    write_invalid_argument(result, &e.to_string(), false);
                    return false;
                }
            }
        } else {
            None
        };

        let c_opts = match unsafe { read_stream_configuration_options(options) } {
            Ok(c_opts) => c_opts,
            Err(err) => {
                write_result(result, CResult::error(err));
                return false;
            }
        };

        let callback_user_data = SendPtr::new(user_data);
        // Before the spawn; see `zerobus_sdk_create_stream_async`.
        write_success_result(result);
        RUNTIME.spawn(async move {
            let callback_result = match catch_create_panic(build_stream_from_parts(
                &sdk_ref,
                table_name_str,
                descriptor_proto,
                StreamCreateAuth::PersonalAccessToken { token: token_str },
                c_opts,
            ))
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
                Err(callback_result) => callback_result,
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

/// Create a stream with a custom headers provider callback
/// This allows you to provide custom authentication headers via a Go/C callback function.
///
/// Ownership: once this function is called, the FFI owns `user_data`. When
/// `free_user_data` is set it is invoked exactly once, on every path, when the
/// last internal reference to the provider drops: after any running callback
/// has returned. The callback runs on a blocking thread that the SDK cannot
/// interrupt, so the free can run after this call returns null or after the
/// stream is freed, possibly on that thread.
///
/// The caller must therefore hand ownership across and never free `user_data`
/// itself, not even when create fails. A null `free_user_data` gives no signal
/// that the last callback has returned: `user_data` and the callback must then
/// stay valid for the life of the process. Prefer setting `free_user_data`.
///
/// `free_user_data` may run on an internal SDK thread, so it must be safe to
/// call from any thread.
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_stream_with_headers_provider(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    headers_callback: HeadersProviderCallback,
    user_data: *mut std::ffi::c_void,
    // Written inline (not via HeadersProviderFreeCallback) so cbindgen emits a
    // nullable C function pointer instead of an opaque struct.
    free_user_data: Option<extern "C" fn(user_data: *mut std::ffi::c_void)>,
    options: *const CStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CZerobusStream {
    if !result_size_valid(result) {
        if let Some(free) = free_user_data {
            free(user_data);
        }
        return ptr::null_mut();
    }
    ffi_guard(result, ptr::null_mut(), move || {
        // INVARIANT: construct the provider Arc *before* any fallible work. It
        // owns `user_data`, so on every error path below its Drop invokes
        // `free_user_data` exactly once. This gives the caller one contract —
        // the FFI always frees `user_data` once create was called (success or
        // failure) — so wrappers must never free it themselves. Moving this
        // after a `?`/early-return would leak on that path; the wrappers rely on
        // free-on-failure and do not compensate. Guarded by
        // `test_create_stream_with_headers_provider_frees_user_data_on_failure`.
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
            let table_name_str = unsafe { required_c_str(table_name)? };

            let descriptor_proto =
                if !descriptor_proto_bytes.is_null() && descriptor_proto_len > 0 {
                    let bytes = unsafe {
                        std::slice::from_raw_parts(descriptor_proto_bytes, descriptor_proto_len)
                    };
                    Some(prost_types::DescriptorProto::decode(bytes).map_err(|e| {
                        CResult::error(ZerobusError::InvalidArgument(e.to_string()))
                    })?)
                } else {
                    None
                };

            let c_opts =
                unsafe { read_stream_configuration_options(options) }.map_err(CResult::error)?;

            build_stream_from_parts(
                &sdk_ref,
                table_name_str,
                descriptor_proto,
                // Pass the pre-built provider (constructed above, before any
                // fallible work) so its Drop still frees `user_data` on every
                // error path in here.
                StreamCreateAuth::HeadersProvider { headers_provider },
                c_opts,
            )
            .await
            .map_err(CResult::error)
        });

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
    })
}

/// Create a stream with a custom headers provider callback on a background task.
///
/// Returns `true` once the request has been validated and scheduled. The
/// callback is invoked exactly once with either a non-null stream pointer and a
/// success result, or a null stream pointer and a failure result — including
/// when the create task panics, which surfaces as a non-retryable
/// `ZEROBUS_ERROR_PANIC` failure. The SDK
/// handle must be valid during this call; free must not race its start. Free
/// does not cancel pending creates, which may still return a stream. The caller
/// must keep `callback_user_data` valid until the callback runs.
///
/// Ownership follows the synchronous `zerobus_sdk_create_stream_with_headers_provider`:
/// once this function is called, the FFI owns `user_data`. When `free_user_data`
/// is set it is invoked exactly once, on every path, when the last internal
/// reference to the provider drops: after any running callback has returned.
/// On a synchronous scheduling failure (this call returns false) it runs before
/// returning. Otherwise it can run after the completion callback reports a
/// failure, or after the stream is freed, possibly on the blocking thread that
/// ran the last callback.
///
/// The caller must therefore hand ownership across and never free `user_data`
/// itself, not even when creation fails. A null `free_user_data` gives no signal
/// that the last callback has returned: `user_data` and the callback must then
/// stay valid for the life of the process. Prefer setting `free_user_data`.
///
/// `free_user_data` may run on an internal SDK thread, so it must be safe to
/// call from any thread.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_stream_with_headers_provider_async(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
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
    if !result_size_valid(result) {
        if let Some(free) = free_user_data {
            free(user_data);
        }
        return false;
    }
    ffi_guard(result, false, move || {
        // INVARIANT: construct the provider Arc *before* any fallible work (as the
        // synchronous path does). It owns `user_data`, so its Drop invokes
        // `free_user_data` exactly once on every path — including the synchronous
        // early-returns below (the local drops here) and the asynchronous failure
        // in the spawned task. Wrappers rely on free-on-every-path and never free
        // `user_data` themselves.
        let headers_provider: Arc<dyn HeadersProvider> = Arc::new(CallbackHeadersProvider::new(
            headers_callback,
            user_data,
            free_user_data,
        ));

        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };

        let table_name_str = match unsafe { c_str_to_string(table_name) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(table_name.is_null()));
                return false;
            }
        };

        let descriptor_proto = if !descriptor_proto_bytes.is_null() && descriptor_proto_len > 0 {
            let bytes =
                unsafe { std::slice::from_raw_parts(descriptor_proto_bytes, descriptor_proto_len) };
            match prost_types::DescriptorProto::decode(bytes) {
                Ok(desc) => Some(desc),
                Err(e) => {
                    write_invalid_argument(result, &e.to_string(), false);
                    return false;
                }
            }
        } else {
            None
        };

        let c_opts = match unsafe { read_stream_configuration_options(options) } {
            Ok(c_opts) => c_opts,
            Err(err) => {
                write_result(result, CResult::error(err));
                return false;
            }
        };

        let callback_user_data = SendPtr::new(callback_user_data);
        // Before the spawn; see `zerobus_sdk_create_stream_async`.
        write_success_result(result);
        RUNTIME.spawn(async move {
            let callback_result = match catch_create_panic(build_stream_from_parts(
                &sdk_ref,
                table_name_str,
                descriptor_proto,
                StreamCreateAuth::HeadersProvider { headers_provider },
                c_opts,
            ))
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
                Err(callback_result) => callback_result,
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

/// Create a stream authenticated by external-IdP token federation (for example
/// Microsoft Entra ID).
///
/// The SDK calls `idp_token_callback` for the current IdP token, exchanges it
/// for a Zerobus-scoped Databricks token (RFC 8693 token exchange), caches the
/// exchanged token, and refreshes it before it expires. The callback runs only
/// when a token must be minted or refreshed, never per request. A federation
/// policy must already be configured in Databricks.
///
/// - `client_id`: the Databricks service principal for workload identity
///   federation, or null for account-level federation.
/// - `cache_identity`: a stable, non-empty id for one logical federated
///   identity. For account-level federation, streams on the same SDK that
///   write the same table with the same id share one exchanged token, and two
///   ids never share one. Workload identity federation caches by `client_id`
///   instead. Never derive it from a pointer, which can be reused.
///
/// Ownership: once this function is called the FFI owns `user_data` and invokes
/// `free_user_data` exactly once on every path, never while an
/// `idp_token_callback` is running:
/// - on success, once the stream is freed and its internal tasks have finished;
/// - on failure, when the last internal reference drops. For an invalid
///   argument that is before this call returns. For a failure while the stream
///   starts (for example the callback's error, or a failed connection) it can be
///   just after this call returns, on an internal SDK thread.
///
/// The caller must never free `user_data` itself, not even when create fails.
/// `free_user_data` may run on an internal SDK thread.
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_stream_with_federated_token(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    descriptor_proto_bytes: *const u8,
    descriptor_proto_len: usize,
    idp_token_callback: IdpTokenSupplierCallback,
    user_data: *mut std::ffi::c_void,
    // Written inline so cbindgen emits a nullable C function pointer.
    free_user_data: Option<extern "C" fn(user_data: *mut std::ffi::c_void)>,
    client_id: *const c_char,
    cache_identity: *const c_char,
    options: *const CStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CZerobusStream {
    if !result_size_valid(result) {
        if let Some(free) = free_user_data {
            free(user_data);
        }
        return ptr::null_mut();
    }
    ffi_guard(result, ptr::null_mut(), move || {
        // INVARIANT: take ownership of `user_data` *before* any fallible work, so
        // that the supplier's Drop frees it exactly once on every error path below.
        let owner = CallbackIdpTokenSupplier::new(idp_token_callback, user_data, free_user_data);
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
            let auth = unsafe { federated_auth(owner, client_id, cache_identity) }
                .map_err(|err| CResult::input_error(err, cache_identity.is_null()))?;

            let table_name_str = unsafe { required_c_str(table_name)? };

            let descriptor_proto =
                if !descriptor_proto_bytes.is_null() && descriptor_proto_len > 0 {
                    let bytes = unsafe {
                        std::slice::from_raw_parts(descriptor_proto_bytes, descriptor_proto_len)
                    };
                    Some(prost_types::DescriptorProto::decode(bytes).map_err(|e| {
                        CResult::error(ZerobusError::InvalidArgument(e.to_string()))
                    })?)
                } else {
                    None
                };

            let c_opts =
                unsafe { read_stream_configuration_options(options) }.map_err(CResult::error)?;

            build_stream_from_parts(
                &sdk_ref,
                table_name_str,
                descriptor_proto,
                StreamCreateAuth::Federated(auth),
                c_opts,
            )
            .await
            .map_err(CResult::error)
        });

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
    })
}

/// Recreate a stream from an existing stream
/// This is used for recovery scenarios where the stream needs to be re-established
///
/// Once this call has taken its stream reference, `zerobus_stream_free` drops
/// only the caller's reference and this call finishes normally. The caller must
/// not free the handle while this call is starting.
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[no_mangle]
pub extern "C" fn zerobus_sdk_recreate_stream(
    sdk: *mut CZerobusSdk,
    stream: *mut CZerobusStream,
    result: *mut CResult,
) -> *mut CZerobusStream {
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

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return ptr::null_mut();
        }
        // The new stream shares the old stream's ack callback, so it needs a
        // handle on the same gate. Take it before the stream reference: once
        // that is taken, the caller may free the old stream, and its free must
        // not release the last gate handle first. It is given back if the
        // recreate fails or panics.
        let gate_handle =
            RecreateGateHandle::acquire(unsafe { &*(stream as *const ZerobusStream) });
        let stream_arc = unsafe { clone_stream_arc(stream) };
        let res = RUNTIME.block_on(async {
            let new_stream = sdk_ref.recreate_stream(stream_arc.as_ref()).await?;
            let arc = Arc::new(new_stream);
            Ok::<*mut CZerobusStream, ZerobusError>(Arc::into_raw(arc) as *mut CZerobusStream)
        });
        if res.is_ok() {
            gate_handle.keep();
        } else {
            drop(gate_handle);
        }

        match res {
            Ok(stream_ptr) => {
                write_success_result(result);
                stream_ptr
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                ptr::null_mut()
            }
        }
    })
}

/// Recreate a stream from an existing stream on a background task.
/// The callback is invoked exactly once — including when the recreate task
/// panics, which surfaces as a non-retryable `ZEROBUS_ERROR_PANIC` failure.
/// The SDK handle must be valid during this call; free must not race its start.
/// Free does not cancel pending creates, which may still return a stream. The
/// caller must keep callback `user_data` valid until the callback runs.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_sdk_recreate_stream_async(
    sdk: *mut CZerobusSdk,
    stream: *mut CZerobusStream,
    callback: CreateStreamAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }

        // The new stream shares the old stream's ack callback, so it needs a
        // handle on the same gate. Take it before the stream reference: once
        // that is taken, the caller may free the old stream before the
        // recreate completes, and its free must not release the last gate
        // handle first. It is given back if the recreate fails or the task
        // panics.
        let gate_handle =
            RecreateGateHandle::acquire(unsafe { &*(stream as *const ZerobusStream) });
        let stream_arc = unsafe { clone_stream_arc(stream) };
        let callback_user_data = SendPtr::new(user_data);
        // Before the spawn; see `zerobus_sdk_create_stream_async`.
        write_success_result(result);
        RUNTIME.spawn(async move {
            let callback_result =
                match catch_create_panic(sdk_ref.recreate_stream(stream_arc.as_ref())).await {
                    Ok(new_stream) => {
                        gate_handle.keep();
                        let stream_ptr = Arc::into_raw(Arc::new(new_stream)) as *mut CZerobusStream;
                        invoke_create_stream_async_callback(
                            callback,
                            stream_ptr,
                            CResult::success(),
                            callback_user_data.get(),
                        );
                        return;
                    }
                    Err(callback_result) => callback_result,
                };

            // The recreate failed, so give back the handle taken for the new
            // stream before the completion callback. If the old stream was
            // freed meanwhile, this is the last handle: it closes the gate and
            // waits for a running callback.
            drop(gate_handle);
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

/// Frees a stream instance.
///
/// Recreated streams share the original acknowledgment callback. Once every
/// pending recreate completes and the last handle sharing the callback is freed,
/// no new acknowledgment callback can start, even if an async close still holds
/// the stream. Keep `ack_user_data` alive until then. The final release waits for
/// callbacks on other threads. If the final release happens inside an acknowledgment
/// callback for any of the shared handles, keep `ack_user_data` alive until
/// that callback returns.
///
/// Never race free with the start of a call. You may free the handle once
/// an async call, including async close, returns. Keep the completion callback
/// and its data alive until it returns. A freed handle can't read or replay
/// unacknowledged records, so keep it until close reports if a close may fail.
///
/// Neither freeing the handle nor receiving the close result means it is safe
/// to release authentication `user_data`. A reconnect during flush can call the
/// headers provider or IdP token callback, and a slow callback can outlast the
/// supervisor shutdown timeout. For owned data, supply `free_user_data` so the
/// SDK releases it when it drops the last provider or token supplier reference.
/// Without this hook, keep the data valid until you can independently guarantee
/// that no authentication callback is running or can start.
#[no_mangle]
pub extern "C" fn zerobus_stream_free(stream: *mut CZerobusStream) {
    ffi_guard(ptr::null_mut(), (), move || {
        if !stream.is_null() {
            unsafe {
                // Reconstruct and drop the caller's Arc. In-flight operations and
                // nowait tasks that hold a clone keep the stream alive.
                let stream = Arc::from_raw(stream as *const ZerobusStream);
                // Release the ack gate before the drop, because the stream's
                // Drop aborts the callback task but does not wait for a running
                // callback. The last release closes the gate.
                if let Some(gate) = stream_ack_gate(&stream) {
                    gate.release_handle_blocking();
                }
                drop(stream);
            }
        }
    })
}

/// Ingest a record (protobuf encoded)
/// Returns the offset directly
/// Returns -1 on error
///
/// Once this call has taken its stream reference, `zerobus_stream_free` drops
/// only the caller's reference and this call finishes normally. The caller must
/// not free the handle while this call is starting.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_proto_record(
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

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return -1;
        }
        let stream_arc = unsafe { clone_stream_arc(stream) };

        let data_slice = unsafe { std::slice::from_raw_parts(data, data_len) };
        let data_vec = data_slice.to_vec();

        // Queue the record and get the offset directly
        let offset_res = RUNTIME.block_on(async {
            let payload = EncodedRecord::Proto(data_vec);
            stream_arc.ingest_record_offset(payload).await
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

/// Ingest a protobuf record on a background task and report the assigned offset via callback.
///
/// Sequential async ingest and flush calls on one stream are admitted in submission
/// order: a call is ordered after every such call on the same stream that returned
/// before it started, on any thread. Callbacks may run in a different order. The
/// callback offset means the record is queued, not durable; flush or wait for its
/// acknowledgment.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_proto_record_async(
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
                        .ingest_record_offset(EncodedRecord::Proto(data_vec))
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

/// Ingest a JSON record
/// Returns the offset directly
/// Returns -1 on error
///
/// Once this call has taken its stream reference, `zerobus_stream_free` drops
/// only the caller's reference and this call finishes normally. The caller must
/// not free the handle while this call is starting.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_json_record(
    stream: *mut CZerobusStream,
    json_data: *const c_char,
    result: *mut CResult,
) -> i64 {
    ffi_guard(result, -1, move || {
        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return -1;
        }
        let stream_arc = unsafe { clone_stream_arc(stream) };

        let json_str = match unsafe { c_str_to_string(json_data) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(json_data.is_null()));
                return -1;
            }
        };

        // Queue the record and get the offset directly
        let offset_res = RUNTIME.block_on(async {
            let payload = EncodedRecord::Json(json_str);
            stream_arc.ingest_record_offset(payload).await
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

/// Ingest a JSON record on a background task and report the assigned offset via callback.
///
/// Sequential async ingest and flush calls on one stream are admitted in submission
/// order: a call is ordered after every such call on the same stream that returned
/// before it started, on any thread. Callbacks may run in a different order. The
/// callback offset means the record is queued, not durable; flush or wait for its
/// acknowledgment.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_json_record_async(
    stream: *mut CZerobusStream,
    json_data: *const c_char,
    callback: OffsetAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }

        let json_str = match unsafe { c_str_to_string(json_data) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(json_data.is_null()));
                return false;
            }
        };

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
                        .ingest_record_offset(EncodedRecord::Json(json_str))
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

/// Ingest a batch of protobuf records
/// Returns the logical offset of the batch submission, or -1 on error.
/// The core assigns one offset to the entire batch, not one per record.
/// Returns -2 if batch is empty
///
/// Once this call has taken its stream reference, `zerobus_stream_free` drops
/// only the caller's reference and this call finishes normally. The caller must
/// not free the handle while this call is starting.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_proto_records(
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

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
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
                records_vec.into_iter().map(EncodedRecord::Proto).collect();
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
                write_result(result, CResult::error(err));
                -1
            }
        }
    })
}

/// Ingest a batch of protobuf records on a background task and report the batch
/// submission offset via callback.
///
/// Sequential async ingest and flush calls on one stream are admitted in submission
/// order: a call is ordered after every such call on the same stream that returned
/// before it started, on any thread. Callbacks may run in a different order. The
/// callback offset means the batch is queued, not durable; flush or wait for its
/// acknowledgment.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_proto_records_async(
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
        let ticket = grpc_admission_ticket(&stream_arc);
        let panic_user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            catch_task_panic(
                async {
                    let payloads: Vec<EncodedRecord> =
                        records_vec.into_iter().map(EncodedRecord::Proto).collect();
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

/// Ingest a batch of JSON records
/// Returns the logical offset of the batch submission, or -1 on error.
/// The core assigns one offset to the entire batch, not one per record.
/// Returns -2 if batch is empty
///
/// Once this call has taken its stream reference, `zerobus_stream_free` drops
/// only the caller's reference and this call finishes normally. The caller must
/// not free the handle while this call is starting.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_json_records(
    stream: *mut CZerobusStream,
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

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return -1;
        }
        let stream_arc = unsafe { clone_stream_arc(stream) };

        // Convert array of C strings to Vec<String>
        let json_vec: Result<Vec<String>, _> = unsafe {
            let json_slice = std::slice::from_raw_parts(json_records, num_records);
            json_slice
                .iter()
                .map(|ptr| c_str_to_string(*ptr).map_err(|e| (e, ptr.is_null())))
                .collect()
        };

        let json_vec = match json_vec {
            Ok(v) => v,
            Err((e, is_null)) => {
                write_error_code(result, e, false, input_error_code(is_null));
                return -1;
            }
        };

        // Queue the records and get the offset
        let offset_res = RUNTIME.block_on(async {
            let payloads: Vec<EncodedRecord> =
                json_vec.into_iter().map(EncodedRecord::Json).collect();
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
                write_result(result, CResult::error(err));
                -1
            }
        }
    })
}

/// Ingest a batch of JSON records on a background task and report the batch
/// submission offset via callback.
///
/// Sequential async ingest and flush calls on one stream are admitted in submission
/// order: a call is ordered after every such call on the same stream that returned
/// before it started, on any thread. Callbacks may run in a different order. The
/// callback offset means the batch is queued, not durable; flush or wait for its
/// acknowledgment.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_json_records_async(
    stream: *mut CZerobusStream,
    json_records: *const *const c_char,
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

        if json_records.is_null() {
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

        let json_vec: Result<Vec<String>, _> = unsafe {
            let json_slice = std::slice::from_raw_parts(json_records, num_records);
            json_slice
                .iter()
                .map(|ptr| c_str_to_string(*ptr).map_err(|e| (e, ptr.is_null())))
                .collect()
        };
        let json_vec = match json_vec {
            Ok(v) => v,
            Err((e, is_null)) => {
                write_error_code(result, e, false, input_error_code(is_null));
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
                        json_vec.into_iter().map(EncodedRecord::Json).collect();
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

/// Clones a valid SDK handle without consuming the caller's reference.
///
/// # Safety
/// `sdk` must not be null or freed, and free must not race this call.
pub(crate) unsafe fn clone_sdk_arc(sdk: *mut CZerobusSdk) -> Arc<ZerobusSdk> {
    Arc::increment_strong_count(sdk as *const ZerobusSdk);
    Arc::from_raw(sdk as *const ZerobusSdk)
}

/// Clones the `Arc<ZerobusStream>` from a raw `CZerobusStream` pointer without
/// consuming the pointer. The caller retains ownership of the original pointer;
/// the returned `Arc` will keep the stream alive until it is dropped.
///
/// # Safety
/// `stream` must be a non-null pointer produced by one of the
/// `zerobus_sdk_create_stream*` functions and must not have been freed.
pub(crate) unsafe fn clone_stream_arc(stream: *mut CZerobusStream) -> Arc<ZerobusStream> {
    Arc::increment_strong_count(stream as *const ZerobusStream);
    Arc::from_raw(stream as *const ZerobusStream)
}

/// Ingest a protobuf record without waiting for the record to be queued (fire-and-forget).
///
/// Spawns a background task to queue the record and returns immediately.
/// The result only reflects argument validation errors; ingestion errors are silently ignored.
///
/// # Safety
/// Keep the handle valid until this call returns. The task retains its own
/// stream reference. Close can miss writes that have yet to enter the queue.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_proto_record_nowait(
    stream: *mut CZerobusStream,
    data: *const u8,
    data_len: usize,
    result: *mut CResult,
) {
    ffi_guard(result, (), move || {
        if data.is_null() {
            write_error_code(
                result,
                "Invalid data pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return;
        }

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return;
        }

        let data_slice = unsafe { std::slice::from_raw_parts(data, data_len) };
        let data_vec = data_slice.to_vec();
        let stream_arc = unsafe { clone_stream_arc(stream) };

        write_success_result(result);
        RUNTIME.spawn(async move {
            let payload = EncodedRecord::Proto(data_vec);
            let _ = stream_arc.ingest_record_offset(payload).await;
        });
    })
}

/// Ingest a JSON record without waiting for the record to be queued (fire-and-forget).
///
/// Spawns a background task to queue the record and returns immediately.
/// The result only reflects argument validation errors; ingestion errors are silently ignored.
///
/// # Safety
/// Keep the handle valid until this call returns. The task retains its own
/// stream reference. Close can miss writes that have yet to enter the queue.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_json_record_nowait(
    stream: *mut CZerobusStream,
    json_data: *const c_char,
    result: *mut CResult,
) {
    ffi_guard(result, (), move || {
        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return;
        }

        let json_str = match unsafe { c_str_to_string(json_data) } {
            Ok(s) => s,
            Err(e) => {
                write_error_code(result, e, false, input_error_code(json_data.is_null()));
                return;
            }
        };

        let stream_arc = unsafe { clone_stream_arc(stream) };

        write_success_result(result);
        RUNTIME.spawn(async move {
            let payload = EncodedRecord::Json(json_str);
            let _ = stream_arc.ingest_record_offset(payload).await;
        });
    })
}

/// Ingest a batch of protobuf records without waiting (fire-and-forget).
///
/// Copies all record data before spawning the background task, so the caller's
/// memory is safe to release immediately after this function returns.
///
/// # Safety
/// Keep the handle valid until this call returns. The task retains its own
/// stream reference. Close can miss writes that have yet to enter the queue.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_proto_records_nowait(
    stream: *mut CZerobusStream,
    records: *const *const u8,
    record_lens: *const usize,
    num_records: usize,
    result: *mut CResult,
) {
    ffi_guard(result, (), move || {
        if records.is_null() || record_lens.is_null() {
            write_error_code(
                result,
                "Invalid records pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return;
        }

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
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

        write_success_result(result);
        RUNTIME.spawn(async move {
            let payloads: Vec<EncodedRecord> =
                records_vec.into_iter().map(EncodedRecord::Proto).collect();
            let _ = stream_arc.ingest_records_offset(payloads).await;
        });
    })
}

/// Ingest a batch of JSON records without waiting (fire-and-forget).
///
/// Copies all strings before spawning the background task, so the caller's
/// memory is safe to release immediately after this function returns.
///
/// # Safety
/// Keep the handle valid until this call returns. The task retains its own
/// stream reference. Close can miss writes that have yet to enter the queue.
#[no_mangle]
pub extern "C" fn zerobus_stream_ingest_json_records_nowait(
    stream: *mut CZerobusStream,
    json_records: *const *const c_char,
    num_records: usize,
    result: *mut CResult,
) {
    ffi_guard(result, (), move || {
        if json_records.is_null() {
            write_error_code(
                result,
                "Invalid records pointer",
                false,
                ZEROBUS_ERROR_INVALID_POINTER,
            );
            return;
        }

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return;
        }

        if num_records == 0 {
            write_success_result(result);
            return;
        }

        let json_vec: Result<Vec<String>, _> = unsafe {
            let json_slice = std::slice::from_raw_parts(json_records, num_records);
            json_slice
                .iter()
                .map(|ptr| c_str_to_string(*ptr).map_err(|e| (e, ptr.is_null())))
                .collect()
        };

        let json_vec = match json_vec {
            Ok(v) => v,
            Err((e, is_null)) => {
                write_error_code(result, e, false, input_error_code(is_null));
                return;
            }
        };

        let stream_arc = unsafe { clone_stream_arc(stream) };

        write_success_result(result);
        RUNTIME.spawn(async move {
            let payloads: Vec<EncodedRecord> =
                json_vec.into_iter().map(EncodedRecord::Json).collect();
            let _ = stream_arc.ingest_records_offset(payloads).await;
        });
    })
}

/// Wait for a specific offset to be acknowledged by the server
///
/// Once this call has taken its stream reference, `zerobus_stream_free` drops
/// only the caller's reference and this call finishes normally. The caller must
/// not free the handle while this call is starting.
#[no_mangle]
pub extern "C" fn zerobus_stream_wait_for_offset(
    stream: *mut CZerobusStream,
    offset: i64,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }
        let stream_arc = unsafe { clone_stream_arc(stream) };

        let res = RUNTIME.block_on(async { stream_arc.wait_for_offset(offset).await });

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

/// Wait for an offset on a background task and report completion via callback.
///
/// The wait takes no turn: it waits only for the acknowledgment, within its own
/// `flush_timeout_ms`, so an acknowledged offset succeeds at once.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_stream_wait_for_offset_async(
    stream: *mut CZerobusStream,
    offset: i64,
    callback: BoolAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }

        let stream_arc = unsafe { clone_stream_arc(stream) };
        let callback_user_data = SendPtr::new(user_data);
        let panic_user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            catch_task_panic(
                async {
                    match stream_arc.wait_for_offset(offset).await {
                        Ok(()) => invoke_bool_async_callback(
                            callback,
                            true,
                            CResult::success(),
                            callback_user_data.get(),
                        ),
                        Err(err) => invoke_bool_async_callback(
                            callback,
                            false,
                            CResult::error(err),
                            callback_user_data.get(),
                        ),
                    }
                },
                |panic_result| {
                    invoke_bool_async_callback(callback, false, panic_result, panic_user_data.get())
                },
            )
            .await
        });
        true
    })
}

/// Flush all pending records. Not ordered with async calls: wait for their callbacks
/// first.
///
/// Once this call has taken its stream reference, `zerobus_stream_free` drops
/// only the caller's reference and this call finishes normally. The caller must
/// not free the handle while this call is starting.
#[no_mangle]
pub extern "C" fn zerobus_stream_flush(stream: *mut CZerobusStream, result: *mut CResult) -> bool {
    ffi_guard(result, false, move || {
        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }
        let stream_arc = unsafe { clone_stream_arc(stream) };

        let res = RUNTIME.block_on(async { stream_arc.flush().await });

        match res {
            Ok(_) => {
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

/// Flush all pending records on a background task and report completion via callback.
///
/// Sequential async ingest and flush calls are admitted in submission order (see
/// `zerobus_stream_ingest_proto_record_async`). The flush covers every earlier async
/// ingest that succeeded, even if its callback has not run. The wait for those ingests
/// and the acknowledgment wait share one `flush_timeout_ms` budget, counted from this
/// call. If the budget runs out before the flush gets its turn, the flush covers nothing
/// and fails with the flush timeout (`ZEROBUS_ERROR_STREAM_CLOSED`, retryable), or with
/// the stream's own error if the stream has failed. Synchronous calls are not ordered
/// with async calls.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_stream_flush_async(
    stream: *mut CZerobusStream,
    callback: BoolAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }

        let stream_arc = unsafe { clone_stream_arc(stream) };
        let ticket = grpc_admission_ticket_timed(&stream_arc);
        let callback_user_data = SendPtr::new(user_data);
        let panic_user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            catch_task_panic(
                async {
                    match flush_grpc_stream_ordered(&stream_arc, ticket).await {
                        Ok(_) => invoke_bool_async_callback(
                            callback,
                            true,
                            CResult::success(),
                            callback_user_data.get(),
                        ),
                        Err(err) => invoke_bool_async_callback(
                            callback,
                            false,
                            CResult::error(err),
                            callback_user_data.get(),
                        ),
                    }
                },
                |panic_result| {
                    invoke_bool_async_callback(callback, false, panic_result, panic_user_data.get())
                },
            )
            .await
        });
        true
    })
}

/// Get unacknowledged records from a closed stream
/// Returns a CRecordArray that must be freed with zerobus_free_record_array
///
/// Once this call has taken its stream reference, `zerobus_stream_free` drops
/// only the caller's reference and this call finishes normally. The caller must
/// not free the handle while this call is starting.
#[no_mangle]
pub extern "C" fn zerobus_stream_get_unacked_records(
    stream: *mut CZerobusStream,
    result: *mut CResult,
) -> CRecordArray {
    let empty = CRecordArray {
        records: ptr::null_mut(),
        len: 0,
    };
    ffi_guard(result, empty, move || {
        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return CRecordArray {
                records: ptr::null_mut(),
                len: 0,
            };
        }
        let stream_arc = unsafe { clone_stream_arc(stream) };

        let records_res = RUNTIME
            .block_on(async { stream_arc.get_unacked_records().await })
            .and_then(|records_iter| encoded_records_to_c_array(records_iter.collect()));

        match records_res {
            Ok(records) => {
                write_success_result(result);
                records
            }
            Err(err) => {
                write_result(result, CResult::error(err));
                CRecordArray {
                    records: ptr::null_mut(),
                    len: 0,
                }
            }
        }
    })
}

/// Get unacknowledged records from a closed stream on a background task.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_stream_get_unacked_records_async(
    stream: *mut CZerobusStream,
    callback: RecordArrayAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }

        let stream_arc = unsafe { clone_stream_arc(stream) };
        let callback_user_data = SendPtr::new(user_data);
        let panic_user_data = SendPtr::new(user_data);
        write_success_result(result);
        RUNTIME.spawn(async move {
            catch_task_panic(
                async {
                    match stream_arc
                        .get_unacked_records()
                        .await
                        .and_then(|records_iter| encoded_records_to_c_array(records_iter.collect()))
                    {
                        Ok(records) => invoke_record_array_async_callback(
                            callback,
                            records,
                            CResult::success(),
                            callback_user_data.get(),
                        ),
                        Err(err) => invoke_record_array_async_callback(
                            callback,
                            CRecordArray {
                                records: ptr::null_mut(),
                                len: 0,
                            },
                            CResult::error(err),
                            callback_user_data.get(),
                        ),
                    }
                },
                |panic_result| {
                    invoke_record_array_async_callback(
                        callback,
                        CRecordArray {
                            records: ptr::null_mut(),
                            len: 0,
                        },
                        panic_result,
                        panic_user_data.get(),
                    )
                },
            )
            .await
        });
        true
    })
}

/// Free a CRecordArray returned by zerobus_stream_get_unacked_records
#[no_mangle]
pub extern "C" fn zerobus_free_record_array(array: CRecordArray) {
    ffi_guard(ptr::null_mut(), (), move || {
        if array.records.is_null() || array.len == 0 {
            return;
        }

        unsafe {
            let records_vec = Vec::from_raw_parts(array.records, array.len, array.len);
            for record in records_vec {
                if !record.data.is_null() && record.data_len > 0 {
                    let _ = Vec::from_raw_parts(record.data, record.data_len, record.data_len);
                }
            }
        }
    })
}

/// Close the stream gracefully
///
/// Stop submitting writes and wait for blocking ingests to return and async
/// ingest callbacks to report their results before closing. Close can miss
/// `_nowait` writes that have yet to enter the queue. A wait or flush that runs
/// during close can fail even if close later acknowledges its records; use the
/// close result instead. Overlapping closes share the flush result. A close
/// submitted after teardown succeeds without flushing again, even if the earlier
/// completion callback is still running.
///
/// When closing an open stream, close attempts to drain acknowledgment callbacks
/// after supervisor shutdown. It waits up to `callback_max_wait_time_ms`, or
/// indefinitely when `has_callback_max_wait_time_ms` is false. On timeout it
/// aborts the callback task without joining it and returns the flush result.
/// A close on an already-terminal stream skips the callback drain even with an
/// unlimited wait. A synchronous callback can therefore outlive close on timeout
/// or terminal failure.
///
/// See `zerobus_stream_free` for the lifetimes of `ack_user_data` and
/// authentication `user_data`.
/// To close from an acknowledgment callback, schedule `zerobus_stream_close_async`
/// and return from the callback before waiting for close to complete, regardless
/// of the drain timeout.
///
/// Keep the handle valid while this call starts. Wait for close to finish
/// before reading unacknowledged records or recreating the stream.
#[no_mangle]
pub extern "C" fn zerobus_stream_close(stream: *mut CZerobusStream, result: *mut CResult) -> bool {
    ffi_guard(result, false, move || {
        let stream_ref = match validate_stream_ptr(stream) {
            Ok(()) => unsafe { clone_stream_arc(stream) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };

        let res = RUNTIME.block_on(close_stream(stream_ref));

        match res {
            Ok(_) => {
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

/// Close the stream gracefully on a background task.
///
/// Follow the same write ordering rules as `zerobus_stream_close`. Return
/// from acknowledgment callbacks before waiting for close to complete. Once
/// scheduled, the task owns a stream reference, so callers may free the
/// handle after this call returns. Keep the close completion callback and its
/// user data valid until that callback returns. Freeing the handle can suppress
/// pending acknowledgment callbacks. Wait for the close callback before reading
/// unacknowledged records or recreating the stream. To read or replay them after
/// a failed close, keep the handle until the close callback reports.
///
/// A reconnect during flush can invoke the headers provider or IdP token
/// callback. It can still be running after both handle release and close
/// completion. Supply `free_user_data` for owned authentication `user_data`
/// or ensure its lifetime independently as described in `zerobus_stream_free`.
///
/// Close takes no turn, so it is not ordered with earlier async calls. Wait for their
/// callbacks first. A wait or flush that runs during close can fail even if close
/// later acknowledges its records; use the close result instead.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_stream_close_async(
    stream: *mut CZerobusStream,
    callback: BoolAsyncCallback,
    user_data: *mut std::ffi::c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        if let Err(msg) = validate_stream_ptr(stream) {
            write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }

        // SAFETY: the caller owns a live handle until this function returns.
        let stream = unsafe { clone_stream_arc(stream) };
        let callback_user_data = SendPtr::new(user_data);
        let panic_user_data = SendPtr::new(user_data);
        write_success_result(result);
        // Capture completion before spawning so a delayed task sees an overlapping close's result.
        let close = close_stream(Arc::clone(&stream));
        RUNTIME.spawn(async move {
            catch_task_panic(
                async {
                    let outcome = close.await;
                    let success = outcome.is_ok();
                    let callback_result =
                        outcome.map_or_else(CResult::error, |_| CResult::success());
                    invoke_bool_async_callback(
                        callback,
                        success,
                        callback_result,
                        callback_user_data.get(),
                    );
                },
                |panic_result| {
                    invoke_bool_async_callback(callback, false, panic_result, panic_user_data.get())
                },
            )
            .await;
            drop(stream); // Keep the stream and its headers provider alive through the callback.
        });
        true
    })
}

/// Returns whether the stream has been closed.
#[no_mangle]
pub extern "C" fn zerobus_stream_is_closed(stream: *mut CZerobusStream) -> bool {
    // No CResult out-param; on a caught panic return `true` (treat as closed),
    // matching the answer for an invalid handle.
    ffi_guard(ptr::null_mut(), true, move || {
        if validate_stream_ptr(stream).is_err() {
            return true;
        }
        let stream_arc = unsafe { clone_stream_arc(stream) };
        stream_arc.is_closed()
    })
}

/// (Beta) Writes a snapshot of stream counters to `out`.
///
/// Zero-initialize `out` and set `out->struct_size = sizeof(CStreamStats)`.
/// `out` must point to at least that many writable bytes. Each call takes a new
/// snapshot without consuming data. A non-NULL `last_error_message` is owned by
/// the caller; free it with `zerobus_free_error_message` before reusing `out`.
/// Interior NUL bytes in the message are replaced with U+FFFD.
///
/// Works after close and until free. Safe to call from any thread, including
/// during ingest and close, but not while free runs on this handle.
///
/// Returns false with non-retryable `ZEROBUS_ERROR_INVALID_POINTER` if `stream`
/// or `out` is NULL, or `ZEROBUS_ERROR_INVALID_ARGUMENT` if `struct_size` is
/// below the end of `reserved0` (80 bytes on 64-bit targets) or above 4096
/// bytes. On failure `out` is unchanged.
///
/// On success, bytes of `out` beyond `sizeof(CStreamStats)`, up to `struct_size`,
/// are set to zero.
#[no_mangle]
pub extern "C" fn zerobus_stream_get_stats(
    stream: *mut CZerobusStream,
    out: *mut CStreamStats,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        if let Err(message) = validate_stream_ptr(stream) {
            write_error_code(result, message, false, ZEROBUS_ERROR_INVALID_POINTER);
            return false;
        }
        let stream = unsafe { clone_stream_arc(stream) };
        write_stream_stats(out, result, || stream.stats())
    })
}

/// Free error message string
#[no_mangle]
pub extern "C" fn zerobus_free_error_message(message: *mut c_char) {
    ffi_guard(ptr::null_mut(), (), move || {
        if !message.is_null() {
            unsafe {
                let _ = CString::from_raw(message);
            }
        }
    })
}

/// Fills `out` with the default stream configuration options.
///
/// Zero-initialize the struct (`= {0}`) and set `out->struct_size =
/// sizeof(CStreamConfigurationOptions)` first. `out` must point to at least
/// `out->struct_size` writable bytes. Writes only those bytes, zeroes any part
/// this library does not know, and leaves `struct_size` as set. Returns false
/// and writes nothing when `out` is NULL or `struct_size` is smaller than the
/// end of `ack_user_data` (128 bytes on 64-bit targets) or above 4096 bytes.
/// Safe to call from any thread.
// Not wrapped in `ffi_guard`: copies constants into the caller's struct and
// cannot panic.
#[no_mangle]
pub extern "C" fn zerobus_get_default_config(out: *mut CStreamConfigurationOptions) -> bool {
    unsafe {
        write_sized_struct(
            out,
            STREAM_CONFIGURATION_OPTIONS_MIN_SIZE,
            STREAM_CONFIGURATION_OPTIONS_FIELDS_END,
            &default_stream_configuration_options(),
        )
    }
}

fn reject_arrow_auth(auth: &CStreamAuth) -> Option<&'static str> {
    #[cfg(feature = "pat-auth")]
    if auth.kind == CStreamAuthKind::PAT {
        return Some("CStreamAuthKind_PAT is not supported for Arrow streams");
    }
    let _ = auth;
    None
}

/// Reads and checks the inputs both Arrow creates share, before any task is scheduled.
///
/// # Safety
/// Non-null pointers must be valid for the documented create inputs during this call.
unsafe fn read_arrow_create_inputs(
    options: *const CArrowStreamConfigurationOptions,
    table_name: *const c_char,
    schema_ipc_bytes: *const u8,
    schema_ipc_len: usize,
) -> Result<
    (
        Option<CArrowStreamConfigurationOptions>,
        String,
        Arc<databricks_zerobus_ingest_sdk::ArrowSchema>,
    ),
    CResult,
> {
    let arrow_options =
        unsafe { read_arrow_stream_configuration_options(options) }.map_err(CResult::error)?;
    let table_name = unsafe {
        c_str_to_string(table_name)
            .map_err(|e| CResult::message(e, false, input_error_code(table_name.is_null())))?
    };
    if schema_ipc_bytes.is_null() || schema_ipc_len == 0 {
        return Err(CResult::message(
            "Schema IPC bytes are required for Arrow stream",
            false,
            input_error_code(schema_ipc_bytes.is_null()),
        ));
    }
    let schema_bytes = unsafe { std::slice::from_raw_parts(schema_ipc_bytes, schema_ipc_len) };
    let schema = ipc_bytes_to_schema(schema_bytes).map_err(CResult::error)?;
    if table_name.is_empty() {
        return Err(CResult::error(ZerobusError::InvalidArgument(
            "table name is required: call .table()".to_string(),
        )));
    }
    Ok((arrow_options, table_name, schema))
}

// Keep this after the gRPC creates to preserve cbindgen type declaration order.
/// Creates an Arrow Flight stream using `auth`. `schema_ipc_bytes` must encode
/// an IPC stream with only a schema. PAT is not supported for Arrow streams.
/// A PAT auth fails with non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`; its
/// `user_data` follows the `CStreamAuth` ownership rules. The SDK handle
/// must be valid during this call; free must not race it. Non-null input pointers
/// must be valid.
///
/// Returns NULL on error; see `result`. Free the handle with
/// `zerobus_arrow_stream_free`.
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_arrow_stream_with_auth(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    schema_ipc_bytes: *const u8,
    schema_ipc_len: usize,
    auth: *const CStreamAuth,
    options: *const CArrowStreamConfigurationOptions,
    result: *mut CResult,
) -> *mut CArrowStream {
    let auth_is_null = auth.is_null();
    let auth = unsafe { StreamAuthOwner::read(auth) };
    ffi_guard(result, ptr::null_mut(), move || {
        if blocking_call_in_ffi_callback(result) {
            return ptr::null_mut();
        }
        let Some((auth_owner, auth)) =
            (unsafe { begin_stream_auth(auth, auth_is_null, result, reject_arrow_auth, false) })
        else {
            return ptr::null_mut();
        };
        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };
        let res = RUNTIME.block_on(async {
            let (arrow_options, table_name, schema) = unsafe {
                read_arrow_create_inputs(options, table_name, schema_ipc_bytes, schema_ipc_len)
            }?;
            drop(auth_owner);
            let stream =
                build_arrow_stream_from_parts(&sdk_ref, table_name, schema, auth, arrow_options)
                    .await
                    .map_err(CResult::error)?;
            Ok::<*mut CArrowStream, CResult>(stream.into_raw())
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

/// Callback for asynchronous Arrow stream creation and recreation.
///
/// `stream` is null on failure. After a recreate, re-sent batches are queued, not
/// necessarily durable. On success the caller owns the new stream and frees it with
/// `zerobus_arrow_stream_free`. `result` and its error message are valid only
/// during the callback. The callback runs on an SDK runtime thread and must not
/// unwind. Synchronous stream creates and recreates, and blocking mux calls,
/// fail with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` in this callback. Other
/// blocking FFI calls, such as flush, close, and wait, fail with
/// `ZEROBUS_ERROR_PANIC` on this runtime thread; hand that work to another thread.
///
/// The callback must not be NULL. A NULL callback makes the async call return
/// false with a non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no
/// task.
pub type CreateArrowStreamAsyncCallback = Option<
    extern "C" fn(stream: *mut CArrowStream, result: *const CResult, user_data: *mut c_void),
>;

// spawn_arrow drops the completed future before invoking the callback, so the
// callback may free the recreate source.
pub(crate) fn spawn_arrow_create(
    future: impl Future<Output = ZerobusResult<ArrowStreamHandle>> + Send + 'static,
    callback: extern "C" fn(*mut CArrowStream, *const CResult, *mut c_void),
    user_data: *mut c_void,
) {
    fn invoke(
        callback: extern "C" fn(*mut CArrowStream, *const CResult, *mut c_void),
        stream: Option<ArrowStreamHandle>,
        result: CResult,
        user_data: *mut c_void,
    ) {
        let stream = stream.map_or(ptr::null_mut(), |stream| stream.into_raw());
        invoke_create_stream_async_callback(callback, stream, result, user_data);
    }
    spawn_arrow(
        async move { future.await.map(Some) },
        callback,
        user_data,
        None,
        invoke,
    );
}

const ARROW_RECREATE_C_DATA_ERROR: &str = "Cannot recreate an Arrow stream that imported C Data; use zerobus_sdk_recreate_arrow_stream_with_copy or zerobus_sdk_recreate_arrow_stream_with_copy_async";

enum ArrowRecreateMode {
    Reject,
    Copy,
}

/// Copies one batch into SDK-owned buffers. Passed in, so a test can inject a failing copy.
pub(crate) type CopyBatchFn = fn(&ZerobusArrowStream, &RecordBatch) -> ZerobusResult<RecordBatch>;

/// Copies each batch in order and stops at the first copy error.
fn copy_batches_through_ipc(
    stream: &ZerobusArrowStream,
    batches: Vec<RecordBatch>,
    copy: CopyBatchFn,
) -> ZerobusResult<Vec<RecordBatch>> {
    batches
        .into_iter()
        .map(|batch| copy(stream, &batch))
        .collect()
}

async fn checked_arrow_recreate(
    sdk: &ZerobusSdk,
    stream: &ZerobusArrowStream,
    mode: ArrowRecreateMode,
) -> ZerobusResult<ZerobusArrowStream> {
    // Check after the closed snapshot: C Data is marked before batch admission.
    // An earlier check could miss a batch admitted just before closure.
    let mut batches = stream.get_unacked_batches().await?;
    if arrow_stream_has_ingested_c_data(stream) {
        match mode {
            ArrowRecreateMode::Reject => {
                return Err(ZerobusError::InvalidArgument(
                    ARROW_RECREATE_C_DATA_ERROR.to_string(),
                ));
            }
            ArrowRecreateMode::Copy => {
                batches = copy_batches_through_ipc(stream, batches, copy_record_batch_through_ipc)?;
            }
        }
    }
    let source = capture_arrow_recreate_source(stream);
    recreate_arrow_stream_from_source(sdk, source, batches).await
}

pub(crate) async fn checked_arrow_recreate_with_copy_async(
    sdk: &ZerobusSdk,
    stream: Arc<ArrowStreamHandle>,
    copy_guard: CDataCopyGuard,
    pending: StatsOwner,
    copy: CopyBatchFn,
) -> ZerobusResult<ArrowStreamHandle> {
    // Check the C Data flag only after taking the closed snapshot, as above.
    let mut batches = stream.get_unacked_batches().await?;
    if arrow_stream_has_ingested_c_data(&stream) {
        let copy_stream = Arc::clone(&stream);
        batches = match tokio::task::spawn_blocking(move || {
            // Keep the guard and stream together even if the awaiting task is cancelled.
            let guard = copy_guard;
            let result = copy_batches_through_ipc(&copy_stream, batches, copy);
            drop(guard);
            result
        })
        .await
        {
            Ok(result) => result?,
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => {
                return Err(ZerobusError::InvalidStateError(format!(
                    "Arrow batch copy task cancelled: {error}"
                )))
            }
        };
    } else {
        drop(copy_guard);
    }
    let source = capture_arrow_recreate_source(&stream);
    drop(stream);
    let recreated = recreate_arrow_stream_from_source(sdk, source, batches).await?;
    Ok(ArrowStreamHandle::new(recreated, pending))
}

/// Schedules the copying recreate on the runtime. The pending copy holds a guard
/// so free waits for it before it drops the source's unacknowledged batches.
pub(crate) fn schedule_arrow_recreate_with_copy_async(
    sdk: Arc<ZerobusSdk>,
    stream: Arc<ArrowStreamHandle>,
    pending: StatsOwner,
    callback: extern "C" fn(*mut CArrowStream, *const CResult, *mut c_void),
    user_data: *mut c_void,
    copy: CopyBatchFn,
) {
    let copy_guard = CDataCopyGuard::new(&stream);
    spawn_arrow_create(
        async move {
            checked_arrow_recreate_with_copy_async(&sdk, stream, copy_guard, pending, copy).await
        },
        callback,
        user_data,
    );
}

/// Recreates an Arrow stream and re-sends its unacknowledged batches.
///
/// The source must be closed. An open source fails with non-retryable
/// `ZEROBUS_ERROR_INVALID_STATE`. A source that imported C Data is rejected with
/// non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`. To recreate a source that
/// imported C Data, use `zerobus_sdk_recreate_arrow_stream_with_copy` or its async
/// form. Do not race this call with source ingestion or free. The source stays
/// valid and the caller must free it. On success, the re-sent batches are queued,
/// not necessarily durable. The caller owns the new stream and frees it with
/// `zerobus_arrow_stream_free`.
/// The new stream uses the source's table, options, and auth callback with its
/// `user_data`; `free_user_data` runs after the last of these streams is freed.
/// The recreated stream uses the same stats callback and user data; its offsets
/// and attempts start over, events carry no stream id, and recreation emits no
/// `RECONNECTED` event.
/// After success, recover from the new stream; recreating from the same source
/// again re-sends its batches. A failed recreate may already have re-sent batches;
/// retrying can send them twice.
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[no_mangle]
pub extern "C" fn zerobus_sdk_recreate_arrow_stream(
    sdk: *mut CZerobusSdk,
    stream: *mut CArrowStream,
    result: *mut CResult,
) -> *mut CArrowStream {
    ffi_guard(result, ptr::null_mut(), move || {
        if blocking_call_in_ffi_callback(result) {
            return ptr::null_mut();
        }
        let sdk = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };
        let stream_ptr = stream;
        let stream = match validate_arrow_stream_ptr(stream) {
            Ok(stream) => stream,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };
        let pending = unsafe { StatsOwner::share(stream_ptr) };
        let outcome = RUNTIME.block_on(checked_arrow_recreate(
            &sdk,
            stream,
            ArrowRecreateMode::Reject,
        ));
        match outcome {
            Ok(stream) => {
                let handle = ArrowStreamHandle::new(stream, pending);
                write_success_result(result);
                handle.into_raw()
            }
            Err(err) => {
                drop(pending);
                write_result(result, CResult::error(err));
                ptr::null_mut()
            }
        }
    })
}

/// Schedules Arrow stream recreation and re-sends unacknowledged batches.
///
/// The source must be closed. If it has imported C Data at scheduling, this call
/// returns false without a callback, with non-retryable
/// `ZEROBUS_ERROR_INVALID_ARGUMENT`, even if the source is open. Otherwise an
/// open source fails in the callback with non-retryable
/// `ZEROBUS_ERROR_INVALID_STATE`. If the task finds C Data after the closed
/// snapshot, it reports `ZEROBUS_ERROR_INVALID_ARGUMENT` in the callback. To
/// recreate a source that imported C Data, use
/// `zerobus_sdk_recreate_arrow_stream_with_copy_async`.
/// Do not ingest into the source until the callback runs. Do not race scheduling
/// with source free. After this call returns, the caller may free the source at
/// any time, including in the callback; the pending recreate keeps its own
/// reference. On success the caller owns the new stream and frees it with
/// `zerobus_arrow_stream_free`.
/// The new stream uses the source's table, options, and auth callback with its
/// `user_data`; `free_user_data` runs after the last of these streams is freed.
/// The recreated stream uses the same stats callback and user data; its offsets
/// and attempts start over, events carry no stream id, and recreation emits no
/// `RECONNECTED` event.
/// After success, recover from the new stream; recreating from the same source
/// again re-sends its batches. A failed recreate may already have re-sent batches;
/// retrying can send them twice.
/// To retry after a failure, keep the source until the callback reports success.
/// Returns false without a callback on validation failure. Otherwise the callback
/// runs once on an SDK runtime thread, possibly before return. The SDK handle must be
/// valid during this call; free must not race its start. Free does not cancel a
/// pending recreate. The callback and its user data must remain valid until the
/// callback runs.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_sdk_recreate_arrow_stream_async(
    sdk: *mut CZerobusSdk,
    stream: *mut CArrowStream,
    callback: CreateArrowStreamAsyncCallback,
    user_data: *mut c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        let sdk = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let stream_ref = match validate_arrow_stream_ptr(stream) {
            Ok(stream) => stream,
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        if arrow_stream_has_ingested_c_data(stream_ref) {
            write_result(
                result,
                CResult::error(ZerobusError::InvalidArgument(
                    ARROW_RECREATE_C_DATA_ERROR.to_string(),
                )),
            );
            return false;
        }
        // Free releases the gate even if a stream Arc is alive; take the share first.
        let pending = unsafe { StatsOwner::share(stream) };
        let stream = unsafe { clone_arrow_stream_arc(stream) };
        write_success_result(result);
        spawn_arrow_create(
            async move {
                let recreated =
                    checked_arrow_recreate(&sdk, &stream, ArrowRecreateMode::Reject).await?;
                Ok(ArrowStreamHandle::new(recreated, pending))
            },
            callback,
            user_data,
        );
        true
    })
}

/// Recreates an Arrow stream and re-sends its unacknowledged batches.
///
/// Beta: the name and shape of this function may change.
///
/// The source must be closed. An open source fails with non-retryable
/// `ZEROBUS_ERROR_INVALID_STATE`. If the source imported C Data, this function
/// copies each unacknowledged batch through Arrow IPC into SDK-owned buffers
/// before it sends the batches. IPC-only sources are replayed without an extra
/// copy. The copy needs memory for the unacknowledged data and temporary IPC
/// buffers, and more when batches share a dictionary: each copied batch carries
/// its own copy of it. A copy failure returns
/// `ZEROBUS_ERROR_INVALID_ARGUMENT` and sends nothing.
/// Do not race this call with source ingestion or free. The source stays
/// valid and the caller must free it. On success, the re-sent batches are
/// queued, not necessarily durable. The caller owns the new stream and frees it
/// with `zerobus_arrow_stream_free`.
/// The new stream uses the source's table, options, and auth callback with its
/// `user_data`; `free_user_data` runs after the last of these streams is freed.
/// After success, recover from the new stream; recreating from the same source
/// again re-sends its batches. A failed recreate may already have re-sent batches;
/// retrying can send them twice.
/// Fails with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` from a mux ack callback,
/// the mux headers provider callback, or an async completion callback.
#[no_mangle]
pub extern "C" fn zerobus_sdk_recreate_arrow_stream_with_copy(
    sdk: *mut CZerobusSdk,
    stream: *mut CArrowStream,
    result: *mut CResult,
) -> *mut CArrowStream {
    ffi_guard(result, ptr::null_mut(), move || {
        if blocking_call_in_ffi_callback(result) {
            return ptr::null_mut();
        }
        let sdk = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };
        let stream_ptr = stream;
        let stream = match validate_arrow_stream_ptr(stream_ptr) {
            Ok(_) => unsafe { clone_arrow_stream_arc(stream_ptr) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return ptr::null_mut();
            }
        };
        let pending = unsafe { StatsOwner::share(stream_ptr) };
        // No copy guard here: the caller must not race this call with source free.
        let outcome = RUNTIME.block_on(checked_arrow_recreate(
            &sdk,
            &stream,
            ArrowRecreateMode::Copy,
        ));
        match outcome {
            Ok(stream) => {
                write_success_result(result);
                ArrowStreamHandle::new(stream, pending).into_raw()
            }
            Err(err) => {
                drop(pending);
                write_result(result, CResult::error(err));
                ptr::null_mut()
            }
        }
    })
}

/// Schedules Arrow stream recreation and re-sends unacknowledged batches.
///
/// Beta: the name and shape of this function may change.
///
/// The source must be closed. An open source fails in the callback with
/// non-retryable `ZEROBUS_ERROR_INVALID_STATE`. If the source imported C Data,
/// the task copies each unacknowledged batch through Arrow IPC into SDK-owned
/// buffers before it sends the batches. IPC-only sources are replayed without
/// an extra copy. The copy needs memory for the unacknowledged data and temporary
/// IPC buffers, and more when batches share a dictionary: each copied batch
/// carries its own copy of it. A copy failure reports
/// `ZEROBUS_ERROR_INVALID_ARGUMENT` and sends nothing.
/// Do not ingest into the source until the callback runs. Do not
/// race scheduling with source free. After this call returns, the caller may
/// free the source at any time, including in the callback; the pending recreate
/// keeps its own reference until the copy finishes, and free waits for that copy.
/// Free does not wait for the recreate's connection, authentication, or replay.
/// On success, the caller owns the new stream and frees it with
/// `zerobus_arrow_stream_free`.
/// The new stream uses the source's table, options, and auth callback with its
/// `user_data`; `free_user_data` runs after the last of these streams is freed.
/// After success, recover from the new stream; recreating from the same source
/// again re-sends its batches. A failed recreate may already have re-sent batches;
/// retrying can send them twice.
/// To retry after a failure, keep the source until the callback reports success.
/// Returns false without a callback on validation failure, including an invalid
/// SDK or stream pointer. Otherwise the callback runs once on an SDK runtime
/// thread, possibly before return. The SDK handle must be valid during this call;
/// free must not race its start. Free does not cancel a pending recreate. The
/// callback and its user data must remain valid until the callback runs.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_sdk_recreate_arrow_stream_with_copy_async(
    sdk: *mut CZerobusSdk,
    stream: *mut CArrowStream,
    callback: CreateArrowStreamAsyncCallback,
    user_data: *mut c_void,
    result: *mut CResult,
) -> bool {
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        let sdk = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let stream_ptr = stream;
        let stream = match validate_arrow_stream_ptr(stream_ptr) {
            Ok(_) => unsafe { clone_arrow_stream_arc(stream_ptr) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let pending = unsafe { StatsOwner::share(stream_ptr) };
        write_success_result(result);
        schedule_arrow_recreate_with_copy_async(
            sdk,
            stream,
            pending,
            callback,
            user_data,
            copy_record_batch_through_ipc,
        );
        true
    })
}

/// Schedules an Arrow Flight stream create using `auth`. Takes the same inputs as
/// `zerobus_sdk_create_arrow_stream_with_auth`. PAT auth is not supported and
/// returns false with non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`. These also
/// return false without a callback: a NULL, non-UTF-8 or empty table name; missing
/// or unparseable schema bytes; and an options struct with a bad `struct_size`,
/// nonzero bytes past the fields this library knows, a bool field that is not 0 or
/// 1, or a nonzero `reserved0`. These fail in the callback with the same error as
/// the synchronous create: a table name that is not a valid header value, a schema
/// that the create rejects, an unknown `ipc_compression` or `dictionary_handling`,
/// and option values that the stream builder checks, such as `max_inflight_batches`
/// above its maximum.
/// Returns true once the create is scheduled; then calls `callback`
/// exactly once on an SDK runtime thread, possibly before return, including when
/// the create task panics, which surfaces as a non-retryable `ZEROBUS_ERROR_PANIC`
/// failure. See `CreateArrowStreamAsyncCallback` for the callback rules. On
/// success the caller owns the new stream and frees it with
/// `zerobus_arrow_stream_free`.
///
/// The SDK handle must be valid during this call; free must not race its start.
/// Free does not cancel pending creates, which may still return a stream.
/// Non-null input pointers must be valid until this call returns. The callback
/// and its user data must remain valid until the callback runs. See `CStreamAuth`
/// for ownership.
///
/// `callback` must not be NULL. A NULL callback returns false with a
/// non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.
#[no_mangle]
pub extern "C" fn zerobus_sdk_create_arrow_stream_with_auth_async(
    sdk: *mut CZerobusSdk,
    table_name: *const c_char,
    schema_ipc_bytes: *const u8,
    schema_ipc_len: usize,
    auth: *const CStreamAuth,
    options: *const CArrowStreamConfigurationOptions,
    callback: CreateArrowStreamAsyncCallback,
    user_data: *mut c_void,
    result: *mut CResult,
) -> bool {
    let auth_is_null = auth.is_null();
    let auth = unsafe { StreamAuthOwner::read(auth) };
    ffi_guard(result, false, move || {
        let Some(callback) = callback else {
            write_null_callback(result);
            return false;
        };

        let Some((auth_owner, auth)) =
            (unsafe { begin_stream_auth(auth, auth_is_null, result, reject_arrow_auth, false) })
        else {
            return false;
        };
        let sdk_ref = match validate_sdk_ptr(sdk) {
            Ok(()) => unsafe { clone_sdk_arc(sdk) },
            Err(msg) => {
                write_error_code(result, msg, false, ZEROBUS_ERROR_INVALID_POINTER);
                return false;
            }
        };
        let (arrow_options, table_name, schema) = match unsafe {
            read_arrow_create_inputs(options, table_name, schema_ipc_bytes, schema_ipc_len)
        } {
            Ok(inputs) => inputs,
            Err(err) => {
                write_result(result, err);
                return false;
            }
        };
        drop(auth_owner);
        // Written before the spawn: the callback can run on a runtime thread
        // before this function returns, and the caller may release `result` in it.
        write_success_result(result);
        spawn_arrow_create(
            async move {
                build_arrow_stream_from_parts(&sdk_ref, table_name, schema, auth, arrow_options)
                    .await
            },
            callback,
            user_data,
        );
        true
    })
}
