//! JNI bindings for persistent (Eos) streams.
//!
//! Beta: the persistent stream API in the Rust core can change in a minor release.
//!
//! A persistent stream has its own native handle, because the core's
//! `PersistentStream` is a separate type from `ZerobusStream`. The Java side is
//! `BasePersistentStream` and its typed subclasses. The entry points mirror the
//! ephemeral ones in `stream.rs`, without the unacknowledged-record getters and
//! recreation: a persistent stream recovers with `resume(stream_id)`.

#![allow(non_snake_case)]

use crate::async_bridge::{create_completable_future, spawn_and_complete, RawHandle, TaskLabel};
use crate::errors::{guard, guard_or, throw_from_zerobus_error, throw_zerobus_exception};
use crate::options::{
    apply_persistent_stream_options, extract_stream_options, ExtractedStreamOptions,
};
use crate::runtime::block_on;
use crate::sdk::{extract_oauth_or_headers_provider_auth, JniStreamAuth, NativeSdkHandle};
use crate::stream::encoded_record_from;
use databricks_zerobus_ingest_sdk::{
    EncodedRecord, OffsetId, PersistentStream, PersistentStreamBuilder, RecordType, ZerobusError,
    ZerobusResult,
};
use jni::objects::{JByteArray, JClass, JList, JObject, JString};
use jni::sys::{jboolean, jint, jlong, jstring, JNI_FALSE, JNI_TRUE};
use jni::JNIEnv;
use prost_types::DescriptorProto;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Native persistent stream handle stored in Java.
pub struct NativePersistentStreamHandle {
    pub stream: Arc<RwLock<PersistentStream>>,
    /// Record format, fixed at creation; the ingest paths read it instead of taking it per call.
    pub record_type: RecordType,
    /// The durable stream identity, captured when the stream opens.
    pub stream_id: String,
    /// The offset the server had committed when the stream opened, captured at open.
    pub resume_watermark: Option<OffsetId>,
}

impl NativePersistentStreamHandle {
    /// Wraps an opened stream and captures its identity and resume watermark.
    ///
    /// Fails if the core returns no `stream_id`, because Java cannot resume a stream
    /// without one.
    fn new(stream: PersistentStream, record_type: RecordType) -> ZerobusResult<Self> {
        let stream_id = stream.stream_id().map(str::to_owned).ok_or_else(|| {
            ZerobusError::InvalidStateError("persistent stream opened without a stream_id".into())
        })?;
        let resume_watermark = stream.resume_watermark();
        Ok(Self {
            stream: Arc::new(RwLock::new(stream)),
            record_type,
            stream_id,
            resume_watermark,
        })
    }

    /// A held write lock means a close is running, so it counts as closed. Only close takes the
    /// write lock.
    fn is_closed(&self) -> bool {
        match self.stream.try_read() {
            Ok(stream) => stream.is_closed(),
            Err(_) => true,
        }
    }

    /// # Safety
    ///
    /// The pointer must have been created by `RawHandle::into_java_handle` and not freed.
    pub unsafe fn from_raw(ptr: jlong) -> Box<Self> {
        Box::from_raw(ptr as *mut Self)
    }

    /// # Safety
    ///
    /// The pointer must have been created by `RawHandle::into_java_handle` and not freed.
    pub unsafe fn borrow_from_raw(ptr: jlong) -> &'static Self {
        &*(ptr as *const Self)
    }
}

impl RawHandle for NativePersistentStreamHandle {
    fn into_java_handle(self) -> jlong {
        Box::into_raw(Box::new(self)) as jlong
    }

    unsafe fn drop_java_handle(raw: jlong) {
        // Safety: the caller passes an unshared handle from `into_java_handle`.
        drop(unsafe { Self::from_raw(raw) });
    }
}

/// Selects the record format on the builder from the Java format code.
///
/// Persistent streams support only JSON and compiled protobuf.
fn apply_format(
    builder: PersistentStreamBuilder<'_>,
    format_code: jint,
    descriptor_proto: Option<DescriptorProto>,
) -> ZerobusResult<(RecordType, PersistentStreamBuilder<'_>)> {
    match format_code {
        code if code == RecordType::Proto as jint => {
            let descriptor = descriptor_proto.ok_or_else(|| {
                ZerobusError::InvalidArgument(
                    "Proto descriptor is required for Proto record type".to_string(),
                )
            })?;
            Ok((RecordType::Proto, builder.compiled_proto(descriptor)))
        }
        code if code == RecordType::Json as jint => Ok((RecordType::Json, builder.json())),
        _ => Err(ZerobusError::InvalidArgument(format!(
            "Unsupported record format code for a persistent stream: {}",
            format_code
        ))),
    }
}

/// Applies the authentication to the builder.
///
/// Persistent streams support OAuth and a custom headers provider. The Java
/// persistent builder has no federated setter, so the federated case only guards
/// against a wiring error.
fn apply_auth(
    builder: PersistentStreamBuilder<'_>,
    auth: JniStreamAuth,
) -> ZerobusResult<PersistentStreamBuilder<'_>> {
    match auth {
        JniStreamAuth::OAuth {
            client_id,
            client_secret,
        } => Ok(builder.oauth(client_id, client_secret)),
        JniStreamAuth::HeadersProvider(provider) => Ok(builder.headers_provider(provider)),
        JniStreamAuth::Federated { .. } => Err(ZerobusError::InvalidArgument(
            "persistent streams do not support federated authentication".to_string(),
        )),
        // Not reachable from Java: the persistent builder has no PAT setter.
        JniStreamAuth::PersonalAccessToken { .. } => Err(ZerobusError::InvalidArgument(
            "persistent streams do not support personal access token authentication".to_string(),
        )),
    }
}

/// Opens a new persistent stream, or resumes one when `resume_stream_id` is set.
///
/// `builder` already has the table and authentication applied.
pub(crate) async fn open_persistent_stream(
    builder: PersistentStreamBuilder<'_>,
    format_code: jint,
    descriptor_proto: Option<DescriptorProto>,
    options: Option<ExtractedStreamOptions>,
    resume_stream_id: Option<String>,
) -> ZerobusResult<NativePersistentStreamHandle> {
    let (record_type, mut builder) = apply_format(builder, format_code, descriptor_proto)?;
    if let Some(opts) = options {
        builder = apply_persistent_stream_options(builder, opts)?;
    }
    let stream = match resume_stream_id {
        Some(id) => builder.resume(id).await?,
        None => builder.build().await?,
    };
    NativePersistentStreamHandle::new(stream, record_type)
}

// ==================== ZerobusSdk entry point ====================

/// Create a new persistent stream, or resume one when `resumeStreamId` is not `null`.
///
/// `headersProvider` is `null` for OAuth; then `clientId` and `clientSecret` are used.
///
/// # JNI Signature
/// ```java
/// private native CompletableFuture<Long> nativeCreatePersistentStream(
///     long sdkHandle,
///     String tableName,
///     byte[] descriptorProto,
///     String clientId,
///     String clientSecret,
///     HeadersProvider headersProvider,
///     Object options,
///     int formatCode,
///     String resumeStreamId,
///     long offsetIdSeed,
///     boolean hasOffsetIdSeed
/// );
/// ```
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreatePersistentStream<
    'local,
>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    descriptor_proto: JByteArray<'local>,
    client_id: JString<'local>,
    client_secret: JString<'local>,
    headers_provider: JObject<'local>,
    options: JObject<'local>,
    format_code: jint,
    resume_stream_id: JString<'local>,
    offset_id_seed: jlong,
    has_offset_id_seed: jboolean,
) -> JObject<'local> {
    guard(env, |env| {
        native_create_persistent_stream(
            env,
            sdk_handle,
            table_name,
            descriptor_proto,
            client_id,
            client_secret,
            headers_provider,
            options,
            format_code,
            resume_stream_id,
            offset_id_seed,
            has_offset_id_seed,
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn native_create_persistent_stream<'local>(
    mut env: JNIEnv<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    descriptor_proto: JByteArray<'local>,
    client_id: JString<'local>,
    client_secret: JString<'local>,
    headers_provider: JObject<'local>,
    options: JObject<'local>,
    format_code: jint,
    resume_stream_id: JString<'local>,
    offset_id_seed: jlong,
    has_offset_id_seed: jboolean,
) -> JObject<'local> {
    let future = match create_completable_future(&mut env) {
        Ok(f) => f,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Failed to create future: {}", e));
            return JObject::null();
        }
    };
    let future_ref = match env.new_global_ref(&future) {
        Ok(r) => r,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Failed to create global ref: {}", e));
            return JObject::null();
        }
    };

    let table_name: String = match env.get_string(&table_name) {
        Ok(s) => s.into(),
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Invalid table name: {}", e));
            return JObject::null();
        }
    };

    let resume_stream_id: Option<String> = if resume_stream_id.is_null() {
        None
    } else {
        match env.get_string(&resume_stream_id) {
            Ok(s) => Some(s.into()),
            Err(e) => {
                throw_zerobus_exception(&mut env, &format!("Invalid stream ID: {}", e));
                return JObject::null();
            }
        }
    };

    // Descriptor proto bytes; null for JSON.
    let descriptor_proto_bytes: Option<Vec<u8>> = if descriptor_proto.is_null() {
        None
    } else {
        match env.convert_byte_array(descriptor_proto) {
            Ok(bytes) => Some(bytes),
            Err(e) => {
                throw_zerobus_exception(&mut env, &format!("Invalid descriptor proto: {}", e));
                return JObject::null();
            }
        }
    };

    let auth = match extract_oauth_or_headers_provider_auth(
        &mut env,
        &client_id,
        &client_secret,
        &headers_provider,
    ) {
        Ok(auth) => auth,
        Err(message) => {
            throw_zerobus_exception(&mut env, &message);
            return JObject::null();
        }
    };

    let extracted_options = if options.is_null() {
        None
    } else {
        match extract_stream_options(&mut env, &options) {
            Ok(opts) => Some(opts),
            Err(e) => {
                throw_zerobus_exception(&mut env, &format!("Invalid options: {}", e));
                return JObject::null();
            }
        }
    };

    // The flag, not the value, says whether a seed is set: the core's `resume()` rejects
    // any seed, even 0.
    let offset_id_seed: Option<OffsetId> =
        (has_offset_id_seed != JNI_FALSE).then_some(offset_id_seed);

    let sdk = unsafe { NativeSdkHandle::borrow_from_raw(sdk_handle) };
    let sdk_arc = sdk.sdk.clone();

    let label = TaskLabel {
        operation: if resume_stream_id.is_some() {
            "resume"
        } else {
            "build"
        },
        table: Some(table_name.clone()),
        stream_id: resume_stream_id.clone(),
    };
    spawn_and_complete(label, future_ref, async move {
        let descriptor_proto = match descriptor_proto_bytes {
            Some(bytes) => Some(prost::Message::decode(bytes.as_slice()).map_err(|e| {
                ZerobusError::InvalidArgument(format!("Failed to parse descriptor proto: {}", e))
            })?),
            None => None,
        };
        let builder = apply_auth(sdk_arc.persistent_stream_builder().table(table_name), auth)?;
        let builder = match offset_id_seed {
            Some(seed) => builder.offset_id_seed(seed),
            None => builder,
        };
        open_persistent_stream(
            builder,
            format_code,
            descriptor_proto,
            extracted_options,
            resume_stream_id,
        )
        .await
    });

    future
}

// ==================== BasePersistentStream entry points ====================

/// Destroy a persistent stream handle.
///
/// # JNI Signature
/// ```java
/// private static native void nativeDestroy(long handle);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BasePersistentStream_nativeDestroy<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    guard(env, |env| native_destroy(env, _class, handle))
}

fn native_destroy<'local>(_env: JNIEnv<'local>, _class: JClass<'local>, handle: jlong) {
    if handle != 0 {
        // Safety: the handle was created by nativeCreatePersistentStream.
        unsafe {
            let _ = NativePersistentStreamHandle::from_raw(handle);
        }
    }
}

/// Return the durable stream identity captured when the stream opened.
///
/// # JNI Signature
/// ```java
/// private static native String nativeStreamId(long handle);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BasePersistentStream_nativeStreamId<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jstring {
    guard_or(env, std::ptr::null_mut(), |env| {
        native_stream_id(env, _class, handle)
    })
}

fn native_stream_id<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jstring {
    let stream_handle = unsafe { NativePersistentStreamHandle::borrow_from_raw(handle) };
    match env.new_string(&stream_handle.stream_id) {
        Ok(s) => s.into_raw(),
        Err(e) => {
            throw_zerobus_exception(
                &mut env,
                &format!("Failed to create stream ID string: {}", e),
            );
            std::ptr::null_mut()
        }
    }
}

/// Return the resume watermark captured when the stream opened, or -1 if the
/// server had committed nothing.
///
/// # JNI Signature
/// ```java
/// private static native long nativeResumeWatermark(long handle);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BasePersistentStream_nativeResumeWatermark<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    guard_or(env, -1, |_env| unsafe {
        NativePersistentStreamHandle::borrow_from_raw(handle)
            .resume_watermark
            .unwrap_or(-1)
    })
}

/// Ingest one record and return its offset once queued.
///
/// # JNI Signature
/// ```java
/// private native long nativeIngestRecordOffset(long handle, byte[] payload);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BasePersistentStream_nativeIngestRecordOffset<
    'local,
>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
    payload: JByteArray<'local>,
) -> jlong {
    guard_or(env, -1, |env| {
        native_ingest_record_offset(env, _obj, handle, payload)
    })
}

fn native_ingest_record_offset<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
    payload: JByteArray<'local>,
) -> jlong {
    let bytes: Vec<u8> = match env.convert_byte_array(payload) {
        Ok(b) => b,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Invalid payload: {}", e));
            return -1;
        }
    };

    let stream_handle = unsafe { NativePersistentStreamHandle::borrow_from_raw(handle) };
    let record = match encoded_record_from(stream_handle.record_type, bytes) {
        Ok(r) => r,
        Err(msg) => {
            throw_zerobus_exception(&mut env, &msg);
            return -1;
        }
    };

    let result = block_on(async {
        let stream = stream_handle.stream.read().await;
        stream.ingest_record_offset(record).await
    });

    match result {
        Ok(offset) => offset,
        Err(e) => {
            throw_from_zerobus_error(&mut env, &e);
            -1
        }
    }
}

/// Ingest a batch of records and return the batch offset (or -1 if empty).
///
/// # JNI Signature
/// ```java
/// private native long nativeIngestRecordsOffset(long handle, List<byte[]> payloads);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BasePersistentStream_nativeIngestRecordsOffset<
    'local,
>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
    payloads: JObject<'local>,
) -> jlong {
    guard_or(env, -1, |env| {
        native_ingest_records_offset(env, _obj, handle, payloads)
    })
}

fn native_ingest_records_offset<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
    payloads: JObject<'local>,
) -> jlong {
    let stream_handle = unsafe { NativePersistentStreamHandle::borrow_from_raw(handle) };

    let records = match collect_records(&mut env, &payloads, stream_handle.record_type) {
        Ok(records) => records,
        Err(msg) => {
            throw_zerobus_exception(&mut env, &msg);
            return -1;
        }
    };
    if records.is_empty() {
        return -1;
    }

    let result = block_on(async {
        let stream = stream_handle.stream.read().await;
        stream.ingest_records_offset(records).await
    });

    match result {
        Ok(Some(offset)) => offset,
        Ok(None) => -1,
        Err(e) => {
            throw_from_zerobus_error(&mut env, &e);
            -1
        }
    }
}

/// Converts a Java `List<byte[]>` into records of the stream's format.
fn collect_records(
    env: &mut JNIEnv<'_>,
    payloads: &JObject<'_>,
    record_type: RecordType,
) -> Result<Vec<EncodedRecord>, String> {
    let list =
        JList::from_env(env, payloads).map_err(|e| format!("Invalid payload list: {}", e))?;
    let mut iter = list
        .iter(env)
        .map_err(|e| format!("Failed to iterate payload list: {}", e))?;
    let mut records = Vec::new();
    while let Some(obj) = iter
        .next(env)
        .map_err(|e| format!("Failed to get next payload: {}", e))?
    {
        let byte_array: JByteArray = obj.into();
        let bytes = env
            .convert_byte_array(byte_array)
            .map_err(|e| format!("Invalid payload: {}", e))?;
        records.push(encoded_record_from(record_type, bytes)?);
    }
    Ok(records)
}

/// Wait for a specific offset to be acknowledged (blocking).
///
/// # JNI Signature
/// ```java
/// private native void nativeWaitForOffset(long handle, long offset);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BasePersistentStream_nativeWaitForOffset<
    'local,
>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
    offset: jlong,
) {
    guard(env, |env| native_wait_for_offset(env, _obj, handle, offset))
}

fn native_wait_for_offset<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
    offset: jlong,
) {
    let stream_handle = unsafe { NativePersistentStreamHandle::borrow_from_raw(handle) };
    let result = block_on(async {
        let stream = stream_handle.stream.read().await;
        stream.wait_for_offset(offset).await
    });
    if let Err(e) = result {
        throw_from_zerobus_error(&mut env, &e);
    }
}

/// Flush all pending records (blocking).
///
/// # JNI Signature
/// ```java
/// private native void nativeFlush(long handle);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BasePersistentStream_nativeFlush<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) {
    guard(env, |env| native_flush(env, _obj, handle))
}

fn native_flush<'local>(mut env: JNIEnv<'local>, _obj: JObject<'local>, handle: jlong) {
    let stream_handle = unsafe { NativePersistentStreamHandle::borrow_from_raw(handle) };
    let result = block_on(async {
        let stream = stream_handle.stream.read().await;
        stream.flush().await
    });
    if let Err(e) = result {
        throw_from_zerobus_error(&mut env, &e);
    }
}

/// Close the stream (blocking). Closing ends this connection only; the stream
/// stays available to resume.
///
/// # JNI Signature
/// ```java
/// private native void nativeClose(long handle) throws ZerobusException;
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BasePersistentStream_nativeClose<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) {
    guard(env, |env| native_close(env, _obj, handle))
}

fn native_close<'local>(mut env: JNIEnv<'local>, _obj: JObject<'local>, handle: jlong) {
    let stream_handle = unsafe { NativePersistentStreamHandle::borrow_from_raw(handle) };
    let result = block_on(async { stream_handle.stream.write().await.close().await });
    if let Err(e) = result {
        throw_from_zerobus_error(&mut env, &e);
    }
}

/// Check if the stream is closed.
///
/// # JNI Signature
/// ```java
/// private native boolean nativeIsClosed(long handle);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BasePersistentStream_nativeIsClosed<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) -> jboolean {
    guard(env, |env| native_is_closed(env, _obj, handle))
}

fn native_is_closed<'local>(
    _env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) -> jboolean {
    let stream_handle = unsafe { NativePersistentStreamHandle::borrow_from_raw(handle) };
    let is_closed = stream_handle.is_closed();
    if is_closed {
        JNI_TRUE
    } else {
        JNI_FALSE
    }
}

#[cfg(test)]
mod tests;
