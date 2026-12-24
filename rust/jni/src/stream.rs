//! JNI bindings for ZerobusStream.
//!
//! This module provides JNI functions for stream operations including
//! record ingestion, acknowledgment waiting, flushing, and closing.

#![allow(non_snake_case)]

use crate::async_bridge::{create_completable_future, spawn_and_complete_void};
use crate::class_cache::{as_jclass, get_class_cache};
use crate::errors::{guard, guard_or, throw_from_zerobus_error, throw_zerobus_exception};
use crate::runtime::block_on;
use databricks_zerobus_ingest_sdk::{EncodedBatch, EncodedRecord, RecordType};
use databricks_zerobus_ingest_sdk::{StreamStatsReader, ZerobusStream};
use jni::objects::{JByteArray, JClass, JList, JObject, JValue};
use jni::sys::{jboolean, jint, jlong, JNI_FALSE, JNI_TRUE};
use jni::JNIEnv;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Wrap payload bytes as the `EncodedRecord` variant for the stream's `RecordType`.
pub(crate) fn encoded_record_from(
    record_type: RecordType,
    bytes: Vec<u8>,
) -> Result<EncodedRecord, String> {
    match record_type {
        RecordType::Proto => Ok(EncodedRecord::Proto(bytes)),
        RecordType::Json => String::from_utf8(bytes)
            .map(EncodedRecord::Json)
            .map_err(|e| format!("Invalid UTF-8 in JSON payload: {}", e)),
        #[cfg(feature = "avro")]
        RecordType::Avro => Ok(EncodedRecord::Avro(bytes)),
        // `RecordType` is non-exhaustive; without `avro` its `Avro` variant does not exist.
        other => Err(format!("Unsupported record type: {:?}", other)),
    }
}

/// Native stream handle stored in Java.
pub struct NativeStreamHandle {
    pub stream: Arc<Mutex<Option<ZerobusStream>>>,
    /// Reads statistics without the stream lock, which ingest holds while waiting for capacity.
    pub stats: StreamStatsReader,
    /// Record format, fixed at creation; the ingest paths read it instead of taking it per call.
    pub record_type: RecordType,
    pub client_id: String,
    pub client_secret: String,
}

impl NativeStreamHandle {
    pub fn new(
        stream: ZerobusStream,
        record_type: RecordType,
        client_id: String,
        client_secret: String,
    ) -> Self {
        let stats = stream.stats_reader();
        Self {
            stream: Arc::new(Mutex::new(Some(stream))),
            stats,
            record_type,
            client_id,
            client_secret,
        }
    }

    pub fn into_raw(self) -> jlong {
        Box::into_raw(Box::new(self)) as jlong
    }

    /// # Safety
    ///
    /// The pointer must have been created by `into_raw` and not freed.
    pub unsafe fn from_raw(ptr: jlong) -> Box<Self> {
        Box::from_raw(ptr as *mut Self)
    }

    /// # Safety
    ///
    /// The pointer must have been created by `into_raw` and not freed.
    pub unsafe fn borrow_from_raw(ptr: jlong) -> &'static Self {
        &*(ptr as *const Self)
    }
}

async fn close_native_stream(
    stream_handle: &NativeStreamHandle,
) -> databricks_zerobus_ingest_sdk::ZerobusResult<()> {
    let mut guard = stream_handle.stream.lock().await;
    if let Some(stream) = guard.as_mut() {
        stream.close().await?;
    }
    Ok(())
}

/// Destroy a stream handle.
///
/// # JNI Signature
/// ```java
/// private static native void nativeDestroy(long handle);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeDestroy<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    guard(env, |env| native_destroy(env, _class, handle))
}

fn native_destroy<'local>(_env: JNIEnv<'local>, _class: JClass<'local>, handle: jlong) {
    if handle != 0 {
        // Safety: handle was created by createStream
        unsafe {
            let _ = NativeStreamHandle::from_raw(handle);
        }
    }
}

/// Ingest a record and return a CompletableFuture that completes on ack.
///
/// # JNI Signature
/// ```java
/// private native CompletableFuture<Void> nativeIngestRecord(long handle, byte[] payload);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeIngestRecord<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
    payload: JByteArray<'local>,
) -> JObject<'local> {
    guard(env, |env| native_ingest_record(env, _obj, handle, payload))
}

fn native_ingest_record<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
    payload: JByteArray<'local>,
) -> JObject<'local> {
    // Create the CompletableFuture to return
    let future = match create_completable_future(&mut env) {
        Ok(f) => f,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Failed to create future: {}", e));
            return JObject::null();
        }
    };

    // Create a global reference to the future
    let future_ref = match env.new_global_ref(&future) {
        Ok(r) => r,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Failed to create global ref: {}", e));
            return JObject::null();
        }
    };

    // Extract payload bytes
    let bytes: Vec<u8> = match env.convert_byte_array(payload) {
        Ok(b) => b,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Invalid payload: {}", e));
            return JObject::null();
        }
    };

    // Get stream handle
    let stream_handle = unsafe { NativeStreamHandle::borrow_from_raw(handle) };
    let stream_arc = stream_handle.stream.clone();

    // Create the encoded record
    let record = match encoded_record_from(stream_handle.record_type, bytes) {
        Ok(r) => r,
        Err(msg) => {
            throw_zerobus_exception(&mut env, &msg);
            return JObject::null();
        }
    };

    // Spawn async operation
    spawn_and_complete_void(future_ref, async move {
        let guard = stream_arc.lock().await;
        let stream = guard.as_ref().ok_or_else(|| {
            databricks_zerobus_ingest_sdk::ZerobusError::InvalidStateError(
                "Stream is closed".to_string(),
            )
        })?;

        let offset = stream.ingest_record_offset(record).await?;
        stream.wait_for_offset(offset).await?;
        Ok(())
    });

    future
}

/// Ingest a record and return the offset immediately (blocking until enqueued).
///
/// # JNI Signature
/// ```java
/// private native long nativeIngestRecordOffset(long handle, byte[] payload);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeIngestRecordOffset<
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
    // Extract payload bytes
    let bytes: Vec<u8> = match env.convert_byte_array(payload) {
        Ok(b) => b,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Invalid payload: {}", e));
            return -1;
        }
    };

    // Get stream handle
    let stream_handle = unsafe { NativeStreamHandle::borrow_from_raw(handle) };

    // Create the encoded record
    let record = match encoded_record_from(stream_handle.record_type, bytes) {
        Ok(r) => r,
        Err(msg) => {
            throw_zerobus_exception(&mut env, &msg);
            return -1;
        }
    };

    // Block on the async operation
    let result = block_on(async {
        let guard = stream_handle.stream.lock().await;
        let stream = guard.as_ref().ok_or_else(|| {
            databricks_zerobus_ingest_sdk::ZerobusError::InvalidStateError(
                "Stream is closed".to_string(),
            )
        })?;

        #[cfg(feature = "test-helpers")]
        {
            let future = stream.ingest_record_offset(record);
            tokio::pin!(future);
            std::future::poll_fn(|cx| {
                let result = std::future::Future::poll(future.as_mut(), cx);
                if result.is_pending() {
                    crate::test_helper::signal_ingest_pending();
                }
                result
            })
            .await
        }
        #[cfg(not(feature = "test-helpers"))]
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

/// Ingest multiple records and return the offset of the last record (or -1 if empty).
///
/// # JNI Signature
/// ```java
/// private native long nativeIngestRecordsOffset(long handle, List<byte[]> payloads);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeIngestRecordsOffset<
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
    // Get stream handle
    let stream_handle = unsafe { NativeStreamHandle::borrow_from_raw(handle) };

    // Convert Java List to Vec of byte arrays
    let list = match JList::from_env(&mut env, &payloads) {
        Ok(l) => l,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Invalid payload list: {}", e));
            return -1;
        }
    };

    let mut records: Vec<EncodedRecord> = Vec::new();

    // Iterate over the list
    let mut iter = match list.iter(&mut env) {
        Ok(i) => i,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Failed to iterate payload list: {}", e));
            return -1;
        }
    };

    while let Some(obj) = match iter.next(&mut env) {
        Ok(o) => o,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Failed to get next payload: {}", e));
            return -1;
        }
    } {
        let byte_array: JByteArray = obj.into();
        let bytes: Vec<u8> = match env.convert_byte_array(byte_array) {
            Ok(b) => b,
            Err(e) => {
                throw_zerobus_exception(&mut env, &format!("Invalid payload: {}", e));
                return -1;
            }
        };

        let record = match encoded_record_from(stream_handle.record_type, bytes) {
            Ok(r) => r,
            Err(msg) => {
                throw_zerobus_exception(&mut env, &msg);
                return -1;
            }
        };

        records.push(record);
    }

    if records.is_empty() {
        return -1;
    }

    // Block on the async operation
    let result = block_on(async {
        let guard = stream_handle.stream.lock().await;
        let stream = guard.as_ref().ok_or_else(|| {
            databricks_zerobus_ingest_sdk::ZerobusError::InvalidStateError(
                "Stream is closed".to_string(),
            )
        })?;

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

/// Wait for a specific offset to be acknowledged (blocking).
///
/// # JNI Signature
/// ```java
/// private native void nativeWaitForOffset(long handle, long offset);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeWaitForOffset<'local>(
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
    // Get stream handle
    let stream_handle = unsafe { NativeStreamHandle::borrow_from_raw(handle) };

    // Block on the async operation
    let result = block_on(async {
        let guard = stream_handle.stream.lock().await;
        let stream = guard.as_ref().ok_or_else(|| {
            databricks_zerobus_ingest_sdk::ZerobusError::InvalidStateError(
                "Stream is closed".to_string(),
            )
        })?;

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
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeFlush<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) {
    guard(env, |env| native_flush(env, _obj, handle))
}

fn native_flush<'local>(mut env: JNIEnv<'local>, _obj: JObject<'local>, handle: jlong) {
    // Get stream handle
    let stream_handle = unsafe { NativeStreamHandle::borrow_from_raw(handle) };

    // Block on the async operation
    let result = block_on(async {
        let guard = stream_handle.stream.lock().await;
        let stream = guard.as_ref().ok_or_else(|| {
            databricks_zerobus_ingest_sdk::ZerobusError::InvalidStateError(
                "Stream is closed".to_string(),
            )
        })?;

        stream.flush().await
    });

    if let Err(e) = result {
        throw_from_zerobus_error(&mut env, &e);
    }
}

/// Throw the stream's terminal cause if it failed on its own, else return normally.
///
/// Unlike `nativeFlush`, this reads the published cause directly, so it works even when the
/// stream failed with nothing left unacknowledged.
///
/// # JNI Signature
/// ```java
/// private native void nativeThrowTerminalCause(long handle);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeThrowTerminalCause<
    'local,
>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) {
    guard(env, |env| native_throw_terminal_cause(env, _obj, handle))
}

fn native_throw_terminal_cause<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) {
    let stream_handle = unsafe { NativeStreamHandle::borrow_from_raw(handle) };
    if let Some(e) = block_on(terminal_cause(stream_handle)) {
        throw_from_zerobus_error(&mut env, &e);
    }
}

/// The stream's terminal cause if it failed on its own, else `None`.
async fn terminal_cause(
    handle: &NativeStreamHandle,
) -> Option<databricks_zerobus_ingest_sdk::ZerobusError> {
    let guard = handle.stream.lock().await;
    match guard.as_ref() {
        Some(stream) => stream.published_error().await,
        None => None,
    }
}

/// Close the stream (blocking).
///
/// # JNI Signature
/// ```java
/// private native void nativeClose(long handle);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeClose<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) {
    guard(env, |env| native_close(env, _obj, handle))
}

fn native_close<'local>(mut env: JNIEnv<'local>, _obj: JObject<'local>, handle: jlong) {
    // Get stream handle
    let stream_handle = unsafe { NativeStreamHandle::borrow_from_raw(handle) };

    // Block on the async operation
    let result = block_on(close_native_stream(stream_handle));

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
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeIsClosed<'local>(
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
    // Get stream handle
    let stream_handle = unsafe { NativeStreamHandle::borrow_from_raw(handle) };

    // Check both: wrapper cleared (nativeClose called) or stream internally closed (error/shutdown)
    let is_closed = block_on(async {
        let guard = stream_handle.stream.lock().await;
        match guard.as_ref() {
            None => true,
            Some(stream) => stream.is_closed(),
        }
    });

    if is_closed {
        JNI_TRUE
    } else {
        JNI_FALSE
    }
}

/// Error thrown when an unacknowledged record has a type the Java API cannot represent.
fn unsupported_record_type_error() -> databricks_zerobus_ingest_sdk::ZerobusError {
    databricks_zerobus_ingest_sdk::ZerobusError::InvalidStateError(
        "unacknowledged records include a record type the Java API does not support".to_string(),
    )
}

/// Get unacked records as a list of byte arrays.
///
/// # JNI Signature
/// ```java
/// private native List<byte[]> nativeGetUnackedRecords(long handle);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeGetUnackedRecords<
    'local,
>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) -> JObject<'local> {
    guard(env, |env| native_get_unacked_records(env, _obj, handle))
}

fn native_get_unacked_records<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) -> JObject<'local> {
    // Get stream handle
    let stream_handle = unsafe { NativeStreamHandle::borrow_from_raw(handle) };

    // Block on the async operation
    let result = block_on(async {
        let guard = stream_handle.stream.lock().await;
        let stream = guard.as_ref().ok_or_else(|| {
            databricks_zerobus_ingest_sdk::ZerobusError::InvalidStateError(
                "Stream is closed".to_string(),
            )
        })?;

        stream.get_unacked_records().await
    });

    let records = match result {
        Ok(r) => r,
        Err(e) => {
            throw_from_zerobus_error(&mut env, &e);
            return JObject::null();
        }
    };

    // Create an ArrayList
    let array_list_class = as_jclass(&get_class_cache().array_list_class);

    let list = match env.new_object(&array_list_class, "()V", &[]) {
        Ok(l) => l,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Failed to create ArrayList: {}", e));
            return JObject::null();
        }
    };

    // Add each record to the list
    for record in records {
        let bytes = match record {
            EncodedRecord::Proto(p) => p,
            EncodedRecord::Json(j) => j.into_bytes(),
            #[cfg(feature = "avro")]
            EncodedRecord::Avro(a) => a,
            _ => {
                throw_from_zerobus_error(&mut env, &unsupported_record_type_error());
                return JObject::null();
            }
        };

        let byte_array = match env.byte_array_from_slice(&bytes) {
            Ok(b) => b,
            Err(e) => {
                throw_zerobus_exception(&mut env, &format!("Failed to create byte array: {}", e));
                return JObject::null();
            }
        };

        if let Err(e) = env.call_method(
            &list,
            "add",
            "(Ljava/lang/Object;)Z",
            &[JValue::Object(&byte_array.into())],
        ) {
            throw_zerobus_exception(&mut env, &format!("Failed to add to list: {}", e));
            return JObject::null();
        }
    }

    list
}

#[cfg(test)]
#[path = "stream/tests.rs"]
mod tests;

/// Get unacked batches as a list of EncodedBatch objects.
///
/// # JNI Signature
/// ```java
/// private native List<EncodedBatch> nativeGetUnackedBatches(long handle);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeGetUnackedBatches<
    'local,
>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) -> JObject<'local> {
    guard(env, |env| native_get_unacked_batches(env, _obj, handle))
}

fn native_get_unacked_batches<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) -> JObject<'local> {
    // Get stream handle
    let stream_handle = unsafe { NativeStreamHandle::borrow_from_raw(handle) };

    // Block on the async operation
    let result = block_on(async {
        let guard = stream_handle.stream.lock().await;
        let stream = guard.as_ref().ok_or_else(|| {
            databricks_zerobus_ingest_sdk::ZerobusError::InvalidStateError(
                "Stream is closed".to_string(),
            )
        })?;

        stream.get_unacked_batches().await
    });

    let batches = match result {
        Ok(b) => b,
        Err(e) => {
            throw_from_zerobus_error(&mut env, &e);
            return JObject::null();
        }
    };

    // Create an ArrayList
    let array_list_class = as_jclass(&get_class_cache().array_list_class);

    let encoded_batch_class = as_jclass(&get_class_cache().encoded_batch_class);

    let list = match env.new_object(&array_list_class, "()V", &[]) {
        Ok(l) => l,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Failed to create ArrayList: {}", e));
            return JObject::null();
        }
    };

    // Add each batch to the list
    for batch in batches {
        let (format_code, records): (jint, Vec<Vec<u8>>) = match batch {
            EncodedBatch::Proto(records) => {
                (RecordType::Proto as jint, records.into_iter().collect())
            }
            EncodedBatch::Json(records) => (
                RecordType::Json as jint,
                records.into_iter().map(|r| r.into_bytes()).collect(),
            ),
            #[cfg(feature = "avro")]
            EncodedBatch::Avro(records) => {
                (RecordType::Avro as jint, records.into_iter().collect())
            }
            _ => {
                throw_from_zerobus_error(&mut env, &unsupported_record_type_error());
                return JObject::null();
            }
        };

        // Create inner ArrayList for records
        let records_list = match env.new_object(&array_list_class, "()V", &[]) {
            Ok(l) => l,
            Err(e) => {
                throw_zerobus_exception(
                    &mut env,
                    &format!("Failed to create inner ArrayList: {}", e),
                );
                return JObject::null();
            }
        };

        for record_bytes in records {
            let byte_array = match env.byte_array_from_slice(&record_bytes) {
                Ok(b) => b,
                Err(e) => {
                    throw_zerobus_exception(
                        &mut env,
                        &format!("Failed to create byte array: {}", e),
                    );
                    return JObject::null();
                }
            };

            if let Err(e) = env.call_method(
                &records_list,
                "add",
                "(Ljava/lang/Object;)Z",
                &[JValue::Object(&byte_array.into())],
            ) {
                throw_zerobus_exception(&mut env, &format!("Failed to add to inner list: {}", e));
                return JObject::null();
            }
        }

        // Package-private EncodedBatch(List<byte[]>, int formatCode).
        let batch_obj = match env.new_object(
            &encoded_batch_class,
            "(Ljava/util/List;I)V",
            &[JValue::Object(&records_list), JValue::Int(format_code)],
        ) {
            Ok(b) => b,
            Err(e) => {
                throw_zerobus_exception(&mut env, &format!("Failed to create EncodedBatch: {}", e));
                return JObject::null();
            }
        };

        if let Err(e) = env.call_method(
            &list,
            "add",
            "(Ljava/lang/Object;)Z",
            &[JValue::Object(&batch_obj)],
        ) {
            throw_zerobus_exception(&mut env, &format!("Failed to add batch to list: {}", e));
            return JObject::null();
        }
    }

    list
}

/// Returns a snapshot of the stream's counters. Does not take the stream lock.
///
/// # JNI Signature
/// ```java
/// private native StreamStats nativeGetStats(long handle);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_BaseZerobusStream_nativeGetStats<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    handle: jlong,
) -> JObject<'local> {
    guard_or(env, JObject::null(), |mut env| {
        if handle == 0 {
            throw_zerobus_exception(&mut env, "Stream handle is closed");
            return JObject::null();
        }
        // Safety: the Java side only passes a non-zero handle while it is not destroyed; stats
        // reads and destruction are serialized there.
        let stream_handle = unsafe { NativeStreamHandle::borrow_from_raw(handle) };
        let snapshot = stream_handle.stats.stats();
        #[cfg(feature = "test-helpers")]
        crate::test_helper::park_stats_read();
        crate::stream_stats::stats_to_java(&mut env, &snapshot)
    })
}
