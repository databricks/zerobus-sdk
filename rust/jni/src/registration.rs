//! Register JNI entry points against the package that loaded this library.

use crate::class_cache::{as_jclass, load_class_without_initializing};
use jni::objects::{GlobalRef, JByteArray, JClass, JLongArray, JObject, JString, JThrowable};
use jni::sys::{jboolean, jint, jlong, jstring};
use jni::{JNIEnv, NativeMethod};
use std::ffi::c_void;
#[cfg(feature = "test-helpers")]
use std::sync::OnceLock;

const SDK_PACKAGE_PLACEHOLDER: &str = "$SDK_PACKAGE$";

type AbiStaticInt = for<'local> extern "system" fn(JNIEnv<'local>, JClass<'local>) -> jint;
type AbiStaticLong3Strings = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JClass<'local>,
    JString<'local>,
    JString<'local>,
    JString<'local>,
) -> jlong;
type AbiStaticLong3StringsBool = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JClass<'local>,
    JString<'local>,
    JString<'local>,
    JString<'local>,
    jboolean,
) -> jlong;
type AbiStaticLong3StringsBoolObject = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JClass<'local>,
    JString<'local>,
    JString<'local>,
    JString<'local>,
    jboolean,
    JObject<'local>,
) -> jlong;
type AbiStaticLongString =
    for<'local> extern "system" fn(JNIEnv<'local>, JClass<'local>, JString<'local>) -> jlong;
type AbiStaticVoidLong = for<'local> extern "system" fn(JNIEnv<'local>, JClass<'local>, jlong);
type AbiStaticToken = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JClass<'local>,
    JString<'local>,
    JString<'local>,
    JString<'local>,
    JString<'local>,
    JString<'local>,
    JLongArray<'local>,
) -> jstring;
type AbiInstanceCreateStream = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JString<'local>,
    JByteArray<'local>,
    JString<'local>,
    JString<'local>,
    JString<'local>,
    JObject<'local>,
    jint,
) -> JObject<'local>;
type AbiInstanceCreateStreamWithHeaders = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JString<'local>,
    JByteArray<'local>,
    JString<'local>,
    JString<'local>,
    JString<'local>,
    JObject<'local>,
    JObject<'local>,
    jint,
) -> JObject<'local>;
type AbiInstanceCreateStreamFederated = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JString<'local>,
    JByteArray<'local>,
    JString<'local>,
    JObject<'local>,
    JString<'local>,
    JString<'local>,
    JObject<'local>,
    jint,
) -> JObject<'local>;
type AbiInstanceCreateStreamPat = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JString<'local>,
    JByteArray<'local>,
    JString<'local>,
    JString<'local>,
    JObject<'local>,
    jint,
) -> JObject<'local>;
type AbiInstanceCreateMultiplexed = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JString<'local>,
    JByteArray<'local>,
    JString<'local>,
    JString<'local>,
    JString<'local>,
    JObject<'local>,
    JObject<'local>,
    jint,
    JObject<'local>,
    jint,
) -> JObject<'local>;
type AbiInstanceCreateMultiplexedFederated = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JString<'local>,
    JByteArray<'local>,
    JString<'local>,
    JObject<'local>,
    JString<'local>,
    JString<'local>,
    JObject<'local>,
    jint,
    JObject<'local>,
    jint,
) -> JObject<'local>;
type AbiInstanceCreateMultiplexedPat = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JString<'local>,
    JByteArray<'local>,
    JString<'local>,
    JString<'local>,
    JObject<'local>,
    jint,
    JObject<'local>,
    jint,
) -> JObject<'local>;
type AbiInstanceCreatePersistent = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JString<'local>,
    JByteArray<'local>,
    JString<'local>,
    JString<'local>,
    JObject<'local>,
    JObject<'local>,
    jint,
    JString<'local>,
) -> JObject<'local>;
type AbiInstanceCreateArrow = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JString<'local>,
    JByteArray<'local>,
    JString<'local>,
    JString<'local>,
    JObject<'local>,
) -> JObject<'local>;
type AbiInstanceCreateArrowWithHeaders = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JString<'local>,
    JByteArray<'local>,
    JString<'local>,
    JString<'local>,
    JObject<'local>,
    JObject<'local>,
) -> JObject<'local>;
type AbiInstanceCreateArrowFederated = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JString<'local>,
    JByteArray<'local>,
    JObject<'local>,
    JString<'local>,
    JString<'local>,
    JObject<'local>,
) -> JObject<'local>;
type AbiInstanceVoidLong = for<'local> extern "system" fn(JNIEnv<'local>, JObject<'local>, jlong);
type AbiInstanceIngestRecord = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JByteArray<'local>,
) -> JObject<'local>;
type AbiInstanceIngestRecordOffset = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JByteArray<'local>,
) -> jlong;
type AbiInstanceIngestRecordsOffset = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JObject<'local>,
) -> jlong;
type AbiInstanceWait =
    for<'local> extern "system" fn(JNIEnv<'local>, JObject<'local>, jlong, jlong);
type AbiInstanceClosed =
    for<'local> extern "system" fn(JNIEnv<'local>, JObject<'local>, jlong) -> jboolean;
type AbiInstanceGetObject =
    for<'local> extern "system" fn(JNIEnv<'local>, JObject<'local>, jlong) -> JObject<'local>;
type AbiStaticLongStringResult =
    for<'local> extern "system" fn(JNIEnv<'local>, JClass<'local>, jlong) -> jstring;
type AbiStaticLongLong =
    for<'local> extern "system" fn(JNIEnv<'local>, JClass<'local>, jlong) -> jlong;
type AbiInstanceMessageIngest = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JByteArray<'local>,
) -> jlong;
type AbiInstanceArrowBatch = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JObject<'local>,
    jlong,
    JByteArray<'local>,
) -> jlong;
#[cfg(feature = "test-helpers")]
type AbiStaticStringObject = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JClass<'local>,
    JString<'local>,
) -> JObject<'local>;
#[cfg(feature = "test-helpers")]
type AbiStaticObjectObject = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JClass<'local>,
    JObject<'local>,
) -> JObject<'local>;
#[cfg(feature = "test-helpers")]
type AbiStaticVoid = for<'local> extern "system" fn(JNIEnv<'local>, JClass<'local>);
#[cfg(feature = "test-helpers")]
type AbiStaticRunnableObject = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JClass<'local>,
    JObject<'local>,
) -> JObject<'local>;
#[cfg(feature = "test-helpers")]
type AbiStaticAckIntObject = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JClass<'local>,
    JObject<'local>,
    jint,
) -> JObject<'local>;
#[cfg(feature = "test-helpers")]
type AbiStaticObjectArray =
    for<'local> extern "system" fn(JNIEnv<'local>, JClass<'local>) -> JObject<'local>;
#[cfg(feature = "test-helpers")]
type AbiStaticObject =
    for<'local> extern "system" fn(JNIEnv<'local>, JClass<'local>) -> JObject<'local>;
#[cfg(feature = "test-helpers")]
type AbiStaticMockScript = for<'local> extern "system" fn(
    JNIEnv<'local>,
    JClass<'local>,
    JString<'local>,
    JString<'local>,
    jint,
    JString<'local>,
);

struct NativeRegistration {
    class_name: &'static str,
    method_name: &'static str,
    descriptor_template: &'static str,
    #[cfg_attr(not(feature = "test-helpers"), allow(dead_code))]
    is_static: bool,
    #[cfg(test)]
    rust_function: &'static str,
    function_pointer: usize,
}

macro_rules! static_method {
    ($class:literal, $name:literal, $descriptor:literal, $function:path, $abi:ty) => {{
        let function: $abi = $function;
        NativeRegistration {
            class_name: $class,
            method_name: $name,
            descriptor_template: $descriptor,
            is_static: true,
            #[cfg(test)]
            rust_function: stringify!($function),
            function_pointer: function as *const () as usize,
        }
    }};
}

macro_rules! instance_method {
    ($class:literal, $name:literal, $descriptor:literal, $function:path, $abi:ty) => {{
        let function: $abi = $function;
        NativeRegistration {
            class_name: $class,
            method_name: $name,
            descriptor_template: $descriptor,
            is_static: false,
            #[cfg(test)]
            rust_function: stringify!($function),
            function_pointer: function as *const () as usize,
        }
    }};
}

fn native_registrations() -> Vec<NativeRegistration> {
    #[allow(unused_mut)]
    let mut registrations = vec![
        static_method!("NativeLoader", "nativeAbiVersion", "()I", crate::Java_com_databricks_zerobus_NativeLoader_nativeAbiVersion, AbiStaticInt),
        static_method!("ZerobusSdk", "nativeCreate", "(Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)J", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreate, AbiStaticLong3Strings),
        static_method!("ZerobusSdk", "nativeCreateWithConnectionPerStream", "(Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Z)J", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateWithConnectionPerStream, AbiStaticLong3StringsBool),
        static_method!("ZerobusSdk", "nativeCreateWithOptions", "(Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;ZL$SDK_PACKAGE$/TlsOptions;)J", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateWithOptions, AbiStaticLong3StringsBoolObject),
        static_method!("ZerobusSdk", "nativeCreateNoTls", "(Ljava/lang/String;)J", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateNoTls, AbiStaticLongString),
        static_method!("ZerobusSdk", "nativeDestroy", "(J)V", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeDestroy, AbiStaticVoidLong),
        static_method!("ZerobusSdk", "nativeGetToken", "(Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;[J)Ljava/lang/String;", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeGetToken, AbiStaticToken),
        instance_method!("ZerobusSdk", "nativeCreateStream", "(JLjava/lang/String;[BLjava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/Object;I)Ljava/util/concurrent/CompletableFuture;", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStream, AbiInstanceCreateStream),
        instance_method!("ZerobusSdk", "nativeCreateStreamWithHeadersProvider", "(JLjava/lang/String;[BLjava/lang/String;Ljava/lang/String;Ljava/lang/String;L$SDK_PACKAGE$/HeadersProvider;Ljava/lang/Object;I)Ljava/util/concurrent/CompletableFuture;", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStreamWithHeadersProvider, AbiInstanceCreateStreamWithHeaders),
        instance_method!("ZerobusSdk", "nativeCreateStreamWithFederatedAuth", "(JLjava/lang/String;[BLjava/lang/String;L$SDK_PACKAGE$/IdpTokenSupplier;Ljava/lang/String;Ljava/lang/String;Ljava/lang/Object;I)Ljava/util/concurrent/CompletableFuture;", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStreamWithFederatedAuth, AbiInstanceCreateStreamFederated),
        instance_method!("ZerobusSdk", "nativeCreateStreamWithPat", "(JLjava/lang/String;[BLjava/lang/String;Ljava/lang/String;Ljava/lang/Object;I)Ljava/util/concurrent/CompletableFuture;", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStreamWithPat, AbiInstanceCreateStreamPat),
        instance_method!("ZerobusSdk", "nativeCreateMultiplexedStream", "(JLjava/lang/String;[BLjava/lang/String;Ljava/lang/String;Ljava/lang/String;L$SDK_PACKAGE$/HeadersProvider;Ljava/lang/Object;IL$SDK_PACKAGE$/MultiplexedAckCallback;I)Ljava/util/concurrent/CompletableFuture;", crate::multiplexed::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateMultiplexedStream, AbiInstanceCreateMultiplexed),
        instance_method!("ZerobusSdk", "nativeCreateMultiplexedStreamWithFederatedAuth", "(JLjava/lang/String;[BLjava/lang/String;L$SDK_PACKAGE$/IdpTokenSupplier;Ljava/lang/String;Ljava/lang/String;Ljava/lang/Object;IL$SDK_PACKAGE$/MultiplexedAckCallback;I)Ljava/util/concurrent/CompletableFuture;", crate::multiplexed::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateMultiplexedStreamWithFederatedAuth, AbiInstanceCreateMultiplexedFederated),
        instance_method!("ZerobusSdk", "nativeCreateMultiplexedStreamWithPat", "(JLjava/lang/String;[BLjava/lang/String;Ljava/lang/String;Ljava/lang/Object;IL$SDK_PACKAGE$/MultiplexedAckCallback;I)Ljava/util/concurrent/CompletableFuture;", crate::multiplexed::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateMultiplexedStreamWithPat, AbiInstanceCreateMultiplexedPat),
        instance_method!("ZerobusSdk", "nativeCreatePersistentStream", "(JLjava/lang/String;[BLjava/lang/String;Ljava/lang/String;L$SDK_PACKAGE$/HeadersProvider;Ljava/lang/Object;ILjava/lang/String;)Ljava/util/concurrent/CompletableFuture;", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreatePersistentStream, AbiInstanceCreatePersistent),
        instance_method!("ZerobusSdk", "nativeCreateArrowStream", "(JLjava/lang/String;[BLjava/lang/String;Ljava/lang/String;Ljava/lang/Object;)Ljava/util/concurrent/CompletableFuture;", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateArrowStream, AbiInstanceCreateArrow),
        instance_method!("ZerobusSdk", "nativeCreateArrowStreamWithHeadersProvider", "(JLjava/lang/String;[BLjava/lang/String;Ljava/lang/String;L$SDK_PACKAGE$/HeadersProvider;Ljava/lang/Object;)Ljava/util/concurrent/CompletableFuture;", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateArrowStreamWithHeadersProvider, AbiInstanceCreateArrowWithHeaders),
        instance_method!("ZerobusSdk", "nativeCreateArrowStreamWithFederatedAuth", "(JLjava/lang/String;[BL$SDK_PACKAGE$/IdpTokenSupplier;Ljava/lang/String;Ljava/lang/String;Ljava/lang/Object;)Ljava/util/concurrent/CompletableFuture;", crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateArrowStreamWithFederatedAuth, AbiInstanceCreateArrowFederated),
        static_method!("BaseZerobusMultiplexedStream", "nativeDestroy", "(J)V", crate::multiplexed::Java_com_databricks_zerobus_BaseZerobusMultiplexedStream_nativeDestroy, AbiStaticVoidLong),
        instance_method!("BaseZerobusMultiplexedStream", "nativeIngestRecord", "(J[B)J", crate::multiplexed::Java_com_databricks_zerobus_BaseZerobusMultiplexedStream_nativeIngestRecord, AbiInstanceMessageIngest),
        instance_method!("BaseZerobusMultiplexedStream", "nativeIngestRecords", "(JLjava/util/List;)J", crate::multiplexed::Java_com_databricks_zerobus_BaseZerobusMultiplexedStream_nativeIngestRecords, AbiInstanceIngestRecordsOffset),
        instance_method!("BaseZerobusMultiplexedStream", "nativeWaitForMessageId", "(JJ)V", crate::multiplexed::Java_com_databricks_zerobus_BaseZerobusMultiplexedStream_nativeWaitForMessageId, AbiInstanceWait),
        instance_method!("BaseZerobusMultiplexedStream", "nativeFlush", "(J)V", crate::multiplexed::Java_com_databricks_zerobus_BaseZerobusMultiplexedStream_nativeFlush, AbiInstanceVoidLong),
        instance_method!("BaseZerobusMultiplexedStream", "nativeClose", "(J)V", crate::multiplexed::Java_com_databricks_zerobus_BaseZerobusMultiplexedStream_nativeClose, AbiInstanceVoidLong),
        instance_method!("BaseZerobusMultiplexedStream", "nativeIsClosed", "(J)Z", crate::multiplexed::Java_com_databricks_zerobus_BaseZerobusMultiplexedStream_nativeIsClosed, AbiInstanceClosed),
        instance_method!("BaseZerobusMultiplexedStream", "nativeGetUnackedBatches", "(J)Ljava/util/List;", crate::multiplexed::Java_com_databricks_zerobus_BaseZerobusMultiplexedStream_nativeGetUnackedBatches, AbiInstanceGetObject),
        static_method!("BaseZerobusStream", "nativeDestroy", "(J)V", crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeDestroy, AbiStaticVoidLong),
        instance_method!("BaseZerobusStream", "nativeIngestRecord", "(J[B)Ljava/util/concurrent/CompletableFuture;", crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeIngestRecord, AbiInstanceIngestRecord),
        instance_method!("BaseZerobusStream", "nativeIngestRecordOffset", "(J[B)J", crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeIngestRecordOffset, AbiInstanceIngestRecordOffset),
        instance_method!("BaseZerobusStream", "nativeIngestRecordsOffset", "(JLjava/util/List;)J", crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeIngestRecordsOffset, AbiInstanceIngestRecordsOffset),
        instance_method!("BaseZerobusStream", "nativeWaitForOffset", "(JJ)V", crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeWaitForOffset, AbiInstanceWait),
        instance_method!("BaseZerobusStream", "nativeFlush", "(J)V", crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeFlush, AbiInstanceVoidLong),
        instance_method!("BaseZerobusStream", "nativeClose", "(J)V", crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeClose, AbiInstanceVoidLong),
        instance_method!("BaseZerobusStream", "nativeIsClosed", "(J)Z", crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeIsClosed, AbiInstanceClosed),
        instance_method!("BaseZerobusStream", "nativeGetUnackedRecords", "(J)Ljava/util/List;", crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeGetUnackedRecords, AbiInstanceGetObject),
        instance_method!("BaseZerobusStream", "nativeGetUnackedBatches", "(J)Ljava/util/List;", crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeGetUnackedBatches, AbiInstanceGetObject),
        static_method!("BasePersistentStream", "nativeDestroy", "(J)V", crate::Java_com_databricks_zerobus_BasePersistentStream_nativeDestroy, AbiStaticVoidLong),
        static_method!("BasePersistentStream", "nativeStreamId", "(J)Ljava/lang/String;", crate::Java_com_databricks_zerobus_BasePersistentStream_nativeStreamId, AbiStaticLongStringResult),
        static_method!("BasePersistentStream", "nativeResumeWatermark", "(J)J", crate::Java_com_databricks_zerobus_BasePersistentStream_nativeResumeWatermark, AbiStaticLongLong),
        instance_method!("BasePersistentStream", "nativeIngestRecordOffset", "(J[B)J", crate::Java_com_databricks_zerobus_BasePersistentStream_nativeIngestRecordOffset, AbiInstanceIngestRecordOffset),
        instance_method!("BasePersistentStream", "nativeIngestRecordsOffset", "(JLjava/util/List;)J", crate::Java_com_databricks_zerobus_BasePersistentStream_nativeIngestRecordsOffset, AbiInstanceIngestRecordsOffset),
        instance_method!("BasePersistentStream", "nativeWaitForOffset", "(JJ)V", crate::Java_com_databricks_zerobus_BasePersistentStream_nativeWaitForOffset, AbiInstanceWait),
        instance_method!("BasePersistentStream", "nativeFlush", "(J)V", crate::Java_com_databricks_zerobus_BasePersistentStream_nativeFlush, AbiInstanceVoidLong),
        instance_method!("BasePersistentStream", "nativeClose", "(J)V", crate::Java_com_databricks_zerobus_BasePersistentStream_nativeClose, AbiInstanceVoidLong),
        instance_method!("BasePersistentStream", "nativeIsClosed", "(J)Z", crate::Java_com_databricks_zerobus_BasePersistentStream_nativeIsClosed, AbiInstanceClosed),
        static_method!("ZerobusArrowStream", "nativeDestroy", "(J)V", crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeDestroy, AbiStaticVoidLong),
        instance_method!("ZerobusArrowStream", "nativeIngestBatch", "(J[B)J", crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeIngestBatch, AbiInstanceArrowBatch),
        instance_method!("ZerobusArrowStream", "nativeWaitForOffset", "(JJ)V", crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeWaitForOffset, AbiInstanceWait),
        instance_method!("ZerobusArrowStream", "nativeFlush", "(J)V", crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeFlush, AbiInstanceVoidLong),
        instance_method!("ZerobusArrowStream", "nativeClose", "(J)V", crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeClose, AbiInstanceVoidLong),
        instance_method!("ZerobusArrowStream", "nativeIsClosed", "(J)Z", crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeIsClosed, AbiInstanceClosed),
        instance_method!("ZerobusArrowStream", "nativeGetTableName", "(J)Ljava/lang/String;", crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeGetTableName, AbiInstanceGetObject),
        instance_method!("ZerobusArrowStream", "nativeGetUnackedBatches", "(J)Ljava/util/List;", crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeGetUnackedBatches, AbiInstanceGetObject),
    ];

    #[cfg(feature = "test-helpers")]
    registrations.extend(vec![
        static_method!("NativeTestHelper", "nativeTestFindClassFromDaemonThread", "(Ljava/lang/String;)Ljava/lang/String;", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestFindClassFromDaemonThread, AbiStaticStringObject),
        static_method!("NativeTestHelper", "nativeTestFindClassFromDaemonThreadCached", "(Ljava/lang/String;)Ljava/lang/String;", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestFindClassFromDaemonThreadCached, AbiStaticStringObject),
        static_method!("NativeTestHelper", "nativeTestHeadersProviderCallbacks", "(L$SDK_PACKAGE$/HeadersProvider;)Ljava/lang/String;", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestHeadersProviderCallbacks, AbiStaticObjectObject),
        static_method!("NativeTestHelper", "nativeTestHeadersProviderSerialization", "(L$SDK_PACKAGE$/HeadersProvider;)Ljava/lang/String;", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestHeadersProviderSerialization, AbiStaticObjectObject),
        static_method!("NativeTestHelper", "nativeTestPanic", "()V", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestPanic, AbiStaticVoid),
        static_method!("NativeTestHelper", "nativeTestBlockOn", "()V", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestBlockOn, AbiStaticVoid),
        static_method!("NativeTestHelper", "nativeTestRunOnRuntimeWorker", "(Ljava/lang/Runnable;)Ljava/lang/String;", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestRunOnRuntimeWorker, AbiStaticRunnableObject),
        static_method!("NativeTestHelper", "nativeTestAckCallbackExceptions", "(L$SDK_PACKAGE$/AckCallback;I)Ljava/lang/String;", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestAckCallbackExceptions, AbiStaticAckIntObject),
        static_method!("NativeTestHelper", "nativeTestAckCallbackOnRuntimeWorker", "(L$SDK_PACKAGE$/AckCallback;)Ljava/lang/String;", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestAckCallbackOnRuntimeWorker, AbiStaticObjectObject),
        static_method!("NativeTestHelper", "nativeTestIdpTokenSupplierCallbacks", "(L$SDK_PACKAGE$/IdpTokenSupplier;)Ljava/lang/String;", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestIdpTokenSupplierCallbacks, AbiStaticObjectObject),
        static_method!("NativeTestHelper", "nativeTestFederatedProviderSupplierError", "(L$SDK_PACKAGE$/IdpTokenSupplier;)Ljava/lang/String;", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestFederatedProviderSupplierError, AbiStaticObjectObject),
        static_method!("NativeTestHelper", "nativeTestStartMockServer", "()Ljava/lang/String;", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestStartMockServer, AbiStaticObject),
        static_method!("NativeTestHelper", "nativeTestScriptMockServer", "(Ljava/lang/String;Ljava/lang/String;ILjava/lang/String;)V", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestScriptMockServer, AbiStaticMockScript),
        static_method!("NativeTestHelper", "nativeTestMockServerWriteCount", "(Ljava/lang/String;)J", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestMockServerWriteCount, AbiStaticLongString),
        static_method!("NativeTestHelper", "nativeTestRegisteredMethods", "()[Ljava/lang/String;", crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestRegisteredMethods, AbiStaticObjectArray),
    ]);

    registrations
}

struct ClassRegistration {
    class_path: String,
    class: GlobalRef,
    methods: Vec<NativeMethod>,
    method_names: Vec<&'static str>,
}

pub(crate) struct NativeRegistrationPlan {
    classes: Vec<ClassRegistration>,
    #[cfg(feature = "test-helpers")]
    registered_methods: Vec<String>,
    registered_class_count: usize,
}

pub(crate) fn prepare_native_methods(
    env: &mut JNIEnv,
    class_loader: &GlobalRef,
    package_name: &str,
) -> Result<NativeRegistrationPlan, String> {
    let registrations = native_registrations();
    let mut class_names = Vec::new();
    for registration in &registrations {
        if !class_names.contains(&registration.class_name) {
            class_names.push(registration.class_name);
        }
    }

    let mut classes = Vec::new();
    #[cfg(feature = "test-helpers")]
    let mut registered_methods = Vec::new();
    for class_name in class_names {
        let class_path = format!("{}/{}", package_name, class_name);
        let class = load_class_without_initializing(env, class_loader, &class_path)?;
        let mut methods = Vec::new();
        let mut method_names = Vec::new();
        for registration in registrations
            .iter()
            .filter(|registration| registration.class_name == class_name)
        {
            let descriptor = registration
                .descriptor_template
                .replace(SDK_PACKAGE_PLACEHOLDER, package_name);
            if descriptor.contains(SDK_PACKAGE_PLACEHOLDER) {
                return Err(format!(
                    "Unresolved SDK package placeholder in {}.{}",
                    class_path, registration.method_name
                ));
            }
            method_names.push(registration.method_name);
            #[cfg(feature = "test-helpers")]
            registered_methods.push(format!(
                "{}#{}{}|static={}",
                class_path, registration.method_name, descriptor, registration.is_static
            ));
            methods.push(NativeMethod {
                name: registration.method_name.into(),
                sig: descriptor.into(),
                fn_ptr: registration.function_pointer as *mut c_void,
            });
        }
        classes.push(ClassRegistration {
            class_path,
            class,
            methods,
            method_names,
        });
    }

    Ok(NativeRegistrationPlan {
        classes,
        #[cfg(feature = "test-helpers")]
        registered_methods,
        registered_class_count: 0,
    })
}

pub(crate) fn register_native_methods(
    env: &mut JNIEnv,
    plan: &mut NativeRegistrationPlan,
) -> Result<(), String> {
    for index in 0..plan.classes.len() {
        let class = &plan.classes[index];
        if let Err(error) = env.register_native_methods(as_jclass(&class.class), &class.methods) {
            let message = format!(
                "Failed to register native methods for {}.{}: {}",
                class.class_path,
                class.method_names.join(", "),
                error
            );
            rollback_native_methods_from(env, plan, index + 1);
            return Err(message);
        }
        plan.registered_class_count += 1;
    }
    Ok(())
}

pub(crate) fn rollback_native_methods(env: &mut JNIEnv, plan: &mut NativeRegistrationPlan) {
    rollback_native_methods_from(env, plan, plan.registered_class_count);
}

fn rollback_native_methods_from<'local>(
    env: &mut JNIEnv<'local>,
    plan: &mut NativeRegistrationPlan,
    count: usize,
) {
    let pending_exception = take_pending_exception(env);
    for class in plan.classes.iter().take(count).rev() {
        if let Err(error) = env.unregister_native_methods(as_jclass(&class.class)) {
            tracing::error!(
                "Failed to unregister JNI methods for {}: {}",
                class.class_path,
                error
            );
            if env.exception_check().unwrap_or(false) {
                let _ = env.exception_clear();
            }
        }
    }
    plan.registered_class_count = 0;
    restore_pending_exception(env, pending_exception);
}

#[cfg(feature = "test-helpers")]
pub(crate) fn publish_registered_methods(plan: &NativeRegistrationPlan) -> Result<(), String> {
    REGISTERED_METHODS
        .set(plan.registered_methods.clone())
        .map_err(|_| "Native methods already registered".to_string())
}

fn take_pending_exception<'local>(env: &mut JNIEnv<'local>) -> Option<JThrowable<'local>> {
    if !env.exception_check().unwrap_or(false) {
        return None;
    }
    let throwable = env.exception_occurred().ok();
    let _ = env.exception_clear();
    throwable
}

fn restore_pending_exception<'local>(
    env: &mut JNIEnv<'local>,
    throwable: Option<JThrowable<'local>>,
) {
    if let Some(throwable) = throwable {
        if let Err(error) = env.throw(throwable) {
            tracing::error!("Failed to restore JNI exception after rollback: {}", error);
        }
    }
}

#[cfg(feature = "test-helpers")]
static REGISTERED_METHODS: OnceLock<Vec<String>> = OnceLock::new();

#[cfg(feature = "test-helpers")]
pub(crate) fn registered_native_methods() -> &'static [String] {
    REGISTERED_METHODS
        .get()
        .map(Vec::as_slice)
        .unwrap_or_default()
}

#[cfg(test)]
fn export_symbol(registration: &NativeRegistration) -> &str {
    registration
        .rust_function
        .rsplit("::")
        .next()
        .unwrap()
        .trim()
}

#[cfg(test)]
pub(crate) fn contains_handler(symbol: &str) -> bool {
    native_registrations()
        .iter()
        .any(|registration| export_symbol(registration) == symbol)
}

#[cfg(test)]
pub(crate) fn java_declares_native_method(symbol: &str) -> bool {
    let Some(symbol) = symbol.strip_prefix("Java_com_databricks_zerobus_") else {
        return false;
    };
    let Some((class_name, method_name)) = symbol.split_once('_') else {
        return false;
    };
    let source_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../java/src/main/java/com/databricks/zerobus")
        .join(format!("{}.java", class_name));
    let Ok(source) = std::fs::read_to_string(source_path) else {
        return false;
    };
    let method_declaration = format!("{}(", method_name.replace("_1", "_"));
    source.lines().any(|line| {
        let line = line.trim();
        !line.starts_with("//") && line.contains("native") && line.contains(&method_declaration)
    })
}

#[cfg(test)]
mod tests {
    use super::{
        export_symbol, java_declares_native_method, native_registrations, SDK_PACKAGE_PLACEHOLDER,
    };

    #[test]
    fn registration_names_match_java_native_methods() {
        for registration in native_registrations() {
            assert!(!registration.method_name.is_empty());
            assert!(
                java_declares_native_method(export_symbol(&registration)),
                "{} has no matching Java native method",
                export_symbol(&registration)
            );
            assert!(!registration
                .descriptor_template
                .contains("com/databricks/zerobus"));
            if registration.descriptor_template.contains("$SDK_") {
                assert!(registration
                    .descriptor_template
                    .contains(SDK_PACKAGE_PLACEHOLDER));
            }
        }
    }
}
