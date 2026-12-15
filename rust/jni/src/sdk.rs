//! JNI bindings for ZerobusSdk.
//!
//! This module provides JNI functions for creating and managing ZerobusSdk instances.

use crate::arrow_stream::NativeArrowStreamHandle;
use crate::async_bridge::{create_completable_future, spawn_and_complete};
use crate::errors::{
    guard, guard_or, throw_from_zerobus_error, throw_non_retriable_exception,
    throw_zerobus_exception,
};
use crate::federated_auth::java_idp_token_supplier;
use crate::headers_provider::JavaHeadersProvider;
use crate::options::{
    apply_arrow_stream_options, apply_stream_options, extract_arrow_stream_options,
    extract_stream_options,
};
use crate::runtime::block_on;
use crate::stream::NativeStreamHandle;
use crate::tls_options::extract_tls_options;
use databricks_zerobus_ingest_sdk::{
    HeadersProvider, IdpTokenSupplier, RecordType, StreamBuilder, TlsSettings, ZerobusSdk,
};
use jni::objects::{JByteArray, JClass, JObject, JString};
use jni::sys::{jboolean, jint, jlong, JNI_FALSE};
use jni::JNIEnv;
use std::sync::Arc;

/// Native ABI version; bump in lockstep with Java's `NativeLoader.EXPECTED_NATIVE_ABI` whenever
/// native method signatures change, so a stale library is rejected at load.
const NATIVE_ABI_VERSION: jint = 6;

/// # JNI Signature
/// ```java
/// private static native int nativeAbiVersion();
/// ```
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_NativeLoader_nativeAbiVersion<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> jint {
    guard(env, |_env| NATIVE_ABI_VERSION)
}

/// Native SDK handle stored in Java.
pub struct NativeSdkHandle {
    pub sdk: Arc<ZerobusSdk>,
}

impl NativeSdkHandle {
    pub fn new(sdk: ZerobusSdk) -> Self {
        Self { sdk: Arc::new(sdk) }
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

/// How a stream created over JNI authenticates.
pub(crate) enum JniStreamAuth {
    /// OAuth client credentials.
    OAuth {
        client_id: String,
        client_secret: String,
    },
    /// A Java `HeadersProvider`.
    HeadersProvider(Arc<dyn HeadersProvider>),
    /// External-IdP federation. `client_id` is `None` for account-level
    /// federation, or the service principal client_id for workload identity
    /// federation.
    Federated {
        idp_token_supplier: IdpTokenSupplier,
        client_id: Option<String>,
    },
    /// A Databricks personal access token (Private Preview). No `Debug`, so
    /// the token can't end up in a formatted message.
    PersonalAccessToken { token: String },
}

impl JniStreamAuth {
    /// The OAuth credentials kept on the native stream handle. Empty for the
    /// other modes; recreation reuses the stream's headers provider instead.
    fn stored_credentials(&self) -> (String, String) {
        match self {
            Self::OAuth {
                client_id,
                client_secret,
            } => (client_id.clone(), client_secret.clone()),
            Self::HeadersProvider(_)
            | Self::Federated { .. }
            | Self::PersonalAccessToken { .. } => (String::new(), String::new()),
        }
    }

    fn apply(self, builder: StreamBuilder<'_>) -> StreamBuilder<'_> {
        match self {
            Self::OAuth {
                client_id,
                client_secret,
            } => builder.oauth(client_id, client_secret),
            Self::HeadersProvider(provider) => builder.headers_provider(provider),
            Self::Federated {
                idp_token_supplier,
                client_id,
            } => builder.federated_auth(idp_token_supplier, client_id),
            Self::PersonalAccessToken { token } => builder.personal_access_token(token),
        }
    }
}

/// Reads OAuth credentials, or a `HeadersProvider` when one is passed (the
/// credentials are then empty and ignored).
pub(crate) fn extract_oauth_or_headers_provider_auth(
    env: &mut JNIEnv<'_>,
    client_id: &JString<'_>,
    client_secret: &JString<'_>,
    headers_provider: &JObject<'_>,
) -> Result<JniStreamAuth, String> {
    let client_id: String = env
        .get_string(client_id)
        .map_err(|e| format!("Invalid client ID: {}", e))?
        .into();
    let client_secret: String = env
        .get_string(client_secret)
        .map_err(|e| format!("Invalid client secret: {}", e))?
        .into();

    if headers_provider.is_null() {
        return Ok(JniStreamAuth::OAuth {
            client_id,
            client_secret,
        });
    }
    let provider_ref = env
        .new_global_ref(headers_provider)
        .map_err(|e| format!("Failed to retain headers provider: {}", e))?;
    Ok(JniStreamAuth::HeadersProvider(
        JavaHeadersProvider::new(provider_ref).into_arc(),
    ))
}

/// Reads the federation parameters passed by the Java `FederatedToken`.
fn extract_federated_auth(
    env: &mut JNIEnv<'_>,
    idp_token_supplier: &JObject<'_>,
    federated_client_id: &JString<'_>,
    cache_identity: &JString<'_>,
) -> Result<JniStreamAuth, String> {
    if idp_token_supplier.is_null() {
        return Err("IdP token supplier must not be null".to_string());
    }
    let client_id: Option<String> = if federated_client_id.is_null() {
        None
    } else {
        Some(
            env.get_string(federated_client_id)
                .map_err(|e| format!("Invalid federated client ID: {}", e))?
                .into(),
        )
    };
    if cache_identity.is_null() {
        return Err("Federated cache identity must not be null".to_string());
    }
    let cache_identity: String = env
        .get_string(cache_identity)
        .map_err(|e| format!("Invalid federated cache identity: {}", e))?
        .into();
    let supplier_ref = env
        .new_global_ref(idp_token_supplier)
        .map_err(|e| format!("Failed to retain IdP token supplier: {}", e))?;
    Ok(JniStreamAuth::Federated {
        idp_token_supplier: java_idp_token_supplier(supplier_ref, cache_identity),
        client_id,
    })
}

/// Reads the personal access token passed by the Java builder. The errors
/// never include the token or the underlying JNI error. An empty token is
/// left to the SDK, which rejects it when the stream is built.
fn extract_personal_access_token(
    env: &mut JNIEnv<'_>,
    token: &JString<'_>,
) -> Result<JniStreamAuth, String> {
    if token.is_null() {
        return Err("Personal access token must not be null".to_string());
    }
    let token: String = env
        .get_string(token)
        .map_err(|_| "Failed to read the personal access token".to_string())?
        .into();
    Ok(JniStreamAuth::PersonalAccessToken { token })
}

fn create_sdk<'local>(
    env: &mut JNIEnv<'local>,
    server_endpoint: JString<'local>,
    unity_catalog_endpoint: JString<'local>,
    application_name: JString<'local>,
    producer_id: JString<'local>,
    connection_per_stream: bool,
    tls: Option<TlsSettings>,
) -> jlong {
    // Extract the endpoint strings
    let server_endpoint: String = match env.get_string(&server_endpoint) {
        Ok(s) => s.into(),
        Err(e) => {
            throw_zerobus_exception(env, &format!("Invalid server endpoint: {}", e));
            return 0;
        }
    };

    let unity_catalog_endpoint: String = match env.get_string(&unity_catalog_endpoint) {
        Ok(s) => s.into(),
        Err(e) => {
            throw_zerobus_exception(env, &format!("Invalid Unity Catalog endpoint: {}", e));
            return 0;
        }
    };

    let application_name: Option<String> = if application_name.is_null() {
        None
    } else {
        match env.get_string(&application_name) {
            Ok(s) => Some(s.into()),
            Err(e) => {
                throw_zerobus_exception(env, &format!("Invalid application name: {}", e));
                return 0;
            }
        }
    };

    let producer_id: Option<String> = if producer_id.is_null() {
        None
    } else {
        match env.get_string(&producer_id) {
            Ok(s) => Some(s.into()),
            // A Java exception is already pending; JNI calls are not allowed
            // until it is cleared, so leave it for the caller.
            Err(jni::errors::Error::JavaException) => return 0,
            Err(e) => {
                throw_non_retriable_exception(env, &format!("Invalid producer id: {}", e));
                return 0;
            }
        }
    };

    // Create the SDK
    let sdk_identifier = format!("zerobus-sdk-java/{}", env!("CARGO_PKG_VERSION"));
    let builder = ZerobusSdk::builder()
        .endpoint(server_endpoint)
        .unity_catalog_url(unity_catalog_endpoint)
        .sdk_identifier(sdk_identifier)
        .connection_per_stream(connection_per_stream);
    let builder = match application_name {
        Some(name) => builder.application_name(name),
        None => builder,
    };
    let builder = match producer_id {
        Some(id) => builder.producer_id(id),
        None => builder,
    };
    let builder = match tls {
        Some(tls) => builder.tls_config(Arc::new(tls)),
        None => builder,
    };
    match builder.build() {
        Ok(sdk) => NativeSdkHandle::new(sdk).into_raw(),
        Err(e) => {
            throw_from_zerobus_error(env, &e);
            0
        }
    }
}

/// Create a new ZerobusSdk instance using the default connection ownership.
///
/// # JNI Signature
/// ```java
/// private static native long nativeCreate(String serverEndpoint, String unityCatalogEndpoint, String applicationName);
/// ```
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreate<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    server_endpoint: JString<'local>,
    unity_catalog_endpoint: JString<'local>,
    application_name: JString<'local>,
) -> jlong {
    guard(env, |env| {
        native_create(
            env,
            _class,
            server_endpoint,
            unity_catalog_endpoint,
            application_name,
        )
    })
}

fn native_create<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    server_endpoint: JString<'local>,
    unity_catalog_endpoint: JString<'local>,
    application_name: JString<'local>,
) -> jlong {
    create_sdk(
        &mut env,
        server_endpoint,
        unity_catalog_endpoint,
        application_name,
        JString::default(),
        true,
        None,
    )
}

/// Create a new ZerobusSdk instance with configurable connection ownership.
///
/// # JNI Signature
/// ```java
/// private static native long nativeCreateWithConnectionPerStream(String serverEndpoint, String unityCatalogEndpoint, String applicationName, boolean connectionPerStream);
/// ```
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreateWithConnectionPerStream<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    server_endpoint: JString<'local>,
    unity_catalog_endpoint: JString<'local>,
    application_name: JString<'local>,
    connection_per_stream: jboolean,
) -> jlong {
    guard(env, |env| {
        native_create_with_connection_per_stream(
            env,
            _class,
            server_endpoint,
            unity_catalog_endpoint,
            application_name,
            connection_per_stream,
        )
    })
}

fn native_create_with_connection_per_stream<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    server_endpoint: JString<'local>,
    unity_catalog_endpoint: JString<'local>,
    application_name: JString<'local>,
    connection_per_stream: jboolean,
) -> jlong {
    create_sdk(
        &mut env,
        server_endpoint,
        unity_catalog_endpoint,
        application_name,
        JString::default(),
        connection_per_stream != JNI_FALSE,
        None,
    )
}

/// Create a new ZerobusSdk instance with connection ownership and TLS options.
///
/// # JNI Signature
/// ```java
/// private static native long nativeCreateWithOptions(String serverEndpoint, String unityCatalogEndpoint, String applicationName, String producerId, boolean connectionPerStream, TlsOptions tlsOptions);
/// ```
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreateWithOptions<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    server_endpoint: JString<'local>,
    unity_catalog_endpoint: JString<'local>,
    application_name: JString<'local>,
    producer_id: JString<'local>,
    connection_per_stream: jboolean,
    tls_options: JObject<'local>,
) -> jlong {
    guard_or(env, 0, |env| {
        native_create_with_options(
            env,
            _class,
            server_endpoint,
            unity_catalog_endpoint,
            application_name,
            producer_id,
            connection_per_stream,
            tls_options,
        )
    })
}

// Takes the same arguments as the `nativeCreateWithOptions` JNI signature.
#[allow(clippy::too_many_arguments)]
fn native_create_with_options<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    server_endpoint: JString<'local>,
    unity_catalog_endpoint: JString<'local>,
    application_name: JString<'local>,
    producer_id: JString<'local>,
    connection_per_stream: jboolean,
    tls_options: JObject<'local>,
) -> jlong {
    let tls = if tls_options.is_null() {
        None
    } else {
        match extract_tls_options(&mut env, &tls_options) {
            Ok(tls) => Some(tls),
            // A Java exception from a getter is already pending; JNI calls are not allowed
            // until it is cleared, so leave it for the caller.
            Err(jni::errors::Error::JavaException) => return 0,
            Err(e) => {
                throw_zerobus_exception(&mut env, &format!("Invalid TLS options: {}", e));
                return 0;
            }
        }
    };
    create_sdk(
        &mut env,
        server_endpoint,
        unity_catalog_endpoint,
        application_name,
        producer_id,
        connection_per_stream != JNI_FALSE,
        tls,
    )
}

/// TESTING ONLY: create an SDK that connects over plaintext gRPC (no TLS) to an `http://`
/// endpoint. Needs the `testing` cargo feature; without it this throws.
///
/// # JNI Signature
/// ```java
/// private static native long nativeCreateNoTls(String serverEndpoint);
/// ```
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreateNoTls<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    server_endpoint: JString<'local>,
) -> jlong {
    guard_or(env, 0, |env| native_create_no_tls(env, server_endpoint))
}

fn native_create_no_tls<'local>(
    mut env: JNIEnv<'local>,
    server_endpoint: JString<'local>,
) -> jlong {
    let server_endpoint: String = match env.get_string(&server_endpoint) {
        Ok(s) => s.into(),
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Invalid server endpoint: {}", e));
            return 0;
        }
    };
    #[cfg(feature = "testing")]
    {
        let sdk_identifier = format!("zerobus-sdk-java/{}", env!("CARGO_PKG_VERSION"));
        match ZerobusSdk::builder()
            .endpoint(server_endpoint)
            .no_tls()
            .sdk_identifier(sdk_identifier)
            .build()
        {
            Ok(sdk) => NativeSdkHandle::new(sdk).into_raw(),
            Err(e) => {
                throw_from_zerobus_error(&mut env, &e);
                0
            }
        }
    }
    #[cfg(not(feature = "testing"))]
    {
        let _ = server_endpoint;
        throw_zerobus_exception(
            &mut env,
            "zerobus-jni was built without the `testing` feature; no-TLS is unavailable",
        );
        0
    }
}

/// Destroy a ZerobusSdk instance.
///
/// # JNI Signature
/// ```java
/// private static native void nativeDestroy(long handle);
/// ```
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeDestroy<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    guard(env, |env| native_destroy(env, _class, handle))
}

fn native_destroy<'local>(_env: JNIEnv<'local>, _class: JClass<'local>, handle: jlong) {
    if handle != 0 {
        // Safety: handle was created by nativeCreate
        unsafe {
            let _ = NativeSdkHandle::from_raw(handle);
        }
    }
}

/// Create a new stream.
///
/// # JNI Signature
/// ```java
/// private native CompletableFuture<Long> nativeCreateStream(
///     long sdkHandle,
///     String tableName,
///     byte[] descriptorProto,
///     String avroSchemaJson,
///     String clientId,
///     String clientSecret,
///     Object options,
///     int formatCode
/// );
/// ```
// Not guarded itself: it only forwards to a guarded entry point.
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStream<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    descriptor_proto: JByteArray<'local>,
    avro_schema: JString<'local>,
    client_id: JString<'local>,
    client_secret: JString<'local>,
    options: JObject<'local>,
    format_code: jint,
) -> JObject<'local> {
    Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStreamWithHeadersProvider(
        env,
        _obj,
        sdk_handle,
        table_name,
        descriptor_proto,
        avro_schema,
        client_id,
        client_secret,
        JObject::null(),
        options,
        format_code,
    )
}

#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStreamWithHeadersProvider<
    'local,
>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    descriptor_proto: JByteArray<'local>,
    avro_schema: JString<'local>,
    client_id: JString<'local>,
    client_secret: JString<'local>,
    headers_provider: JObject<'local>,
    options: JObject<'local>,
    format_code: jint,
) -> JObject<'local> {
    guard(env, |env| {
        native_create_stream_with_headers_provider(
            env,
            _obj,
            sdk_handle,
            table_name,
            descriptor_proto,
            avro_schema,
            client_id,
            client_secret,
            headers_provider,
            options,
            format_code,
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn native_create_stream_with_headers_provider<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    descriptor_proto: JByteArray<'local>,
    avro_schema: JString<'local>,
    client_id: JString<'local>,
    client_secret: JString<'local>,
    headers_provider: JObject<'local>,
    options: JObject<'local>,
    format_code: jint,
) -> JObject<'local> {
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
    create_stream(
        env,
        sdk_handle,
        table_name,
        descriptor_proto,
        avro_schema,
        auth,
        options,
        format_code,
    )
}

/// Create a new stream authenticated with external-IdP federation (RFC 8693).
///
/// `federated_client_id` is `null` for account-level federation, or the
/// Databricks service principal client_id for workload identity federation.
/// `cache_identity` is the Java `FederatedToken`'s stable id.
///
/// # JNI Signature
/// ```java
/// private native CompletableFuture<Long> nativeCreateStreamWithFederatedAuth(
///     long sdkHandle,
///     String tableName,
///     byte[] descriptorProto,
///     String avroSchemaJson,
///     IdpTokenSupplier idpTokenSupplier,
///     String federatedClientId,
///     String cacheIdentity,
///     Object options,
///     int formatCode
/// );
/// ```
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStreamWithFederatedAuth<
    'local,
>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    descriptor_proto: JByteArray<'local>,
    avro_schema: JString<'local>,
    idp_token_supplier: JObject<'local>,
    federated_client_id: JString<'local>,
    cache_identity: JString<'local>,
    options: JObject<'local>,
    format_code: jint,
) -> JObject<'local> {
    guard(env, |env| {
        native_create_stream_with_federated_auth(
            env,
            _obj,
            sdk_handle,
            table_name,
            descriptor_proto,
            avro_schema,
            idp_token_supplier,
            federated_client_id,
            cache_identity,
            options,
            format_code,
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn native_create_stream_with_federated_auth<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    descriptor_proto: JByteArray<'local>,
    avro_schema: JString<'local>,
    idp_token_supplier: JObject<'local>,
    federated_client_id: JString<'local>,
    cache_identity: JString<'local>,
    options: JObject<'local>,
    format_code: jint,
) -> JObject<'local> {
    let auth = match extract_federated_auth(
        &mut env,
        &idp_token_supplier,
        &federated_client_id,
        &cache_identity,
    ) {
        Ok(auth) => auth,
        Err(message) => {
            throw_zerobus_exception(&mut env, &message);
            return JObject::null();
        }
    };
    create_stream(
        env,
        sdk_handle,
        table_name,
        descriptor_proto,
        avro_schema,
        auth,
        options,
        format_code,
    )
}

/// Create a new stream authenticated with a Databricks personal access token
/// (Private Preview). A `null` token throws `NonRetriableException`.
///
/// # JNI Signature
/// ```java
/// private native CompletableFuture<Long> nativeCreateStreamWithPat(
///     long sdkHandle,
///     String tableName,
///     byte[] descriptorProto,
///     String avroSchemaJson,
///     String token,
///     Object options,
///     int formatCode
/// );
/// ```
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStreamWithPat<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    descriptor_proto: JByteArray<'local>,
    avro_schema: JString<'local>,
    token: JString<'local>,
    options: JObject<'local>,
    format_code: jint,
) -> JObject<'local> {
    guard(env, |env| {
        native_create_stream_with_pat(
            env,
            _obj,
            sdk_handle,
            table_name,
            descriptor_proto,
            avro_schema,
            token,
            options,
            format_code,
        )
    })
}

// The argument list mirrors the fixed JNI signature of nativeCreateStreamWithPat.
#[allow(clippy::too_many_arguments)]
fn native_create_stream_with_pat<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    descriptor_proto: JByteArray<'local>,
    avro_schema: JString<'local>,
    token: JString<'local>,
    options: JObject<'local>,
    format_code: jint,
) -> JObject<'local> {
    let auth = match extract_personal_access_token(&mut env, &token) {
        Ok(auth) => auth,
        Err(message) => {
            throw_non_retriable_exception(&mut env, &message);
            return JObject::null();
        }
    };
    create_stream(
        env,
        sdk_handle,
        table_name,
        descriptor_proto,
        avro_schema,
        auth,
        options,
        format_code,
    )
}

#[allow(clippy::too_many_arguments)]
fn create_stream<'local>(
    mut env: JNIEnv<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    descriptor_proto: JByteArray<'local>,
    avro_schema: JString<'local>,
    auth: JniStreamAuth,
    options: JObject<'local>,
    format_code: jint,
) -> JObject<'local> {
    // Create the CompletableFuture to return
    let future = match create_completable_future(&mut env) {
        Ok(f) => f,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Failed to create future: {}", e));
            return JObject::null();
        }
    };

    // Create a global reference to the future for use in async code
    let future_ref = match env.new_global_ref(&future) {
        Ok(r) => r,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Failed to create global ref: {}", e));
            return JObject::null();
        }
    };

    // Extract parameters
    let table_name: String = match env.get_string(&table_name) {
        Ok(s) => s.into(),
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Invalid table name: {}", e));
            return JObject::null();
        }
    };

    // Extract descriptor proto bytes (may be null for JSON)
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

    // Avro writer schema (JSON); only present for Avro streams.
    #[cfg(feature = "avro")]
    let avro_schema_json: Option<String> = if avro_schema.is_null() {
        None
    } else {
        match env.get_string(&avro_schema) {
            Ok(s) => Some(s.into()),
            Err(e) => {
                throw_zerobus_exception(&mut env, &format!("Invalid Avro schema: {}", e));
                return JObject::null();
            }
        }
    };
    #[cfg(not(feature = "avro"))]
    let _ = &avro_schema; // unused without the feature, but kept to match the Java signature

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

    // Get SDK handle
    let sdk = unsafe { NativeSdkHandle::borrow_from_raw(sdk_handle) };
    let sdk_arc = sdk.sdk.clone();

    // Store credentials for later use in stream recreation
    let credentials = auth.stored_credentials();

    // Spawn async operation to create stream
    spawn_and_complete(
        future_ref,
        async move {
            // Parse descriptor proto if provided
            let descriptor_proto = if let Some(bytes) = descriptor_proto_bytes {
                Some(prost::Message::decode(bytes.as_slice()).map_err(|e| {
                    databricks_zerobus_ingest_sdk::ZerobusError::InvalidArgument(format!(
                        "Failed to parse descriptor proto: {}",
                        e
                    ))
                })?)
            } else {
                None
            };

            let base = auth.apply(sdk_arc.stream_builder().table(table_name));
            // Map the wire format code to the builder, mirroring the FFI layer's integer
            // dispatch. `RecordType` no longer derives `TryFrom<i32>`, and its `Avro` variant
            // only exists with the `avro` feature, so match on the code (its discriminant).
            let (record_type, mut builder) = match format_code {
                code if code == RecordType::Proto as jint => {
                    let desc = descriptor_proto.ok_or_else(|| {
                        databricks_zerobus_ingest_sdk::ZerobusError::InvalidArgument(
                            "Proto descriptor is required for Proto record type".to_string(),
                        )
                    })?;
                    (RecordType::Proto, base.compiled_proto(desc))
                }
                code if code == RecordType::Json as jint => (RecordType::Json, base.json()),
                #[cfg(feature = "avro")]
                code if code == RecordType::Avro as jint => {
                    let schema = avro_schema_json.ok_or_else(|| {
                        databricks_zerobus_ingest_sdk::ZerobusError::InvalidArgument(
                            "Avro schema is required for Avro record type".to_string(),
                        )
                    })?;
                    (RecordType::Avro, base.avro(schema))
                }
                _ => {
                    return Err(
                        databricks_zerobus_ingest_sdk::ZerobusError::InvalidArgument(format!(
                            "Unsupported record format code: {}",
                            format_code
                        )),
                    );
                }
            };
            if let Some(opts) = extracted_options {
                builder = apply_stream_options(builder, opts);
            }

            let stream = builder.build().await?;

            Ok(NativeStreamHandle::new(
                stream,
                record_type,
                credentials.0,
                credentials.1,
            ))
        },
        |handle| handle.into_raw(),
    );

    future
}

/// Recreate a stream from a failed stream.
///
/// # JNI Signature
/// ```java
/// private native CompletableFuture<Long> nativeRecreateStream(long sdkHandle, long streamHandle);
/// ```
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeRecreateStream<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    stream_handle: jlong,
) -> JObject<'local> {
    guard(env, |env| {
        native_recreate_stream(env, _obj, sdk_handle, stream_handle)
    })
}

fn native_recreate_stream<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    stream_handle: jlong,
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

    // Get SDK and stream handles
    let sdk = unsafe { NativeSdkHandle::borrow_from_raw(sdk_handle) };
    let sdk_arc = sdk.sdk.clone();

    let stream = unsafe { NativeStreamHandle::borrow_from_raw(stream_handle) };
    let client_id = stream.client_id.clone();
    let client_secret = stream.client_secret.clone();
    let record_type = stream.record_type;

    // Take the stream out of the handle for recreation
    let old_stream = {
        let mut guard = block_on(stream.stream.lock());
        guard.take()
    };

    let old_stream = match old_stream {
        Some(s) => s,
        None => {
            throw_zerobus_exception(&mut env, "Stream already closed or recreated");
            return JObject::null();
        }
    };

    // Spawn async operation
    spawn_and_complete(
        future_ref,
        async move {
            let new_stream = sdk_arc.recreate_stream(&old_stream).await?;
            Ok(NativeStreamHandle::new(
                new_stream,
                record_type,
                client_id,
                client_secret,
            ))
        },
        |handle| handle.into_raw(),
    );

    future
}

/// Create a new Arrow stream.
///
/// # JNI Signature
/// ```java
/// private native CompletableFuture<Long> nativeCreateArrowStream(
///     long sdkHandle,
///     String tableName,
///     byte[] arrowSchema,
///     String clientId,
///     String clientSecret,
///     Object options
/// );
/// ```
// Not guarded itself: it only forwards to a guarded entry point.
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreateArrowStream<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    arrow_schema: JByteArray<'local>,
    client_id: JString<'local>,
    client_secret: JString<'local>,
    options: JObject<'local>,
) -> JObject<'local> {
    Java_com_databricks_zerobus_ZerobusSdk_nativeCreateArrowStreamWithHeadersProvider(
        env,
        _obj,
        sdk_handle,
        table_name,
        arrow_schema,
        client_id,
        client_secret,
        JObject::null(),
        options,
    )
}

#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreateArrowStreamWithHeadersProvider<
    'local,
>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    arrow_schema: JByteArray<'local>,
    client_id: JString<'local>,
    client_secret: JString<'local>,
    headers_provider: JObject<'local>,
    options: JObject<'local>,
) -> JObject<'local> {
    guard(env, |env| {
        native_create_arrow_stream_with_headers_provider(
            env,
            _obj,
            sdk_handle,
            table_name,
            arrow_schema,
            client_id,
            client_secret,
            headers_provider,
            options,
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn native_create_arrow_stream_with_headers_provider<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    arrow_schema: JByteArray<'local>,
    client_id: JString<'local>,
    client_secret: JString<'local>,
    headers_provider: JObject<'local>,
    options: JObject<'local>,
) -> JObject<'local> {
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
    create_arrow_stream(env, sdk_handle, table_name, arrow_schema, auth, options)
}

/// Create a new Arrow stream authenticated with external-IdP federation (RFC 8693).
///
/// See `nativeCreateStreamWithFederatedAuth` for the federation parameters.
///
/// # JNI Signature
/// ```java
/// private native CompletableFuture<Long> nativeCreateArrowStreamWithFederatedAuth(
///     long sdkHandle,
///     String tableName,
///     byte[] arrowSchema,
///     IdpTokenSupplier idpTokenSupplier,
///     String federatedClientId,
///     String cacheIdentity,
///     Object options
/// );
/// ```
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeCreateArrowStreamWithFederatedAuth<
    'local,
>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    arrow_schema: JByteArray<'local>,
    idp_token_supplier: JObject<'local>,
    federated_client_id: JString<'local>,
    cache_identity: JString<'local>,
    options: JObject<'local>,
) -> JObject<'local> {
    guard(env, |env| {
        native_create_arrow_stream_with_federated_auth(
            env,
            _obj,
            sdk_handle,
            table_name,
            arrow_schema,
            idp_token_supplier,
            federated_client_id,
            cache_identity,
            options,
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn native_create_arrow_stream_with_federated_auth<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    arrow_schema: JByteArray<'local>,
    idp_token_supplier: JObject<'local>,
    federated_client_id: JString<'local>,
    cache_identity: JString<'local>,
    options: JObject<'local>,
) -> JObject<'local> {
    let auth = match extract_federated_auth(
        &mut env,
        &idp_token_supplier,
        &federated_client_id,
        &cache_identity,
    ) {
        Ok(auth) => auth,
        Err(message) => {
            throw_zerobus_exception(&mut env, &message);
            return JObject::null();
        }
    };
    create_arrow_stream(env, sdk_handle, table_name, arrow_schema, auth, options)
}

fn create_arrow_stream<'local>(
    mut env: JNIEnv<'local>,
    sdk_handle: jlong,
    table_name: JString<'local>,
    arrow_schema: JByteArray<'local>,
    auth: JniStreamAuth,
    options: JObject<'local>,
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

    // Extract parameters
    let table_name: String = match env.get_string(&table_name) {
        Ok(s) => s.into(),
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Invalid table name: {}", e));
            return JObject::null();
        }
    };

    // Extract Arrow schema bytes
    let schema_bytes: Vec<u8> = match env.convert_byte_array(arrow_schema) {
        Ok(bytes) => bytes,
        Err(e) => {
            throw_zerobus_exception(&mut env, &format!("Invalid Arrow schema: {}", e));
            return JObject::null();
        }
    };

    let extracted_options = if options.is_null() {
        None
    } else {
        match extract_arrow_stream_options(&mut env, &options) {
            Ok(opts) => Some(opts),
            Err(e) => {
                throw_zerobus_exception(&mut env, &format!("Invalid options: {}", e));
                return JObject::null();
            }
        }
    };

    // Get SDK handle
    let sdk = unsafe { NativeSdkHandle::borrow_from_raw(sdk_handle) };
    let sdk_arc = sdk.sdk.clone();

    let credentials = auth.stored_credentials();

    // Spawn async operation
    spawn_and_complete(
        future_ref,
        async move {
            // Deserialize Arrow schema from IPC format using StreamReader
            let reader = arrow_ipc::reader::StreamReader::try_new(&schema_bytes[..], None)
                .map_err(|e| {
                    databricks_zerobus_ingest_sdk::ZerobusError::InvalidArgument(format!(
                        "Failed to parse Arrow schema: {}",
                        e
                    ))
                })?;

            let schema = reader.schema();

            let builder = auth.apply(sdk_arc.stream_builder().table(table_name));
            let mut builder = builder.arrow(schema);
            if let Some(opts) = extracted_options {
                builder = apply_arrow_stream_options(builder, opts);
            }

            let stream = builder.build_arrow().await?;

            Ok(NativeArrowStreamHandle::new(
                stream,
                credentials.0,
                credentials.1,
            ))
        },
        |handle| handle.into_raw(),
    );

    future
}

/// Recreate an Arrow stream from a failed stream.
///
/// # JNI Signature
/// ```java
/// private native CompletableFuture<Long> nativeRecreateArrowStream(long sdkHandle, long streamHandle);
/// ```
#[no_mangle]
pub extern "system" fn Java_com_databricks_zerobus_ZerobusSdk_nativeRecreateArrowStream<'local>(
    env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    stream_handle: jlong,
) -> JObject<'local> {
    guard(env, |env| {
        native_recreate_arrow_stream(env, _obj, sdk_handle, stream_handle)
    })
}

fn native_recreate_arrow_stream<'local>(
    mut env: JNIEnv<'local>,
    _obj: JObject<'local>,
    sdk_handle: jlong,
    stream_handle: jlong,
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

    // Get SDK and stream handles
    let sdk = unsafe { NativeSdkHandle::borrow_from_raw(sdk_handle) };
    let sdk_arc = sdk.sdk.clone();

    let stream = unsafe { NativeArrowStreamHandle::borrow_from_raw(stream_handle) };
    let client_id = stream.client_id.clone();
    let client_secret = stream.client_secret.clone();

    // Take the stream out of the handle for recreation
    let old_stream = {
        let mut guard = block_on(stream.stream.lock());
        guard.take()
    };

    let old_stream = match old_stream {
        Some(s) => s,
        None => {
            throw_zerobus_exception(&mut env, "Arrow stream already closed or recreated");
            return JObject::null();
        }
    };

    // Spawn async operation
    spawn_and_complete(
        future_ref,
        async move {
            let new_stream = sdk_arc.recreate_arrow_stream(&old_stream).await?;
            Ok(NativeArrowStreamHandle::new(
                new_stream,
                client_id,
                client_secret,
            ))
        },
        |handle| handle.into_raw(),
    );

    future
}

#[cfg(test)]
mod tests {
    use super::JniStreamAuth;
    use databricks_zerobus_ingest_sdk::{NoTlsConfig, ZerobusError, ZerobusSdk};
    use std::sync::Arc;
    use zerobus_test_support::grpc::{
        start_mock_server, CapturedAuthHeaders, MockResponse, MockZerobusServer,
    };

    const TABLE_NAME: &str = "test_catalog.test_schema.test_table";
    const TEST_PAT: &str = "dapi-jni-test-secret";

    fn pat_auth(token: &str) -> JniStreamAuth {
        JniStreamAuth::PersonalAccessToken {
            token: token.to_string(),
        }
    }

    async fn mock_sdk() -> Result<(MockZerobusServer, ZerobusSdk), Box<dyn std::error::Error>> {
        let (mock_server, server_url) = start_mock_server().await?;
        // Unreachable on purpose: PAT authentication must not contact the workspace URL.
        let sdk = ZerobusSdk::builder()
            .endpoint(server_url)
            .unity_catalog_url("http://127.0.0.1:9")
            .tls_config(Arc::new(NoTlsConfig))
            .build()?;
        Ok((mock_server, sdk))
    }

    #[test]
    fn pat_auth_keeps_no_oauth_credentials_on_the_stream_handle() {
        assert_eq!(
            pat_auth(TEST_PAT).stored_credentials(),
            (String::new(), String::new())
        );
    }

    #[tokio::test]
    async fn pat_auth_opens_the_stream_with_the_bearer_token(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, sdk) = mock_sdk().await?;
        mock_server
            .inject_responses(
                TABLE_NAME,
                vec![MockResponse::CreateStream {
                    stream_id: "pat_stream".to_string(),
                    delay_ms: 0,
                }],
            )
            .await;

        let mut stream = pat_auth(TEST_PAT)
            .apply(sdk.stream_builder().table(TABLE_NAME))
            .json()
            .recovery(false)
            .build()
            .await?;
        stream.close().await?;

        assert_eq!(
            mock_server.get_auth_headers().await,
            vec![CapturedAuthHeaders {
                authorization: Some(format!("Bearer {TEST_PAT}")),
                table_name: Some(TABLE_NAME.to_string()),
            }]
        );
        Ok(())
    }

    #[tokio::test]
    async fn pat_auth_rejects_an_empty_token_as_non_retryable(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mock_server, sdk) = mock_sdk().await?;

        let result = pat_auth("")
            .apply(sdk.stream_builder().table(TABLE_NAME))
            .json()
            .recovery(false)
            .build()
            .await;

        let err = result.err().expect("an empty token must be rejected");
        assert!(matches!(err, ZerobusError::InvalidArgument(_)), "{err}");
        assert!(!err.is_retryable());
        assert!(mock_server.get_auth_headers().await.is_empty());
        Ok(())
    }
}
