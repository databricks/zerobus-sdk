//! JNI bindings for the Zerobus Rust SDK.
//!
//! This crate provides JNI bindings to allow Java applications to use the Zerobus
//! Rust SDK for high-performance data ingestion into Databricks Delta tables.

mod arrow_stream;
mod async_bridge;
mod callbacks;
mod class_cache;
mod errors;
mod federated_auth;
mod headers_provider;
mod options;
mod persistent_stream;
mod registration;
mod runtime;
mod sdk;
mod stream;
#[cfg(feature = "test-helpers")]
pub(crate) mod test_helper;
mod tls_options;
mod token;

use jni::objects::{JString, JValue};
use jni::sys::jint;
use jni::{JNIEnv, JavaVM};
use std::ffi::c_void;

const DEFAULT_JAVA_PACKAGE: &str = "com/databricks/zerobus";
const PACKAGE_PROPERTY_PREFIX: &str = "zerobus.jni.package.";

pub use arrow_stream::*;
pub use async_bridge::*;
pub use callbacks::*;
pub use class_cache::*;
pub use errors::*;
pub use headers_provider::*;
pub use options::*;
pub use persistent_stream::*;
pub use runtime::*;
pub use sdk::*;
pub use stream::*;
pub use token::*;

/// JNI version required by this library.
const JNI_VERSION: jint = jni::sys::JNI_VERSION_1_8;

/// Called by the JVM when the native library is loaded.
///
/// This function initializes the Tokio runtime that will be used for all async
/// operations in the Zerobus SDK. A panic during initialization fails the load
/// (`System.load` throws `UnsatisfiedLinkError`) instead of aborting the JVM.
#[no_mangle]
pub extern "system" fn JNI_OnLoad(vm: JavaVM, _reserved: *mut c_void) -> jint {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| on_load(vm))).unwrap_or_else(|_| {
        tracing::error!("Panic while loading the Zerobus JNI library");
        jni::sys::JNI_ERR
    })
}

fn on_load(vm: JavaVM) -> jint {
    // Initialize the global Tokio runtime
    runtime::init_runtime();

    // JNI_OnLoad runs on the thread that loaded the library, while its classloader is active.
    let mut env = match vm.get_env() {
        Ok(env) => env,
        Err(e) => {
            tracing::error!("Failed to get JNI env during load: {}", e);
            return jni::sys::JNI_ERR;
        }
    };
    let package_name = match package_name_for_current_thread(&mut env) {
        Ok(package_name) => package_name,
        Err(e) => {
            tracing::error!(
                "Failed to determine Java package for JNI registration: {}",
                e
            );
            return jni::sys::JNI_ERR;
        }
    };
    if let Err(e) = class_cache::init_class_cache(&mut env, &package_name) {
        tracing::error!("Failed to initialize class cache: {}", e);
        return jni::sys::JNI_ERR;
    }
    if let Err(e) = registration::register_native_methods(&mut env, &package_name) {
        tracing::error!("Failed to register JNI methods for {}: {}", package_name, e);
        return jni::sys::JNI_ERR;
    }

    // Cache the JVM reference for later use in async callbacks
    if let Err(e) = runtime::set_jvm(vm) {
        tracing::error!("Failed to cache JVM reference: {}", e);
        return jni::sys::JNI_ERR;
    }

    tracing::info!(
        "Zerobus JNI library loaded successfully for {}",
        package_name
    );
    JNI_VERSION
}

fn package_name_for_current_thread(env: &mut JNIEnv) -> Result<String, String> {
    let current_thread = env
        .call_static_method(
            "java/lang/Thread",
            "currentThread",
            "()Ljava/lang/Thread;",
            &[],
        )
        .and_then(|value| value.l())
        .map_err(|e| format!("Failed to get current Java thread: {}", e))?;
    let thread_id = env
        .call_method(&current_thread, "getId", "()J", &[])
        .and_then(|value| value.j())
        .map_err(|e| format!("Failed to get current Java thread id: {}", e))?;
    let property_key = env
        .new_string(format!("{}{}", PACKAGE_PROPERTY_PREFIX, thread_id))
        .map_err(|e| format!("Failed to create JNI package property key: {}", e))?;
    let property_value = env
        .call_static_method(
            "java/lang/System",
            "getProperty",
            "(Ljava/lang/String;)Ljava/lang/String;",
            &[JValue::Object(&property_key)],
        )
        .and_then(|value| value.l())
        .map_err(|e| format!("Failed to read JNI package property: {}", e))?;
    if property_value.is_null() {
        return Ok(DEFAULT_JAVA_PACKAGE.to_string());
    }

    let package_name = JString::from(property_value);
    env.get_string(&package_name)
        .map(|value| value.into())
        .map_err(|e| format!("Failed to decode JNI package property: {}", e))
}

/// Called by the JVM when the native library is unloaded.
#[no_mangle]
pub extern "system" fn JNI_OnUnload(_vm: JavaVM, _reserved: *mut c_void) {
    tracing::info!("Zerobus JNI library unloading");
    // The runtime will be dropped when the process exits
}
