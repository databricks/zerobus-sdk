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
mod logging;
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
    guard_load(|| on_load(vm))
}

fn guard_load(load: impl FnOnce() -> jint) -> jint {
    // The subscriber itself may have panicked during installation, so do not log here.
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(load)).unwrap_or(jni::sys::JNI_ERR)
}

fn on_load(vm: JavaVM) -> jint {
    let mut env = match vm.get_env() {
        Ok(env) => env,
        Err(error) => {
            tracing::error!("Failed to get JNI env during load: {}", error);
            return jni::sys::JNI_ERR;
        }
    };
    let runtime_vm = match env.get_java_vm() {
        Ok(vm) => vm,
        Err(error) => {
            return fail_on_load(&mut env, format!("Failed to retain the JVM: {}", error))
        }
    };
    let package_name = match package_name_for_current_thread(&mut env) {
        Ok(package_name) => package_name,
        Err(error) => return fail_on_load(&mut env, error),
    };
    let class_loader = match class_cache::native_loader_class_loader(&mut env, &package_name) {
        Ok(class_loader) => class_loader,
        Err(error) => return fail_on_load(&mut env, error),
    };
    let class_cache = match class_cache::create_class_cache(&mut env, &class_loader, &package_name)
    {
        Ok(class_cache) => class_cache,
        Err(error) => return fail_on_load(&mut env, error),
    };
    let mut registration_plan =
        match registration::prepare_native_methods(&mut env, &class_loader, &package_name) {
            Ok(plan) => plan,
            Err(error) => return fail_on_load(&mut env, error),
        };
    if let Err(error) = registration::register_native_methods(&mut env, &mut registration_plan) {
        return fail_on_load(&mut env, error);
    }

    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(runtime::init_runtime)).is_err() {
        registration::rollback_native_methods(&mut env, &mut registration_plan);
        return fail_on_load(
            &mut env,
            "Failed to initialize the native runtime".to_string(),
        );
    }
    if let Err(error) = runtime::set_jvm(runtime_vm) {
        registration::rollback_native_methods(&mut env, &mut registration_plan);
        return fail_on_load(&mut env, error.to_string());
    }
    if let Err(error) = class_cache::install_class_cache(class_cache) {
        registration::rollback_native_methods(&mut env, &mut registration_plan);
        return fail_on_load(&mut env, error);
    }
    #[cfg(feature = "test-helpers")]
    if let Err(error) = registration::publish_registered_methods(&registration_plan) {
        registration::rollback_native_methods(&mut env, &mut registration_plan);
        return fail_on_load(&mut env, error);
    }

    logging::install();

    tracing::info!(
        "Zerobus JNI library loaded successfully for {}",
        package_name
    );
    JNI_VERSION
}

fn fail_on_load(env: &mut JNIEnv, error: String) -> jint {
    tracing::error!("Failed to load Zerobus JNI library: {}", error);
    class_cache::throw_load_error(env, &error);
    jni::sys::JNI_ERR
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
    let _ = std::panic::catch_unwind(|| {
        logging::set_max_level(0);
        tracing::info!("Zerobus JNI library unloading");
    });
    // The runtime will be dropped when the process exits
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_panic_returns_jni_err() {
        assert_eq!(guard_load(|| JNI_VERSION), JNI_VERSION);
        assert_eq!(
            guard_load(|| panic!("subscriber setup failed")),
            jni::sys::JNI_ERR
        );
    }
}
