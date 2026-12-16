//! Cached JNI class references as GlobalRefs for classloader compatibility.
//!
//! In environments like Spring Boot, classes loaded via `BOOT-INF/lib/` are not
//! visible to the system classloader. When Tokio daemon threads (attached via
//! `attach_current_thread_as_daemon`) call `FindClass`, they resolve through the
//! system classloader, which causes `ClassNotFoundException`.
//!
//! This module caches all class references as `GlobalRef`s during `JNI_OnLoad`
//! (which runs on a Java thread with the correct classloader), then reuses them
//! from async/daemon threads.

use jni::objects::{GlobalRef, JClass, JObject, JValue};
use jni::sys::JNI_FALSE;
use jni::JNIEnv;
use std::sync::OnceLock;

/// Cached JNI class references, populated during `JNI_OnLoad`.
pub struct CachedClasses {
    /// Internal package path for this library instance, with `/` separators.
    pub java_package: String,
    /// The SDK's `ZerobusException` class.
    pub zerobus_exception_class: GlobalRef,
    /// The SDK's `NonRetriableException` class.
    pub non_retriable_exception_class: GlobalRef,
    /// `java.lang.Error`
    pub error_class: GlobalRef,
    /// `java.lang.IllegalStateException`
    pub illegal_state_exception_class: GlobalRef,
    /// `java.lang.Long`
    pub long_class: GlobalRef,
    /// `java.util.concurrent.CompletableFuture`
    pub completable_future_class: GlobalRef,
    /// `java.util.ArrayList`
    pub array_list_class: GlobalRef,
    /// The SDK's `EncodedBatch` class.
    pub encoded_batch_class: GlobalRef,
    /// The SDK's `CallbackExceptionLogger` class.
    pub callback_exception_logger_class: GlobalRef,
    /// The SDK's `NativeLogBridge` class.
    pub native_log_bridge_class: GlobalRef,
}

static CLASS_CACHE: OnceLock<CachedClasses> = OnceLock::new();

/// Get the classloader belonging to the `NativeLoader` that initiated this load.
pub(crate) fn native_loader_class_loader(
    env: &mut JNIEnv,
    package_name: &str,
) -> Result<GlobalRef, String> {
    let class_name = format!("{}/NativeLoader", package_name);
    env.with_local_frame(8, |env| {
        let class = env.find_class(&class_name)?;
        let class_loader = env
            .call_method(&class, "getClassLoader", "()Ljava/lang/ClassLoader;", &[])?
            .l()?;
        env.new_global_ref(class_loader)
    })
    .map_err(|error| format!("Failed to get classloader for {}: {}", class_name, error))
}

/// Resolve a class without initializing it, using the loader that loaded `NativeLoader`.
pub(crate) fn load_class_without_initializing(
    env: &mut JNIEnv,
    class_loader: &GlobalRef,
    class_name: &str,
) -> Result<GlobalRef, String> {
    env.with_local_frame(8, |env| {
        let binary_name = class_name.replace('/', ".");
        let name = env.new_string(&binary_name)?;
        let class = env
            .call_static_method(
                "java/lang/Class",
                "forName",
                "(Ljava/lang/String;ZLjava/lang/ClassLoader;)Ljava/lang/Class;",
                &[
                    JValue::Object(&name),
                    JValue::Bool(JNI_FALSE),
                    JValue::Object(class_loader.as_obj()),
                ],
            )?
            .l()?;
        env.new_global_ref(class)
    })
    .map_err(|error| {
        format!(
            "Failed to resolve class {} without initialization: {}",
            class_name, error
        )
    })
}

/// Prepare cached classes while the correct classloader is active.
pub(crate) fn create_class_cache(
    env: &mut JNIEnv,
    class_loader: &GlobalRef,
    package_name: &str,
) -> Result<CachedClasses, String> {
    let sdk_class = |name: &str| format!("{}/{}", package_name, name);
    let mut load = |name: &str| load_class_without_initializing(env, class_loader, name);

    Ok(CachedClasses {
        java_package: package_name.to_string(),
        zerobus_exception_class: load(&sdk_class("ZerobusException"))?,
        non_retriable_exception_class: load(&sdk_class("NonRetriableException"))?,
        error_class: load("java/lang/Error")?,
        illegal_state_exception_class: load("java/lang/IllegalStateException")?,
        long_class: load("java/lang/Long")?,
        completable_future_class: load("java/util/concurrent/CompletableFuture")?,
        array_list_class: load("java/util/ArrayList")?,
        encoded_batch_class: load(&sdk_class("EncodedBatch"))?,
        callback_exception_logger_class: load(&sdk_class("CallbackExceptionLogger"))?,
        native_log_bridge_class: load(&sdk_class("NativeLogBridge"))?,
    })
}

/// Install cached classes after native methods have been registered successfully.
pub(crate) fn install_class_cache(cache: CachedClasses) -> Result<(), String> {
    CLASS_CACHE
        .set(cache)
        .map_err(|_| "Class cache already initialized".to_string())
}

/// Leave a detailed load failure pending for the JVM to report from `System.load`.
pub(crate) fn throw_load_error(env: &mut JNIEnv, message: &str) {
    if env.exception_check().unwrap_or(false) {
        return;
    }
    if let Err(error) = env.throw_new("java/lang/UnsatisfiedLinkError", message) {
        tracing::error!("Failed to throw JNI load error: {}", error);
    }
}

/// Get the cached class references.
///
/// # Panics
///
/// Panics if the cache has not been initialized (JNI_OnLoad not called).
pub fn get_class_cache() -> &'static CachedClasses {
    CLASS_CACHE
        .get()
        .expect("Class cache not initialized - JNI_OnLoad must be called first")
}

/// Convert a `GlobalRef` (known to wrap a `java.lang.Class`) to a `JClass`.
///
/// The returned `JClass` borrows from the `GlobalRef`, so it cannot outlive it.
/// In practice all `GlobalRef`s live in the `'static` `CLASS_CACHE`, but the
/// signature enforces soundness even if that changes.
///
/// # Safety
///
/// This is safe because:
/// - The `GlobalRef` was created from `Class.forName(..., false, loader)`
/// - The `GlobalRef` prevents garbage collection of the underlying object
/// - The raw pointer remains valid for the lifetime of the `GlobalRef`
pub fn as_jclass<'a>(global: &'a GlobalRef) -> JClass<'a> {
    unsafe { JClass::from(JObject::from_raw(global.as_obj().as_raw())) }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    /// Files that resolve classes outside the runtime class cache.
    const LINT_EXCLUDED: &[&str] = &["class_cache.rs", "registration.rs", "test_helper.rs"];

    /// Runtime class lookups must go through the cache. Registration resolves classes
    /// without initialization while the library is loading.
    #[test]
    fn no_find_class_outside_cache() {
        let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut violations = Vec::new();

        for entry in fs::read_dir(&src_dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().map_or(true, |ext| ext != "rs") {
                continue;
            }
            let file_name = path.file_name().unwrap().to_str().unwrap();
            if LINT_EXCLUDED.contains(&file_name) {
                continue;
            }

            let content = fs::read_to_string(&path).unwrap();
            for (i, line) in content.lines().enumerate() {
                let trimmed = line.trim();
                if trimmed.starts_with("//") || trimmed.starts_with('*') {
                    continue;
                }
                if trimmed.contains(".find_class(") {
                    violations.push(format!("  {}:{}: {}", file_name, i + 1, trimmed));
                }
            }
        }

        assert!(
            violations.is_empty(),
            "\nFound find_class() outside the class cache, JNI registration, or test helper.\n\
             Add runtime classes to CachedClasses and use as_jclass(&get_class_cache().field).\n\n{}\n",
            violations.join("\n")
        );
    }

    /// `throw_new` bypasses the cache (it calls find_class internally).
    /// Use `create_exception(env, &cached_ref, msg)` + `env.throw(exc)` instead.
    #[test]
    fn no_throw_new() {
        let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut violations = Vec::new();

        for entry in fs::read_dir(&src_dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().map_or(true, |ext| ext != "rs") {
                continue;
            }
            let file_name = path.file_name().unwrap().to_str().unwrap();
            if LINT_EXCLUDED.contains(&file_name) {
                continue;
            }

            let content = fs::read_to_string(&path).unwrap();
            for (i, line) in content.lines().enumerate() {
                let trimmed = line.trim();
                if trimmed.starts_with("//") || trimmed.starts_with('*') {
                    continue;
                }
                if trimmed.contains(".throw_new(") {
                    violations.push(format!("  {}:{}: {}", file_name, i + 1, trimmed));
                }
            }
        }

        assert!(
            violations.is_empty(),
            "\nFound throw_new() which bypasses the class cache.\n\
             Use create_exception(env, &cached_ref, msg) + env.throw(exc) instead.\n\n{}\n",
            violations.join("\n")
        );
    }
}
