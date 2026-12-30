//! Error handling and conversion between Rust and Java exceptions.
//!
//! This module provides utilities for converting Zerobus SDK errors to
//! appropriate Java exceptions.

use crate::class_cache::{as_jclass, get_class_cache};
use crate::runtime::{BlockingCallInCallback, BLOCKING_CALL_IN_CALLBACK_MESSAGE};
use databricks_zerobus_ingest_sdk::ZerobusError;
use jni::objects::{GlobalRef, JObject, JString, JThrowable, JValue};
use jni::JNIEnv;
use std::any::Any;
use std::panic::{catch_unwind, AssertUnwindSafe};

/// Runs the body of a JNI entry point, converting a panic into a Java exception.
///
/// A panic must not reach the `extern "system"` boundary: Rust aborts the
/// process there, taking the whole JVM down. Each entry point is a thin wrapper
/// that passes its arguments to the original function through this guard. On
/// panic it throws a Java exception (unless the body already left one pending)
/// and returns `R::default()`, which Java ignores while an exception is pending.
pub(crate) fn guard<'local, R: Default>(
    env: JNIEnv<'local>,
    body: impl FnOnce(JNIEnv<'local>) -> R,
) -> R {
    guard_or(env, R::default(), body)
}

/// Like [`guard`], but returns `on_panic`: pass the entry point's usual error
/// value (such as `-1` for offsets) for the case where throwing itself fails.
pub(crate) fn guard_or<'local, R>(
    mut env: JNIEnv<'local>,
    on_panic: R,
    body: impl FnOnce(JNIEnv<'local>) -> R,
) -> R {
    // SAFETY: the clone is used only by `body`, on this thread, within this
    // native call; `env` is used again only after `body` has unwound.
    let body_env = unsafe { env.unsafe_clone() };
    match catch_unwind(AssertUnwindSafe(|| body(body_env))) {
        Ok(value) => value,
        Err(payload) => {
            throw_from_panic(&mut env, payload.as_ref());
            on_panic
        }
    }
}

/// Throws the Java exception for a panic caught by [`guard_or`].
///
/// A blocking call made from inside a callback becomes an
/// `IllegalStateException`; any other panic becomes a `NonRetriableException`.
pub(crate) fn throw_from_panic(env: &mut JNIEnv, payload: &(dyn Any + Send)) {
    if payload.is::<BlockingCallInCallback>() {
        if env.exception_check().unwrap_or(false) {
            return;
        }
        let class = &get_class_cache().illegal_state_exception_class;
        match create_exception(env, class, BLOCKING_CALL_IN_CALLBACK_MESSAGE) {
            Some(exception) => {
                if let Err(e) = env.throw(exception) {
                    tracing::error!("Failed to throw IllegalStateException: {}", e);
                }
            }
            None => tracing::error!("Failed to create IllegalStateException"),
        }
        return;
    }
    let message = panic_message(payload);
    tracing::error!(panic = %message, "native call panicked; contained at JNI boundary");
    if env.exception_check().unwrap_or(false) {
        return;
    }
    throw_non_retriable_exception(env, &message);
}

/// Returns the message of the `NonRetriableException` that reports a caught
/// panic to Java. The caller logs the panic, with what it knows of the call.
pub(crate) fn panic_message(payload: &(dyn Any + Send)) -> String {
    let detail = payload
        .downcast_ref::<&str>()
        .map(|message| message.to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_string());
    format!("Internal error in Zerobus native code: {detail}")
}

/// A Java exception taken off the current thread by [`take_java_exception`].
pub(crate) struct JavaException<'local> {
    pub(crate) throwable: JThrowable<'local>,
    pub(crate) message: Option<String>,
    pub(crate) non_retryable: bool,
}

/// Takes the pending Java exception off the current thread and describes it.
///
/// Call this after any JNI call into Java code fails with
/// `jni::errors::Error::JavaException`, before making another JNI call.
/// Every intermediate exception is cleared, so the thread is left with none
/// pending even if describing the exception fails.
pub(crate) fn take_java_exception<'local>(
    env: &mut JNIEnv<'local>,
) -> Option<JavaException<'local>> {
    let throwable = match env.exception_occurred() {
        Ok(throwable) => throwable,
        Err(_) => {
            let _ = env.exception_clear();
            return None;
        }
    };
    let _ = env.exception_clear();

    let explicitly_non_retryable = env
        .is_instance_of(
            &throwable,
            as_jclass(&get_class_cache().non_retriable_exception_class),
        )
        .unwrap_or(false);
    let _ = env.exception_clear();
    let fatal_error = env
        .is_instance_of(&throwable, as_jclass(&get_class_cache().error_class))
        .unwrap_or(false);
    let _ = env.exception_clear();
    let message = extract_throwable_string(env, &throwable);
    let _ = env.exception_clear();

    Some(JavaException {
        throwable,
        message,
        non_retryable: explicitly_non_retryable || fatal_error,
    })
}

fn extract_throwable_string(env: &mut JNIEnv<'_>, throwable: &JObject<'_>) -> Option<String> {
    let message = env
        .call_method(throwable, "toString", "()Ljava/lang/String;", &[])
        .ok()?
        .l()
        .ok()?;
    let message = JString::from(message);
    env.get_string(&message).ok().map(Into::into)
}

/// Throw a ZerobusException in Java.
///
/// This function creates and throws a Java ZerobusException with the given message.
/// If a Java exception is already pending (a failed JNI call leaves one), it
/// throws nothing and leaves that exception for the caller: JNI allows no other
/// call until it is cleared.
pub fn throw_zerobus_exception(env: &mut JNIEnv, message: &str) {
    if env.exception_check().unwrap_or(false) {
        tracing::debug!("Not throwing ZerobusException, an exception is pending: {message}");
        return;
    }
    let cache = get_class_cache();
    match create_exception(env, &cache.zerobus_exception_class, message) {
        Some(exc) => {
            if let Err(e) = env.throw(exc) {
                tracing::error!("Failed to throw ZerobusException: {}", e);
            }
        }
        None => {
            tracing::error!("Failed to create ZerobusException");
        }
    }
}

/// Throw a NonRetriableException in Java.
///
/// This function creates and throws a Java NonRetriableException with the given message.
/// Like [`throw_zerobus_exception`], it leaves an already pending Java exception
/// in place and throws nothing.
pub fn throw_non_retriable_exception(env: &mut JNIEnv, message: &str) {
    if env.exception_check().unwrap_or(false) {
        tracing::debug!("Not throwing NonRetriableException, an exception is pending: {message}");
        return;
    }
    let cache = get_class_cache();
    match create_exception(env, &cache.non_retriable_exception_class, message) {
        Some(exc) => {
            if let Err(e) = env.throw(exc) {
                tracing::error!("Failed to throw NonRetriableException: {}", e);
            }
        }
        None => {
            tracing::error!("Failed to create NonRetriableException");
        }
    }
}

/// Convert a ZerobusError to a Java exception and throw it.
///
/// This function maps Rust error types to appropriate Java exception types
/// based on whether the error is retryable or not. If a Java exception is
/// already pending, it throws nothing and leaves that exception in place.
pub fn throw_from_zerobus_error(env: &mut JNIEnv, error: &ZerobusError) {
    let message = error.to_string();

    if error.is_retryable() {
        throw_zerobus_exception(env, &message);
    } else {
        throw_non_retriable_exception(env, &message);
    }
}

/// Create a Java exception object from a ZerobusError.
///
/// This function creates but does not throw the exception, useful for
/// completing CompletableFutures exceptionally.
pub fn create_exception_from_error<'local>(
    env: &mut JNIEnv<'local>,
    error: &ZerobusError,
) -> Option<JThrowable<'local>> {
    let cache = get_class_cache();
    let message = error.to_string();
    let class_ref = if error.is_retryable() {
        &cache.zerobus_exception_class
    } else {
        &cache.non_retriable_exception_class
    };

    create_exception(env, class_ref, &message)
}

/// Create a Java exception object with the given cached class reference and message.
pub fn create_exception<'local>(
    env: &mut JNIEnv<'local>,
    class_ref: &GlobalRef,
    message: &str,
) -> Option<JThrowable<'local>> {
    let class = as_jclass(class_ref);

    // Create the message string
    let j_message = match env.new_string(message) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!("Failed to create message string: {}", e);
            return None;
        }
    };

    // Create the exception instance
    match env.new_object(
        class,
        "(Ljava/lang/String;)V",
        &[JValue::Object(&j_message.into())],
    ) {
        Ok(obj) => Some(JThrowable::from(obj)),
        Err(e) => {
            tracing::error!("Failed to create exception instance: {}", e);
            None
        }
    }
}

/// Create a ZerobusException Java object.
pub fn create_zerobus_exception<'local>(
    env: &mut JNIEnv<'local>,
    message: &str,
) -> Option<JThrowable<'local>> {
    let cache = get_class_cache();
    create_exception(env, &cache.zerobus_exception_class, message)
}

/// Create a NonRetriableException Java object.
pub fn create_non_retriable_exception<'local>(
    env: &mut JNIEnv<'local>,
    message: &str,
) -> Option<JThrowable<'local>> {
    let cache = get_class_cache();
    create_exception(env, &cache.non_retriable_exception_class, message)
}

/// Check if a Java exception is pending and clear it.
///
/// Returns the exception message if one was pending.
pub fn check_and_clear_exception(env: &mut JNIEnv) -> Option<String> {
    if env.exception_check().unwrap_or(false) {
        if let Ok(exc) = env.exception_occurred() {
            let _ = env.exception_clear();

            // Try to get the exception message
            if let Ok(message_obj) =
                env.call_method(&exc, "getMessage", "()Ljava/lang/String;", &[])
            {
                if let Ok(msg) = message_obj.l() {
                    if !msg.is_null() {
                        let jstr: &JString = msg.as_ref().into();
                        if let Ok(s) = env.get_string(jstr) {
                            return Some(s.into());
                        }
                    }
                }
            }
            return Some("Unknown exception".to_string());
        }
    }
    None
}

/// A result type alias for JNI operations that may throw Java exceptions.
pub type JniResult<T> = Result<T, JniError>;

/// Error type for JNI operations.
#[derive(Debug, thiserror::Error)]
pub enum JniError {
    #[error("JNI error: {0}")]
    Jni(#[from] jni::errors::Error),

    #[error("Zerobus error: {0}")]
    Zerobus(#[from] ZerobusError),

    #[error("Invalid argument: {0}")]
    InvalidArgument(String),

    #[error("Null pointer")]
    NullPointer,
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};

    /// Comment that exempts a thin wrapper forwarding to another guarded entry point.
    const FORWARDS_MARKER: &str =
        "// Not guarded itself: it only forwards to a guarded entry point.";

    fn rust_sources(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                rust_sources(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                out.push(path);
            }
        }
    }

    /// Every Java JNI handler must run its body through `guard` / `guard_or`, so a panic
    /// becomes a Java exception instead of aborting the JVM. A thin forwarding wrapper may
    /// skip the guard when marked with `FORWARDS_MARKER`; Java methods are registered, not exported by name.
    #[test]
    fn jni_handlers_use_the_guard_and_registration_table() {
        let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        rust_sources(&src_dir, &mut files);

        let mut handlers = 0;
        let mut violations = Vec::new();
        for path in files {
            let file_name = path.strip_prefix(&src_dir).unwrap().display().to_string();
            if file_name == "test_helper.rs" && !cfg!(feature = "test-helpers") {
                continue;
            }
            let content = fs::read_to_string(&path).unwrap();
            let lines: Vec<&str> = content.lines().collect();
            for (i, line) in lines.iter().enumerate() {
                if !line.contains("extern \"system\" fn Java_") {
                    continue;
                }
                handlers += 1;
                let export_name = line
                    .split_once("fn ")
                    .map(|(_, name)| name)
                    .unwrap()
                    .split(['<', '('])
                    .next()
                    .unwrap()
                    .trim();
                if !crate::registration::java_declares_native_method(export_name) {
                    violations.push(format!(
                        "  {}:{}: {} has no Java native method; remove it",
                        file_name,
                        i + 1,
                        export_name
                    ));
                } else if !crate::registration::contains_handler(export_name) {
                    violations.push(format!(
                        "  {}:{}: {} is not in the RegisterNatives table",
                        file_name,
                        i + 1,
                        export_name
                    ));
                }

                // The body starts after the first `{` (signatures contain no braces);
                // its first expression must be the guard call.
                let rest = lines[i..].join("\n");
                let body = rest[rest.find('{').unwrap() + 1..].trim_start();
                let guarded = ["guard(", "guard_or(", "errors::guard(", "errors::guard_or("]
                    .iter()
                    .any(|call| body.starts_with(call));

                // Attributes and comments directly above the handler.
                let preceding = lines[..i]
                    .iter()
                    .rev()
                    .map(|l| l.trim())
                    .take_while(|l| l.starts_with("#[") || l.starts_with("//"))
                    .collect::<Vec<_>>();
                let marked = preceding.contains(&FORWARDS_MARKER);
                if preceding.contains(&"#[no_mangle]") {
                    violations.push(format!(
                        "  {}:{}: {} still relies on a name-based JNI export",
                        file_name,
                        i + 1,
                        export_name
                    ));
                }
                let forwards = marked && body.starts_with("Java_");

                if !guarded && !forwards {
                    violations.push(format!("  {}:{}: {}", file_name, i + 1, line.trim()));
                }
            }
        }

        assert!(
            handlers > 0,
            "found no Java JNI handlers under {}",
            src_dir.display()
        );
        assert!(
            violations.is_empty(),
            "\nFound JNI handlers whose body does not go through errors::guard / guard_or.\n\
             Wrap the body: guard(env, |env| native_fn(env, ...)), or guard_or(env, -1, ...).\n\
             A wrapper that only calls another guarded handler may instead carry the comment\n\
             `{}` above it.\n\n{}\n",
            FORWARDS_MARKER,
            violations.join("\n")
        );
    }
}
