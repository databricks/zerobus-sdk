//! Async bridge for completing Java CompletableFutures from Rust async code.
//!
//! This module provides utilities for bridging Rust async operations to Java
//! CompletableFutures, allowing async results to be propagated back to Java.

use crate::class_cache::{as_jclass, get_class_cache};
use crate::errors::{
    create_exception_from_error, create_non_retriable_exception, create_zerobus_exception,
    panic_message, take_java_exception,
};
use crate::runtime::{get_jvm, spawn};
use databricks_zerobus_ingest_sdk::ZerobusError;
use futures::FutureExt;
use jni::objects::{GlobalRef, JObject, JThrowable, JValue};
use jni::JNIEnv;
use std::future::Future;
use std::panic::AssertUnwindSafe;

/// Why an async operation failed.
enum Failure {
    Error(ZerobusError),
    /// The operation panicked; holds the message for the Java exception.
    Panic(String),
}

/// Names an async operation in the log line of a panic caught in it.
pub(crate) struct TaskLabel {
    /// The Java method that started the operation, such as `createStream`.
    pub(crate) operation: &'static str,
    /// The table the operation works on, when the caller has it.
    pub(crate) table: Option<String>,
    /// The persistent stream the operation resumes, when there is one.
    pub(crate) stream_id: Option<String>,
}

impl TaskLabel {
    /// A label with only the operation; it allocates nothing.
    pub(crate) fn operation(operation: &'static str) -> Self {
        Self {
            operation,
            table: None,
            stream_id: None,
        }
    }
}

/// Awaits `future`, catching a panic in it, and logs the panic with `label`.
///
/// A panic would otherwise end the Tokio task before it completes the Java
/// future, and the caller would wait forever. `AssertUnwindSafe` is sound: on a
/// panic the operation is abandoned and only the message is used, as when Tokio
/// itself catches a task panic.
async fn run_catching_panic<T>(
    label: TaskLabel,
    future: impl Future<Output = Result<T, ZerobusError>>,
) -> Result<T, Failure> {
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(result) => result.map_err(Failure::Error),
        Err(payload) => {
            let message = panic_message(payload.as_ref());
            tracing::error!(
                operation = label.operation,
                table = label.table.as_deref().unwrap_or(""),
                stream_id = label.stream_id.as_deref().unwrap_or(""),
                panic = %message,
                "async task panicked; completing its future with NonRetriableException"
            );
            Err(Failure::Panic(message))
        }
    }
}

/// Local references one future completion creates: the result or exception,
/// its message, and what a failed exception build leaves.
const COMPLETION_LOCAL_FRAME_CAPACITY: i32 = 16;

/// Runs `complete` inside a local frame that frees its local references.
///
/// Futures complete on daemon-attached pool threads that never return to Java,
/// so without a frame every local reference made here (the boxed result, an
/// exception and its message) would stay alive until the thread exits.
pub(crate) fn in_local_frame(env: &mut JNIEnv, complete: impl FnOnce(&mut JNIEnv)) {
    let mut complete = Some(complete);
    let result = env.with_local_frame(
        COMPLETION_LOCAL_FRAME_CAPACITY,
        |env| -> jni::errors::Result<()> {
            if let Some(complete) = complete.take() {
                complete(env);
                clear_leftover_exception(env);
            }
            Ok(())
        },
    );
    if let Err(error) = result {
        // Pushing a frame fails only when the JVM is out of memory, which also throws.
        let _ = env.exception_clear();
        tracing::error!("Failed to push a local frame to complete a future: {error}");
        // Complete the future anyway, or its caller waits forever.
        if let Some(complete) = complete.take() {
            complete(env);
            clear_leftover_exception(env);
        }
    }
}

/// Clears an exception that a failed `complete` or `completeExceptionally`
/// left, such as an `OutOfMemoryError`. Left pending, it would make every
/// later JNI call on this pool thread fail, so the next future it completes
/// would never complete.
fn clear_leftover_exception(env: &mut JNIEnv) {
    if env.exception_check().unwrap_or(false) {
        let _ = env.exception_clear();
        tracing::error!("Completing a future left a Java exception pending; cleared it");
    }
}

/// Takes the Java exception pending on this thread, if there is one.
///
/// A failed JNI call does not always leave one: a JNI-side error such as a
/// null pointer throws nothing, and `take_java_exception` then returns a null
/// throwable, which `completeExceptionally` would reject.
fn take_pending_throwable<'local>(env: &mut JNIEnv<'local>) -> Option<JThrowable<'local>> {
    if !env.exception_check().unwrap_or(false) {
        return None;
    }
    take_java_exception(env)
        .map(|pending| pending.throwable)
        .filter(|throwable| !throwable.is_null())
}

/// Completes `future` after building its exception failed.
///
/// The build usually fails with a Java exception pending, such as an
/// `OutOfMemoryError`. That exception is taken off the thread, so the pool
/// thread stays usable, and it completes the future. With none pending, the
/// future completes with null.
pub(crate) fn complete_with_pending_exception<'local>(
    env: &mut JNIEnv<'local>,
    future: &JObject<'local>,
    message: &str,
) {
    match take_pending_throwable(env) {
        Some(throwable) => {
            if let Err(e) = complete_future_exceptionally(env, future, throwable.into()) {
                tracing::error!("Failed to complete future exceptionally: {}", e);
            }
        }
        None => {
            // Last resort: complete with null to avoid hanging the future
            tracing::error!(
                "Failed to create exception for error: {}. Completing future with null.",
                message
            );
            let _ = complete_future_void(env, future);
        }
    }
}

/// Completes `future` after boxing its `Long` result failed with `error`.
fn complete_after_boxing_failed<'local>(
    env: &mut JNIEnv<'local>,
    future: &JObject<'local>,
    error: &jni::errors::Error,
) {
    tracing::error!("Failed to create Long object: {}", error);
    // A failed allocation leaves its exception pending; take it first.
    if let Some(throwable) = take_pending_throwable(env) {
        if let Err(e) = complete_future_exceptionally(env, future, throwable.into()) {
            tracing::error!("Failed to complete future exceptionally: {}", e);
        }
    } else if let Some(exc) = create_zerobus_exception(env, &error.to_string()) {
        let _ = complete_future_exceptionally(env, future, exc.into());
    } else {
        complete_with_pending_exception(env, future, &error.to_string());
    }
}

/// Completes `future` with `boxed`, the `Long` that holds `handle`.
///
/// When boxing failed, Java never gets the handle and nothing else would free
/// it, so `release` frees it before the future fails.
pub(crate) fn complete_with_boxed_handle<'local>(
    env: &mut JNIEnv<'local>,
    future: &JObject<'local>,
    boxed: jni::errors::Result<JObject<'local>>,
    handle: jni::sys::jlong,
    release: impl FnOnce(jni::sys::jlong),
) {
    match boxed {
        Ok(java_value) => {
            if let Err(e) = complete_future(env, future, java_value) {
                tracing::error!("Failed to complete future: {}", e);
            }
        }
        Err(e) => {
            release(handle);
            complete_after_boxing_failed(env, future, &e);
        }
    }
}

/// Completes `future` exceptionally for `failure`: a panic becomes a
/// `NonRetriableException`, an error the exception for its class.
fn complete_failure<'local>(env: &mut JNIEnv<'local>, future: &JObject<'local>, failure: Failure) {
    let exception = match &failure {
        Failure::Error(error) => create_exception_from_error(env, error),
        Failure::Panic(message) => create_non_retriable_exception(env, message),
    };
    match exception {
        Some(exc) => {
            if let Err(e) = complete_future_exceptionally(env, future, exc.into()) {
                tracing::error!("Failed to complete future exceptionally: {}", e);
            }
        }
        None => {
            let message = match &failure {
                Failure::Error(error) => error.to_string(),
                Failure::Panic(message) => message.clone(),
            };
            complete_with_pending_exception(env, future, &message);
        }
    }
}

/// Complete a Java CompletableFuture with a successful result.
///
/// This function completes the future on the current thread. The value
/// must be a valid Java object reference.
pub fn complete_future<'local>(
    env: &mut JNIEnv<'local>,
    future: &JObject<'local>,
    value: JObject<'local>,
) -> Result<(), jni::errors::Error> {
    env.call_method(
        future,
        "complete",
        "(Ljava/lang/Object;)Z",
        &[JValue::Object(&value)],
    )?;
    Ok(())
}

/// Complete a Java CompletableFuture with a Void result (null).
pub fn complete_future_void<'local>(
    env: &mut JNIEnv<'local>,
    future: &JObject<'local>,
) -> Result<(), jni::errors::Error> {
    env.call_method(
        future,
        "complete",
        "(Ljava/lang/Object;)Z",
        &[JValue::Object(&JObject::null())],
    )?;
    Ok(())
}

/// Complete a Java CompletableFuture with an exception.
pub fn complete_future_exceptionally<'local>(
    env: &mut JNIEnv<'local>,
    future: &JObject<'local>,
    exception: JObject<'local>,
) -> Result<(), jni::errors::Error> {
    env.call_method(
        future,
        "completeExceptionally",
        "(Ljava/lang/Throwable;)Z",
        &[JValue::Object(&exception)],
    )?;
    Ok(())
}

/// Spawn an async operation that will complete a Java CompletableFuture with a Long value.
///
/// This function takes ownership of a GlobalRef to the CompletableFuture and
/// spawns an async task that will complete the future when the operation finishes.
/// The result is boxed as a Java Long object.
///
/// The future is completed on Tokio's blocking thread pool (via `spawn_blocking`)
/// to ensure that any Java callbacks (like `thenApply`) can safely call back into
/// JNI methods that use `block_on`.
///
/// A panic in `async_fn` completes the future with a `NonRetriableException`.
/// `label` names the operation in the log line of that panic.
///
/// If the `Long` cannot be made, `release` gets the value `convert_result`
/// returned, so a native handle Java never receives is freed.
///
/// # Type Parameters
///
/// * `F` - The future type that produces the result
/// * `T` - The result type that can be converted to a jlong
/// * `C` - A closure that converts the result to a jlong
/// * `R` - A closure that frees a converted result Java did not receive
pub(crate) fn spawn_and_complete<F, T, C, R>(
    label: TaskLabel,
    future_ref: GlobalRef,
    async_fn: F,
    convert_result: C,
    release: R,
) where
    F: Future<Output = Result<T, ZerobusError>> + Send + 'static,
    T: Send + 'static,
    C: FnOnce(T) -> jni::sys::jlong + Send + 'static,
    R: FnOnce(jni::sys::jlong) + Send + 'static,
{
    spawn(async move {
        let result = run_catching_panic(label, async_fn).await;

        // Complete the future on the blocking thread pool to avoid issues when
        // Java callbacks call back into JNI methods that use block_on.
        let handle = tokio::task::spawn_blocking(move || {
            // Attach to the JVM to complete the future
            let jvm = get_jvm();
            let mut env = match jvm.attach_current_thread_as_daemon() {
                Ok(env) => env,
                Err(e) => {
                    tracing::error!("Failed to attach to JVM: {}", e);
                    return;
                }
            };

            let future = future_ref.as_obj();

            in_local_frame(&mut env, |env| match result {
                Ok(value) => {
                    let handle_value = convert_result(value);
                    // Box as Java Long using cached class reference
                    let long_class = as_jclass(&get_class_cache().long_class);
                    let boxed = env.new_object(long_class, "(J)V", &[JValue::Long(handle_value)]);
                    complete_with_boxed_handle(env, future, boxed, handle_value, release);
                }
                Err(failure) => complete_failure(env, future, failure),
            });
        });
        if let Err(e) = handle.await {
            tracing::error!("Blocking task panicked: {}", e);
        }
    });
}

/// Spawn an async operation that will complete a Java CompletableFuture<Void>.
///
/// This is a convenience function for operations that don't return a value.
///
/// The future is completed on Tokio's blocking thread pool (via `spawn_blocking`)
/// to ensure that any Java callbacks can safely call back into JNI methods.
///
/// A panic in `async_fn` completes the future with a `NonRetriableException`.
/// `label` names the operation in the log line of that panic.
pub(crate) fn spawn_and_complete_void<F>(label: TaskLabel, future_ref: GlobalRef, async_fn: F)
where
    F: Future<Output = Result<(), ZerobusError>> + Send + 'static,
{
    spawn(async move {
        let result = run_catching_panic(label, async_fn).await;

        // Complete the future on the blocking thread pool to avoid issues when
        // Java callbacks call back into JNI methods that use block_on.
        let handle = tokio::task::spawn_blocking(move || {
            // Attach to the JVM to complete the future
            let jvm = get_jvm();
            let mut env = match jvm.attach_current_thread_as_daemon() {
                Ok(env) => env,
                Err(e) => {
                    tracing::error!("Failed to attach to JVM: {}", e);
                    return;
                }
            };

            let future = future_ref.as_obj();

            in_local_frame(&mut env, |env| match result {
                Ok(()) => {
                    if let Err(e) = complete_future_void(env, future) {
                        tracing::error!("Failed to complete future: {}", e);
                    }
                }
                Err(failure) => complete_failure(env, future, failure),
            });
        });
        if let Err(e) = handle.await {
            tracing::error!("Blocking task panicked: {}", e);
        }
    });
}

/// Create a new Java CompletableFuture object.
pub fn create_completable_future<'local>(
    env: &mut JNIEnv<'local>,
) -> Result<JObject<'local>, jni::errors::Error> {
    let class = as_jclass(&get_class_cache().completable_future_class);
    env.new_object(class, "()V", &[])
}
