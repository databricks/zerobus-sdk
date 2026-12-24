//! Native test helpers for JNI integration testing.
//!
//! These JNI functions are used by `ClassLoaderIsolationTest` to verify that
//! class references work correctly from daemon threads, even when the system
//! classloader cannot see the SDK classes, and by the callback native tests to
//! drive Java callbacks from SDK-owned threads.

#![allow(non_snake_case)]

use crate::callbacks::JavaAckCallback;
use crate::class_cache::{as_jclass, get_class_cache};
use crate::errors::{guard, guard_or};
use crate::federated_auth::{get_token_blocking, java_idp_token_supplier};
use crate::headers_provider::{get_headers_blocking, invalidate_blocking, JavaHeadersProvider};
use crate::runtime::{block_on, get_jvm, get_runtime};
use databricks_zerobus_ingest_sdk::{
    AckCallback, FederatedTokenProvider, HeadersProvider, ZerobusError,
};
use jni::objects::{JClass, JObject, JString};
use jni::sys::{jboolean, jint, jlong, JNI_FALSE, JNI_TRUE};
use jni::JNIEnv;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

#[derive(Default)]
struct StatsTestHooks {
    read_armed: bool,
    read_parked: bool,
    read_released: bool,
    ingest_armed: bool,
    ingest_pending: bool,
}

static STATS_TEST_HOOKS: Mutex<StatsTestHooks> = Mutex::new(StatsTestHooks {
    read_armed: false,
    read_parked: false,
    read_released: false,
    ingest_armed: false,
    ingest_pending: false,
});
static STATS_TEST_CONDVAR: Condvar = Condvar::new();

pub(crate) fn park_stats_read() {
    let mut hooks = STATS_TEST_HOOKS.lock().unwrap_or_else(|e| e.into_inner());
    if !hooks.read_armed {
        return;
    }
    hooks.read_armed = false;
    hooks.read_parked = true;
    STATS_TEST_CONDVAR.notify_all();
    let _ = STATS_TEST_CONDVAR
        .wait_timeout_while(hooks, Duration::from_secs(20), |hooks| !hooks.read_released)
        .unwrap_or_else(|e| e.into_inner());
}

pub(crate) fn signal_ingest_pending() {
    let mut hooks = STATS_TEST_HOOKS.lock().unwrap_or_else(|e| e.into_inner());
    if hooks.ingest_armed {
        hooks.ingest_armed = false;
        hooks.ingest_pending = true;
        STATS_TEST_CONDVAR.notify_all();
    }
}

fn wait_for_stats_hook(timeout_ms: jlong, predicate: impl Fn(&StatsTestHooks) -> bool) -> jboolean {
    let hooks = STATS_TEST_HOOKS.lock().unwrap_or_else(|e| e.into_inner());
    let timeout = Duration::from_millis(timeout_ms.clamp(0, 20_000) as u64);
    let (hooks, _) = STATS_TEST_CONDVAR
        .wait_timeout_while(hooks, timeout, |hooks| !predicate(hooks))
        .unwrap_or_else(|e| e.into_inner());
    if predicate(&hooks) {
        JNI_TRUE
    } else {
        JNI_FALSE
    }
}

pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestArmStatsRead<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) {
    guard(env, |_env| {
        let mut hooks = STATS_TEST_HOOKS.lock().unwrap_or_else(|e| e.into_inner());
        hooks.read_armed = true;
        hooks.read_parked = false;
        hooks.read_released = false;
    })
}

pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestAwaitStatsRead<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    timeout_ms: jlong,
) -> jboolean {
    guard_or(env, JNI_FALSE, |_env| {
        wait_for_stats_hook(timeout_ms, |hooks| hooks.read_parked)
    })
}

pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestArmIngestPending<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) {
    guard(env, |_env| {
        let mut hooks = STATS_TEST_HOOKS.lock().unwrap_or_else(|e| e.into_inner());
        hooks.ingest_armed = true;
        hooks.ingest_pending = false;
    })
}

pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestAwaitIngestPending<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    timeout_ms: jlong,
) -> jboolean {
    guard_or(env, JNI_FALSE, |_env| {
        wait_for_stats_hook(timeout_ms, |hooks| hooks.ingest_pending)
    })
}

pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestReleaseStatsHooks<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) {
    guard(env, |_env| {
        let mut hooks = STATS_TEST_HOOKS.lock().unwrap_or_else(|e| e.into_inner());
        hooks.read_armed = false;
        hooks.read_released = true;
        hooks.ingest_armed = false;
        STATS_TEST_CONDVAR.notify_all();
    })
}

/// Test finding a class from a Tokio daemon thread using direct `find_class`.
///
/// Returns `"OK"` if the class is found, or an error message string.
/// In an isolated classloader environment, this is expected to FAIL because
/// daemon threads use the system classloader which cannot see SDK classes.
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestFindClassFromDaemonThread<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    class_name: JString<'local>,
) -> JObject<'local> {
    guard(env, |env| {
        native_test_find_class_from_daemon_thread(env, _class, class_name)
    })
}

fn native_test_find_class_from_daemon_thread<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    class_name: JString<'local>,
) -> JObject<'local> {
    let class_name_str: String = match env.get_string(&class_name) {
        Ok(s) => s.into(),
        Err(_) => return JObject::null(),
    };

    let result = get_runtime().block_on(async {
        tokio::task::spawn_blocking(move || {
            let jvm = get_jvm();
            let mut env = match jvm.attach_current_thread_as_daemon() {
                Ok(env) => env,
                Err(e) => return format!("ERROR: Failed to attach thread: {}", e),
            };
            match env.find_class(&class_name_str) {
                Ok(_) => "OK".to_string(),
                Err(e) => {
                    // Capture the actual Java exception details before clearing
                    let exception_detail = if env.exception_check().unwrap_or(false) {
                        if let Ok(exc) = env.exception_occurred() {
                            let _ = env.exception_clear();
                            // Get exception class name
                            let class_name = env
                                .get_object_class(&exc)
                                .ok()
                                .and_then(|cls| {
                                    env.call_method(cls, "getName", "()Ljava/lang/String;", &[])
                                        .ok()
                                })
                                .and_then(|v| v.l().ok())
                                .filter(|o| !o.is_null())
                                .and_then(|o| {
                                    let jstr: jni::objects::JString = o.into();
                                    env.get_string(&jstr).ok().map(String::from)
                                })
                                .unwrap_or_default();
                            // Get exception message
                            let message = env
                                .call_method(&exc, "getMessage", "()Ljava/lang/String;", &[])
                                .ok()
                                .and_then(|v| v.l().ok())
                                .filter(|o| !o.is_null())
                                .and_then(|o| {
                                    let jstr: jni::objects::JString = o.into();
                                    env.get_string(&jstr).ok().map(String::from)
                                })
                                .unwrap_or_default();
                            format!("{}: {}", class_name, message)
                        } else {
                            let _ = env.exception_clear();
                            String::new()
                        }
                    } else {
                        String::new()
                    };
                    format!("ERROR: {} [{}]", e, exception_detail)
                }
            }
        })
        .await
        .unwrap_or_else(|e| format!("ERROR: Task panicked: {}", e))
    });

    match env.new_string(&result) {
        Ok(s) => s.into(),
        Err(_) => JObject::null(),
    }
}

/// Test finding a class from a Tokio daemon thread using the cached `GlobalRef`.
///
/// Returns `"OK"` if the cached class reference is valid, or an error message.
/// This is expected to SUCCEED even in isolated classloader environments because
/// the `GlobalRef` was populated during `JNI_OnLoad` with the correct classloader.
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestFindClassFromDaemonThreadCached<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    class_name: JString<'local>,
) -> JObject<'local> {
    guard(env, |env| {
        native_test_find_class_from_daemon_thread_cached(env, _class, class_name)
    })
}

fn native_test_find_class_from_daemon_thread_cached<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    class_name: JString<'local>,
) -> JObject<'local> {
    let class_name_str: String = match env.get_string(&class_name) {
        Ok(s) => s.into(),
        Err(_) => return JObject::null(),
    };

    let result = get_runtime().block_on(async {
        tokio::task::spawn_blocking(move || {
            let jvm = get_jvm();
            let _env = match jvm.attach_current_thread_as_daemon() {
                Ok(env) => env,
                Err(e) => return format!("ERROR: Failed to attach thread: {}", e),
            };

            let cache = get_class_cache();
            let cached_ref = if class_name_str == format!("{}/ZerobusException", cache.java_package)
            {
                Some(&cache.zerobus_exception_class)
            } else if class_name_str == format!("{}/NonRetriableException", cache.java_package) {
                Some(&cache.non_retriable_exception_class)
            } else if class_name_str == "java/lang/Long" {
                Some(&cache.long_class)
            } else if class_name_str == "java/util/concurrent/CompletableFuture" {
                Some(&cache.completable_future_class)
            } else if class_name_str == "java/util/ArrayList" {
                Some(&cache.array_list_class)
            } else if class_name_str == format!("{}/EncodedBatch", cache.java_package) {
                Some(&cache.encoded_batch_class)
            } else {
                None
            };

            match cached_ref {
                Some(global_ref) => {
                    let jclass = as_jclass(global_ref);
                    if jclass.is_null() {
                        return "ERROR: cached class reference is null".to_string();
                    }
                    // Actually instantiate the class to verify the ref is usable,
                    // not just non-null. Use ArrayList since it has a no-arg ctor.
                    let mut env = match jvm.attach_current_thread_as_daemon() {
                        Ok(env) => env,
                        Err(e) => return format!("ERROR: Failed to re-attach thread: {}", e),
                    };
                    let test_class = as_jclass(&cache.array_list_class);
                    match env.new_object(test_class, "()V", &[]) {
                        Ok(_) => "OK".to_string(),
                        Err(e) => {
                            let _ = env.exception_clear();
                            format!("ERROR: cached ref is non-null but unusable: {}", e)
                        }
                    }
                }
                None => format!("ERROR: class {} not found in cache", class_name_str),
            }
        })
        .await
        .unwrap_or_else(|e| format!("ERROR: Task panicked: {}", e))
    });

    match env.new_string(&result) {
        Ok(s) => s.into(),
        Err(_) => JObject::null(),
    }
}
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestHeadersProviderCallbacks<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    provider: JObject<'local>,
) -> JObject<'local> {
    guard(env, |env| {
        native_test_headers_provider_callbacks(env, _class, provider)
    })
}

fn native_test_headers_provider_callbacks<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    provider: JObject<'local>,
) -> JObject<'local> {
    let provider_ref = match env.new_global_ref(provider) {
        Ok(provider_ref) => provider_ref,
        Err(error) => return test_result(&mut env, format!("new_global_ref failed: {error}")),
    };

    let result = get_runtime().block_on(async {
        tokio::task::spawn_blocking(move || {
            let first = get_headers_blocking(provider_ref.clone());
            if !first.is_err_and(|error| error.is_retryable()) {
                return "first provider exception was not retryable".to_string();
            }

            let second = get_headers_blocking(provider_ref.clone());
            if !second.is_ok_and(|headers| {
                headers.get("authorization").map(String::as_str) == Some("Bearer token")
            }) {
                return "second provider call did not return headers".to_string();
            }

            invalidate_blocking(provider_ref.clone());

            let third = get_headers_blocking(provider_ref.clone());
            if !third.is_err_and(|error| !error.is_retryable()) {
                return "NonRetriableException was retryable".to_string();
            }

            let fourth = get_headers_blocking(provider_ref.clone());
            if !fourth.is_err_and(|error| !error.is_retryable()) {
                return "Java Error was retryable".to_string();
            }

            let fifth = get_headers_blocking(provider_ref.clone());
            if !fifth.is_err_and(|error| {
                matches!(error, ZerobusError::InvalidArgument(message) if message.contains("java.lang.String"))
            }) {
                return "non-String map entry was not rejected clearly".to_string();
            }

            let sixth = get_headers_blocking(provider_ref.clone());
            if !sixth.is_err_and(|error| {
                matches!(error, ZerobusError::InvalidArgument(message) if message.contains("invalid gRPC metadata header name"))
            }) {
                return "invalid header name was not rejected clearly".to_string();
            }

            let seventh = get_headers_blocking(provider_ref.clone());
            if !seventh.is_err_and(|error| {
                matches!(error, ZerobusError::InvalidArgument(message) if message.contains("maximum length"))
            }) {
                return "oversized header name was not rejected clearly".to_string();
            }

            let eighth = get_headers_blocking(provider_ref.clone());
            if !eighth.is_ok_and(|headers| {
                headers.len() == 1
                    && headers.get("x-databricks-zerobus-table-name").map(String::as_str)
                        == Some("catalog.schema.table")
            }) {
                return "headers without an authorization header were not accepted".to_string();
            }

            let ninth = get_headers_blocking(provider_ref);
            if !ninth.is_ok_and(|headers| {
                headers.get("x-context-bin").map(String::as_str) == Some("AAE=")
            }) {
                return "binary header name or base64 value did not reach Rust unchanged".to_string();
            }

            "OK".to_string()
        })
        .await
        .unwrap_or_else(|error| format!("callback task failed: {error}"))
    });

    test_result(&mut env, result)
}
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestHeadersProviderSerialization<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    provider: JObject<'local>,
) -> JObject<'local> {
    guard(env, |env| {
        native_test_headers_provider_serialization(env, _class, provider)
    })
}

fn native_test_headers_provider_serialization<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    provider: JObject<'local>,
) -> JObject<'local> {
    let provider_ref = match env.new_global_ref(provider) {
        Ok(provider_ref) => provider_ref,
        Err(error) => return test_result(&mut env, format!("new_global_ref failed: {error}")),
    };

    let result = get_runtime().block_on(async {
        let provider = Arc::new(JavaHeadersProvider::new(provider_ref));
        if tokio::time::timeout(Duration::from_millis(100), provider.get_headers())
            .await
            .is_ok()
        {
            return "first provider call did not time out".to_string();
        }

        match tokio::time::timeout(Duration::from_secs(2), provider.get_headers()).await {
            Ok(Ok(headers))
                if headers.get("authorization").map(String::as_str) == Some("Bearer token") =>
            {
                "OK".to_string()
            }
            Ok(Ok(_)) => "second provider call returned unexpected headers".to_string(),
            Ok(Err(error)) => format!("second provider call failed: {error}"),
            Err(_) => "second provider call timed out".to_string(),
        }
    });

    test_result(&mut env, result)
}

/// Panics inside a JNI entry point.
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestPanic<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) {
    guard(env, |_env| panic!("test panic"))
}

/// Blocks on the SDK runtime, as the blocking stream methods (`flush`, `close`, ...) do.
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestBlockOn<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) {
    guard(env, |_env| block_on(async {}))
}

/// Runs `task.run()` on a Tokio worker thread, where the SDK invokes ack callbacks.
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestRunOnRuntimeWorker<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    task: JObject<'local>,
) -> JObject<'local> {
    guard(env, |env| {
        native_test_run_on_runtime_worker(env, _class, task)
    })
}

fn native_test_run_on_runtime_worker<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    task: JObject<'local>,
) -> JObject<'local> {
    let task_ref = match env.new_global_ref(task) {
        Ok(task_ref) => task_ref,
        Err(error) => return test_result(&mut env, format!("new_global_ref failed: {error}")),
    };

    let result = get_runtime().block_on(async {
        get_runtime()
            .spawn(async move {
                let mut env = match get_jvm().attach_current_thread_as_daemon() {
                    Ok(env) => env,
                    Err(error) => return format!("failed to attach thread: {error}"),
                };
                match env.call_method(task_ref.as_obj(), "run", "()V", &[]) {
                    Ok(_) => "OK".to_string(),
                    Err(error) => {
                        let _ = env.exception_clear();
                        format!("task failed: {error}")
                    }
                }
            })
            .await
            .unwrap_or_else(|error| format!("worker task failed: {error}"))
    });

    test_result(&mut env, result)
}

/// Drives `JavaAckCallback` from one SDK-owned thread, as the SDK's callback worker does.
///
/// Every Java callback may throw; each later call must still reach Java, and no
/// exception may be left pending on the thread.
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestAckCallbackExceptions<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    callback: JObject<'local>,
    acks: jint,
) -> JObject<'local> {
    guard(env, |env| {
        native_test_ack_callback_exceptions(env, _class, callback, acks)
    })
}

fn native_test_ack_callback_exceptions<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    callback: JObject<'local>,
    acks: jint,
) -> JObject<'local> {
    let callback_ref = match env.new_global_ref(callback) {
        Ok(callback_ref) => callback_ref,
        Err(error) => return test_result(&mut env, format!("new_global_ref failed: {error}")),
    };

    let result = get_runtime().block_on(async {
        tokio::task::spawn_blocking(move || {
            let callback = JavaAckCallback::new(callback_ref);
            for offset in 0..i64::from(acks) {
                callback.on_ack(offset);
            }
            callback.on_error(i64::from(acks), "ack failed");

            let env = match get_jvm().attach_current_thread_as_daemon() {
                Ok(env) => env,
                Err(error) => return format!("failed to attach thread: {error}"),
            };
            if env.exception_check().unwrap_or(true) {
                return "a Java exception was left pending on the callback thread".to_string();
            }
            "OK".to_string()
        })
        .await
        .unwrap_or_else(|error| format!("callback task failed: {error}"))
    });

    test_result(&mut env, result)
}

/// Invokes `callback.onAck` and then `callback.onError` through `JavaAckCallback`
/// on a Tokio worker thread, exactly as the SDK delivers acknowledgments.
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestAckCallbackOnRuntimeWorker<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    callback: JObject<'local>,
) -> JObject<'local> {
    guard(env, |env| {
        native_test_ack_callback_on_runtime_worker(env, _class, callback)
    })
}

fn native_test_ack_callback_on_runtime_worker<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    callback: JObject<'local>,
) -> JObject<'local> {
    let callback_ref = match env.new_global_ref(callback) {
        Ok(callback_ref) => callback_ref,
        Err(error) => return test_result(&mut env, format!("new_global_ref failed: {error}")),
    };

    let result = get_runtime().block_on(async {
        get_runtime()
            .spawn(async move {
                let callback = JavaAckCallback::new(callback_ref);
                callback.on_ack(0);
                callback.on_error(1, "ack failed");
                "OK".to_string()
            })
            .await
            .unwrap_or_else(|error| format!("worker task failed: {error}"))
    });

    test_result(&mut env, result)
}

fn test_result<'local>(env: &mut JNIEnv<'local>, result: String) -> JObject<'local> {
    env.new_string(result)
        .map(Into::into)
        .unwrap_or_else(|_| JObject::null())
}

/// Exercises `IdpTokenSupplier.getToken()` error classification on one native
/// blocking thread. The Java supplier must, in order: throw a plain exception,
/// return `"idp-token"`, throw `NonRetriableException`, throw a `java.lang.Error`,
/// and return `null`.
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestIdpTokenSupplierCallbacks<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    supplier: JObject<'local>,
) -> JObject<'local> {
    guard(env, |env| {
        native_test_idp_token_supplier_callbacks(env, _class, supplier)
    })
}

fn native_test_idp_token_supplier_callbacks<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    supplier: JObject<'local>,
) -> JObject<'local> {
    let supplier_ref = match env.new_global_ref(supplier) {
        Ok(supplier_ref) => supplier_ref,
        Err(error) => return test_result(&mut env, format!("new_global_ref failed: {error}")),
    };

    let result = get_runtime().block_on(async {
        tokio::task::spawn_blocking(move || {
            let first = get_token_blocking(supplier_ref.clone());
            if !first.is_err_and(|error| {
                error.is_retryable()
                    && matches!(&error, ZerobusError::TokenFetchError(message) if message.contains("Java IdpTokenSupplier error"))
            }) {
                return "supplier exception was not a retryable token-fetch error".to_string();
            }

            let second = get_token_blocking(supplier_ref.clone());
            if !second.is_ok_and(|token| token == "idp-token") {
                return "supplier token was not returned".to_string();
            }

            let third = get_token_blocking(supplier_ref.clone());
            if !third.is_err_and(|error| !error.is_retryable()) {
                return "NonRetriableException was retryable".to_string();
            }

            let fourth = get_token_blocking(supplier_ref.clone());
            if !fourth.is_err_and(|error| !error.is_retryable()) {
                return "Java Error was retryable".to_string();
            }

            let fifth = get_token_blocking(supplier_ref);
            if !fifth.is_err_and(|error| {
                matches!(error, ZerobusError::InvalidArgument(message) if message.contains("getToken returned null"))
            }) {
                return "null token was not rejected clearly".to_string();
            }

            "OK".to_string()
        })
        .await
        .unwrap_or_else(|error| format!("callback task failed: {error}"))
    });

    test_result(&mut env, result)
}

/// Drives a Java `IdpTokenSupplier` through the core's `FederatedTokenProvider`
/// (the async bridge, not `get_token_blocking` directly). The supplier must throw
/// `NonRetriableException("idp unavailable")`; the provider must surface that as a
/// non-retryable error before attempting any token exchange.
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestFederatedProviderSupplierError<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    supplier: JObject<'local>,
) -> JObject<'local> {
    guard(env, |env| {
        native_test_federated_provider_supplier_error(env, _class, supplier)
    })
}

fn native_test_federated_provider_supplier_error<'local>(
    mut env: JNIEnv<'local>,
    _class: JClass<'local>,
    supplier: JObject<'local>,
) -> JObject<'local> {
    let supplier_ref = match env.new_global_ref(supplier) {
        Ok(supplier_ref) => supplier_ref,
        Err(error) => return test_result(&mut env, format!("new_global_ref failed: {error}")),
    };

    let result = get_runtime().block_on(async {
        let provider = FederatedTokenProvider::new(
            None,
            java_idp_token_supplier(supplier_ref, "java:native-test".to_string()),
            "catalog.schema.table".to_string(),
            "1234567890".to_string(),
            // Never contacted: the supplier fails before the exchange.
            "http://127.0.0.1:9".to_string(),
        );
        match provider.get_headers().await {
            Ok(_) => "provider returned headers despite supplier failure".to_string(),
            Err(error) if error.is_retryable() => {
                format!("supplier failure became retryable: {error}")
            }
            Err(error) if !error.to_string().contains("idp unavailable") => {
                format!("supplier failure detail was lost: {error}")
            }
            Err(_) => "OK".to_string(),
        }
    });

    test_result(&mut env, result)
}

struct StatsMockServer {
    server: zerobus_test_support::grpc::MockZerobusServer,
    url: String,
}

static STATS_MOCK_SERVER: std::sync::OnceLock<StatsMockServer> = std::sync::OnceLock::new();

fn stats_mock_server() -> &'static StatsMockServer {
    STATS_MOCK_SERVER.get_or_init(|| {
        let (server, url) = crate::runtime::block_on(async {
            zerobus_test_support::grpc::start_mock_server()
                .await
                .expect("start mock Zerobus server")
        });
        StatsMockServer { server, url }
    })
}

/// Starts (once) an in-process mock Zerobus server and returns its endpoint.
///
/// # JNI Signature
/// ```java
/// public static native String nativeTestStartStatsMockServer();
/// ```
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestStartStatsMockServer<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> JObject<'local> {
    guard(env, |mut env| {
        let url = stats_mock_server().url.clone();
        test_result(&mut env, url)
    })
}

static STATS_GATE: std::sync::Mutex<
    Option<std::sync::Arc<zerobus_test_support::grpc::MockResponseGate>>,
> = std::sync::Mutex::new(None);

/// Scripts the mock server for one stream on `table`: create the stream, hold the acknowledgment
/// up to `first_ack_offset` until `nativeTestReleaseStatsGate` is called, then acknowledge up to
/// `second_ack_offset` right away when it is not negative.
///
/// # JNI Signature
/// ```java
/// static native void nativeTestInjectStatsGatedScript(
///     String table, long firstAckOffset, long secondAckOffset);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestInjectStatsGatedScript<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    table: JString<'local>,
    first_ack_offset: jlong,
    second_ack_offset: jlong,
) {
    guard(env, |mut env| {
        use zerobus_test_support::grpc::{MockResponse, MockResponseGate};

        let table: String = match env.get_string(&table) {
            Ok(s) => s.into(),
            Err(_) => return,
        };
        let gate = Arc::new(MockResponseGate::new());
        *STATS_GATE.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(&gate));
        let mut responses = vec![
            MockResponse::CreateStream {
                stream_id: "stats_java_stream".to_string(),
                delay_ms: 0,
            },
            MockResponse::GatedRecordAck {
                ack_up_to_offset: first_ack_offset,
                gate,
            },
        ];
        if second_ack_offset >= 0 {
            responses.push(MockResponse::RecordAck {
                ack_up_to_offset: second_ack_offset,
                delay_ms: 0,
            });
        }
        let server = &stats_mock_server().server;
        crate::runtime::block_on(server.inject_responses(&table, responses));
    })
}

/// Releases the acknowledgment held by `nativeTestInjectStatsGatedScript`.
///
/// # JNI Signature
/// ```java
/// static native void nativeTestReleaseStatsGate();
/// ```
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestReleaseStatsGate<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) {
    guard(env, |_env| {
        if let Some(gate) = STATS_GATE
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            gate.release();
        }
    })
}

/// Scripts the mock server for one stream on `table`: create the stream, then fail it with
/// the gRPC status `code`, carrying a `RetryInfo` of `retry_delay_millis` when it is not negative.
///
/// # JNI Signature
/// ```java
/// public static native void nativeTestInjectStatsErrorScript(
///     String table, int code, long retryDelayMillis);
/// ```
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestInjectStatsErrorScript<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    table: JString<'local>,
    code: jint,
    retry_delay_millis: jlong,
) {
    guard(env, |mut env| {
        use tonic_types::{ErrorDetails, StatusExt};

        let table: String = match env.get_string(&table) {
            Ok(s) => s.into(),
            Err(_) => return,
        };
        let code = tonic::Code::from_i32(code);
        let status = match u64::try_from(retry_delay_millis) {
            Ok(millis) => tonic::Status::with_error_details(
                code,
                "scripted failure",
                ErrorDetails::with_retry_info(Some(Duration::from_millis(millis))),
            ),
            Err(_) => tonic::Status::new(code, "scripted failure"),
        };
        let server = &stats_mock_server().server;
        crate::runtime::block_on(server.inject_responses(
            &table,
            vec![
                zerobus_test_support::grpc::MockResponse::CreateStream {
                    stream_id: "stats_java_error_stream".to_string(),
                    delay_ms: 0,
                },
                zerobus_test_support::grpc::MockResponse::Error {
                    status,
                    delay_ms: 0,
                },
            ],
        ));
    })
}

/// Moves a cached account-level token into its proactive-refresh window.
/// Returns `"OK"` only if the token remains valid and is due for refresh.
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestAgeFederatedToken<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    sdk: JObject<'local>,
    cache_identity: JString<'local>,
    table_name: JString<'local>,
) -> JObject<'local> {
    guard(env, |env| {
        native_test_age_federated_token(env, sdk, cache_identity, table_name)
    })
}

/// Returns an error description unless the shortened token remains valid and refresh-due.
fn native_test_age_federated_token<'local>(
    mut env: JNIEnv<'local>,
    sdk: JObject<'local>,
    cache_identity: JString<'local>,
    table_name: JString<'local>,
) -> JObject<'local> {
    let inputs = (|| -> jni::errors::Result<_> {
        let handle = env.get_field(&sdk, "nativeHandle", "J")?.j()?;
        let cache_identity: String = env.get_string(&cache_identity)?.into();
        let table_name: String = env.get_string(&table_name)?.into();
        Ok((handle, cache_identity, table_name))
    })();
    let (handle, cache_identity, table_name) = match inputs {
        Ok(inputs) => inputs,
        Err(error) => {
            if matches!(error, jni::errors::Error::JavaException) {
                crate::errors::take_java_exception(&mut env);
            }
            return test_result(
                &mut env,
                format!("could not read cache-aging inputs: {error}"),
            );
        }
    };
    if handle == 0 {
        return test_result(&mut env, "SDK must be open".to_string());
    }
    // SAFETY: the test keeps the open Java SDK alive for this synchronous call.
    let sdk = unsafe { crate::sdk::NativeSdkHandle::borrow_from_raw(handle) };
    let result = get_runtime().block_on(sdk.sdk.test_shorten_federated_token_lifetime(
        &cache_identity,
        &table_name,
        Duration::from_secs(120),
    ));
    test_result(
        &mut env,
        match result {
            Ok(()) => "OK",
            Err(error) => error,
        }
        .to_string(),
    )
}

/// Return the method names and descriptors registered by this library instance.
pub extern "system" fn Java_com_databricks_zerobus_NativeTestHelper_nativeTestRegisteredMethods<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
) -> JObject<'local> {
    guard(env, |mut env| {
        let methods = crate::registration::registered_native_methods();
        let array = match env.new_object_array(
            methods.len() as jint,
            "java/lang/String",
            JObject::null(),
        ) {
            Ok(array) => array,
            Err(error) => {
                let _ = env.throw_new("java/lang/IllegalStateException", error.to_string());
                return JObject::null();
            }
        };
        for (index, method) in methods.iter().enumerate() {
            let value = match env.new_string(method) {
                Ok(value) => value,
                Err(error) => {
                    let _ = env.throw_new("java/lang/IllegalStateException", error.to_string());
                    return JObject::null();
                }
            };
            if let Err(error) = env.set_object_array_element(&array, index as jint, &value) {
                let _ = env.throw_new("java/lang/IllegalStateException", error.to_string());
                return JObject::null();
            }
            let _ = env.delete_local_ref(value);
        }
        array.into()
    })
}
