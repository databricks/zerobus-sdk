package com.databricks.zerobus;

import java.util.concurrent.CompletableFuture;

/**
 * Native test helpers for JNI integration testing.
 *
 * <p>Provides native methods that test callbacks and class resolution from Tokio daemon threads.
 *
 * @apiNote This class is not part of the public SDK API. It lives in {@code src/main} because it
 *     must be loadable by the isolated {@link java.net.URLClassLoader} in {@code
 *     ClassLoaderIsolationRunner}, which cannot see classes on the test classpath. The native
 *     symbols are only compiled when the Rust {@code test-helpers} cargo feature is enabled.
 */
public class NativeTestHelper {
  static {
    NativeLoader.ensureLoaded();
  }

  /**
   * Attempt to find a class by name from a Tokio daemon thread using direct {@code FindClass}.
   *
   * @param className the JNI class name (e.g. "com/databricks/zerobus/NonRetriableException")
   * @return "OK" if found, or an error message
   */
  public static native String nativeTestFindClassFromDaemonThread(String className);

  /**
   * Attempt to find a class by name from a Tokio daemon thread using the cached GlobalRef.
   *
   * @param className the JNI class name (e.g. "com/databricks/zerobus/NonRetriableException")
   * @return "OK" if found in cache, or an error message
   */
  public static native String nativeTestFindClassFromDaemonThreadCached(String className);

  /**
   * Exercises {@link HeadersProvider} callbacks on one native blocking thread.
   *
   * @param provider the stateful provider used by the native test
   * @return {@code "OK"} on success, otherwise an error description
   */
  public static native String nativeTestHeadersProviderCallbacks(HeadersProvider provider);

  /**
   * Verifies that timed-out callbacks remain serialized until their blocking JNI call returns.
   *
   * @param provider the stateful provider used by the native test
   * @return {@code "OK"} on success, otherwise an error description
   */
  public static native String nativeTestHeadersProviderSerialization(HeadersProvider provider);

  /**
   * Invokes {@link AckCallback#onAck} {@code acks} times, then {@link AckCallback#onError} once,
   * all on one native SDK thread.
   *
   * @param callback the callback used by the native test
   * @param acks the number of {@code onAck} calls
   * @return {@code "OK"} on success, otherwise an error description
   */
  public static native String nativeTestAckCallbackExceptions(AckCallback callback, int acks);

  /**
   * Panics in native code.
   *
   * @throws ZerobusException always: a {@link NonRetriableException} carrying the panic message
   */
  public static native void nativeTestPanic() throws ZerobusException;

  /**
   * Leaves an exception pending in native code, then calls the native throw helpers.
   *
   * @throws IllegalStateException always: the pending exception, which the helpers must keep
   */
  public static native void nativeTestThrowWithPendingException();

  /**
   * Starts a native async operation that panics, through the path the SDK's async methods use.
   *
   * @param returnsValue {@code true} for an operation that produces a {@code Long}, as {@code
   *     createStream} does; {@code false} for one that produces {@code Void}
   * @return the operation's future
   */
  public static native CompletableFuture<?> nativeTestSpawnPanic(boolean returnsValue);

  /**
   * Completes a future through the native path for a failed exception build.
   *
   * @param pending whether an {@code IllegalStateException("test pending exception")} is pending
   *     first
   * @return the completed future
   */
  public static native CompletableFuture<?> nativeTestCompleteWithPendingException(boolean pending);

  /**
   * Completes a future through the native path for a failed {@code Long} boxing.
   *
   * @param pending whether an {@code IllegalStateException("test pending exception")} is pending
   *     first
   * @return the completed future
   */
  public static native CompletableFuture<?> nativeTestCompleteAfterBoxingFailure(boolean pending);

  /**
   * Runs a native future completion that leaves an {@code IllegalStateException} pending. The
   * native side clears it, so nothing is thrown here.
   */
  public static native void nativeTestLeaveExceptionInCompletionFrame();

  /**
   * Blocks on the native runtime, as the blocking stream methods do.
   *
   * @throws ZerobusException a {@link NonRetriableException} on a native runtime worker thread
   *     outside an ack callback. Called from an ack callback, it throws {@link
   *     IllegalStateException} instead.
   */
  public static native void nativeTestBlockOn() throws ZerobusException;

  /**
   * Runs {@code task} on a native runtime worker thread, where the SDK invokes ack callbacks.
   *
   * @param task the task to run; it must not throw
   * @return {@code "OK"} on success, otherwise an error description
   */
  public static native String nativeTestRunOnRuntimeWorker(Runnable task);

  /**
   * Invokes {@link AckCallback#onAck} and then {@link AckCallback#onError} on a native runtime
   * worker thread, as the SDK delivers acknowledgments.
   *
   * @param callback the callback to invoke; it must not throw
   * @return {@code "OK"} on success, otherwise an error description
   */
  public static native String nativeTestAckCallbackOnRuntimeWorker(AckCallback callback);

  /**
   * Exercises {@link IdpTokenSupplier} error classification on one native blocking thread.
   *
   * @param supplier the stateful supplier used by the native test
   * @return {@code "OK"} on success, otherwise an error description
   */
  public static native String nativeTestIdpTokenSupplierCallbacks(IdpTokenSupplier supplier);

  /**
   * Verifies that a supplier failure surfaces through the native federated token provider.
   *
   * @param supplier a supplier that throws {@code NonRetriableException("idp unavailable")}
   * @return {@code "OK"} on success, otherwise an error description
   */
  public static native String nativeTestFederatedProviderSupplierError(IdpTokenSupplier supplier);

  /**
   * Returns the {@code user-agent} value that the native SDK behind {@code sdk} sends on its gRPC
   * channels, or an error description that starts with {@code ERROR:}.
   */
  static native String nativeTestSdkUserAgent(ZerobusSdk sdk);

  /** Shortens one cached account-level token to enter proactive refresh without invalidating it. */
  static native String nativeTestAgeFederatedToken(
      ZerobusSdk sdk, String cacheIdentity, String tableName);

  /** Returns the native methods this library instance successfully registered. */
  public static native String[] nativeTestRegisteredMethods();
}
