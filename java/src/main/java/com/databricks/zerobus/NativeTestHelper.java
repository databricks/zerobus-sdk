package com.databricks.zerobus;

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

  /** Shortens one cached account-level token to enter proactive refresh without invalidating it. */
  static native String nativeTestAgeFederatedToken(
      ZerobusSdk sdk, String cacheIdentity, String tableName);

  /** Returns the native methods this library instance successfully registered. */
  public static native String[] nativeTestRegisteredMethods();

  /**
   * Starts an in-process mock Zerobus server, once per JVM, and returns its endpoint.
   *
   * @return the mock server's {@code http://} endpoint
   */
  static native String nativeTestStartStatsMockServer();

  /**
   * Scripts the mock server for one stream on the given table: it opens, holds the acknowledgment
   * up to {@code firstAckOffset} until {@link #nativeTestReleaseStatsGate()}, then acknowledges up
   * to {@code secondAckOffset} immediately when it is not negative.
   *
   * @param table the table name the stream will be created for
   * @param firstAckOffset the offset acknowledged once the gate is released
   * @param secondAckOffset the offset acknowledged next, or a negative value for none
   */
  static native void nativeTestInjectStatsGatedScript(
      String table, long firstAckOffset, long secondAckOffset);

  /** Releases the acknowledgment held by {@link #nativeTestInjectStatsGatedScript}. */
  static native void nativeTestReleaseStatsGate();

  /**
   * Scripts the mock server for one stream on the given table: it opens, then fails with a gRPC
   * status.
   *
   * @param table the table name the stream will be created for
   * @param code the numeric gRPC status code of the failure
   * @param retryDelayMillis the {@code RetryInfo} delay to attach, or a negative value for none
   */
  static native void nativeTestInjectStatsErrorScript(
      String table, int code, long retryDelayMillis);

  static native void nativeTestArmStatsRead();

  static native boolean nativeTestAwaitStatsRead(long timeoutMs);

  static native void nativeTestArmIngestPending();

  static native boolean nativeTestAwaitIngestPending(long timeoutMs);

  static native void nativeTestReleaseStatsHooks();
}
