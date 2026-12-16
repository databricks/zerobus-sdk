package com.databricks.zerobus;

import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Consumer;

/**
 * Configuration options for Zerobus streams.
 *
 * <p>This class provides various settings to control stream behavior including performance tuning,
 * error handling, and callback configuration.
 *
 * <p>Use the builder pattern to create instances:
 *
 * <pre>{@code
 * StreamConfigurationOptions options = StreamConfigurationOptions.builder()
 *     .setMaxInflightRecords(50000)
 *     .setRecovery(true)
 *     .setAckCallback(new AckCallback() {
 *         public void onAck(long offsetId) {
 *             System.out.println("Acked offset: " + offsetId);
 *         }
 *         public void onError(long offsetId, String errorMessage) {
 *             System.err.println("Error for offset " + offsetId + ": " + errorMessage);
 *         }
 *     })
 *     .build();
 * }</pre>
 */
public class StreamConfigurationOptions {

  private int maxInflightRecords = 1_000_000;
  private boolean recovery = true;
  private int recoveryTimeoutMs = 15000;
  private int recoveryBackoffMs = 2000;
  private int recoveryRetries = 4;
  private OptionalInt createRetries = OptionalInt.empty();
  private int flushTimeoutMs = 300000;
  private int serverLackOfAckTimeoutMs = 60000;
  private Optional<Consumer<IngestRecordResponse>> ackCallback = Optional.empty();
  private Optional<AckCallback> newAckCallback = Optional.empty();

  private StreamConfigurationOptions() {}

  private StreamConfigurationOptions(
      int maxInflightRecords,
      boolean recovery,
      int recoveryTimeoutMs,
      int recoveryBackoffMs,
      int recoveryRetries,
      OptionalInt createRetries,
      int flushTimeoutMs,
      int serverLackOfAckTimeoutMs,
      Optional<Consumer<IngestRecordResponse>> ackCallback,
      Optional<AckCallback> newAckCallback) {
    this.maxInflightRecords = maxInflightRecords;
    this.recovery = recovery;
    this.recoveryTimeoutMs = recoveryTimeoutMs;
    this.recoveryBackoffMs = recoveryBackoffMs;
    this.recoveryRetries = recoveryRetries;
    this.createRetries = createRetries;
    this.flushTimeoutMs = flushTimeoutMs;
    this.serverLackOfAckTimeoutMs = serverLackOfAckTimeoutMs;
    this.ackCallback = ackCallback;
    this.newAckCallback = newAckCallback;
  }

  /**
   * Returns the maximum number of records that can be in flight.
   *
   * <p>This controls how many records the SDK can accept and send to the server before waiting for
   * acknowledgments. Higher values improve throughput but use more memory.
   *
   * @return the maximum number of in-flight records
   */
  public int maxInflightRecords() {
    return this.maxInflightRecords;
  }

  /**
   * Returns whether automatic recovery is enabled.
   *
   * <p>When enabled, the SDK will automatically attempt to recover from stream failures by
   * recreating the stream and resending unacknowledged records. When disabled, the first open of a
   * stream is not retried unless {@link #createRetries()} is set.
   *
   * @return true if automatic recovery is enabled, false otherwise
   */
  public boolean recovery() {
    return this.recovery;
  }

  /**
   * Returns the timeout for recovery operations.
   *
   * <p>This is the maximum time to wait for a recovery operation to complete before considering it
   * failed.
   *
   * @return the recovery timeout in milliseconds
   */
  public int recoveryTimeoutMs() {
    return this.recoveryTimeoutMs;
  }

  /**
   * Returns the base backoff delay between retry attempts.
   *
   * <p>This is the base delay before retrying stream creation or recovery. The SDK waits at least
   * this long. Each wait is this value plus random jitter of up to the same amount, so it lies
   * between this value and twice this value. A longer server RetryInfo delay, or a token endpoint's
   * {@code Retry-After} after a 408 or 429 (honored up to 60 s), takes the place of this value in
   * both, so a 60 s delay waits 60 to 120 s. A value of 0 retries immediately unless the server
   * sends such a delay.
   *
   * @return the recovery backoff delay in milliseconds
   */
  public int recoveryBackoffMs() {
    return this.recoveryBackoffMs;
  }

  /**
   * Returns the maximum number of recovery attempts.
   *
   * <p>This is the maximum number of times the SDK will attempt to recover from a stream failure
   * before giving up. Unless {@link #createRetries()} is set, it also bounds the retries of the
   * first open of a stream, when recovery is enabled.
   *
   * @return the maximum number of recovery attempts
   */
  public int recoveryRetries() {
    return this.recoveryRetries;
  }

  /**
   * Returns the number of retries for the first open of a stream, if set.
   *
   * <p>The first open is the connection made when the stream is created. When this value is unset
   * (the default), the first open uses {@link #recoveryRetries()} if {@link #recovery()} is true,
   * and makes a single attempt if it is false. When set, it is the number of retries for the first
   * open whether or not recovery is enabled. A value of {@code 0} fails a refused open at once,
   * including an authentication rejection, without the one-time credential refresh. Reconnects
   * after the stream is open still follow {@link #recovery()} and {@link #recoveryRetries()}.
   *
   * <p>A stream opened by {@code ZerobusSdk.recreateStream} is a first open too. It is created
   * through the stored options, so this value applies to it.
   *
   * @return the first-open retry count, or an empty {@link OptionalInt} if unset
   */
  public OptionalInt createRetries() {
    return this.createRetries;
  }

  /**
   * Returns the timeout for flush operations.
   *
   * <p>This is the maximum time to wait for a flush operation to complete before considering it
   * failed.
   *
   * @return the flush timeout in milliseconds
   */
  public int flushTimeoutMs() {
    return this.flushTimeoutMs;
  }

  /**
   * Returns the timeout for server acknowledgment.
   *
   * <p>This is the maximum time to wait for the server to acknowledge records before considering
   * the server unresponsive.
   *
   * @return the server acknowledgment timeout in milliseconds
   */
  public int serverLackOfAckTimeoutMs() {
    return this.serverLackOfAckTimeoutMs;
  }

  /**
   * Returns the acknowledgment callback function.
   *
   * <p>This callback is invoked whenever the server acknowledges records. If no callback is set,
   * this returns an empty Optional.
   *
   * @return the acknowledgment callback, or an empty Optional if none is set
   * @deprecated This callback is no longer invoked by the native Rust backend. Use {@link
   *     #getNewAckCallback()} instead, which provides working acknowledgment notifications.
   */
  @Deprecated
  public Optional<Consumer<IngestRecordResponse>> ackCallback() {
    return this.ackCallback;
  }

  /**
   * Returns the new-style acknowledgment callback.
   *
   * <p>This callback provides both success and error notifications. If no callback is set, this
   * returns an empty Optional.
   *
   * @return the acknowledgment callback, or an empty Optional if none is set
   */
  public Optional<AckCallback> getNewAckCallback() {
    return this.newAckCallback;
  }

  /**
   * Returns the default stream configuration options.
   *
   * <p>Default values:
   *
   * <ul>
   *   <li>maxInflightRecords: 1_000_000
   *   <li>recovery: true
   *   <li>recoveryTimeoutMs: 15000
   *   <li>recoveryBackoffMs: 2000
   *   <li>recoveryRetries: 4
   *   <li>createRetries: unset (the first open uses recoveryRetries when recovery is enabled)
   *   <li>flushTimeoutMs: 300000
   *   <li>serverLackOfAckTimeoutMs: 60000
   *   <li>ackCallback: empty
   * </ul>
   *
   * @return the default stream configuration options
   */
  public static StreamConfigurationOptions getDefault() {
    return new StreamConfigurationOptions();
  }

  /**
   * Returns a new builder for creating StreamConfigurationOptions.
   *
   * @return a new StreamConfigurationOptionsBuilder
   */
  public static StreamConfigurationOptionsBuilder builder() {
    return new StreamConfigurationOptionsBuilder();
  }

  /**
   * Builder for creating StreamConfigurationOptions instances.
   *
   * <p>This builder provides a fluent API for configuring stream options. All parameters have
   * sensible defaults if not specified.
   *
   * <p>Example usage:
   *
   * <pre>{@code
   * StreamConfigurationOptions options = StreamConfigurationOptions.builder()
   *     .setMaxInflightRecords(100000)
   *     .setRecovery(false)
   *     .setAckCallback(new AckCallback() {
   *         public void onAck(long offsetId) { ... }
   *         public void onError(long offsetId, String errorMessage) { ... }
   *     })
   *     .build();
   * }</pre>
   *
   * @see StreamConfigurationOptions
   * @since 1.0.0
   */
  public static class StreamConfigurationOptionsBuilder {
    private StreamConfigurationOptions defaultOptions = StreamConfigurationOptions.getDefault();

    private int maxInflightRecords = defaultOptions.maxInflightRecords;
    private boolean recovery = defaultOptions.recovery;
    private int recoveryTimeoutMs = defaultOptions.recoveryTimeoutMs;
    private int recoveryBackoffMs = defaultOptions.recoveryBackoffMs;
    private int recoveryRetries = defaultOptions.recoveryRetries;
    private OptionalInt createRetries = defaultOptions.createRetries;
    private int flushTimeoutMs = defaultOptions.flushTimeoutMs;
    private int serverLackOfAckTimeoutMs = defaultOptions.serverLackOfAckTimeoutMs;
    private Optional<Consumer<IngestRecordResponse>> ackCallback = defaultOptions.ackCallback;
    private Optional<AckCallback> newAckCallback = defaultOptions.newAckCallback;

    private StreamConfigurationOptionsBuilder() {}

    /**
     * Sets the maximum number of records that can be in flight.
     *
     * <p>This controls how many records the SDK can accept and send to the server before waiting
     * for acknowledgments. Higher values improve throughput but use more memory.
     *
     * @param maxInflightRecords the maximum number of in-flight records
     * @return this builder for method chaining
     */
    public StreamConfigurationOptionsBuilder setMaxInflightRecords(int maxInflightRecords) {
      this.maxInflightRecords = maxInflightRecords;
      return this;
    }

    /**
     * Sets whether automatic recovery is enabled.
     *
     * <p>When enabled, the SDK will automatically attempt to recover from stream failures by
     * recreating the stream and resending unacknowledged records.
     *
     * <p>When disabled, the first open of a stream is not retried unless {@code createRetries} is
     * set.
     *
     * @param recovery true to enable automatic recovery, false to disable
     * @return this builder for method chaining
     */
    public StreamConfigurationOptionsBuilder setRecovery(boolean recovery) {
      this.recovery = recovery;
      return this;
    }

    /**
     * Sets the timeout for recovery operations.
     *
     * <p>This is the maximum time to wait for a recovery operation to complete before considering
     * it failed.
     *
     * @param recoveryTimeoutMs the recovery timeout in milliseconds
     * @return this builder for method chaining
     */
    public StreamConfigurationOptionsBuilder setRecoveryTimeoutMs(int recoveryTimeoutMs) {
      this.recoveryTimeoutMs = recoveryTimeoutMs;
      return this;
    }

    /**
     * Sets the base backoff delay between retry attempts.
     *
     * <p>This is the base delay before retrying stream creation or recovery. The SDK waits at least
     * this long. Each wait is this value plus random jitter of up to the same amount, so it lies
     * between this value and twice this value. A longer server RetryInfo delay, or a token
     * endpoint's {@code Retry-After} after a 408 or 429 (honored up to 60 s), takes the place of
     * this value in both, so a 60 s delay waits 60 to 120 s. A value of 0 retries immediately
     * unless the server sends such a delay.
     *
     * @param recoveryBackoffMs the recovery backoff delay in milliseconds
     * @return this builder for method chaining
     */
    public StreamConfigurationOptionsBuilder setRecoveryBackoffMs(int recoveryBackoffMs) {
      this.recoveryBackoffMs = recoveryBackoffMs;
      return this;
    }

    /**
     * Sets the maximum number of recovery attempts.
     *
     * <p>This is the maximum number of times the SDK will attempt to recover from a stream failure
     * before giving up. Unless {@link #setCreateRetries(int)} is set, it also bounds the retries of
     * the first open of a stream, when recovery is enabled.
     *
     * @param recoveryRetries the maximum number of recovery attempts
     * @return this builder for method chaining
     */
    public StreamConfigurationOptionsBuilder setRecoveryRetries(int recoveryRetries) {
      this.recoveryRetries = recoveryRetries;
      return this;
    }

    /**
     * Sets the number of retries for the first open of a stream.
     *
     * <p>The first open is the connection made when the stream is created. Leave this unset (the
     * default) to use {@link #setRecoveryRetries(int)} when recovery is enabled, or a single
     * attempt when it is disabled. A value of {@code 0} fails a refused open at once, including an
     * authentication rejection, without the one-time credential refresh, while reconnects after the
     * stream is open still follow {@link #setRecovery(boolean)} and {@link
     * #setRecoveryRetries(int)}. A stream opened by {@code ZerobusSdk.recreateStream} is a first
     * open too, so this value applies to it.
     *
     * <p><b>Duration:</b> each retry waits between {@code recoveryBackoffMs} and twice that (2 to 4
     * s by default). A longer server RetryInfo delay, or a token endpoint's {@code Retry-After}
     * after a 408 or 429 (honored up to 60 s), takes its place in both. Without a longer server
     * delay, {@code n} retries wait between {@code n} and {@code 2n} times {@code
     * recoveryBackoffMs} in total, plus the time spent on attempts. To keep retrying for about 60 s
     * with the default backoff, set {@code n} to at least 30, because each wait can be as short as
     * 2 s, or raise {@code recoveryBackoffMs}.
     *
     * @param createRetries the number of retries for the first open, zero or more
     * @return this builder for method chaining
     * @throws IllegalArgumentException if {@code createRetries} is negative
     */
    public StreamConfigurationOptionsBuilder setCreateRetries(int createRetries) {
      if (createRetries < 0) {
        throw new IllegalArgumentException(
            "createRetries must not be negative, got: " + createRetries);
      }
      this.createRetries = OptionalInt.of(createRetries);
      return this;
    }

    /**
     * Sets the timeout for flush operations.
     *
     * <p>This is the maximum time to wait for a flush operation to complete before considering it
     * failed.
     *
     * @param flushTimeoutMs the flush timeout in milliseconds
     * @return this builder for method chaining
     */
    public StreamConfigurationOptionsBuilder setFlushTimeoutMs(int flushTimeoutMs) {
      this.flushTimeoutMs = flushTimeoutMs;
      return this;
    }

    /**
     * Sets the timeout for server acknowledgment.
     *
     * <p>This is the maximum time to wait for the server to acknowledge records before considering
     * the server unresponsive.
     *
     * @param serverLackOfAckTimeoutMs the server acknowledgment timeout in milliseconds
     * @return this builder for method chaining
     */
    public StreamConfigurationOptionsBuilder setServerLackOfAckTimeoutMs(
        int serverLackOfAckTimeoutMs) {
      this.serverLackOfAckTimeoutMs = serverLackOfAckTimeoutMs;
      return this;
    }

    /**
     * Sets the acknowledgment callback function.
     *
     * @param ackCallback the acknowledgment callback function
     * @return this builder for method chaining
     * @deprecated This callback is no longer invoked by the native Rust backend. Use {@link
     *     #setAckCallback(AckCallback)} instead, which provides working acknowledgment
     *     notifications.
     */
    @Deprecated
    public StreamConfigurationOptionsBuilder setAckCallback(
        Consumer<IngestRecordResponse> ackCallback) {
      this.ackCallback = Optional.ofNullable(ackCallback);
      return this;
    }

    /**
     * Sets the acknowledgment callback.
     *
     * <p>This callback is invoked for both successful acknowledgments and errors. It provides more
     * detailed feedback than the deprecated Consumer-based callback.
     *
     * @param ackCallback the acknowledgment callback
     * @return this builder for method chaining
     */
    public StreamConfigurationOptionsBuilder setAckCallback(AckCallback ackCallback) {
      this.newAckCallback = Optional.ofNullable(ackCallback);
      return this;
    }

    /**
     * Builds a new StreamConfigurationOptions instance.
     *
     * @return a new StreamConfigurationOptions with the configured settings
     */
    public StreamConfigurationOptions build() {
      return new StreamConfigurationOptions(
          this.maxInflightRecords,
          this.recovery,
          this.recoveryTimeoutMs,
          this.recoveryBackoffMs,
          this.recoveryRetries,
          this.createRetries,
          this.flushTimeoutMs,
          this.serverLackOfAckTimeoutMs,
          this.ackCallback,
          this.newAckCallback);
    }
  }
}
