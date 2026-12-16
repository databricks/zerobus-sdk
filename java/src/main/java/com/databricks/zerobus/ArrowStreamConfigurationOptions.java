package com.databricks.zerobus;

import java.util.OptionalInt;

/**
 * Configuration options for Arrow Flight streams.
 *
 * <p>This class provides settings to control Arrow Flight stream behavior including performance
 * tuning, recovery, and connection management.
 *
 * <p>Use the builder pattern to create instances:
 *
 * <pre>{@code
 * ArrowStreamConfigurationOptions options = ArrowStreamConfigurationOptions.builder()
 *     .setMaxInflightBatches(2000)
 *     .setRecovery(true)
 *     .setFlushTimeoutMs(600000)
 *     .build();
 * }</pre>
 *
 * @see ZerobusArrowStream
 * @see ZerobusSdk#streamBuilder()
 */
public class ArrowStreamConfigurationOptions {

  private int maxInflightBatches = 1000;
  private boolean recovery = true;
  private long recoveryTimeoutMs = 15000;
  private long recoveryBackoffMs = 2000;
  private int recoveryRetries = 4;
  private OptionalInt createRetries = OptionalInt.empty();
  private long serverLackOfAckTimeoutMs = 60000;
  private long flushTimeoutMs = 300000;
  private long connectionTimeoutMs = 30000;
  private IPCCompressionType ipcCompression = IPCCompressionType.ZSTD;
  private long streamPausedMaxWaitTimeMs = -1;

  private ArrowStreamConfigurationOptions() {}

  private ArrowStreamConfigurationOptions(
      int maxInflightBatches,
      boolean recovery,
      long recoveryTimeoutMs,
      long recoveryBackoffMs,
      int recoveryRetries,
      OptionalInt createRetries,
      long serverLackOfAckTimeoutMs,
      long flushTimeoutMs,
      long connectionTimeoutMs,
      IPCCompressionType ipcCompression,
      long streamPausedMaxWaitTimeMs) {
    this.maxInflightBatches = maxInflightBatches;
    this.recovery = recovery;
    this.recoveryTimeoutMs = recoveryTimeoutMs;
    this.recoveryBackoffMs = recoveryBackoffMs;
    this.recoveryRetries = recoveryRetries;
    this.createRetries = createRetries;
    this.serverLackOfAckTimeoutMs = serverLackOfAckTimeoutMs;
    this.flushTimeoutMs = flushTimeoutMs;
    this.connectionTimeoutMs = connectionTimeoutMs;
    this.ipcCompression = ipcCompression;
    this.streamPausedMaxWaitTimeMs = streamPausedMaxWaitTimeMs;
  }

  /**
   * Returns the maximum number of batches that can be in flight.
   *
   * <p>This controls how many batches the SDK can accept and send to the server before waiting for
   * acknowledgments. Higher values improve throughput but use more memory.
   *
   * @return the maximum number of in-flight batches
   */
  public int maxInflightBatches() {
    return this.maxInflightBatches;
  }

  /**
   * Returns whether automatic recovery is enabled.
   *
   * <p>When enabled, the SDK will automatically attempt to recover from stream failures by
   * reconnecting and resending unacknowledged batches. When disabled, the first open of a stream is
   * not retried unless {@link #createRetries()} is set.
   *
   * @return true if automatic recovery is enabled, false otherwise
   */
  public boolean recovery() {
    return this.recovery;
  }

  /**
   * Returns the timeout for recovery operations.
   *
   * @return the recovery timeout in milliseconds
   */
  public long recoveryTimeoutMs() {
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
   * <p>A server-initiated stream rotation is not a failure: its reconnect waits only a random 0 to
   * 250 ms, at most this value.
   *
   * @return the recovery backoff delay in milliseconds
   */
  public long recoveryBackoffMs() {
    return this.recoveryBackoffMs;
  }

  /**
   * Returns the maximum number of recovery attempts.
   *
   * <p>Unless {@link #createRetries()} is set, this also bounds the retries of the first open of a
   * stream, when recovery is enabled.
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
   * <p>A stream opened by {@code ZerobusSdk.recreateArrowStream} is a first open too. It is created
   * through the stored options, so this value applies to it.
   *
   * @return the first-open retry count, or an empty {@link OptionalInt} if unset
   */
  public OptionalInt createRetries() {
    return this.createRetries;
  }

  /**
   * Returns the timeout for server acknowledgment.
   *
   * @return the server acknowledgment timeout in milliseconds
   */
  public long serverLackOfAckTimeoutMs() {
    return this.serverLackOfAckTimeoutMs;
  }

  /**
   * Returns the timeout for flush operations.
   *
   * @return the flush timeout in milliseconds
   */
  public long flushTimeoutMs() {
    return this.flushTimeoutMs;
  }

  /**
   * Returns the timeout for establishing a connection.
   *
   * @return the connection timeout in milliseconds
   */
  public long connectionTimeoutMs() {
    return this.connectionTimeoutMs;
  }

  /**
   * Returns the IPC compression type for Arrow Flight payloads.
   *
   * <p>When set to a value other than {@link IPCCompressionType#NONE}, each Arrow record batch is
   * compressed before transmission, reducing network bandwidth at the cost of CPU.
   *
   * @return the IPC compression type
   */
  public IPCCompressionType ipcCompression() {
    return this.ipcCompression;
  }

  /**
   * Returns the maximum time in milliseconds to wait during graceful stream close.
   *
   * <p>When the server sends a close stream signal, the SDK enters a "paused" state where it stops
   * sending new batches but continues processing acknowledgments for in-flight batches.
   *
   * <p>Values: -1 = wait full server duration (default), 0 = immediate recovery, &gt;0 = wait up to
   * min(this, server_duration) milliseconds.
   *
   * @return the stream paused max wait time in milliseconds, or -1 for full server duration
   */
  public long streamPausedMaxWaitTimeMs() {
    return this.streamPausedMaxWaitTimeMs;
  }

  /**
   * Returns the default Arrow stream configuration options.
   *
   * <p>Default values:
   *
   * <ul>
   *   <li>maxInflightBatches: 1000
   *   <li>recovery: true
   *   <li>recoveryTimeoutMs: 15000
   *   <li>recoveryBackoffMs: 2000
   *   <li>recoveryRetries: 4
   *   <li>createRetries: unset (the first open uses recoveryRetries when recovery is enabled)
   *   <li>serverLackOfAckTimeoutMs: 60000
   *   <li>flushTimeoutMs: 300000
   *   <li>connectionTimeoutMs: 30000
   *   <li>ipcCompression: {@link IPCCompressionType#ZSTD}
   *   <li>streamPausedMaxWaitTimeMs: -1 (wait full server duration)
   * </ul>
   *
   * @return the default Arrow stream configuration options
   */
  public static ArrowStreamConfigurationOptions getDefault() {
    return new ArrowStreamConfigurationOptions();
  }

  /**
   * Returns a new builder for creating ArrowStreamConfigurationOptions.
   *
   * @return a new builder
   */
  public static ArrowStreamConfigurationOptionsBuilder builder() {
    return new ArrowStreamConfigurationOptionsBuilder();
  }

  /**
   * Builder for creating {@link ArrowStreamConfigurationOptions} instances.
   *
   * <p>All parameters have sensible defaults if not specified.
   */
  public static class ArrowStreamConfigurationOptionsBuilder {
    private final ArrowStreamConfigurationOptions defaults =
        ArrowStreamConfigurationOptions.getDefault();

    private int maxInflightBatches = defaults.maxInflightBatches;
    private boolean recovery = defaults.recovery;
    private long recoveryTimeoutMs = defaults.recoveryTimeoutMs;
    private long recoveryBackoffMs = defaults.recoveryBackoffMs;
    private int recoveryRetries = defaults.recoveryRetries;
    private OptionalInt createRetries = defaults.createRetries;
    private long serverLackOfAckTimeoutMs = defaults.serverLackOfAckTimeoutMs;
    private long flushTimeoutMs = defaults.flushTimeoutMs;
    private long connectionTimeoutMs = defaults.connectionTimeoutMs;
    private IPCCompressionType ipcCompression = defaults.ipcCompression;
    private long streamPausedMaxWaitTimeMs = defaults.streamPausedMaxWaitTimeMs;

    private ArrowStreamConfigurationOptionsBuilder() {}

    /**
     * Sets the maximum number of batches that can be in flight.
     *
     * @param maxInflightBatches the maximum number of in-flight batches
     * @return this builder for method chaining
     */
    public ArrowStreamConfigurationOptionsBuilder setMaxInflightBatches(int maxInflightBatches) {
      this.maxInflightBatches = maxInflightBatches;
      return this;
    }

    /**
     * Sets whether automatic recovery is enabled.
     *
     * <p>When disabled, the first open of a stream is not retried unless {@code createRetries} is
     * set.
     *
     * @param recovery true to enable automatic recovery, false to disable
     * @return this builder for method chaining
     */
    public ArrowStreamConfigurationOptionsBuilder setRecovery(boolean recovery) {
      this.recovery = recovery;
      return this;
    }

    /**
     * Sets the timeout for recovery operations.
     *
     * @param recoveryTimeoutMs the recovery timeout in milliseconds
     * @return this builder for method chaining
     */
    public ArrowStreamConfigurationOptionsBuilder setRecoveryTimeoutMs(long recoveryTimeoutMs) {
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
     * <p>A server-initiated stream rotation is not a failure: its reconnect waits only a random 0
     * to 250 ms, at most this value.
     *
     * @param recoveryBackoffMs the recovery backoff delay in milliseconds
     * @return this builder for method chaining
     */
    public ArrowStreamConfigurationOptionsBuilder setRecoveryBackoffMs(long recoveryBackoffMs) {
      this.recoveryBackoffMs = recoveryBackoffMs;
      return this;
    }

    /**
     * Sets the maximum number of recovery attempts.
     *
     * <p>Unless {@link #setCreateRetries(int)} is set, this also bounds the retries of the first
     * open of a stream, when recovery is enabled.
     *
     * @param recoveryRetries the maximum number of recovery attempts
     * @return this builder for method chaining
     */
    public ArrowStreamConfigurationOptionsBuilder setRecoveryRetries(int recoveryRetries) {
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
     * #setRecoveryRetries(int)}. A stream opened by {@code ZerobusSdk.recreateArrowStream} is a
     * first open too, so this value applies to it.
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
    public ArrowStreamConfigurationOptionsBuilder setCreateRetries(int createRetries) {
      if (createRetries < 0) {
        throw new IllegalArgumentException(
            "createRetries must not be negative, got: " + createRetries);
      }
      this.createRetries = OptionalInt.of(createRetries);
      return this;
    }

    /**
     * Sets the timeout for server acknowledgment.
     *
     * @param serverLackOfAckTimeoutMs the server acknowledgment timeout in milliseconds
     * @return this builder for method chaining
     */
    public ArrowStreamConfigurationOptionsBuilder setServerLackOfAckTimeoutMs(
        long serverLackOfAckTimeoutMs) {
      this.serverLackOfAckTimeoutMs = serverLackOfAckTimeoutMs;
      return this;
    }

    /**
     * Sets the timeout for flush operations.
     *
     * @param flushTimeoutMs the flush timeout in milliseconds
     * @return this builder for method chaining
     */
    public ArrowStreamConfigurationOptionsBuilder setFlushTimeoutMs(long flushTimeoutMs) {
      this.flushTimeoutMs = flushTimeoutMs;
      return this;
    }

    /**
     * Sets the timeout for establishing a connection.
     *
     * @param connectionTimeoutMs the connection timeout in milliseconds
     * @return this builder for method chaining
     */
    public ArrowStreamConfigurationOptionsBuilder setConnectionTimeoutMs(long connectionTimeoutMs) {
      this.connectionTimeoutMs = connectionTimeoutMs;
      return this;
    }

    /**
     * Sets the IPC compression type for Arrow Flight payloads.
     *
     * <p>Compression reduces network bandwidth at the cost of CPU. Supported codecs:
     *
     * <ul>
     *   <li>{@link IPCCompressionType#NONE} - No compression
     *   <li>{@link IPCCompressionType#LZ4_FRAME} - LZ4 frame compression
     *   <li>{@link IPCCompressionType#ZSTD} - Zstandard compression (default)
     * </ul>
     *
     * @param ipcCompression the compression type to use, or {@code null} for the default
     * @return this builder for method chaining
     */
    public ArrowStreamConfigurationOptionsBuilder setIpcCompression(
        IPCCompressionType ipcCompression) {
      this.ipcCompression = ipcCompression != null ? ipcCompression : defaults.ipcCompression;
      return this;
    }

    /**
     * Sets the maximum time in milliseconds to wait during graceful stream close.
     *
     * <p>Values: -1 = wait full server duration (default), 0 = immediate recovery, &gt;0 = wait up
     * to min(this, server_duration) milliseconds.
     *
     * @param streamPausedMaxWaitTimeMs the max wait time, or -1 for full server duration
     * @return this builder for method chaining
     */
    public ArrowStreamConfigurationOptionsBuilder setStreamPausedMaxWaitTimeMs(
        long streamPausedMaxWaitTimeMs) {
      this.streamPausedMaxWaitTimeMs = streamPausedMaxWaitTimeMs;
      return this;
    }

    /**
     * Builds a new ArrowStreamConfigurationOptions instance.
     *
     * @return a new ArrowStreamConfigurationOptions with the configured settings
     */
    public ArrowStreamConfigurationOptions build() {
      return new ArrowStreamConfigurationOptions(
          this.maxInflightBatches,
          this.recovery,
          this.recoveryTimeoutMs,
          this.recoveryBackoffMs,
          this.recoveryRetries,
          this.createRetries,
          this.serverLackOfAckTimeoutMs,
          this.flushTimeoutMs,
          this.connectionTimeoutMs,
          this.ipcCompression,
          this.streamPausedMaxWaitTimeMs);
    }
  }
}
