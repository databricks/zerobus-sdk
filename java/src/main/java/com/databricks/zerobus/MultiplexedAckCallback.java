package com.databricks.zerobus;

/**
 * Callback interface for receiving acknowledgment notifications from a multiplexed stream (Beta).
 *
 * <p>Register it with {@code multiplexed(n).ackCallback(...)}. The {@code long} argument of both
 * methods is a message ID returned by the stream's ingest methods, not an offset. Message IDs are
 * not ordered and may be negative, so an acknowledgment covers only the record or batch with that
 * ID: the callback is invoked once for each record or batch, in no global order.
 *
 * <p>Implementations must be thread-safe, since sub-streams may invoke the callback concurrently.
 * Callbacks should be lightweight to avoid blocking the internal processing threads.
 *
 * <p>Callbacks run on internal SDK threads, so they must not call stream methods that block on
 * native work: {@code ingestRecord}, {@code ingestRecords}, {@code waitForMessageId}, {@code
 * flush}, {@code close}, {@code isClosed}, {@code getUnackedRecords}, and {@code
 * getUnackedBatches}. Called from a callback, these throw {@link IllegalStateException}; hand such
 * work to another thread instead.
 */
public interface MultiplexedAckCallback {

  /**
   * Called when a record or batch has been durably acknowledged by the server.
   *
   * <p>Implementations should not throw. An exception thrown from this method is normally logged at
   * ERROR level with its stack trace through the SDK's SLF4J logger, which, like all SDK logging,
   * is visible only when an SLF4J binding is configured; if logging itself fails, the exception is
   * dropped. Later callbacks are still delivered.
   *
   * @param messageId the message ID of the acknowledged record or batch
   */
  void onAck(long messageId);

  /**
   * Called when an error occurs for a record or batch.
   *
   * <p>The error may be retryable or non-retryable depending on the nature of the failure.
   *
   * <p>Implementations should not throw. An exception thrown from this method is normally logged at
   * ERROR level with its stack trace through the SDK's SLF4J logger, which, like all SDK logging,
   * is visible only when an SLF4J binding is configured; if logging itself fails, the exception is
   * dropped. Later callbacks are still delivered.
   *
   * @param messageId the message ID of the affected record or batch
   * @param errorMessage a description of the error that occurred
   */
  void onError(long messageId, String errorMessage);
}
