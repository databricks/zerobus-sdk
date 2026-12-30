package com.databricks.zerobus;

import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base class for persistent (Eos) streams, with the native method declarations and lifecycle
 * management that the typed persistent streams share.
 *
 * <p>This class is not intended to be used directly. Use {@link ZerobusPersistentJsonStream} for
 * JSON ingestion or {@link ZerobusPersistentProtoStream} for Protocol Buffer ingestion.
 *
 * <p><b>Beta:</b> the persistent stream API in the Rust core can change in a minor release.
 *
 * <h3>Stream identity and resume</h3>
 *
 * <p>The server records the identity and the committed offset of a persistent stream. Save {@link
 * #getStreamId()} and reconnect with {@code resume(streamId)} on {@link
 * ZerobusSdk#persistentStreamBuilder()}, also from a new process. After a resume, {@link
 * #getResumeWatermark()} is the last offset the server committed. Send again only the records after
 * that offset.
 *
 * <h3>Resource Management</h3>
 *
 * <p>Streams hold native resources that are not automatically released by the garbage collector.
 * You <b>must</b> call {@link #close()} when done to avoid native memory leaks. Closing ends this
 * connection only; the stream stays available to resume. Use try-with-resources for automatic
 * cleanup:
 *
 * <pre>{@code
 * try (ZerobusPersistentJsonStream stream = sdk.persistentStreamBuilder()
 *         .table("catalog.schema.table")
 *         .oauth(clientId, clientSecret)
 *         .json()
 *         .build()
 *         .join()) {
 *     String streamId = stream.getStreamId(); // save this to resume later
 *     for (String record : records) {
 *         stream.ingestRecordOffset(record);
 *     }
 *     stream.flush();
 * }
 * }</pre>
 *
 * <h3>Thread Safety</h3>
 *
 * <p>Streams are <b>not thread-safe</b>. Each stream instance should be used from a single thread.
 * Do not call methods on the same stream concurrently from multiple threads.
 */
abstract class BasePersistentStream implements AutoCloseable {

  private static final Logger logger = LoggerFactory.getLogger(BasePersistentStream.class);

  // Ensure native library is loaded.
  static {
    NativeLoader.ensureLoaded();
  }

  // Native handle to the Rust persistent stream object.
  protected volatile long nativeHandle;

  // Stream properties.
  protected final String tableName;
  protected final StreamConfigurationOptions options;

  // Captured when the stream opens; neither value changes afterwards.
  private final String streamId;
  private final Optional<Long> resumeWatermark;

  /**
   * Creates a new BasePersistentStream and reads the stream identity and the resume watermark from
   * the native stream.
   *
   * @param nativeHandle the native handle from JNI
   * @param tableName the table name
   * @param options the stream configuration options
   */
  protected BasePersistentStream(
      long nativeHandle, String tableName, StreamConfigurationOptions options) {
    String id;
    long watermark;
    try {
      id = nativeStreamId(nativeHandle);
      watermark = nativeResumeWatermark(nativeHandle);
    } catch (Throwable t) {
      // No Java object owns the handle yet, so release it here. The native side can throw a
      // ZerobusException without a declaration, so catch every Throwable.
      nativeDestroy(nativeHandle);
      throw t;
    }
    this.nativeHandle = nativeHandle;
    this.tableName = tableName;
    this.options = options;
    this.streamId = id;
    this.resumeWatermark = watermark < 0 ? Optional.empty() : Optional.of(watermark);
  }

  /**
   * Returns the durable stream identity.
   *
   * <p>Save it to resume the same stream later with {@code resume(streamId)}. Save it as soon as
   * the stream is created and before you ingest records: if the process stops before you save it,
   * you cannot resume the stream.
   *
   * @return the stream ID
   */
  public String getStreamId() {
    return streamId;
  }

  /**
   * Returns the offset before the first record this stream numbers, captured when it opened.
   *
   * <p>This is a snapshot from the time of the create or resume call; it does not change as records
   * are acknowledged. New records get offsets from the watermark plus one, or from 0 when it is
   * empty.
   *
   * @return the offset before the first record this stream numbers, captured when it opened: the
   *     committed offset on a resume, {@code seed - 1} on a create with a seed above 0 (also on a
   *     resume of such a stream before its first commit), and empty otherwise
   */
  public Optional<Long> getResumeWatermark() {
    return resumeWatermark;
  }

  /**
   * Ingests one pre-encoded record and returns its offset. Shared by the typed stream subclasses;
   * the native layer wraps the bytes according to the stream's record format.
   *
   * @param payload the encoded record bytes
   * @return the offset ID assigned to this record
   * @throws NonRetriableException if the stream is closed
   * @throws ZerobusException if an error occurs
   */
  protected final long ingestEncoded(byte[] payload) throws ZerobusException {
    ensureOpen();
    return nativeIngestRecordOffset(nativeHandle, payload);
  }

  /**
   * Ingests a batch of pre-encoded records and returns the batch offset (empty if the list is
   * empty).
   *
   * @param payloads the encoded record byte arrays
   * @return the batch offset ID, or empty if {@code payloads} is empty
   * @throws NonRetriableException if the stream is closed
   * @throws ZerobusException if an error occurs
   */
  protected final Optional<Long> ingestEncoded(List<byte[]> payloads) throws ZerobusException {
    ensureOpen();
    if (payloads.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(nativeIngestRecordsOffset(nativeHandle, payloads));
  }

  /**
   * The payload limit of one batch ingest call on this stream, in encoded bytes. It must equal the
   * Rust core's limit for this stream: the {@code Iterable} overloads stop reading at it, and the
   * core then rejects the batch at the same record. Java has no option for the limit, so it is the
   * core's default.
   */
  final long maxIngestPayloadBytes() {
    return BatchPayloads.MAX_INGEST_PAYLOAD_BYTES;
  }

  /**
   * Encodes the records of an {@code Iterable} batch overload and ingests them. Reading stops after
   * the first record that takes the batch over {@link #maxIngestPayloadBytes()}; the core then
   * rejects the batch. See {@link BatchPayloads}.
   *
   * @param records the records to encode
   * @param encoder encodes one record
   * @return the batch offset ID, or empty if {@code records} is empty
   * @throws NonRetriableException if the stream was closed, or the batch is over the payload limit
   * @throws ZerobusException if an error occurs
   */
  final <T> Optional<Long> ingestEncodedBatch(
      Iterable<? extends T> records, BatchPayloads.RecordEncoder<? super T> encoder)
      throws ZerobusException {
    return ingestEncoded(BatchPayloads.encode(records, encoder, maxIngestPayloadBytes()));
  }

  /**
   * Waits for a specific offset to be acknowledged by the server.
   *
   * <p>Use this when you need to confirm a specific record before continuing. Because the
   * acknowledgment watermark is monotonic, passing the <b>last</b> offset from an ingest loop
   * confirms every prior record too. For confirming a whole batch, prefer {@link #flush()}; for
   * non-blocking progress tracking, register an {@link AckCallback}. (Calling this after every
   * record in a tight loop limits throughput to one record per round-trip.)
   *
   * @param offset the offset to wait for (typically the last offset returned by an ingest loop)
   * @throws NonRetriableException if the stream is closed
   * @throws ZerobusException if an error occurs or the wait times out
   */
  public void waitForOffset(long offset) throws ZerobusException {
    ensureOpen();
    nativeWaitForOffset(nativeHandle, offset);
  }

  /**
   * Flushes the stream, waiting for all queued records to be acknowledged.
   *
   * <p>This is the idiomatic way to confirm durability: ingest in a loop, then call {@code flush()}
   * once (after a bounded batch, or periodically for a long-running stream). It returns once
   * everything queued so far is acknowledged.
   *
   * @throws NonRetriableException if the stream is closed
   * @throws ZerobusException if an error occurs or the flush times out
   */
  public void flush() throws ZerobusException {
    ensureOpen();
    nativeFlush(nativeHandle);
    logger.info("All records have been flushed");
  }

  /**
   * Closes the stream, flushing all pending records first.
   *
   * <p>Closing ends this connection only; the stream stays available to resume with its stream ID.
   * A persistent stream does not keep unacknowledged records: to recover after a failure, resume
   * the stream and send again the records after {@link #getResumeWatermark()}. If a failure already
   * closed the stream while records were unacknowledged, {@code close()} throws that failure.
   *
   * @throws ZerobusException if an error occurs during close
   */
  @Override
  public void close() throws ZerobusException {
    long handle = nativeHandle;
    if (handle != 0) {
      ZerobusException closeFailure = null;
      try {
        // Close the stream first (flushes pending records).
        nativeClose(handle);
      } catch (ZerobusException e) {
        // Closing marks the Rust stream closed even when flushing fails, and a persistent stream
        // has no recovery data to copy out, so the native stream can still be destroyed.
        closeFailure = e;
      }
      // Any other exception propagates before the handle is destroyed. For example, close() from
      // an AckCallback throws IllegalStateException without closing anything, while the flush()
      // or close() that fired the callback still uses the native stream.

      nativeHandle = 0;
      nativeDestroy(handle);
      logger.info("Stream closed");

      if (closeFailure != null) {
        throw closeFailure;
      }
    }
  }

  /**
   * Returns whether the stream is closed.
   *
   * @return true if the stream is closed
   */
  public boolean isClosed() {
    return nativeHandle == 0 || nativeIsClosed(nativeHandle);
  }

  /**
   * Returns the table name for this stream.
   *
   * @return the table name
   */
  public String getTableName() {
    return tableName;
  }

  /**
   * Returns the stream configuration options.
   *
   * @return the stream configuration options
   */
  public StreamConfigurationOptions getOptions() {
    return options;
  }

  /**
   * Ensures the stream is open.
   *
   * @throws NonRetriableException if the stream is closed
   */
  protected void ensureOpen() throws ZerobusException {
    if (nativeHandle == 0) {
      throw new NonRetriableException("Stream is closed");
    }
    if (nativeIsClosed(nativeHandle)) {
      throw new NonRetriableException("Stream is closed");
    }
  }

  // ==================== Native methods implemented in Rust ====================

  private static native void nativeDestroy(long handle);

  private static native String nativeStreamId(long handle);

  private static native long nativeResumeWatermark(long handle);

  private native long nativeIngestRecordOffset(long handle, byte[] payload);

  private native long nativeIngestRecordsOffset(long handle, List<byte[]> payloads);

  private native void nativeWaitForOffset(long handle, long offset);

  private native void nativeFlush(long handle);

  private native void nativeClose(long handle) throws ZerobusException;

  private native boolean nativeIsClosed(long handle);
}
