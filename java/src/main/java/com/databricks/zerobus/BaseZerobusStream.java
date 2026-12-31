package com.databricks.zerobus;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base class for Zerobus streams providing common native method declarations and lifecycle
 * management.
 *
 * <p>This class is not intended to be used directly. Use {@link ZerobusJsonStream} for JSON
 * ingestion, {@link ZerobusProtoStream} for Protocol Buffer ingestion, or the deprecated {@link
 * ZerobusStream} for backward compatibility.
 *
 * <h3>Resource Management</h3>
 *
 * <p>Streams hold native resources that are not automatically released by the garbage collector.
 * You <b>must</b> call {@link #close()} when done to avoid native memory leaks. Use
 * try-with-resources for automatic cleanup:
 *
 * <pre>{@code
 * try (ZerobusJsonStream stream = sdk.streamBuilder()
 *         .table("catalog.schema.table")
 *         .oauth(clientId, clientSecret)
 *         .json()
 *         .build()
 *         .join()) {
 *     stream.ingestRecordOffset(record);
 * }
 * }</pre>
 *
 * <h3>Thread Safety</h3>
 *
 * <p>Streams are <b>not thread-safe</b>. Except for {@link #isClosed()}, do not call methods on the
 * same stream concurrently from multiple threads.
 */
abstract class BaseZerobusStream implements AutoCloseable {

  private static final Logger logger = LoggerFactory.getLogger(BaseZerobusStream.class);

  // Ensure native library is loaded.
  static {
    NativeLoader.ensureLoaded();
  }

  /**
   * Initializes this class. {@link ZerobusSdk} calls it before any native open, so a failed class
   * init can't happen after a stream opens and leave its native handle with no owner.
   */
  static void initialize() {}

  // Native handle to the Rust stream object.
  protected volatile long nativeHandle;
  // Protect isClosed() from a concurrent native handle destruction.
  private final ReentrantReadWriteLock handleLock = new ReentrantReadWriteLock();
  private final AtomicBoolean closing = new AtomicBoolean();

  // Stream properties.
  protected final String tableName;
  protected final StreamConfigurationOptions options;

  // Cached unacked records (populated on close for use in recreateStream).
  protected volatile List<byte[]> cachedUnackedRecords;
  protected volatile List<EncodedBatch> cachedUnackedBatches;

  private final RecreateGuard recreateGuard = new RecreateGuard();

  /**
   * Creates a new BaseZerobusStream.
   *
   * <p>The record format is fixed natively at stream creation, so the ingest paths do not carry it.
   *
   * @param nativeHandle the native handle from JNI
   * @param tableName the table name
   * @param options the stream configuration options
   */
  protected BaseZerobusStream(
      long nativeHandle, String tableName, StreamConfigurationOptions options) {
    this.nativeHandle = nativeHandle;
    this.tableName = tableName;
    this.options = options;
  }

  /**
   * Ingests one pre-encoded record and returns its offset. Shared by the typed stream subclasses;
   * the native layer wraps the bytes according to the stream's record format.
   *
   * @param payload the encoded record bytes
   * @return the offset ID assigned to this record
   * @throws NonRetriableException if the stream was closed, or failed with a terminal cause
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
   * @throws NonRetriableException if the stream was closed, or failed with a terminal cause
   * @throws ZerobusException if an error occurs
   */
  protected final java.util.Optional<Long> ingestEncoded(List<byte[]> payloads)
      throws ZerobusException {
    ensureOpen();
    if (payloads.isEmpty()) {
      return java.util.Optional.empty();
    }
    return java.util.Optional.of(nativeIngestRecordsOffset(nativeHandle, payloads));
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
   * @throws NonRetriableException if the stream was closed, or failed with a terminal cause
   * @throws ZerobusException if the stream failed with a transient cause, or another error occurs
   *     (e.g. a timeout)
   */
  public void waitForOffset(long offset) throws ZerobusException {
    // Don't surface the terminal cause here: if everything is already acked, the native call
    // returns normally. Let it decide; it returns the real cause only when records are pending.
    if (nativeHandle == 0) {
      throw new NonRetriableException("Stream is closed");
    }
    nativeWaitForOffset(nativeHandle, offset);
  }

  /**
   * Flushes the stream, waiting for all queued records to be acknowledged.
   *
   * <p>This is the idiomatic way to confirm durability: ingest in a loop, then call {@code flush()}
   * once (after a bounded batch, or periodically for a long-running stream). It returns once
   * everything queued so far is acknowledged.
   *
   * @throws NonRetriableException if the stream was closed, or failed with a terminal cause
   * @throws ZerobusException if the stream failed with a transient cause, or another error occurs
   *     (e.g. a timeout)
   */
  public void flush() throws ZerobusException {
    // Don't surface the terminal cause here: if everything is already acked, the native call
    // returns normally. Let it decide; it returns the real cause only when records are pending.
    if (nativeHandle == 0) {
      throw new NonRetriableException("Stream is closed");
    }
    nativeFlush(nativeHandle);
    logger.info("All records have been flushed");
  }

  /**
   * Closes the stream, flushing all pending records first.
   *
   * <p>After closing, unacknowledged records can still be retrieved via subclass methods for use in
   * stream recreation.
   *
   * @throws ZerobusException if an error occurs during close
   */
  @Override
  public void close() throws ZerobusException {
    long handle = nativeHandle;
    if (handle != 0) {
      boolean ownsClosing = closing.compareAndSet(false, true);
      try {
        ZerobusException closeFailure = null;
        try {
          // Close the stream first (flushes pending records).
          nativeClose(handle);
        } catch (ZerobusException e) {
          // Closing marks the Rust stream closed even when flushing fails. Keep going so its
          // unacknowledged records can be recovered before the native handle is destroyed.
          closeFailure = e;
        }

        // Cache unacked records before destroying the handle (for recreateStream)
        List<byte[]> unackedRecords;
        List<EncodedBatch> unackedBatches;
        try {
          unackedRecords = nativeGetUnackedRecords(handle);
          unackedBatches = nativeGetUnackedBatches(handle);
        } catch (ZerobusException cacheFailure) {
          // Retain the native handle so callers can retry recovery instead of reporting an empty
          // result and silently losing data.
          if (closeFailure != null) {
            closeFailure.addSuppressed(cacheFailure);
            throw closeFailure;
          }
          throw cacheFailure;
        }
        cachedUnackedRecords = unackedRecords;
        cachedUnackedBatches = unackedBatches;

        // Recovery data is safely owned by Java; the native stream can now be destroyed.
        destroyHandle(handle);
        logger.info("Stream closed");

        if (closeFailure != null) {
          throw closeFailure;
        }
      } finally {
        if (ownsClosing) {
          closing.set(false);
        }
      }
    }
  }

  /**
   * Returns the cached unacknowledged records as raw bytes.
   *
   * <p>This method returns records that were cached when the stream was closed. It is used
   * internally by recreateStream.
   *
   * @return a list of unacknowledged records as raw bytes, or empty list if none
   */
  protected List<byte[]> getCachedUnackedRecords() {
    return cachedUnackedRecords != null ? cachedUnackedRecords : new ArrayList<>();
  }

  /**
   * Returns the cached unacknowledged batches.
   *
   * <p>This method returns batches that were cached when the stream was closed. It is used
   * internally by recreateStream.
   *
   * @return a list of unacknowledged batches, or empty list if none
   */
  protected List<EncodedBatch> getCachedUnackedBatches() {
    return cachedUnackedBatches != null ? cachedUnackedBatches : new ArrayList<>();
  }

  /**
   * Ensures recovery batches are owned by Java and releases any retained native source stream.
   *
   * <p>A failed {@link #close()} can leave the closed Rust stream alive when its recovery data
   * could not be copied. Recreation calls this method to retry that copy before creating a
   * replacement stream.
   */
  final List<EncodedBatch> cacheAndReleaseUnackedBatches() throws ZerobusException {
    long handle = nativeHandle;
    if (handle == 0) {
      return getCachedUnackedBatches();
    }

    List<EncodedBatch> batches = nativeGetUnackedBatches(handle);
    List<byte[]> records = new ArrayList<>();
    for (EncodedBatch batch : batches) {
      records.addAll(batch.getRecords());
    }
    cachedUnackedBatches = batches;
    cachedUnackedRecords = records;
    destroyHandle(handle);
    return batches;
  }

  /** Returns Java-owned recovery records, releasing any retained native source stream. */
  final List<byte[]> cacheAndReleaseUnackedRecords() throws ZerobusException {
    cacheAndReleaseUnackedBatches();
    return getCachedUnackedRecords();
  }

  final RecreateGuard.ClaimResult tryClaimRecreation() {
    return recreateGuard.tryClaim();
  }

  /**
   * Destroys a replacement stream whose recovery replay failed, without flushing it again. Also
   * destroys a created stream that the caller's future could no longer deliver and whose close
   * threw.
   */
  final void discardFailedRecreation() {
    long handle = nativeHandle;
    if (handle != 0) {
      destroyHandle(handle);
    }
  }

  /**
   * Returns whether the stream is closed or closing, without waiting for stream operations. This
   * method may be called from an {@link AckCallback} or concurrently with another stream operation.
   * It may return true before {@link #close()} returns. Wait for close to return before calling
   * getUnacked methods or recreating the stream.
   *
   * @return true if the stream is closed or closing
   */
  public boolean isClosed() {
    if (closing.get() || !handleLock.readLock().tryLock()) {
      return true;
    }
    try {
      long handle = nativeHandle;
      return closing.get() || handle == 0 || nativeIsClosed(handle);
    } finally {
      handleLock.readLock().unlock();
    }
  }

  // Recreation must not release the handle until close has finished using it.
  final boolean isClosedForRecreation() {
    if (closing.get() || !handleLock.readLock().tryLock()) {
      return false;
    }
    try {
      long handle = nativeHandle;
      // Check again: a close can start while the native check runs.
      return (handle == 0 || nativeIsClosed(handle)) && !closing.get();
    } finally {
      handleLock.readLock().unlock();
    }
  }

  private void destroyHandle(long handle) {
    handleLock.writeLock().lock();
    try {
      if (nativeHandle == handle) {
        nativeHandle = 0;
        nativeDestroy(handle);
      }
    } finally {
      handleLock.writeLock().unlock();
    }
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
   * @throws NonRetriableException if the stream was closed, or failed with a terminal cause
   */
  protected void ensureOpen() throws ZerobusException {
    if (nativeHandle == 0) {
      // Use-after-close: non-retryable.
      throw new NonRetriableException("Stream is closed");
    }
    if (nativeIsClosed(nativeHandle)) {
      // Failed on its own: throw the real published cause; a clean close has none.
      nativeThrowTerminalCause(nativeHandle);
      throw new NonRetriableException("Stream is closed");
    }
  }

  // ==================== Native methods implemented in Rust ====================

  static native void nativeDestroy(long handle);

  protected native CompletableFuture<Void> nativeIngestRecord(long handle, byte[] payload);

  private native long nativeIngestRecordOffset(long handle, byte[] payload);

  private native long nativeIngestRecordsOffset(long handle, List<byte[]> payloads);

  private native void nativeWaitForOffset(long handle, long offset);

  private native void nativeFlush(long handle);

  private native void nativeThrowTerminalCause(long handle);

  private native void nativeClose(long handle) throws ZerobusException;

  private native boolean nativeIsClosed(long handle);

  protected native List<byte[]> nativeGetUnackedRecords(long handle) throws ZerobusException;

  protected native List<EncodedBatch> nativeGetUnackedBatches(long handle) throws ZerobusException;
}
