package com.databricks.zerobus;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stream for ingesting Apache Arrow record batches into a table via Arrow Flight.
 *
 * <p>This class provides high-performance columnar data ingestion using the Apache Arrow Flight
 * protocol. Data is sent as Arrow {@link VectorSchemaRoot} batches, which are automatically
 * serialized to Arrow IPC format for transmission over the wire.
 *
 * <p>Create instances using {@link ZerobusSdk#streamBuilder()}:
 *
 * <pre>{@code
 * Schema schema = new Schema(Arrays.asList(
 *     Field.nullable("name", new ArrowType.Utf8()),
 *     Field.nullable("age", new ArrowType.Int(32, true))
 * ));
 *
 * try (ZerobusArrowStream stream = sdk.streamBuilder()
 *         .table("catalog.schema.table")
 *         .oauth(clientId, clientSecret)
 *         .arrow(schema)
 *         .build()
 *         .join();
 *      VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
 *     // Create and populate a VectorSchemaRoot, then ingest
 *     stream.ingestBatch(batch);
 *     stream.flush();
 * }
 * }</pre>
 *
 * <h3>Resource Management</h3>
 *
 * <p>This class holds native resources that are not automatically released by the garbage
 * collector. You <b>must</b> call {@link #close()} when done to avoid native memory leaks. Use
 * try-with-resources for automatic cleanup.
 *
 * <h3>Thread Safety</h3>
 *
 * <p>This class is <b>not thread-safe</b>. Except for {@link #isClosed()}, do not call its methods
 * concurrently from multiple threads.
 *
 * <h3>Dependencies</h3>
 *
 * <p>This class requires Apache Arrow Java libraries on the classpath. Add {@code arrow-vector} and
 * a memory allocator implementation (e.g., {@code arrow-memory-netty}) to your project
 * dependencies.
 *
 * @see ZerobusSdk#streamBuilder()
 * @see ArrowStreamConfigurationOptions
 */
public class ZerobusArrowStream implements AutoCloseable {

  private static final Logger logger = LoggerFactory.getLogger(ZerobusArrowStream.class);

  // Ensure native library is loaded.
  static {
    NativeLoader.ensureLoaded();
  }

  // Native handle to the Rust Arrow stream object.
  private volatile long nativeHandle;
  // Protect isClosed() from a concurrent native handle destruction.
  private final ReentrantReadWriteLock handleLock = new ReentrantReadWriteLock();
  private final AtomicBoolean closing = new AtomicBoolean();

  // Stream properties.
  private final String tableName;
  private final ArrowStreamConfigurationOptions options;
  private final byte[] schemaIpc;

  // Credentials stored for stream recreation.
  private final String clientId;
  private final String clientSecret;
  private final HeadersProvider headersProvider;

  // Cached unacked batches (populated on close for use in recreateArrowStream).
  private volatile List<byte[]> cachedUnackedBatches;

  private final RecreateGuard recreateGuard = new RecreateGuard();

  /** Package-private constructor. Use {@link ZerobusSdk#streamBuilder()} to create instances. */
  ZerobusArrowStream(
      long nativeHandle,
      String tableName,
      ArrowStreamConfigurationOptions options,
      byte[] schemaIpc,
      String clientId,
      String clientSecret) {
    this(nativeHandle, tableName, options, schemaIpc, clientId, clientSecret, null);
  }

  ZerobusArrowStream(
      long nativeHandle,
      String tableName,
      ArrowStreamConfigurationOptions options,
      byte[] schemaIpc,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider) {
    this.nativeHandle = nativeHandle;
    this.tableName = tableName;
    this.options = options;
    this.schemaIpc = schemaIpc;
    this.clientId = clientId;
    this.clientSecret = clientSecret;
    this.headersProvider = headersProvider;
  }

  // ==================== Batch Ingestion ====================

  /**
   * Ingests an Arrow record batch and returns the offset immediately.
   *
   * <p>The batch is serialized to Arrow IPC format and sent to the server. The method returns as
   * soon as the batch is queued for transmission, without waiting for server acknowledgment. Use
   * {@link #waitForOffset(long)} or {@link #flush()} to wait for acknowledgment.
   *
   * <p>The batch schema must match the schema used to create this stream.
   *
   * @param batch the Arrow record batch to ingest, or null for a no-op on an open stream
   * @return the offset ID assigned to this batch, or empty if batch is null
   * @throws NonRetriableException if the stream was closed, or failed with a terminal cause
   * @throws ZerobusException if the schema doesn't match or an error occurs
   */
  public Optional<Long> ingestBatch(VectorSchemaRoot batch) throws ZerobusException {
    ensureOpen();
    if (batch == null || batch.getRowCount() == 0) {
      return Optional.empty();
    }
    byte[] ipcBytes = serializeBatchToIpc(batch);
    return Optional.of(nativeIngestBatch(nativeHandle, ipcBytes));
  }

  // ==================== Acknowledgment ====================

  /**
   * Waits for a specific offset to be acknowledged by the server.
   *
   * @param offset the offset to wait for (as returned by {@link #ingestBatch})
   * @throws NonRetriableException if the stream was closed, or failed with a terminal cause
   * @throws ZerobusException if the stream failed with a transient cause, or another error occurs
   *     (e.g. a timeout)
   */
  public void waitForOffset(long offset) throws ZerobusException {
    // Don't surface the terminal cause here: if everything is already acked, the native call
    // returns normally. Let it decide; it returns the real cause only when records are pending.
    if (nativeHandle == 0) {
      throw new NonRetriableException("Arrow stream is closed");
    }
    nativeWaitForOffset(nativeHandle, offset);
  }

  /**
   * Flushes all pending batches and waits for their acknowledgments.
   *
   * <p>Blocks until all batches that were ingested before this call are acknowledged by the server.
   *
   * @throws NonRetriableException if the stream was closed, or failed with a terminal cause
   * @throws ZerobusException if the stream failed with a transient cause, or another error occurs
   *     (e.g. a timeout)
   */
  public void flush() throws ZerobusException {
    // Don't surface the terminal cause here: if everything is already acked, the native call
    // returns normally. Let it decide; it returns the real cause only when records are pending.
    if (nativeHandle == 0) {
      throw new NonRetriableException("Arrow stream is closed");
    }
    nativeFlush(nativeHandle);
    logger.info("All Arrow batches have been flushed");
  }

  // ==================== Lifecycle ====================

  /**
   * Closes the stream, flushing all pending batches first.
   *
   * <p>After closing, unacknowledged batches can still be retrieved via {@link
   * #getUnackedBatches()} for use in stream recreation.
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
          // Close the stream first (flushes pending batches).
          nativeClose(handle);
        } catch (ZerobusException e) {
          // Preserve any unacknowledged batches even when close reports a flush failure.
          closeFailure = e;
        }

        // Cache unacked batches before destroying the handle (for recreateArrowStream)
        List<byte[]> unackedBatches;
        try {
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
        cachedUnackedBatches = unackedBatches;

        // Recovery data is safely owned by Java; the native stream can now be destroyed.
        destroyHandle(handle);
        logger.info("Arrow stream closed");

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
   * Returns whether the stream is closed or closing, without waiting for stream operations. This
   * method may be called concurrently with another stream operation. It may return true before
   * {@link #close()} returns. Wait for close to return before calling {@link #getUnackedBatches()}
   * or {@link ZerobusSdk#recreateArrowStream(ZerobusArrowStream)}.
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

  // ==================== Accessors ====================

  /**
   * Returns the table name for this stream.
   *
   * @return the fully qualified table name
   */
  public String getTableName() {
    return tableName;
  }

  /**
   * Returns the stream configuration options.
   *
   * @return the Arrow stream configuration options
   */
  public ArrowStreamConfigurationOptions getOptions() {
    return options;
  }

  // ==================== Unacknowledged Batches ====================

  /**
   * Returns the unacknowledged batches as Arrow IPC byte arrays.
   *
   * <p>Each element in the returned list is a serialized Arrow IPC stream containing one record
   * batch. These can be deserialized using {@code ArrowStreamReader} or re-ingested into a new
   * stream via {@link ZerobusSdk#recreateArrowStream}.
   *
   * <p>After the stream is closed, this method returns cached data.
   *
   * @return a list of unacknowledged batches as IPC byte arrays
   * @throws ZerobusException if an error occurs
   */
  public List<byte[]> getUnackedBatches() throws ZerobusException {
    if (nativeHandle == 0) {
      return cachedUnackedBatches != null ? cachedUnackedBatches : new ArrayList<>();
    }
    return nativeGetUnackedBatches(nativeHandle);
  }

  // ==================== Package-Private Accessors ====================

  /** Returns the IPC-serialized schema used to create this stream. */
  byte[] getSchemaIpc() {
    return schemaIpc;
  }

  /** Returns the client ID used to create this stream. */
  String getClientId() {
    return clientId;
  }

  /** Returns the client secret used to create this stream. */
  String getClientSecret() {
    return clientSecret;
  }

  HeadersProvider getHeadersProvider() {
    return headersProvider;
  }

  RecreateGuard.ClaimResult tryClaimRecreation() {
    return recreateGuard.tryClaim();
  }

  /** Ensures recovery batches are owned by Java and releases any retained native source stream. */
  List<byte[]> cacheAndReleaseUnackedBatches() throws ZerobusException {
    long handle = nativeHandle;
    if (handle == 0) {
      return cachedUnackedBatches != null ? cachedUnackedBatches : new ArrayList<>();
    }

    List<byte[]> batches = nativeGetUnackedBatches(handle);
    cachedUnackedBatches = batches;
    destroyHandle(handle);
    return batches;
  }

  /**
   * Destroys a replacement stream whose recovery replay failed, without flushing it again. Also
   * destroys a created stream that the caller's future could no longer deliver and whose close
   * threw.
   */
  void discardFailedRecreation() {
    long handle = nativeHandle;
    if (handle != 0) {
      destroyHandle(handle);
    }
  }

  /**
   * Ingests a pre-serialized Arrow IPC batch. Package-private for use by {@link
   * ZerobusSdk#recreateArrowStream} during re-ingestion of unacked batches.
   */
  long ingestBatchIpc(byte[] ipcBytes) throws ZerobusException {
    ensureOpen();
    return nativeIngestBatch(nativeHandle, ipcBytes);
  }

  // ==================== Serialization Utilities ====================

  /**
   * Serializes an Arrow schema to IPC stream format.
   *
   * <p>Package-private for use by {@link ZerobusSdk#createArrowStreamInternal}.
   */
  /** Shared allocator for schema serialization — lightweight, only used for empty roots. */
  private static final BufferAllocator SCHEMA_ALLOCATOR = new RootAllocator(1024 * 1024);

  static byte[] serializeSchemaToIpc(Schema schema) throws ZerobusException {
    try {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, SCHEMA_ALLOCATOR);
          ArrowStreamWriter writer = new ArrowStreamWriter(root, null, Channels.newChannel(out))) {
        writer.start();
        writer.end();
      }
      return out.toByteArray();
    } catch (IOException e) {
      throw new ZerobusException("Failed to serialize Arrow schema to IPC: " + e.getMessage(), e);
    }
  }

  private static byte[] serializeBatchToIpc(VectorSchemaRoot batch) throws ZerobusException {
    try {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (ArrowStreamWriter writer =
          new ArrowStreamWriter(batch, null, Channels.newChannel(out))) {
        writer.start();
        writer.writeBatch();
        writer.end();
      }
      return out.toByteArray();
    } catch (IOException e) {
      throw new ZerobusException("Failed to serialize Arrow batch to IPC: " + e.getMessage(), e);
    }
  }

  /**
   * Ensures the stream is open.
   *
   * @throws NonRetriableException if the stream was closed, or failed with a terminal cause
   */
  private void ensureOpen() throws ZerobusException {
    if (nativeHandle == 0) {
      // Use-after-close: non-retryable.
      throw new NonRetriableException("Arrow stream is closed");
    }
    if (nativeIsClosed(nativeHandle)) {
      // Failed on its own: throw the real published cause; a clean close has none.
      nativeThrowTerminalCause(nativeHandle);
      throw new NonRetriableException("Arrow stream is closed");
    }
  }

  // ==================== Native methods implemented in Rust ====================

  static native void nativeDestroy(long handle);

  private native long nativeIngestBatch(long handle, byte[] batchData);

  private native void nativeWaitForOffset(long handle, long offset);

  private native void nativeFlush(long handle);

  private native void nativeThrowTerminalCause(long handle);

  private native void nativeClose(long handle) throws ZerobusException;

  private native boolean nativeIsClosed(long handle);

  private native String nativeGetTableName(long handle);

  @SuppressWarnings("unchecked")
  private native List<byte[]> nativeGetUnackedBatches(long handle) throws ZerobusException;
}
