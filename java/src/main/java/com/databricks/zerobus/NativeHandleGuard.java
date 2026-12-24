package com.databricks.zerobus;

import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;
import java.util.function.LongPredicate;
import java.util.function.LongSupplier;

/**
 * Serializes the destruction of a stream's native handle with {@code getStats()} and {@code
 * isClosed()} reads, so a reader on another thread never uses a freed handle. Shared by the stream
 * classes that own a native stream handle.
 */
final class NativeHandleGuard {

  private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
  private final LongSupplier currentHandle;
  private final Runnable clearHandle;
  private final LongFunction<StreamStats> readStats;
  private final LongPredicate readClosed;
  private final LongConsumer destroy;
  private volatile StreamStats finalStats;

  /**
   * @param currentHandle reads the stream's current native handle, 0 once released
   * @param clearHandle sets the stream's native handle to 0
   * @param readStats reads the counters of a live handle
   * @param readClosed reports whether a live handle's stream is closed
   * @param destroy frees a handle
   */
  NativeHandleGuard(
      LongSupplier currentHandle,
      Runnable clearHandle,
      LongFunction<StreamStats> readStats,
      LongPredicate readClosed,
      LongConsumer destroy) {
    this.currentHandle = currentHandle;
    this.clearHandle = clearHandle;
    this.readStats = readStats;
    this.readClosed = readClosed;
    this.destroy = destroy;
  }

  /** Returns the live counters, or the snapshot taken when the handle was released. */
  StreamStats stats() {
    lock.readLock().lock();
    try {
      long handle = currentHandle.getAsLong();
      if (handle == 0) {
        StreamStats last = finalStats;
        return last != null ? last : StreamStats.empty();
      }
      return readStats.apply(handle);
    } finally {
      lock.readLock().unlock();
    }
  }

  /** Returns whether the handle was released or its stream is closed. */
  boolean isClosed() {
    lock.readLock().lock();
    try {
      long handle = currentHandle.getAsLong();
      return handle == 0 || readClosed.test(handle);
    } finally {
      lock.readLock().unlock();
    }
  }

  /**
   * Captures the final counters and destroys {@code handle}, unless it is no longer the current
   * one. Runs under the write lock, so it waits for in-flight reads. Only this step is serialized;
   * the rest of {@code close()} assumes a single closing thread.
   */
  void release(long handle) {
    lock.writeLock().lock();
    try {
      if (currentHandle.getAsLong() != handle) {
        return;
      }
      try {
        finalStats = snapshotOrEmpty(handle);
      } finally {
        clearHandle.run();
        destroy.accept(handle);
      }
    } finally {
      lock.writeLock().unlock();
    }
  }

  private StreamStats snapshotOrEmpty(long handle) {
    try {
      return readStats.apply(handle);
    } catch (Exception e) {
      return StreamStats.empty();
    }
  }
}
