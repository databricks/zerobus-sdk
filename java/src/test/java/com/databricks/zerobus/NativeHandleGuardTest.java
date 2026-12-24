package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class NativeHandleGuardTest {

  private static final long HANDLE = 42;

  /** A fake stream handle whose natives are recorded instead of called. */
  private static final class FakeStream {
    final AtomicLong handle = new AtomicLong(HANDLE);
    final List<Long> destroyed = Collections.synchronizedList(new ArrayList<>());
    volatile StreamStats live = new StreamStats(3, 7, 1, null, false, 0, -1, -1, 0);
    volatile boolean closed = false;
    volatile CountDownLatch readStarted = null;
    volatile CountDownLatch releaseRead = null;

    NativeHandleGuard guard() {
      return new NativeHandleGuard(
          handle::get,
          () -> handle.set(0),
          h -> {
            CountDownLatch started = readStarted;
            CountDownLatch release = releaseRead;
            if (started != null && release != null) {
              started.countDown();
              awaitOrFail(release);
            }
            return live;
          },
          h -> closed,
          destroyed::add);
    }
  }

  private static void awaitOrFail(CountDownLatch latch) {
    try {
      if (!latch.await(60, TimeUnit.SECONDS)) {
        throw new AssertionError("hung");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  @Test
  void readsTheLiveHandleUntilReleasedThenTheFinalSnapshot() {
    FakeStream stream = new FakeStream();
    NativeHandleGuard guard = stream.guard();
    StreamStats atClose = stream.live;

    assertSame(atClose, guard.stats());
    assertFalse(guard.isClosed());

    guard.release(HANDLE);
    stream.live = StreamStats.empty();

    assertEquals(0, stream.handle.get());
    assertEquals(Collections.singletonList(HANDLE), stream.destroyed);
    assertSame(atClose, guard.stats());
    assertTrue(guard.isClosed());
  }

  @Test
  void releaseOfAHandleThatIsNotCurrentDoesNothing() {
    FakeStream stream = new FakeStream();
    NativeHandleGuard guard = stream.guard();

    guard.release(HANDLE + 1);
    guard.release(HANDLE);
    guard.release(HANDLE);

    assertEquals(Collections.singletonList(HANDLE), stream.destroyed);
  }

  @Test
  void aFailedFinalSnapshotStillDestroysTheHandle() {
    FakeStream stream = new FakeStream();
    NativeHandleGuard guard =
        new NativeHandleGuard(
            stream.handle::get,
            () -> stream.handle.set(0),
            h -> {
              throw new IllegalStateException("snapshot failed");
            },
            h -> false,
            stream.destroyed::add);

    guard.release(HANDLE);

    assertEquals(Collections.singletonList(HANDLE), stream.destroyed);
    assertEquals(0, guard.stats().getRecordsInFlight());
    assertFalse(guard.stats().getLastAckedOffset().isPresent());
  }

  @Test
  void releaseWaitsForAReadInProgress() throws Exception {
    FakeStream stream = new FakeStream();
    NativeHandleGuard guard = stream.guard();
    CountDownLatch readStarted = new CountDownLatch(1);
    CountDownLatch releaseRead = new CountDownLatch(1);
    stream.readStarted = readStarted;
    stream.releaseRead = releaseRead;

    CompletableFuture<StreamStats> read = CompletableFuture.supplyAsync(guard::stats);
    awaitOrFail(readStarted);
    stream.readStarted = null;
    stream.releaseRead = null;

    Thread releasing = new Thread(() -> guard.release(HANDLE));
    releasing.start();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (releasing.getState() != Thread.State.WAITING) {
      assertTrue(System.nanoTime() < deadline, "release never blocked on the read");
      Thread.yield();
    }
    assertTrue(stream.destroyed.isEmpty(), "the handle was destroyed during a read");

    releaseRead.countDown();
    assertSame(stream.live, read.get(60, TimeUnit.SECONDS));
    releasing.join(TimeUnit.SECONDS.toMillis(60));

    assertFalse(releasing.isAlive(), "release hung");
    assertEquals(Collections.singletonList(HANDLE), stream.destroyed);
  }
}
