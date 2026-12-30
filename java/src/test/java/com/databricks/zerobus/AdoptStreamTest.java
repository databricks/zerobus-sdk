package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests that a stream create always takes ownership of the native handle, also when the caller
 * completed the returned future first (for example a cancelled persistent {@code resume()}).
 */
class AdoptStreamTest {

  /** Stands in for a stream; counts how often it is closed. */
  private static final class FakeStream implements AutoCloseable {
    final long handle;
    final AtomicInteger closes = new AtomicInteger();

    FakeStream(long handle) {
      this.handle = handle;
    }

    @Override
    public void close() {
      closes.incrementAndGet();
    }
  }

  /**
   * A stream whose close fails and keeps the handle, as a close that cannot copy out the unacked
   * records does; counts how often it is discarded.
   */
  private static final class FailingCloseStream implements AutoCloseable {
    final long handle;
    final Throwable closeFailure;
    final AtomicInteger discards = new AtomicInteger();

    FailingCloseStream(long handle, Throwable closeFailure) {
      this.handle = handle;
      this.closeFailure = closeFailure;
    }

    @Override
    public void close() throws Exception {
      if (closeFailure instanceof Error) {
        throw (Error) closeFailure;
      }
      throw (Exception) closeFailure;
    }
  }

  /**
   * Counts calls of {@link #noDiscard()} and {@link #noDestroy}. adoptStream catches what they
   * throw, so they count instead, and {@link #assertNoForbiddenCalls()} checks after each test.
   */
  private final AtomicInteger discardCalls = new AtomicInteger();

  private final AtomicInteger destroyCalls = new AtomicInteger();

  /** For paths that must never discard the stream. */
  private <T> Consumer<T> noDiscard() {
    return stream -> discardCalls.incrementAndGet();
  }

  /** For paths that must never destroy the handle: only a throwing {@code wrap} does. */
  private final LongConsumer noDestroy = handle -> destroyCalls.incrementAndGet();

  @AfterEach
  void assertNoForbiddenCalls() {
    assertEquals(0, discardCalls.get(), "discard must not run");
    assertEquals(0, destroyCalls.get(), "destroy must not run");
  }

  // ZerobusSdk loads the native library when the class initializes.
  @BeforeEach
  void assumeNativeLibrary() {
    boolean available;
    try {
      NativeLoader.ensureLoaded();
      available = true;
    } catch (UnsatisfiedLinkError | ExceptionInInitializerError e) {
      available = false;
    }
    assumeTrue(available, "Native library required to load ZerobusSdk");
  }

  @Test
  void closesStreamWhenReturnedFutureWasCancelledFirst() {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    FakeStream[] built = new FakeStream[1];
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture,
            "t",
            "null handle",
            noDestroy,
            h -> built[0] = new FakeStream(h),
            noDiscard());

    assertTrue(result.cancel(false));
    handleFuture.complete(42L);

    assertNotNull(built[0], "the native handle must still be wrapped");
    assertEquals(42L, built[0].handle);
    assertEquals(1, built[0].closes.get());
  }

  @Test
  void closesStreamWhenReturnedFutureTimedOutFirst() {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    FakeStream[] built = new FakeStream[1];
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture,
            "t",
            "null handle",
            noDestroy,
            h -> built[0] = new FakeStream(h),
            noDiscard());

    result.completeExceptionally(new java.util.concurrent.TimeoutException());
    handleFuture.complete(7L);

    assertEquals(1, built[0].closes.get());
  }

  @Test
  void deliversStreamWithoutClosingIt() throws Exception {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture, "t", "null handle", noDestroy, FakeStream::new, noDiscard());

    handleFuture.complete(5L);

    FakeStream stream = result.get(5, TimeUnit.SECONDS);
    assertEquals(5L, stream.handle);
    assertEquals(0, stream.closes.get());
  }

  @Test
  void reportsNativeFailureLikeThenApply() {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture, "t", "null handle", noDestroy, FakeStream::new, noDiscard());
    ZerobusException failure = new ZerobusException("open failed");
    CompletableFuture<FakeStream> expected = handleFuture.thenApply(FakeStream::new);

    handleFuture.completeExceptionally(failure);

    ExecutionException got = assertThrows(ExecutionException.class, result::get);
    assertSame(failure, got.getCause());
    Throwable[] seen = new Throwable[2];
    result.exceptionally(
        t -> {
          seen[0] = t;
          return null;
        });
    expected.exceptionally(
        t -> {
          seen[1] = t;
          return null;
        });
    assertEquals(seen[1].getClass(), seen[0].getClass());
    assertSame(failure, seen[0].getCause());
  }

  @Test
  void skipsRecreateReplayWhenReturnedFutureWasCancelledFirst() {
    // A replay after a cancel would write the old stream's records, and a retried recreate
    // would write them again.
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    AtomicInteger replays = new AtomicInteger();
    AtomicInteger discards = new AtomicInteger();
    FakeStream[] built = new FakeStream[1];
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture,
            "t",
            "null handle",
            noDestroy,
            h -> built[0] = new FakeStream(h),
            stream -> replays.incrementAndGet(),
            stream -> discards.incrementAndGet());

    assertTrue(result.cancel(false));
    handleFuture.complete(9L);

    assertEquals(0, replays.get());
    assertEquals(1, discards.get());
    assertEquals(0, built[0].closes.get(), "discard must replace close, which would flush");
  }

  @Test
  void replaysBeforeDeliveringRecreatedStream() throws Exception {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    AtomicInteger closesAtReplay = new AtomicInteger(-1);
    AtomicInteger replays = new AtomicInteger();
    AtomicInteger discards = new AtomicInteger();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture,
            "t",
            "null handle",
            noDestroy,
            FakeStream::new,
            stream -> {
              closesAtReplay.set(stream.closes.get());
              replays.incrementAndGet();
            },
            stream -> discards.incrementAndGet());

    handleFuture.complete(3L);

    FakeStream stream = result.get(5, TimeUnit.SECONDS);
    assertEquals(0, closesAtReplay.get(), "the replay must run on an open stream");
    assertEquals(1, replays.get());
    assertEquals(0, discards.get());
    assertEquals(0, stream.closes.get());
  }

  @Test
  void failsRecreateWhenReplayFails() {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    AtomicInteger discards = new AtomicInteger();
    RuntimeException failure = new RuntimeException("Failed to re-ingest unacked records");
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture,
            "t",
            "null handle",
            noDestroy,
            FakeStream::new,
            stream -> {
              throw failure;
            },
            stream -> discards.incrementAndGet());

    handleFuture.complete(4L);

    CompletionException got = assertThrows(CompletionException.class, result::join);
    assertSame(failure, got.getCause());
    assertEquals(1, discards.get(), "a failed replay discards the stream so it cannot leak");
  }

  @Test
  void finishesRecreateReplayWhenCancelledDuringIt() {
    // A cancel during the replay cannot stop it: the records are written, so the stream is
    // closed (which flushes), not discarded.
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    AtomicReference<CompletableFuture<FakeStream>> result = new AtomicReference<>();
    AtomicInteger replays = new AtomicInteger();
    AtomicInteger discards = new AtomicInteger();
    FakeStream[] built = new FakeStream[1];
    result.set(
        ZerobusSdk.adoptStream(
            handleFuture,
            "t",
            "null handle",
            noDestroy,
            h -> built[0] = new FakeStream(h),
            stream -> {
              replays.incrementAndGet();
              result.get().cancel(false);
            },
            stream -> discards.incrementAndGet()));

    handleFuture.complete(6L);

    assertTrue(result.get().isCancelled());
    assertEquals(1, replays.get());
    assertEquals(0, discards.get());
    assertEquals(1, built[0].closes.get());
  }

  @Test
  void leavesCancelledRecreateCancelledWhenReplayFailsAfterTheCancel() {
    // The caller's future is already complete, so the failure can only be logged; the helper
    // still discards the stream, so it cannot leak.
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    AtomicReference<CompletableFuture<FakeStream>> result = new AtomicReference<>();
    AtomicInteger discards = new AtomicInteger();
    FakeStream[] built = new FakeStream[1];
    result.set(
        ZerobusSdk.adoptStream(
            handleFuture,
            "replay-fail-after-cancel-table",
            "null handle",
            noDestroy,
            h -> built[0] = new FakeStream(h),
            stream -> {
              result.get().cancel(false);
              throw new RuntimeException("Failed to re-ingest unacked records");
            },
            stream -> discards.incrementAndGet()));

    PrintStream originalErr = System.err;
    ByteArrayOutputStream captured = new ByteArrayOutputStream();
    System.setErr(new PrintStream(captured, true));
    try {
      handleFuture.complete(7L);
    } finally {
      System.setErr(originalErr);
    }

    assertTrue(result.get().isCancelled());
    assertEquals(1, discards.get());
    assertEquals(0, built[0].closes.get());
    String log = captured.toString();
    assertTrue(log.contains("replay-fail-after-cancel-table"), log);
    assertTrue(log.contains("Failed to re-ingest unacked records"), log);
  }

  @Test
  void discardsAndLogsWhenCloseFailsAfterReturnedFutureWasAlreadyCompleted() {
    // The caller's future can no longer receive the close failure, so it must reach the log.
    FailingCloseStream stream =
        closeUnreturnedStream(new ZerobusException("could not copy unacked records"));

    assertEquals(1, stream.discards.get());
  }

  @Test
  void discardsWhenCloseThrowsAnError() {
    // An OutOfMemoryError while close() copies out the unacked records is not an Exception.
    FailingCloseStream stream = closeUnreturnedStream(new OutOfMemoryError("Java heap space"));

    assertEquals(1, stream.discards.get());
  }

  @Test
  void logsCloseFailureWhenDiscardAlsoFails() {
    // The discard failure is kept as suppressed; it must not stop the close failure from being
    // logged or change the cancelled result.
    FailingCloseStream stream =
        closeUnreturnedStream(
            new ZerobusException("could not copy unacked records"),
            failing -> {
              failing.discards.incrementAndGet();
              throw new IllegalStateException("discard failed");
            });

    assertEquals(1, stream.discards.get());
  }

  private FailingCloseStream closeUnreturnedStream(Throwable closeFailure) {
    return closeUnreturnedStream(closeFailure, stream -> stream.discards.incrementAndGet());
  }

  /**
   * Opens a stream after the caller cancelled the returned future, so the SDK closes it; the close
   * throws {@code closeFailure}. Checks that the failure is logged, that the result stays cancelled
   * and returns the stream.
   */
  private FailingCloseStream closeUnreturnedStream(
      Throwable closeFailure, Consumer<FailingCloseStream> discard) {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    PrintStream originalErr = System.err;
    ByteArrayOutputStream captured = new ByteArrayOutputStream();
    FailingCloseStream[] built = new FailingCloseStream[1];
    CompletableFuture<FailingCloseStream> result =
        ZerobusSdk.adoptStream(
            handleFuture,
            "close-failure-table",
            "null handle",
            noDestroy,
            h -> built[0] = new FailingCloseStream(h, closeFailure),
            discard);

    assertTrue(result.cancel(false));
    System.setErr(new PrintStream(captured, true));
    try {
      handleFuture.complete(8L);
    } finally {
      System.setErr(originalErr);
    }

    assertTrue(result.isCancelled());
    String log = captured.toString();
    assertTrue(log.contains("close-failure-table"), log);
    assertTrue(log.contains(closeFailure.getMessage()), log);
    return built[0];
  }

  @Test
  void rejectsNullHandleWithoutWrapping() {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    AtomicInteger wraps = new AtomicInteger();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture,
            "t",
            "Failed to create JSON stream: null handle returned",
            noDestroy,
            h -> {
              wraps.incrementAndGet();
              return new FakeStream(h);
            },
            noDiscard());

    handleFuture.complete(0L);

    CompletionException got = assertThrows(CompletionException.class, result::join);
    assertInstanceOf(RuntimeException.class, got.getCause());
    assertEquals("Failed to create JSON stream: null handle returned", got.getCause().getMessage());
    assertEquals(0, wraps.get());
  }

  @Test
  void destroysHandleWhenStreamConstructorThrows() {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    AtomicReference<Long> destroyed = new AtomicReference<>();
    AtomicInteger destroys = new AtomicInteger();
    OutOfMemoryError failure = new OutOfMemoryError("Java heap space");
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture,
            "t",
            "null handle",
            handle -> {
              destroys.incrementAndGet();
              destroyed.set(handle);
            },
            handle -> {
              throw failure;
            },
            noDiscard());

    handleFuture.complete(42L);

    assertEquals(1, destroys.get());
    assertEquals(42L, destroyed.get());
    ExecutionException got = assertThrows(ExecutionException.class, result::get);
    assertSame(failure, got.getCause());
  }

  @Test
  void destroysHandleWhenRecreatedStreamConstructorThrows() {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    AtomicInteger destroys = new AtomicInteger();
    AtomicInteger replays = new AtomicInteger();
    RuntimeException failure = new RuntimeException("constructor failed");
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture,
            "t",
            "null handle",
            handle -> destroys.incrementAndGet(),
            handle -> {
              throw failure;
            },
            stream -> replays.incrementAndGet(),
            noDiscard());

    handleFuture.complete(9L);

    assertEquals(1, destroys.get());
    assertEquals(0, replays.get());
    ExecutionException got = assertThrows(ExecutionException.class, result::get);
    assertSame(failure, got.getCause());
  }

  @Test
  void keepsConstructorErrorWhenDestroyAlsoFails() {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    RuntimeException failure = new RuntimeException("constructor failed");
    IllegalStateException destroyFailure = new IllegalStateException("native destroy failed");
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture,
            "t",
            "null handle",
            handle -> {
              throw destroyFailure;
            },
            handle -> {
              throw failure;
            },
            noDiscard());

    handleFuture.complete(3L);

    ExecutionException got = assertThrows(ExecutionException.class, result::get);
    assertSame(failure, got.getCause());
    assertArrayEquals(new Throwable[] {destroyFailure}, failure.getSuppressed());
  }
}
