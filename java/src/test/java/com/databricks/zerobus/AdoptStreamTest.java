package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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
        ZerobusSdk.adoptStream(handleFuture, "null handle", h -> built[0] = new FakeStream(h));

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
        ZerobusSdk.adoptStream(handleFuture, "null handle", h -> built[0] = new FakeStream(h));

    result.completeExceptionally(new java.util.concurrent.TimeoutException());
    handleFuture.complete(7L);

    assertEquals(1, built[0].closes.get());
  }

  @Test
  void deliversStreamWithoutClosingIt() throws Exception {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(handleFuture, "null handle", FakeStream::new);

    handleFuture.complete(5L);

    FakeStream stream = result.get(5, TimeUnit.SECONDS);
    assertEquals(5L, stream.handle);
    assertEquals(0, stream.closes.get());
  }

  @Test
  void reportsNativeFailureLikeThenApply() {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(handleFuture, "null handle", FakeStream::new);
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
  void rejectsNullHandleWithoutWrapping() {
    CompletableFuture<Long> handleFuture = new CompletableFuture<>();
    AtomicInteger wraps = new AtomicInteger();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.adoptStream(
            handleFuture,
            "Failed to create JSON stream: null handle returned",
            h -> {
              wraps.incrementAndGet();
              return new FakeStream(h);
            });

    handleFuture.complete(0L);

    CompletionException got = assertThrows(CompletionException.class, result::join);
    assertInstanceOf(RuntimeException.class, got.getCause());
    assertEquals("Failed to create JSON stream: null handle returned", got.getCause().getMessage());
    assertEquals(0, wraps.get());
  }
}
