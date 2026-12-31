package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;

class RecreateGuardTest {
  private static final String TABLE = "main.default.recreate_guard";

  @Test
  void concurrentClaimFailsWithInProgressMessage() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.ClaimResult first = guard.tryClaim();

    assertNotNull(first.getClaim());
    assertEquals(
        "Stream is in invalid state: the stream is already being recreated; use the stream that"
            + " recreate returns",
        guard.tryClaim().getFailure().getMessage());
  }

  @Test
  void releasedClaimAllowsRetryAfterFailedOpen() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.ClaimResult first = guard.tryClaim();

    first.getClaim().release();

    assertNotNull(guard.tryClaim().getClaim());
  }

  @Test
  void completedReplayRejectsEveryLaterClaim() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim claim = guard.tryClaim().getClaim();

    assertTrue(claim.startReplay());
    claim.complete();

    assertEquals(
        "Stream is in invalid state: the stream was already recreated; recreate the stream that"
            + " recreate returned instead",
        guard.tryClaim().getFailure().getMessage());
  }

  @Test
  void releaseOrAbandonAfterCompleteKeepsTheGuardConsumed() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim claim = guard.tryClaim().getClaim();
    CompletableFuture<Object> result = new CompletableFuture<>();
    claim.track(result);

    assertTrue(claim.startReplay());
    claim.complete();
    result.complete(new Object());
    claim.release();
    claim.abandon();

    assertEquals(RecreateGuard.CONSUMED_MESSAGE, guard.tryClaim().getFailure().getMessage());
  }

  @Test
  void claimDuringTheReplayFailsAsInProgress() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim claim = guard.tryClaim().getClaim();

    assertTrue(claim.startReplay());

    assertEquals(RecreateGuard.IN_PROGRESS_MESSAGE, guard.tryClaim().getFailure().getMessage());
  }

  @Test
  void releaseAfterAFailedReplayAllowsRetry() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim claim = guard.tryClaim().getClaim();

    assertTrue(claim.startReplay());
    claim.release();

    assertNotNull(guard.tryClaim().getClaim());
  }

  @Test
  void abandonedClaimCannotStartAReplay() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim claim = guard.tryClaim().getClaim();

    claim.abandon();

    assertFalse(claim.startReplay());
    assertNotNull(guard.tryClaim().getClaim());
  }

  @Test
  void abandonAfterTheReplayStartedKeepsTheClaim() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim claim = guard.tryClaim().getClaim();

    assertTrue(claim.startReplay());
    claim.abandon();

    assertEquals(RecreateGuard.IN_PROGRESS_MESSAGE, guard.tryClaim().getFailure().getMessage());
    claim.complete();
    assertEquals(RecreateGuard.CONSUMED_MESSAGE, guard.tryClaim().getFailure().getMessage());
  }

  @Test
  void completedResultFreesTheClaimBeforeAbandonRuns() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim claim = guard.tryClaim().getClaim();
    CompletableFuture<Object> result = new CompletableFuture<>();
    claim.track(result);

    result.cancel(false);

    assertFalse(claim.startReplay());
    assertNotNull(guard.tryClaim().getClaim());
  }

  @Test
  void completedResultDoesNotFreeAStartedReplay() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim claim = guard.tryClaim().getClaim();
    CompletableFuture<Object> result = new CompletableFuture<>();
    claim.track(result);

    assertTrue(claim.startReplay());
    result.cancel(false);

    assertEquals(RecreateGuard.IN_PROGRESS_MESSAGE, guard.tryClaim().getFailure().getMessage());
  }

  @Test
  void staleClaimCannotFreeANewerClaim() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim stale = guard.tryClaim().getClaim();
    stale.abandon();
    RecreateGuard.Claim current = guard.tryClaim().getClaim();
    assertNotNull(current);

    stale.release();
    stale.abandon();

    assertFalse(stale.startReplay());
    assertEquals(RecreateGuard.IN_PROGRESS_MESSAGE, guard.tryClaim().getFailure().getMessage());
  }

  @Test
  void replayThatEndsAfterTheCallerGaveUpClosesTheNewStream() throws Exception {
    // releaseIfAbandoned lives on ZerobusSdk, whose class loading needs the native library.
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    RecreateGuard.Claim claim = new RecreateGuard().tryClaim().getClaim();
    CompletableFuture<FakeStream> recreate = new CompletableFuture<>();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.releaseIfAbandoned(claim, TABLE, recreate, FakeStream::discard);

    assertTrue(result.cancel(false));
    FakeStream stream = new FakeStream();
    recreate.complete(stream);

    assertTrue(stream.closed);
    assertFalse(stream.discarded);
  }

  @Test
  void replayThatEndsFirstReturnsTheOpenStream() throws Exception {
    // releaseIfAbandoned lives on ZerobusSdk, whose class loading needs the native library.
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    RecreateGuard.Claim claim = new RecreateGuard().tryClaim().getClaim();
    CompletableFuture<FakeStream> recreate = new CompletableFuture<>();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.releaseIfAbandoned(claim, TABLE, recreate, FakeStream::discard);

    FakeStream stream = new FakeStream();
    recreate.complete(stream);

    assertSame(stream, result.get());
    assertFalse(stream.closed);
    assertFalse(stream.discarded);
  }

  @Test
  void unreturnedStreamIsDiscardedWhenItsCloseFails() throws Exception {
    // releaseIfAbandoned lives on ZerobusSdk, whose class loading needs the native library.
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    RecreateGuard.Claim claim = new RecreateGuard().tryClaim().getClaim();
    CompletableFuture<FakeStream> recreate = new CompletableFuture<>();
    List<String> messages = new ArrayList<>();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.releaseIfAbandoned(
            claim, TABLE, recreate, FakeStream::discard, (message, error) -> messages.add(message));

    assertTrue(result.cancel(false));
    FakeStream stream = new FakeStream();
    stream.failClose = true;
    recreate.complete(stream);

    assertTrue(stream.discarded);
    assertEquals(1, messages.size());
    assertTrue(messages.get(0).contains("for table " + TABLE), messages.get(0));
    assertTrue(
        messages.get(0).contains("its replayed records were flushed, so create a new stream"),
        messages.get(0));
  }

  @Test
  void replayFailureAfterTheCallerGaveUpIsLogged() {
    // releaseIfAbandoned lives on ZerobusSdk, whose class loading needs the native library.
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    RecreateGuard.Claim claim = new RecreateGuard().tryClaim().getClaim();
    CompletableFuture<FakeStream> recreate = new CompletableFuture<>();
    List<Throwable> warnings = new ArrayList<>();
    List<String> messages = new ArrayList<>();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.releaseIfAbandoned(
            claim,
            TABLE,
            recreate,
            FakeStream::discard,
            (message, error) -> {
              messages.add(message);
              warnings.add(error);
            });

    assertTrue(result.cancel(false));
    ZerobusException failure = new ZerobusException("replay failed");
    recreate.completeExceptionally(new CompletionException(failure));

    assertEquals(1, warnings.size());
    assertSame(failure, warnings.get(0));
    assertTrue(messages.get(0).contains("for table " + TABLE), messages.get(0));
    assertTrue(messages.get(0).contains("recreate the source stream again"), messages.get(0));
  }

  @Test
  void cancelledReplayAfterTheCallerGaveUpIsNotLogged() {
    // releaseIfAbandoned lives on ZerobusSdk, whose class loading needs the native library.
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    RecreateGuard.Claim claim = new RecreateGuard().tryClaim().getClaim();
    CompletableFuture<FakeStream> recreate = new CompletableFuture<>();
    List<Throwable> warnings = new ArrayList<>();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.releaseIfAbandoned(
            claim, TABLE, recreate, FakeStream::discard, (message, error) -> warnings.add(error));

    assertTrue(result.cancel(false));
    recreate.completeExceptionally(new CompletionException(new CancellationException()));

    assertTrue(warnings.isEmpty());
  }

  @Test
  void replayFailureTheCallerWaitsForIsNotLogged() {
    // releaseIfAbandoned lives on ZerobusSdk, whose class loading needs the native library.
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    RecreateGuard.Claim claim = new RecreateGuard().tryClaim().getClaim();
    CompletableFuture<FakeStream> recreate = new CompletableFuture<>();
    List<Throwable> warnings = new ArrayList<>();
    CompletableFuture<FakeStream> result =
        ZerobusSdk.releaseIfAbandoned(
            claim, TABLE, recreate, FakeStream::discard, (message, error) -> warnings.add(error));

    ZerobusException failure = new ZerobusException("replay failed");
    recreate.completeExceptionally(failure);

    ExecutionException thrown = assertThrows(ExecutionException.class, result::get);
    assertSame(failure, thrown.getCause());
    assertTrue(warnings.isEmpty());
  }

  private static final class FakeStream implements AutoCloseable {
    private boolean closed;
    private boolean failClose;
    private boolean discarded;

    @Override
    public void close() throws ZerobusException {
      if (failClose) {
        throw new ZerobusException("close failed");
      }
      closed = true;
    }

    void discard() {
      discarded = true;
    }
  }
}
