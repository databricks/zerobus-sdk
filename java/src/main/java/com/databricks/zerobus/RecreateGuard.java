package com.databricks.zerobus;

import java.util.concurrent.CompletableFuture;

/** Allows one replay at a time from a source stream, and none after a replay succeeds. */
final class RecreateGuard {

  static final String IN_PROGRESS_MESSAGE =
      "Stream is in invalid state: the stream is already being recreated; use the stream that"
          + " recreate returns";
  static final String CONSUMED_MESSAGE =
      "Stream is in invalid state: the stream was already recreated; recreate the stream that"
          + " recreate returned instead";

  private State state = State.AVAILABLE;
  private Claim activeClaim;

  synchronized ClaimResult tryClaim() {
    if (state == State.REPLAYING || (state == State.IN_PROGRESS && !activeClaim.isAbandoned())) {
      return ClaimResult.failed(new NonRetriableException(IN_PROGRESS_MESSAGE));
    }
    if (state == State.CONSUMED) {
      return ClaimResult.failed(new NonRetriableException(CONSUMED_MESSAGE));
    }

    activeClaim = new Claim(this);
    state = State.IN_PROGRESS;
    return ClaimResult.claimed(activeClaim);
  }

  private synchronized boolean startReplay(Claim claim) {
    if (activeClaim == claim && state == State.IN_PROGRESS && !claim.isAbandoned()) {
      state = State.REPLAYING;
      return true;
    }
    return false;
  }

  private synchronized void complete(Claim claim) {
    if (activeClaim == claim && state == State.REPLAYING) {
      state = State.CONSUMED;
      // The claim's future holds the new stream; a caller that keeps this stream must not keep
      // every later replacement reachable through it.
      activeClaim = null;
    }
  }

  private synchronized void abandon(Claim claim) {
    if (activeClaim == claim && state == State.IN_PROGRESS) {
      state = State.AVAILABLE;
      activeClaim = null;
    }
  }

  private synchronized void release(Claim claim) {
    if (activeClaim == claim && state != State.CONSUMED) {
      state = State.AVAILABLE;
      activeClaim = null;
    }
  }

  private enum State {
    AVAILABLE,
    IN_PROGRESS,
    REPLAYING,
    CONSUMED
  }

  static final class ClaimResult {
    private final Claim claim;
    private final NonRetriableException failure;

    private ClaimResult(Claim claim, NonRetriableException failure) {
      this.claim = claim;
      this.failure = failure;
    }

    static ClaimResult claimed(Claim claim) {
      return new ClaimResult(claim, null);
    }

    static ClaimResult failed(NonRetriableException failure) {
      return new ClaimResult(null, failure);
    }

    Claim getClaim() {
      return claim;
    }

    NonRetriableException getFailure() {
      return failure;
    }
  }

  static final class Claim {
    private final RecreateGuard guard;
    private volatile CompletableFuture<?> result;

    private Claim(RecreateGuard guard) {
      this.guard = guard;
    }

    /**
     * Sets the future that the recreate returns. Once a caller completes it (cancel, timeout), the
     * claim counts as abandoned, even before {@link #abandon()} runs: dependents run in about LIFO
     * order, so a retry in the caller's own handler would otherwise see the claim still held.
     */
    void track(CompletableFuture<?> result) {
      this.result = result;
    }

    private boolean isAbandoned() {
      CompletableFuture<?> tracked = result;
      return tracked != null && tracked.isDone();
    }

    /**
     * Returns false if the claim was already freed or abandoned; the caller must not replay then.
     * After a true result, only {@link #complete()} or {@link #release()} end the claim.
     */
    boolean startReplay() {
      return guard.startReplay(this);
    }

    /** Marks the source as recreated, after the replay and its flush succeed. */
    void complete() {
      guard.complete(this);
    }

    /** Frees the claim unless a replay has started. */
    void abandon() {
      guard.abandon(this);
    }

    /** Frees the claim after a failed open or replay, so a later recreate can retry. */
    void release() {
      guard.release(this);
    }
  }
}
