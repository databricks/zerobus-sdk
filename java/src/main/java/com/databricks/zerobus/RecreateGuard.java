package com.databricks.zerobus;

/** Prevents more than one replay from the same source stream. */
final class RecreateGuard {

  private State state = State.AVAILABLE;
  private Claim activeClaim;

  synchronized ClaimResult tryClaim() {
    if (state == State.IN_PROGRESS) {
      return ClaimResult.failed(
          new NonRetriableException(
              "the stream is already being recreated; use the stream that recreate returns"));
    }
    if (state == State.CONSUMED) {
      return ClaimResult.failed(
          new NonRetriableException(
              "the stream was already recreated; recreate the stream that recreate returned instead"));
    }

    activeClaim = new Claim(this);
    state = State.IN_PROGRESS;
    return ClaimResult.claimed(activeClaim);
  }

  private synchronized void consume(Claim claim) {
    if (activeClaim == claim && state == State.IN_PROGRESS) {
      state = State.CONSUMED;
    }
  }

  private synchronized void release(Claim claim) {
    if (activeClaim == claim) {
      state = State.AVAILABLE;
      activeClaim = null;
    }
  }

  private enum State {
    AVAILABLE,
    IN_PROGRESS,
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

    private Claim(RecreateGuard guard) {
      this.guard = guard;
    }

    void consume() {
      guard.consume(this);
    }

    void release() {
      guard.release(this);
    }
  }
}
