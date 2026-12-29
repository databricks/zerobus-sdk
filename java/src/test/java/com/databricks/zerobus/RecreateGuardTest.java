package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class RecreateGuardTest {

  @Test
  void concurrentClaimFailsWithInProgressMessage() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.ClaimResult first = guard.tryClaim();

    assertNotNull(first.getClaim());
    assertEquals(
        "the stream is already being recreated; use the stream that recreate returns",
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
  void consumedClaimRejectsEveryLaterClaim() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim claim = guard.tryClaim().getClaim();

    claim.consume();

    assertEquals(
        "the stream was already recreated; recreate the stream that recreate returned instead",
        guard.tryClaim().getFailure().getMessage());
  }

  @Test
  void abandonedClaimCannotStartAReplay() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim claim = guard.tryClaim().getClaim();

    claim.abandon();

    assertFalse(claim.consume());
    assertNotNull(guard.tryClaim().getClaim());
  }

  @Test
  void abandonAfterTheReplayStartedKeepsTheClaimConsumed() {
    RecreateGuard guard = new RecreateGuard();
    RecreateGuard.Claim claim = guard.tryClaim().getClaim();

    assertTrue(claim.consume());
    claim.abandon();

    assertEquals(
        "the stream was already recreated; recreate the stream that recreate returned instead",
        guard.tryClaim().getFailure().getMessage());
  }
}
