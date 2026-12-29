package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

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
}
