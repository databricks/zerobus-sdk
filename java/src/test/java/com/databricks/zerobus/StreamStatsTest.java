package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

class StreamStatsTest {

  @Test
  void noAckAndNoErrorMapToEmptyOptionals() {
    StreamStats stats = StreamStats.empty();
    assertEquals(0, stats.getRecordsInFlight());
    assertFalse(stats.getLastAckedOffset().isPresent());
    assertEquals(0, stats.getReconnects());
    assertFalse(stats.getLastError().isPresent());
  }

  @Test
  void acknowledgedOffsetIsExposedWhenPresent() {
    StreamStats stats = new StreamStats(3, 7, 2, null, false, 0, -1, -1, 0);
    assertEquals(OptionalLong.of(7), stats.getLastAckedOffset());
    assertEquals(3, stats.getRecordsInFlight());
    assertEquals(2, stats.getReconnects());
  }

  @Test
  void lastErrorCarriesMessageRetryabilityAndTimestamp() {
    StreamStats stats =
        new StreamStats(0, -1, 1, "connection dropped", true, 1_700_000_000_123L, -1, -1, 0);
    StreamStats.LastError error = stats.getLastError().orElseThrow(AssertionError::new);
    assertEquals("connection dropped", error.getMessage());
    assertTrue(error.isRetryable());
    assertEquals(Instant.ofEpochMilli(1_700_000_000_123L), error.getTimestamp());
  }

  @Test
  void lastErrorExposesStatusCodeAndServerRetryDelayWhenPresent() {
    StreamStats stats = new StreamStats(0, -1, 0, "throttled", true, 1L, 8, 2, 500_000_000);
    StreamStats.LastError error = stats.getLastError().orElseThrow(AssertionError::new);
    assertEquals(OptionalInt.of(8), error.getGrpcStatusCode());
    assertEquals(Optional.of(Duration.ofMillis(2500)), error.getRetryDelay());
    assertTrue(error.toString().contains("OptionalInt[8]"));
  }

  @Test
  void statusCodeWithoutRetryInfoHasNoDelay() {
    StreamStats stats = new StreamStats(0, -1, 0, "unavailable", true, 1L, 14, -1, 0);
    StreamStats.LastError error = stats.getLastError().orElseThrow(AssertionError::new);
    assertEquals(OptionalInt.of(14), error.getGrpcStatusCode());
    assertFalse(error.getRetryDelay().isPresent());
  }

  @Test
  void zeroRetryDelayIsPresent() {
    StreamStats stats = new StreamStats(0, -1, 0, "throttled", true, 1L, 8, 0, 0);
    StreamStats.LastError error = stats.getLastError().orElseThrow(AssertionError::new);
    assertEquals(Optional.of(Duration.ZERO), error.getRetryDelay());
  }

  @Test
  void retryDelayKeepsSecondsAndNanosWithoutClipping() {
    StreamStats stats = new StreamStats(0, -1, 0, "throttled", true, 1L, 8, 10_000_000_000L, 7);
    StreamStats.LastError error = stats.getLastError().orElseThrow(AssertionError::new);
    assertEquals(Optional.of(Duration.ofSeconds(10_000_000_000L, 7)), error.getRetryDelay());
  }

  @Test
  void localErrorHasNoStatusCodeOrDelay() {
    StreamStats stats = new StreamStats(0, -1, 0, "invalid state", false, 1L, -1, -1, 0);
    StreamStats.LastError error = stats.getLastError().orElseThrow(AssertionError::new);
    assertFalse(error.getGrpcStatusCode().isPresent());
    assertFalse(error.getRetryDelay().isPresent());
  }

  @Test
  void equalSnapshotsAreEqualAndHashEqually() {
    StreamStats a = new StreamStats(2, 5, 0, "boom", false, 42L, 8, 1, 500_000_000);
    StreamStats b = new StreamStats(2, 5, 0, "boom", false, 42L, 8, 1, 500_000_000);
    assertEquals(a, b);
    assertEquals(a.hashCode(), b.hashCode());
    assertEquals(a.toString(), b.toString());
  }

  @Test
  void differingFieldsAreNotEqual() {
    StreamStats base = new StreamStats(2, 5, 0, null, false, 0, -1, -1, 0);
    assertNotEquals(base, new StreamStats(3, 5, 0, null, false, 0, -1, -1, 0));
    assertNotEquals(base, new StreamStats(2, 6, 0, null, false, 0, -1, -1, 0));
    assertNotEquals(base, new StreamStats(2, 5, 1, null, false, 0, -1, -1, 0));
    StreamStats withError = new StreamStats(2, 5, 0, "x", false, 0, -1, -1, 0);
    assertNotEquals(base, withError);
    assertNotEquals(withError, new StreamStats(2, 5, 0, "x", false, 0, 14, -1, 0));
    assertNotEquals(withError, new StreamStats(2, 5, 0, "x", false, 0, -1, 1, 0));
    assertNotEquals(
        new StreamStats(2, 5, 0, "x", false, 0, -1, 2, 0),
        new StreamStats(2, 5, 0, "x", false, 0, -1, 2, 1));
    assertNotEquals(withError, new StreamStats(2, 5, 0, "y", false, 0, -1, -1, 0));
    assertNotEquals(withError, new StreamStats(2, 5, 0, "x", true, 0, -1, -1, 0));
    assertNotEquals(withError, new StreamStats(2, 5, 0, "x", false, 1, -1, -1, 0));
  }
}
