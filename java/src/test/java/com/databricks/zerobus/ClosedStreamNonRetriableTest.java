package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import org.junit.jupiter.api.Test;

/**
 * A closed stream is a permanent condition, so {@code ensureOpen} must throw {@link
 * NonRetriableException}, not the base {@link ZerobusException}. Otherwise a consumer that
 * classifies retryability by exception type (including the conformance harness) treats the closed
 * stream as retryable. Regression test for #1326.
 */
public class ClosedStreamNonRetriableTest {

  /**
   * A stream whose native handle is 0, i.e. closed. {@code ensureOpen} throws on the {@code
   * nativeHandle == 0} branch before any native call, so no live stream is needed.
   */
  private static final class ClosedStream extends BaseZerobusStream {
    ClosedStream() {
      super(0L, null, null);
    }
  }

  @Test
  void closedStreamThrowsNonRetriable() {
    // References BaseZerobusStream (native static init); skip when the native lib is absent.
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");

    ZerobusException e =
        assertThrows(ZerobusException.class, () -> new ClosedStream().waitForOffset(0));
    assertTrue(
        e instanceof NonRetriableException,
        "closed-stream error must be NonRetriableException, got " + e.getClass().getSimpleName());
    assertEquals("Stream is closed", e.getMessage());
  }
}
