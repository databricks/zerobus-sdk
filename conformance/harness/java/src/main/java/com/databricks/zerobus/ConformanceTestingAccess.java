package com.databricks.zerobus;

/**
 * Bridge to the package-private {@link ZerobusSdk#forTestingNoTls(String)} for the conformance
 * harness. Lives in the SDK's package so the testing-only entry point is not part of the SDK's
 * public API. Harness-only: never shipped in the SDK jar.
 */
public final class ConformanceTestingAccess {

  private ConformanceTestingAccess() {}

  /** Creates an SDK that connects over plaintext (no TLS) to an {@code http://} endpoint. */
  public static ZerobusSdk createNoTlsSdk(String endpoint) throws ZerobusException {
    return ZerobusSdk.forTestingNoTls(endpoint);
  }
}
