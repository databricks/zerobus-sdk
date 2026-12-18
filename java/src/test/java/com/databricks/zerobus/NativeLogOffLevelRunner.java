package com.databricks.zerobus;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import org.slf4j.LoggerFactory;

public final class NativeLogOffLevelRunner {
  public static void main(String[] args) {
    Logger core = (Logger) LoggerFactory.getLogger("com.databricks.zerobus.core");
    core.setLevel(Level.OFF);
    if (!NativeLoader.isLoaded()) {
      throw new AssertionError("native library failed to load", NativeLoader.getLoadError());
    }
    NativeLogBridge.refreshLevel();
    if (NativeTestHelper.nativeTestLogForwarderStarted()) {
      throw new AssertionError("forwarder started with logging off");
    }
    core.setLevel(Level.WARN);
    try (ZerobusSdk ignored = ZerobusSdk.builder().serverEndpoint("https://127.0.0.1:1").build()) {
      if (!NativeTestHelper.nativeTestLogForwarderStarted()) {
        throw new AssertionError("forwarder did not start when logging was enabled");
      }
    }
  }
}
