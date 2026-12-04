package com.databricks.zerobus;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.turbo.TurboFilter;
import ch.qos.logback.core.AppenderBase;
import ch.qos.logback.core.spi.FilterReply;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;

public final class NativeLogLevelFailureRunner {
  public static void main(String[] args) throws InterruptedException {
    LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
    TurboFilter failingProbe =
        new TurboFilter() {
          @Override
          public FilterReply decide(
              Marker marker,
              Logger logger,
              Level level,
              String format,
              Object[] params,
              Throwable t) {
            if (logger.getName().equals("com.databricks.zerobus.core")) {
              throw new AssertionError("logging level probe failed");
            }
            return FilterReply.NEUTRAL;
          }
        };
    failingProbe.start();
    context.addTurboFilter(failingProbe);

    if (!NativeLoader.isLoaded()) {
      throw new AssertionError("native library failed to load", NativeLoader.getLoadError());
    }
    try (ZerobusSdk ignored = new ZerobusSdk("https://127.0.0.1:1", "")) {}
    try (ZerobusSdk ignored = ZerobusSdk.builder().serverEndpoint("https://127.0.0.1:1").build()) {}

    context.getTurboFilterList().remove(failingProbe);
    CountDownLatch delivered = new CountDownLatch(1);
    AppenderBase<ILoggingEvent> appender =
        new AppenderBase<ILoggingEvent>() {
          @Override
          protected void append(ILoggingEvent event) {
            if (event.getFormattedMessage().startsWith("logging recovered")) {
              delivered.countDown();
            }
          }
        };
    appender.start();
    context.getLogger("com.databricks.zerobus.core").addAppender(appender);
    NativeLogBridge.refreshLevel();
    NativeTestHelper.nativeTestEmitLog(1, "logging recovered");
    if (!delivered.await(5, TimeUnit.SECONDS)) {
      throw new AssertionError("native logging did not recover");
    }
  }
}
