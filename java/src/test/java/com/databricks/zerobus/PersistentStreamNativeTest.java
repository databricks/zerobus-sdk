package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/**
 * Native tests for persistent stream creation over JNI.
 *
 * <p>Each test opens a persistent stream with a headers provider that fails. Reaching the provider
 * proves that the {@code nativeCreatePersistentStream} signature links and that the call reaches
 * the Rust core; the error must carry the provider's detail.
 */
class PersistentStreamNativeTest {

  // Never reached: the headers provider fails before the SDK contacts the network.
  private static final String UNREACHABLE = "http://127.0.0.1:9";

  @Test
  void jsonBuildReachesTheCore() throws Exception {
    assertProviderFailure(b -> b.json().build());
  }

  @Test
  void jsonResumeReachesTheCore() throws Exception {
    assertProviderFailure(b -> b.json().resume("stream-id"));
  }

  @Test
  void protoBuildReachesTheCore() throws Exception {
    DescriptorProto descriptor = DescriptorProto.newBuilder().setName("Msg").build();
    assertProviderFailure(b -> b.compiledProto(descriptor).build());
  }

  @Test
  void protoResumeReachesTheCore() throws Exception {
    DescriptorProto descriptor = DescriptorProto.newBuilder().setName("Msg").build();
    assertProviderFailure(b -> b.compiledProto(descriptor).resume("stream-id"));
  }

  private static void assertProviderFailure(
      Function<PersistentStreamBuilder, CompletableFuture<? extends BasePersistentStream>> open)
      throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    AtomicInteger calls = new AtomicInteger();
    HeadersProvider provider =
        () -> {
          calls.incrementAndGet();
          throw new NonRetriableException("auth unavailable");
        };

    try (ZerobusSdk sdk = new ZerobusSdk(UNREACHABLE, UNREACHABLE)) {
      PersistentStreamBuilder builder =
          sdk.persistentStreamBuilder()
              .table("catalog.schema.table")
              .headersProvider(provider)
              .recovery(false);
      ExecutionException ex =
          assertThrows(
              ExecutionException.class, () -> open.apply(builder).get(30, TimeUnit.SECONDS));

      assertTrue(calls.get() >= 1, "headers provider was never called");
      Throwable cause = ex.getCause();
      assertNotNull(cause);
      assertTrue(
          String.valueOf(cause.getMessage()).contains("auth unavailable"),
          "unexpected error: " + cause);
    }
  }
}
