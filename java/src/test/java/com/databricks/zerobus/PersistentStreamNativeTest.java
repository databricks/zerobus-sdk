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
 *
 * <p>The seed tests call the internal create methods directly, so Java validation does not run
 * first. Only the Rust core can reject these inputs, so a passing test shows that the seed and its
 * flag crossed JNI intact.
 */
class PersistentStreamNativeTest {

  // Never reached: the headers provider fails before the SDK contacts the network.
  private static final String UNREACHABLE = "http://127.0.0.1:9";
  private static final String TABLE = "catalog.schema.table";
  private static final DescriptorProto DESCRIPTOR =
      DescriptorProto.newBuilder().setName("Msg").build();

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
    assertProviderFailure(b -> b.compiledProto(DESCRIPTOR).build());
  }

  @Test
  void protoResumeReachesTheCore() throws Exception {
    assertProviderFailure(b -> b.compiledProto(DESCRIPTOR).resume("stream-id"));
  }

  @Test
  void jsonCoreRejectsAnOutOfRangeSeed() throws Exception {
    assertCoreRejects(
        s -> s.createPersistentJsonStreamInternal(TABLE, "id", "secret", null, null, -1L, null),
        "got -1");
  }

  @Test
  void protoCoreRejectsAnOutOfRangeSeed() throws Exception {
    assertCoreRejects(
        s ->
            s.createPersistentProtoStreamInternal(
                TABLE, DESCRIPTOR, "id", "secret", null, null, -1L, null),
        "got -1");
  }

  @Test
  void jsonCoreRejectsASeedOnResume() throws Exception {
    assertCoreRejects(
        s -> s.createPersistentJsonStreamInternal(TABLE, "id", "secret", null, null, 0L, "sid"),
        "applies only to build()");
  }

  @Test
  void protoCoreRejectsASeedOnResume() throws Exception {
    assertCoreRejects(
        s ->
            s.createPersistentProtoStreamInternal(
                TABLE, DESCRIPTOR, "id", "secret", null, null, 0L, "sid"),
        "applies only to build()");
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
          sdk.persistentStreamBuilder().table(TABLE).headersProvider(provider).recovery(false);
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

  private static void assertCoreRejects(
      Function<ZerobusSdk, CompletableFuture<?>> open, String expectedDetail) throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    try (ZerobusSdk sdk = new ZerobusSdk(UNREACHABLE, UNREACHABLE)) {
      ExecutionException ex =
          assertThrows(ExecutionException.class, () -> open.apply(sdk).get(30, TimeUnit.SECONDS));

      Throwable cause = ex.getCause();
      assertTrue(cause instanceof NonRetriableException, "unexpected error: " + cause);
      assertTrue(
          String.valueOf(cause.getMessage()).contains(expectedDetail),
          "unexpected message: " + cause.getMessage());
    }
  }
}
