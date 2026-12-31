package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.Empty;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RecreateNativeTest {
  private static final String TABLE = "catalog.schema.table";

  @BeforeEach
  void setUp() {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
  }

  @Test
  void secondRecreateFailsWhileOpenIsPending() throws Exception {
    for (RecreateCase scenario : recreateCases()) {
      try (CountingSdk countingSdk = new CountingSdk()) {
        Object closed = scenario.newSource.get();
        countingSdk.pendingOpen = new CompletableFuture<>();
        CompletableFuture<?> first = scenario.recreate.apply(countingSdk, closed);

        Throwable cause = causeOf(scenario.recreate.apply(countingSdk, closed));
        assertEquals(RecreateGuard.IN_PROGRESS_MESSAGE, cause.getMessage(), scenario.name);
        assertEquals(1, countingSdk.openCalls, scenario.name);
        first.cancel(false);
      }
    }
  }

  @Test
  void constructorFailureReleasesClaimAndDestroysHandle() throws Exception {
    TableProperties<Empty> properties =
        new TableProperties<Empty>(TABLE, Empty.getDefaultInstance()) {
          private int calls;

          @Override
          public String getTableName() {
            if (++calls == 3) {
              throw new IllegalStateException("constructor failure");
            }
            return super.getTableName();
          }
        };
    ZerobusStream<Empty> closed =
        new ZerobusStream<>(0, properties, StreamConfigurationOptions.builder().build(), "", "");
    try (CountingSdk countingSdk = new CountingSdk()) {
      countingSdk.pendingOpen = CompletableFuture.completedFuture(1L);
      Throwable cause = causeOf(countingSdk.recreateStream(closed));
      assertEquals("constructor failure", cause.getMessage());
      assertEquals(1, countingSdk.destroyCalls);
      assertEquals(1L, countingSdk.destroyedHandle);
      assertFalse(countingSdk.destroyedArrow);

      countingSdk.pendingOpen = null;
      Throwable retry = causeOf(countingSdk.recreateStream(closed));
      assertEquals("stream open refused", retry.getMessage());
      assertEquals(2, countingSdk.openCalls);
    }
  }

  @Test
  void consumedSourceFailsBeforeOpeningAnotherStream() throws Exception {
    for (RecreateCase scenario : recreateCases()) {
      try (CountingSdk countingSdk = new CountingSdk()) {
        Object closed = scenario.newSource.get();
        consumeSource(closed);

        Throwable cause = causeOf(scenario.recreate.apply(countingSdk, closed));

        assertTrue(cause instanceof NonRetriableException, scenario.name + ": " + cause);
        assertEquals(RecreateGuard.CONSUMED_MESSAGE, cause.getMessage(), scenario.name);
        assertEquals(0, countingSdk.openCalls, scenario.name);
      }
    }
  }

  @Test
  void recreateCancelledBeforeTheOpenAllowsAnotherRecreate() throws Exception {
    for (RecreateCase scenario : recreateCases()) {
      try (CountingSdk countingSdk = new CountingSdk()) {
        Object closed = scenario.newSource.get();
        CompletableFuture<Long> open = new CompletableFuture<>();
        countingSdk.pendingOpen = open;

        assertTrue(scenario.recreate.apply(countingSdk, closed).cancel(false), scenario.name);
        // The stream opens after the cancel, so nothing replays the records.
        open.complete(1L);
        countingSdk.pendingOpen = null;
        assertEquals(1, countingSdk.destroyCalls, scenario.name);
        assertEquals(1L, countingSdk.destroyedHandle, scenario.name);
        assertEquals(scenario.name.equals("Arrow"), countingSdk.destroyedArrow, scenario.name);

        Throwable cause = causeOf(scenario.recreate.apply(countingSdk, closed));

        assertEquals("stream open refused", cause.getMessage(), scenario.name);
        assertEquals(2, countingSdk.openCalls, scenario.name);
      }
    }
  }

  @Test
  void retryFromTheCancelledRecreatesOwnHandlerIsAllowed() throws Exception {
    for (RecreateCase scenario : recreateCases()) {
      try (CountingSdk countingSdk = new CountingSdk()) {
        Object closed = scenario.newSource.get();
        CompletableFuture<Long> open = new CompletableFuture<>();
        countingSdk.pendingOpen = open;
        CompletableFuture<?> first = scenario.recreate.apply(countingSdk, closed);
        countingSdk.pendingOpen = null;
        AtomicReference<CompletableFuture<?>> retry = new AtomicReference<>();
        // Registered after the SDK's own handler, so it runs before the SDK frees the claim.
        first.whenComplete(
            (stream, error) -> retry.set(scenario.recreate.apply(countingSdk, closed)));

        assertTrue(first.cancel(false), scenario.name);
        open.complete(1L);
        assertEquals(1, countingSdk.destroyCalls, scenario.name);

        Throwable cause = causeOf(retry.get());
        assertEquals("stream open refused", cause.getMessage(), scenario.name);
        assertEquals(2, countingSdk.openCalls, scenario.name);
      }
    }
  }

  @Test
  void checkedCreateThrowReleasesRecreateClaim() throws Exception {
    assertFailedOpenReleasesClaim(
        OpenBehavior.THROW_CHECKED, ZerobusException.class, "checked create failure");
  }

  @Test
  void nullCreateFutureReleasesRecreateClaim() throws Exception {
    assertFailedOpenReleasesClaim(
        OpenBehavior.RETURN_NULL_FUTURE, NullPointerException.class, null);
  }

  @Test
  void zeroHandleReleasesRecreateClaim() throws Exception {
    assertFailedOpenReleasesClaim(OpenBehavior.RETURN_ZERO_HANDLE, null, "null handle returned");
  }

  @Test
  void nullHandleReleasesRecreateClaim() throws Exception {
    assertFailedOpenReleasesClaim(OpenBehavior.RETURN_NULL_HANDLE, null, "null handle returned");
  }

  private void assertFailedOpenReleasesClaim(
      OpenBehavior behavior, Class<? extends Throwable> synchronousFailure, String firstFailureText)
      throws Exception {
    for (RecreateCase scenario : recreateCases()) {
      try (CountingSdk countingSdk = new CountingSdk()) {
        Object closed = scenario.newSource.get();
        countingSdk.nextOpenBehavior = behavior;

        Throwable cause;
        if (synchronousFailure != null) {
          cause =
              assertThrows(
                  synchronousFailure,
                  () -> scenario.recreate.apply(countingSdk, closed),
                  scenario.name);
        } else {
          cause = causeOf(scenario.recreate.apply(countingSdk, closed));
        }
        if (firstFailureText != null) {
          assertTrue(cause.getMessage().contains(firstFailureText), scenario.name + ": " + cause);
        }
        assertEquals(1, countingSdk.openCalls, scenario.name);

        Throwable retryCause = causeOf(scenario.recreate.apply(countingSdk, closed));
        assertEquals("stream open refused", retryCause.getMessage(), scenario.name);
        assertEquals(2, countingSdk.openCalls, scenario.name);
      }
    }
  }

  private static void consumeSource(Object source) {
    RecreateGuard.ClaimResult claimResult;
    if (source instanceof ZerobusArrowStream) {
      claimResult = ((ZerobusArrowStream) source).tryClaimRecreation();
    } else {
      claimResult = ((BaseZerobusStream) source).tryClaimRecreation();
    }
    RecreateGuard.Claim claim = claimResult.getClaim();
    assertTrue(claim.startReplay());
    claim.complete();
  }

  private static List<RecreateCase> recreateCases() {
    return Arrays.asList(
        new RecreateCase(
            "JSON",
            RecreateNativeTest::closedJsonStream,
            (sdk, source) -> sdk.recreateStream((ZerobusJsonStream) source)),
        new RecreateCase(
            "proto",
            RecreateNativeTest::closedProtoStream,
            (sdk, source) -> sdk.recreateStream((ZerobusProtoStream) source)),
        new RecreateCase(
            "Avro",
            RecreateNativeTest::closedAvroStream,
            (sdk, source) -> sdk.recreateStream((ZerobusAvroStream) source)),
        new RecreateCase(
            "Arrow",
            RecreateNativeTest::closedArrowStream,
            (sdk, source) -> sdk.recreateArrowStream((ZerobusArrowStream) source)),
        new RecreateCase(
            "legacy proto",
            RecreateNativeTest::closedLegacyStream,
            (sdk, source) -> sdk.recreateStream((ZerobusStream<?>) source)));
  }

  private static ZerobusJsonStream closedJsonStream() {
    return new ZerobusJsonStream(
        0, TABLE, StreamConfigurationOptions.builder().setRecovery(false).build(), "", "", null);
  }

  private static ZerobusProtoStream closedProtoStream() {
    return new ZerobusProtoStream(
        0,
        TABLE,
        StreamConfigurationOptions.builder().setRecovery(false).build(),
        descriptor().toByteArray(),
        "",
        "");
  }

  private static ZerobusAvroStream closedAvroStream() {
    return new ZerobusAvroStream(
        0,
        TABLE,
        StreamConfigurationOptions.builder().setRecovery(false).build(),
        "{}",
        "",
        "",
        null);
  }

  private static ZerobusArrowStream closedArrowStream() {
    return new ZerobusArrowStream(
        0,
        TABLE,
        ArrowStreamConfigurationOptions.builder().setRecovery(false).build(),
        new byte[0],
        "",
        "");
  }

  private static ZerobusStream<Empty> closedLegacyStream() {
    return new ZerobusStream<>(
        0,
        new TableProperties<>(TABLE, Empty.getDefaultInstance()),
        StreamConfigurationOptions.builder().setRecovery(false).build(),
        "",
        "");
  }

  private static final class RecreateCase {
    private final String name;
    private final Supplier<Object> newSource;
    private final BiFunction<CountingSdk, Object, CompletableFuture<?>> recreate;

    private RecreateCase(
        String name,
        Supplier<Object> newSource,
        BiFunction<CountingSdk, Object, CompletableFuture<?>> recreate) {
      this.name = name;
      this.newSource = newSource;
      this.recreate = recreate;
    }
  }

  private enum OpenBehavior {
    REFUSE,
    THROW_CHECKED,
    RETURN_NULL_FUTURE,
    RETURN_ZERO_HANDLE,
    RETURN_NULL_HANDLE
  }

  private static final class CountingSdk extends ZerobusSdk {
    private int openCalls;
    private int destroyCalls;
    private long destroyedHandle;
    private boolean destroyedArrow;

    @Override
    void destroyRecreateStreamHandle(long handle, boolean arrow) {
      destroyCalls++;
      destroyedHandle = handle;
      destroyedArrow = arrow;
    }

    private CompletableFuture<Long> pendingOpen;
    private OpenBehavior nextOpenBehavior = OpenBehavior.REFUSE;

    private CountingSdk() throws ZerobusException {
      super("http://127.0.0.1:1", "http://127.0.0.1:1");
    }

    @Override
    CompletableFuture<Long> createNativeStream(
        long sdkHandle,
        String tableName,
        byte[] descriptorProto,
        String avroSchemaJson,
        String clientId,
        String clientSecret,
        HeadersProvider headersProvider,
        Object options,
        int formatCode) {
      return open();
    }

    @Override
    CompletableFuture<Long> createNativeArrowStream(
        long sdkHandle,
        String tableName,
        byte[] arrowSchema,
        String clientId,
        String clientSecret,
        HeadersProvider headersProvider,
        Object options) {
      return open();
    }

    private CompletableFuture<Long> open() {
      openCalls++;
      if (pendingOpen != null) {
        return pendingOpen;
      }
      OpenBehavior behavior = nextOpenBehavior;
      nextOpenBehavior = OpenBehavior.REFUSE;
      switch (behavior) {
        case THROW_CHECKED:
          return sneakyThrow(new ZerobusException("checked create failure"));
        case RETURN_NULL_FUTURE:
          return null;
        case RETURN_ZERO_HANDLE:
          return CompletableFuture.completedFuture(0L);
        case RETURN_NULL_HANDLE:
          return CompletableFuture.completedFuture(null);
        case REFUSE:
        default:
          CompletableFuture<Long> failed = new CompletableFuture<>();
          failed.completeExceptionally(new AssertionError("stream open refused"));
          return failed;
      }
    }

    @SuppressWarnings("unchecked")
    private static <T, E extends Throwable> T sneakyThrow(Throwable error) throws E {
      throw (E) error;
    }
  }

  private static Throwable causeOf(CompletableFuture<?> future) {
    ExecutionException ex =
        assertThrows(ExecutionException.class, () -> future.get(60, TimeUnit.SECONDS));
    assertNotNull(ex.getCause());
    return ex.getCause();
  }

  private static DescriptorProto descriptor() {
    return DescriptorProto.newBuilder()
        .setName("Rec")
        .addField(
            FieldDescriptorProto.newBuilder()
                .setName("id")
                .setNumber(1)
                .setType(FieldDescriptorProto.Type.TYPE_INT64))
        .build();
  }
}
