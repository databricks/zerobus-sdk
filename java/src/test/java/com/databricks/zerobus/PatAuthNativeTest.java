package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.Empty;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.ServerSocket;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Personal access token tests through the public API and JNI.
 *
 * <p>The SDK's Unity Catalog URL points at {@link MockTokenServer}, which must never be called: PAT
 * authentication sends the token itself instead of fetching an OAuth token. The gRPC endpoint is a
 * refused port with recovery off, so a stream whose token reached the Rust core fails with a
 * retryable connection error rather than a non-retryable argument error. The core's own tests and
 * {@code rust/jni/src/sdk.rs} check the {@code authorization} and table-name headers on the wire;
 * the Java test suite has no gRPC server that records request metadata.
 */
class PatAuthNativeTest {

  private static final String TABLE = "catalog.schema.table";
  private static final String TOKEN = "dapi-native-test-secret";

  private MockTokenServer tokens;
  private ZerobusSdk sdk;

  @BeforeEach
  void setUp() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    tokens = new MockTokenServer();
    sdk = new ZerobusSdk("http://127.0.0.1:" + refusedPort(), tokens.url());
  }

  @AfterEach
  void tearDown() {
    if (sdk != null) {
      sdk.close();
      sdk = null;
    }
    if (tokens != null) {
      tokens.close();
      tokens = null;
    }
  }

  @Test
  void jsonStreamPassesTheTokenToTheCore() {
    Throwable cause =
        causeOf(
            sdk.streamBuilder()
                .table(TABLE)
                .personalAccessToken(TOKEN)
                .recovery(false)
                .json()
                .build());

    assertConnectionFailure(cause);
  }

  @Test
  void protoStreamPassesTheTokenToTheCore() {
    Throwable cause =
        causeOf(
            sdk.streamBuilder()
                .table(TABLE)
                .personalAccessToken(TOKEN)
                .recovery(false)
                .compiledProto(descriptor())
                .build());

    assertConnectionFailure(cause);
  }

  @Test
  void recreateStreamKeepsThePersonalAccessToken() {
    ZerobusJsonStream closed =
        new ZerobusJsonStream(
            0,
            TABLE,
            StreamConfigurationOptions.builder().setRecovery(false).build(),
            "",
            "",
            new PatAuthHeadersProvider(TOKEN));

    // A dropped token would fall back to OAuth with empty credentials and call the token server.
    assertConnectionFailure(causeOf(sdk.recreateStream(closed)));
    // A retry after a failed recreate must still take the PAT path.
    assertConnectionFailure(causeOf(sdk.recreateStream(closed)));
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
            PatAuthNativeTest::closedJsonStream,
            (sdk, source) -> sdk.recreateStream((ZerobusJsonStream) source)),
        new RecreateCase(
            "proto",
            PatAuthNativeTest::closedProtoStream,
            (sdk, source) -> sdk.recreateStream((ZerobusProtoStream) source)),
        new RecreateCase(
            "Avro",
            PatAuthNativeTest::closedAvroStream,
            (sdk, source) -> sdk.recreateStream((ZerobusAvroStream) source)),
        new RecreateCase(
            "Arrow",
            PatAuthNativeTest::closedArrowStream,
            (sdk, source) -> sdk.recreateArrowStream((ZerobusArrowStream) source)),
        new RecreateCase(
            "legacy proto",
            PatAuthNativeTest::closedLegacyStream,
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

  @Test
  void emptyTokenReachingTheNativeLayerIsNonRetriable() {
    // The builder rejects an empty token, so bypass it to check the native layer's own guard.
    Throwable cause =
        causeOf(
            sdk.createJsonStreamInternal(
                TABLE,
                null,
                null,
                new PatAuthHeadersProvider(""),
                StreamConfigurationOptions.builder().setRecovery(false).build()));

    assertTrue(cause instanceof NonRetriableException, "expected non-retryable, got: " + cause);
    assertEquals(0, tokens.count(), "PAT authentication must not call the token endpoint");
  }

  @Test
  void nullTokenAtTheNativeBoundaryIsNonRetriable() throws Exception {
    Field handleField = ZerobusSdk.class.getDeclaredField("nativeHandle");
    handleField.setAccessible(true);
    long handle = handleField.getLong(sdk);
    Method createWithPat =
        ZerobusSdk.class.getDeclaredMethod(
            "nativeCreateStreamWithPat",
            long.class,
            String.class,
            byte[].class,
            String.class,
            String.class,
            Object.class,
            int.class);
    createWithPat.setAccessible(true);

    InvocationTargetException ex =
        assertThrows(
            InvocationTargetException.class,
            () ->
                createWithPat.invoke(
                    sdk, handle, TABLE, null, null, null, null, RecordFormat.JSON.code()));

    assertTrue(
        ex.getCause() instanceof NonRetriableException,
        "expected non-retryable, got: " + ex.getCause());
  }

  private static final class CountingSdk extends ZerobusSdk {
    private int openCalls;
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

  private void assertConnectionFailure(Throwable cause) {
    assertTrue(cause instanceof ZerobusException, "unexpected error: " + cause);
    assertFalse(
        cause instanceof NonRetriableException,
        "expected a retryable connection failure after authentication, got: " + cause);
    assertTokenAbsent(cause);
    assertEquals(0, tokens.count(), "PAT authentication must not call the token endpoint");
  }

  private static void assertTokenAbsent(Throwable error) {
    for (Throwable t = error; t != null; t = t.getCause()) {
      assertFalse(String.valueOf(t).contains(TOKEN), "error exposes the token");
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

  private static int refusedPort() throws Exception {
    try (ServerSocket s = new ServerSocket(0)) {
      return s.getLocalPort();
    }
  }
}
