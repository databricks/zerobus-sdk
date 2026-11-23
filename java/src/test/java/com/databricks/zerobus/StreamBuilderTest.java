package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.AdditionalMatchers.aryEq;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import java.util.Collections;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * Unit tests for {@link StreamBuilder}.
 *
 * <p>Most tests verify required-field validation and configuration accumulation without requiring
 * the native library. They exercise the builder up to (but not including) {@code build()}, which is
 * the only operation that touches native code, so a {@code null} SDK reference is sufficient.
 *
 * <p>The routing tests ({@code *RoutesTo*}) additionally verify that each terminal {@code build()}
 * dispatches to the correct {@code ZerobusSdk.create*StreamInternal} method with the right table,
 * credentials, and options. They use a mocked SDK and are skipped when the native library is
 * unavailable, because instantiating (or mocking) {@link ZerobusSdk} triggers its static
 * initializer, which loads the native library.
 */
public class StreamBuilderTest {

  private static final String TEST_PAT = "dapi-builder-test-secret";

  private static StreamBuilder builder() {
    return new StreamBuilder(null);
  }

  /**
   * Skips a test unless the native library is loadable. Mocking {@link ZerobusSdk} initializes the
   * class, which calls {@code NativeLoader.ensureLoaded()} in its static block.
   */
  private static void assumeNativeLibrary() {
    boolean available;
    try {
      NativeLoader.ensureLoaded();
      available = true;
    } catch (UnsatisfiedLinkError | ExceptionInInitializerError e) {
      available = false;
    }
    assumeTrue(available, "Native library required to mock ZerobusSdk");
  }

  // ==================== Validation ====================

  @Test
  void validateRequiredThrowsWithoutTable() {
    StreamBuilder b = builder().oauth("client-id", "client-secret");
    IllegalStateException ex = assertThrows(IllegalStateException.class, b::validateRequired);
    assertTrue(ex.getMessage().contains("table name is required"));
  }

  @Test
  void validateRequiredThrowsWithoutAuth() {
    StreamBuilder b = builder().table("catalog.schema.table");
    IllegalStateException ex = assertThrows(IllegalStateException.class, b::validateRequired);
    assertTrue(ex.getMessage().contains("authentication is required"));
  }

  @Test
  void validateRequiredPassesWithTableAndOauth() {
    StreamBuilder b = builder().table("catalog.schema.table").oauth("client-id", "client-secret");
    assertDoesNotThrow(b::validateRequired);
  }

  @Test
  void multiplexedBuildRequiresTableAndAuth() {
    IllegalStateException noTable =
        assertThrows(
            IllegalStateException.class,
            () -> builder().oauth("client-id", "client-secret").json().multiplexed(2).build());
    assertTrue(noTable.getMessage().contains("table name is required"));
    IllegalStateException noAuth =
        assertThrows(
            IllegalStateException.class,
            () -> builder().table("catalog.schema.table").json().multiplexed(2).build());
    assertTrue(noAuth.getMessage().contains("authentication is required"));
  }

  @Test
  void tableRejectsNullAndBlankNames() {
    assertThrows(NullPointerException.class, () -> builder().table(null));
    assertThrows(IllegalArgumentException.class, () -> builder().table(""));
    assertThrows(IllegalArgumentException.class, () -> builder().table("   "));
  }

  @Test
  void oauthRejectsNullAndBlankCredentials() {
    assertThrows(NullPointerException.class, () -> builder().oauth(null, "client-secret"));
    assertThrows(NullPointerException.class, () -> builder().oauth("client-id", null));
    assertThrows(IllegalArgumentException.class, () -> builder().oauth("", "client-secret"));
    assertThrows(IllegalArgumentException.class, () -> builder().oauth("client-id", "   "));
  }

  @Test
  void personalAccessTokenReturnsTheBuilder() {
    StreamBuilder b = builder();
    assertSame(b, b.personalAccessToken(TEST_PAT));
  }

  @Test
  void personalAccessTokenRejectsNullAndBlankTokens() {
    assertThrows(NullPointerException.class, () -> builder().personalAccessToken(null));
    assertThrows(IllegalArgumentException.class, () -> builder().personalAccessToken(""));
    assertThrows(IllegalArgumentException.class, () -> builder().personalAccessToken("   "));
  }

  @Test
  void validateRequiredPassesWithTableAndPersonalAccessToken() {
    StreamBuilder b = builder().table("catalog.schema.table").personalAccessToken(TEST_PAT);
    assertDoesNotThrow(b::validateRequired);
  }

  @Test
  void personalAccessTokenCarrierRedactsTheToken() {
    assertFalse(new PatAuthHeadersProvider(TEST_PAT).toString().contains(TEST_PAT));
  }

  @Test
  void personalAccessTokenCarrierIsNeverUsedAsAHeadersProvider() {
    PatAuthHeadersProvider carrier = new PatAuthHeadersProvider(TEST_PAT);
    NonRetriableException e = assertThrows(NonRetriableException.class, carrier::getHeaders);
    assertTrue(e.getMessage().contains("handled by the native SDK"), e.getMessage());
    assertFalse(e.getMessage().contains(TEST_PAT));
  }

  // The message predates personal access tokens and callers may match on it.
  @Test
  void missingAuthenticationMessageIsUnchanged() {
    StreamBuilder b = builder().table("catalog.schema.table");
    IllegalStateException ex = assertThrows(IllegalStateException.class, b::validateRequired);
    assertEquals(
        "authentication is required: call oauth(), headersProvider(), or federatedAuth()",
        ex.getMessage());
  }

  @Test
  void compiledProtoRejectsNullDescriptor() {
    assertThrows(NullPointerException.class, () -> builder().compiledProto(null));
  }

  @Test
  void arrowRejectsNullSchema() {
    assertThrows(NullPointerException.class, () -> builder().arrow(null));
  }

  @Test
  void avroRejectsNullAndBlankSchema() {
    assertThrows(NullPointerException.class, () -> builder().avro(null));
    assertThrows(IllegalArgumentException.class, () -> builder().avro(""));
    assertThrows(IllegalArgumentException.class, () -> builder().avro("   "));
  }

  @Test
  void ackCallbackRejectsNullCallback() {
    assertThrows(NullPointerException.class, () -> builder().ackCallback(null));
  }

  // ==================== Numeric setter validation ====================
  //
  // These values are cast to unsigned Rust integers across JNI, so a negative would silently
  // become a huge positive value. Limits and timeouts must be positive; retry counts and backoff
  // delays must be non-negative; the Arrow streamPausedMaxWaitTimeMs negative is intentional.

  @Test
  void maxInflightRecordsRejectsNonPositive() {
    assertThrows(IllegalArgumentException.class, () -> builder().maxInflightRecords(0));
    assertThrows(IllegalArgumentException.class, () -> builder().maxInflightRecords(-1));
  }

  @Test
  void timeoutSettersRejectNonPositive() {
    assertThrows(IllegalArgumentException.class, () -> builder().recoveryTimeoutMs(0));
    assertThrows(IllegalArgumentException.class, () -> builder().flushTimeoutMs(-5));
    assertThrows(IllegalArgumentException.class, () -> builder().serverLackOfAckTimeoutMs(0));
  }

  @Test
  void retryAndBackoffSettersRejectNegativeButAllowZero() {
    assertThrows(IllegalArgumentException.class, () -> builder().recoveryRetries(-1));
    assertThrows(IllegalArgumentException.class, () -> builder().recoveryBackoffMs(-1));
    // Zero is meaningful: no retries / no backoff delay.
    assertDoesNotThrow(() -> builder().recoveryRetries(0).recoveryBackoffMs(0));
  }

  @Test
  void arrowSettersRejectNonPositiveExceptStreamPausedWait() {
    assertThrows(
        IllegalArgumentException.class, () -> builder().arrow(emptySchema()).maxInflightBatches(0));
    assertThrows(
        IllegalArgumentException.class,
        () -> builder().arrow(emptySchema()).connectionTimeoutMs(-1L));
    // A negative streamPausedMaxWaitTimeMs means "wait the full server-specified duration".
    assertDoesNotThrow(() -> builder().arrow(emptySchema()).streamPausedMaxWaitTimeMs(-1L));
  }

  // ==================== gRPC option accumulation ====================

  @Test
  void streamOptionsDefaultToGrpcDefaults() {
    StreamConfigurationOptions options = builder().toStreamOptions();
    StreamConfigurationOptions defaults = StreamConfigurationOptions.getDefault();

    assertEquals(defaults.maxInflightRecords(), options.maxInflightRecords());
    assertEquals(defaults.recovery(), options.recovery());
    assertEquals(defaults.recoveryTimeoutMs(), options.recoveryTimeoutMs());
    assertEquals(defaults.recoveryBackoffMs(), options.recoveryBackoffMs());
    assertEquals(defaults.recoveryRetries(), options.recoveryRetries());
    assertEquals(defaults.flushTimeoutMs(), options.flushTimeoutMs());
    assertEquals(defaults.serverLackOfAckTimeoutMs(), options.serverLackOfAckTimeoutMs());
  }

  @Test
  void streamOptionsReflectSetters() {
    StreamConfigurationOptions options =
        builder()
            .maxInflightRecords(123)
            .recovery(false)
            .recoveryTimeoutMs(11)
            .recoveryBackoffMs(22)
            .recoveryRetries(7)
            .serverLackOfAckTimeoutMs(33)
            .flushTimeoutMs(44)
            .toStreamOptions();

    assertEquals(123, options.maxInflightRecords());
    assertFalse(options.recovery());
    assertEquals(11, options.recoveryTimeoutMs());
    assertEquals(22, options.recoveryBackoffMs());
    assertEquals(7, options.recoveryRetries());
    assertEquals(33, options.serverLackOfAckTimeoutMs());
    assertEquals(44, options.flushTimeoutMs());
  }

  @Test
  void ackCallbackIsCarriedThrough() {
    AckCallback callback =
        new AckCallback() {
          @Override
          public void onAck(long offsetId) {}

          @Override
          public void onError(long offsetId, String errorMessage) {}
        };
    StreamConfigurationOptions options = builder().ackCallback(callback).toStreamOptions();
    assertTrue(options.getNewAckCallback().isPresent());
    assertSame(callback, options.getNewAckCallback().get());
  }

  // ==================== Arrow option accumulation ====================

  private static Schema emptySchema() {
    return new Schema(Collections.emptyList());
  }

  @Test
  void arrowOptionsPreserveArrowDefaults() {
    // Crucially, unset shared values must fall back to Arrow's own defaults (e.g. 4 recovery
    // retries) rather than the JSON/protobuf defaults (3).
    ArrowStreamConfigurationOptions options = builder().arrow(emptySchema()).buildOptions();
    ArrowStreamConfigurationOptions defaults = ArrowStreamConfigurationOptions.getDefault();

    assertEquals(defaults.maxInflightBatches(), options.maxInflightBatches());
    assertEquals(defaults.recovery(), options.recovery());
    assertEquals(defaults.recoveryTimeoutMs(), options.recoveryTimeoutMs());
    assertEquals(defaults.recoveryBackoffMs(), options.recoveryBackoffMs());
    assertEquals(defaults.recoveryRetries(), options.recoveryRetries());
    assertEquals(defaults.serverLackOfAckTimeoutMs(), options.serverLackOfAckTimeoutMs());
    assertEquals(defaults.flushTimeoutMs(), options.flushTimeoutMs());
    assertEquals(defaults.connectionTimeoutMs(), options.connectionTimeoutMs());
    assertEquals(defaults.ipcCompression(), options.ipcCompression());
    assertEquals(defaults.streamPausedMaxWaitTimeMs(), options.streamPausedMaxWaitTimeMs());
  }

  @Test
  void arrowOptionsDefaultToZstdCompression() {
    assertEquals(
        IPCCompressionType.ZSTD, builder().arrow(emptySchema()).buildOptions().ipcCompression());
    assertEquals(
        IPCCompressionType.ZSTD,
        ArrowStreamConfigurationOptions.builder().setIpcCompression(null).build().ipcCompression());
    assertEquals(
        IPCCompressionType.NONE,
        builder()
            .arrow(emptySchema())
            .ipcCompression(IPCCompressionType.NONE)
            .buildOptions()
            .ipcCompression());
  }

  @Test
  void arrowOptionsApplySharedAndArrowSpecificSetters() {
    ArrowStreamConfigurationOptions options =
        builder()
            .recovery(false)
            .recoveryRetries(9)
            .flushTimeoutMs(55)
            .arrow(emptySchema())
            .maxInflightBatches(7)
            .connectionTimeoutMs(12345L)
            .ipcCompression(IPCCompressionType.LZ4_FRAME)
            .streamPausedMaxWaitTimeMs(678L)
            .buildOptions();

    // Shared values set on the base builder.
    assertFalse(options.recovery());
    assertEquals(9, options.recoveryRetries());
    assertEquals(55, options.flushTimeoutMs());

    // Arrow-specific values.
    assertEquals(7, options.maxInflightBatches());
    assertEquals(12345L, options.connectionTimeoutMs());
    assertEquals(IPCCompressionType.LZ4_FRAME, options.ipcCompression());
    assertEquals(678L, options.streamPausedMaxWaitTimeMs());
  }

  @Test
  void maxInflightRecordsDoesNotAffectArrowOptions() {
    // maxInflightRecords is a gRPC-only knob; Arrow uses maxInflightBatches.
    ArrowStreamConfigurationOptions options =
        builder().maxInflightRecords(42).arrow(emptySchema()).buildOptions();
    assertEquals(
        ArrowStreamConfigurationOptions.getDefault().maxInflightBatches(),
        options.maxInflightBatches());
  }

  // ==================== Terminal build() routing ====================
  //
  // Verify that each sub-builder's build() dispatches to the matching create*StreamInternal method
  // with the configured table, credentials, and options — and never to the other two.

  @Test
  void jsonBuildRoutesToCreateJsonStreamInternal() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    HeadersProvider provider = () -> Collections.singletonMap("authorization", "Bearer token");

    new StreamBuilder(sdk)
        .table("cat.sch.json")
        .headersProvider(provider)
        .oauth("json-id", "json-secret")
        .maxInflightRecords(4242)
        .json()
        .build();

    ArgumentCaptor<StreamConfigurationOptions> opts =
        ArgumentCaptor.forClass(StreamConfigurationOptions.class);
    verify(sdk)
        .createJsonStreamInternal(
            eq("cat.sch.json"), eq("json-id"), eq("json-secret"), eq(null), opts.capture());
    assertEquals(4242, opts.getValue().maxInflightRecords());
    verifyNoMoreInteractions(sdk);
  }

  @Test
  void federatedJsonBuildRoutesTokenThroughHeadersProviderSlot() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    FederatedToken token = FederatedToken.workloadIdentity(() -> "idp-token", "sp-client-id");

    new StreamBuilder(sdk)
        .table("cat.sch.fed")
        .oauth("json-id", "json-secret")
        .federatedAuth(token)
        .json()
        .build();

    ArgumentCaptor<HeadersProvider> provider = ArgumentCaptor.forClass(HeadersProvider.class);
    verify(sdk)
        .createJsonStreamInternal(eq("cat.sch.fed"), eq(null), eq(null), provider.capture(), any());
    assertTrue(provider.getValue() instanceof FederatedAuthHeadersProvider);
    assertSame(token, ((FederatedAuthHeadersProvider) provider.getValue()).token());
    verifyNoMoreInteractions(sdk);
  }

  @Test
  void laterAuthCallDropsTheFederatedToken() {
    assumeNativeLibrary();
    FederatedToken token = FederatedToken.accountLevel(() -> "idp-token");

    ZerobusSdk oauthSdk = mock(ZerobusSdk.class);
    new StreamBuilder(oauthSdk)
        .table("cat.sch.fed")
        .federatedAuth(token)
        .oauth("json-id", "json-secret")
        .json()
        .build();
    verify(oauthSdk)
        .createJsonStreamInternal(
            eq("cat.sch.fed"), eq("json-id"), eq("json-secret"), eq(null), any());

    ZerobusSdk headersSdk = mock(ZerobusSdk.class);
    HeadersProvider custom = java.util.Collections::emptyMap;
    new StreamBuilder(headersSdk)
        .table("cat.sch.fed")
        .federatedAuth(token)
        .headersProvider(custom)
        .json()
        .build();
    verify(headersSdk)
        .createJsonStreamInternal(eq("cat.sch.fed"), eq(null), eq(null), eq(custom), any());
  }

  @Test
  void personalAccessTokenJsonBuildRoutesTokenThroughHeadersProviderSlot() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);

    new StreamBuilder(sdk)
        .table("cat.sch.pat")
        .oauth("json-id", "json-secret")
        .personalAccessToken(TEST_PAT)
        .json()
        .build();

    ArgumentCaptor<HeadersProvider> provider = ArgumentCaptor.forClass(HeadersProvider.class);
    verify(sdk)
        .createJsonStreamInternal(eq("cat.sch.pat"), eq(null), eq(null), provider.capture(), any());
    assertPatCarrier(provider.getValue());
    verifyNoMoreInteractions(sdk);
  }

  @Test
  void personalAccessTokenProtoAndAvroBuildsRouteTokenThroughHeadersProviderSlot() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    DescriptorProto descriptor = DescriptorProto.newBuilder().setName("Rec").build();
    String schemaJson = "{\"type\":\"record\",\"name\":\"R\",\"fields\":[]}";

    new StreamBuilder(sdk)
        .table("cat.sch.pat")
        .personalAccessToken(TEST_PAT)
        .compiledProto(descriptor)
        .build();
    new StreamBuilder(sdk)
        .table("cat.sch.pat")
        .personalAccessToken(TEST_PAT)
        .avro(schemaJson)
        .build();

    ArgumentCaptor<HeadersProvider> protoProvider = ArgumentCaptor.forClass(HeadersProvider.class);
    verify(sdk)
        .createProtoStreamInternal(
            eq("cat.sch.pat"), eq(descriptor), eq(null), eq(null), protoProvider.capture(), any());
    assertPatCarrier(protoProvider.getValue());
    ArgumentCaptor<HeadersProvider> avroProvider = ArgumentCaptor.forClass(HeadersProvider.class);
    verify(sdk)
        .createAvroStreamInternal(
            eq("cat.sch.pat"), eq(schemaJson), eq(null), eq(null), avroProvider.capture(), any());
    assertPatCarrier(avroProvider.getValue());
    verifyNoMoreInteractions(sdk);
  }

  @Test
  void personalAccessTokenReplacesEarlierAuth() {
    assumeNativeLibrary();
    HeadersProvider custom = Collections::emptyMap;
    FederatedToken federated = FederatedToken.accountLevel(() -> "idp-token");

    ZerobusSdk afterHeaders = mock(ZerobusSdk.class);
    new StreamBuilder(afterHeaders)
        .table("cat.sch.pat")
        .headersProvider(custom)
        .personalAccessToken(TEST_PAT)
        .json()
        .build();
    ArgumentCaptor<HeadersProvider> headersCaptor = ArgumentCaptor.forClass(HeadersProvider.class);
    verify(afterHeaders)
        .createJsonStreamInternal(
            eq("cat.sch.pat"), eq(null), eq(null), headersCaptor.capture(), any());
    assertPatCarrier(headersCaptor.getValue());

    ZerobusSdk afterFederated = mock(ZerobusSdk.class);
    new StreamBuilder(afterFederated)
        .table("cat.sch.pat")
        .federatedAuth(federated)
        .personalAccessToken(TEST_PAT)
        .json()
        .build();
    ArgumentCaptor<HeadersProvider> federatedCaptor =
        ArgumentCaptor.forClass(HeadersProvider.class);
    verify(afterFederated)
        .createJsonStreamInternal(
            eq("cat.sch.pat"), eq(null), eq(null), federatedCaptor.capture(), any());
    assertPatCarrier(federatedCaptor.getValue());
  }

  @Test
  void laterAuthCallDropsThePersonalAccessToken() {
    assumeNativeLibrary();
    HeadersProvider custom = Collections::emptyMap;
    FederatedToken federated = FederatedToken.accountLevel(() -> "idp-token");

    ZerobusSdk oauthSdk = mock(ZerobusSdk.class);
    new StreamBuilder(oauthSdk)
        .table("cat.sch.pat")
        .personalAccessToken(TEST_PAT)
        .oauth("json-id", "json-secret")
        .json()
        .build();
    verify(oauthSdk)
        .createJsonStreamInternal(
            eq("cat.sch.pat"), eq("json-id"), eq("json-secret"), eq(null), any());

    ZerobusSdk headersSdk = mock(ZerobusSdk.class);
    new StreamBuilder(headersSdk)
        .table("cat.sch.pat")
        .personalAccessToken(TEST_PAT)
        .headersProvider(custom)
        .json()
        .build();
    verify(headersSdk)
        .createJsonStreamInternal(eq("cat.sch.pat"), eq(null), eq(null), eq(custom), any());

    ZerobusSdk federatedSdk = mock(ZerobusSdk.class);
    new StreamBuilder(federatedSdk)
        .table("cat.sch.pat")
        .personalAccessToken(TEST_PAT)
        .federatedAuth(federated)
        .json()
        .build();
    ArgumentCaptor<HeadersProvider> provider = ArgumentCaptor.forClass(HeadersProvider.class);
    verify(federatedSdk)
        .createJsonStreamInternal(eq("cat.sch.pat"), eq(null), eq(null), provider.capture(), any());
    assertTrue(provider.getValue() instanceof FederatedAuthHeadersProvider);
    assertSame(federated, ((FederatedAuthHeadersProvider) provider.getValue()).token());
  }

  private static void assertPatCarrier(HeadersProvider provider) {
    assertTrue(provider instanceof PatAuthHeadersProvider, "unexpected provider: " + provider);
    assertEquals(TEST_PAT, ((PatAuthHeadersProvider) provider).token());
  }

  @Test
  void avroBuildRoutesToCreateAvroStreamInternal() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    String schemaJson = "{\"type\":\"record\",\"name\":\"R\",\"fields\":[]}";

    new StreamBuilder(sdk)
        .table("cat.sch.avro")
        .oauth("avro-id", "avro-secret")
        .maxInflightRecords(777)
        .avro(schemaJson)
        .build();

    ArgumentCaptor<StreamConfigurationOptions> opts =
        ArgumentCaptor.forClass(StreamConfigurationOptions.class);
    verify(sdk)
        .createAvroStreamInternal(
            eq("cat.sch.avro"),
            eq(schemaJson),
            eq("avro-id"),
            eq("avro-secret"),
            eq(null),
            opts.capture());
    assertEquals(777, opts.getValue().maxInflightRecords());
    verifyNoMoreInteractions(sdk);
  }

  @Test
  void headersProviderRoutesToCreateJsonStreamInternal() throws Exception {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    HeadersProvider provider = () -> Collections.singletonMap("authorization", "Bearer token");

    StreamBuilder builder =
        new StreamBuilder(sdk)
            .table("cat.sch.json")
            .oauth("unused-id", "unused-secret")
            .headersProvider(provider);
    assertDoesNotThrow(builder::validateRequired);
    builder.json().build();

    verify(sdk)
        .createJsonStreamInternal(eq("cat.sch.json"), eq(null), eq(null), eq(provider), any());
  }

  @Test
  void compiledProtoBuildRoutesToCreateProtoStreamInternal() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    DescriptorProto descriptor = DescriptorProto.newBuilder().setName("Rec").build();

    new StreamBuilder(sdk)
        .table("cat.sch.proto")
        .oauth("proto-id", "proto-secret")
        .recoveryRetries(9)
        .compiledProto(descriptor)
        .build();

    ArgumentCaptor<StreamConfigurationOptions> opts =
        ArgumentCaptor.forClass(StreamConfigurationOptions.class);
    verify(sdk)
        .createProtoStreamInternal(
            eq("cat.sch.proto"),
            eq(descriptor),
            eq("proto-id"),
            eq("proto-secret"),
            eq(null),
            opts.capture());
    assertEquals(9, opts.getValue().recoveryRetries());
    verify(sdk, never()).createJsonStreamInternal(any(), any(), any(), any(), any());
    verify(sdk, never()).createArrowStreamInternal(any(), any(), any(), any(), any(), any());
  }

  @Test
  void arrowBuildRejectsAckCallback() {
    AckCallback callback =
        new AckCallback() {
          @Override
          public void onAck(long offsetId) {}

          @Override
          public void onError(long offsetId, String errorMessage) {}
        };

    StreamBuilder.ArrowStreamBuilder arrowBuilder =
        builder()
            .table("catalog.schema.table")
            .oauth("client-id", "client-secret")
            .ackCallback(callback)
            .arrow(emptySchema());

    IllegalStateException ex = assertThrows(IllegalStateException.class, arrowBuilder::build);
    assertEquals("ackCallback is not supported for Arrow Flight streams", ex.getMessage());
  }

  @Test
  void arrowBuildRejectsPersonalAccessTokenBeforeAnyNativeCall() {
    // The null SDK proves build() throws before it reaches native code.
    StreamBuilder.ArrowStreamBuilder arrowBuilder =
        builder().table("catalog.schema.table").personalAccessToken(TEST_PAT).arrow(emptySchema());

    IllegalStateException ex = assertThrows(IllegalStateException.class, arrowBuilder::build);
    assertTrue(ex.getMessage().contains("Arrow Flight"), ex.getMessage());
    assertFalse(ex.getMessage().contains(TEST_PAT));
  }

  @Test
  void arrowBuildAcceptsAuthSetAfterAPersonalAccessToken() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    Schema schema = emptySchema();

    new StreamBuilder(sdk)
        .table("cat.sch.arrow")
        .personalAccessToken(TEST_PAT)
        .oauth("arrow-id", "arrow-secret")
        .arrow(schema)
        .build();

    verify(sdk)
        .createArrowStreamInternal(
            eq("cat.sch.arrow"), eq(schema), eq("arrow-id"), eq("arrow-secret"), eq(null), any());
  }

  @Test
  void arrowBuildRoutesToCreateArrowStreamInternal() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    Schema schema = emptySchema();

    new StreamBuilder(sdk)
        .table("cat.sch.arrow")
        .oauth("arrow-id", "arrow-secret")
        .recovery(false)
        .arrow(schema)
        .maxInflightBatches(11)
        .build();

    ArgumentCaptor<ArrowStreamConfigurationOptions> opts =
        ArgumentCaptor.forClass(ArrowStreamConfigurationOptions.class);
    verify(sdk)
        .createArrowStreamInternal(
            eq("cat.sch.arrow"),
            eq(schema),
            eq("arrow-id"),
            eq("arrow-secret"),
            eq(null),
            opts.capture());
    assertEquals(11, opts.getValue().maxInflightBatches());
    assertFalse(opts.getValue().recovery());
    verify(sdk, never()).createJsonStreamInternal(any(), any(), any(), any(), any());
    verify(sdk, never()).createProtoStreamInternal(any(), any(), any(), any(), any(), any());
  }

  // ==================== Multiplexed streams ====================

  private static AckCallback noopCallback() {
    return new AckCallback() {
      @Override
      public void onAck(long offsetId) {}

      @Override
      public void onError(long offsetId, String errorMessage) {}
    };
  }

  private static MultiplexedAckCallback noopMuxCallback() {
    return new MultiplexedAckCallback() {
      @Override
      public void onAck(long messageId) {}

      @Override
      public void onError(long messageId, String errorMessage) {}
    };
  }

  @Test
  void multiplexedRejectsOutOfRangeStreamCount() {
    String schemaJson = "{\"type\":\"record\",\"name\":\"R\",\"fields\":[]}";
    DescriptorProto descriptor = DescriptorProto.newBuilder().setName("Rec").build();

    for (int count : new int[] {0, -1, 65}) {
      assertThrows(IllegalArgumentException.class, () -> builder().json().multiplexed(count));
      assertThrows(
          IllegalArgumentException.class,
          () -> builder().compiledProto(descriptor).multiplexed(count));
      assertThrows(
          IllegalArgumentException.class, () -> builder().avro(schemaJson).multiplexed(count));
    }
    assertDoesNotThrow(() -> builder().json().multiplexed(1));
    assertDoesNotThrow(() -> builder().json().multiplexed(64));
  }

  @Test
  void multiplexedBuildChecksInflightBudgetAgainstStreamCount() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);

    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new StreamBuilder(sdk)
                    .table("cat.sch.tbl")
                    .oauth("id", "secret")
                    .maxInflightRecords(3)
                    .json()
                    .multiplexed(4)
                    .build());
    assertTrue(ex.getMessage().contains("maxInflightRecords"), ex.getMessage());
    verifyNoInteractions(sdk);

    new StreamBuilder(sdk)
        .table("cat.sch.tbl")
        .oauth("id", "secret")
        .maxInflightRecords(4)
        .json()
        .multiplexed(4)
        .build();
    verify(sdk)
        .createMultiplexedStreamInternal(
            any(), any(), any(), any(), any(), any(), any(), any(), any(), eq(4), any());
    verifyNoMoreInteractions(sdk);
  }

  @Test
  void multiplexedBuildRejectsOrdinaryAckCallback() {
    StreamBuilder.MultiplexedStreamBuilder<ZerobusMultiplexedJsonStream> mux =
        builder()
            .table("catalog.schema.table")
            .oauth("client-id", "client-secret")
            .ackCallback(noopCallback())
            .json()
            .multiplexed(2);

    IllegalStateException ex = assertThrows(IllegalStateException.class, mux::build);
    assertTrue(ex.getMessage().contains("multiplexed(n).ackCallback()"));
  }

  @Test
  void multiplexedBuildRoutesToCreateMultiplexedStreamInternal() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    DescriptorProto descriptor = DescriptorProto.newBuilder().setName("Rec").build();
    MultiplexedAckCallback callback = noopMuxCallback();
    HeadersProvider provider = () -> Collections.singletonMap("authorization", "Bearer token");
    String schemaJson = "{\"type\":\"record\",\"name\":\"R\",\"fields\":[]}";

    new StreamBuilder(sdk)
        .table("cat.sch.proto")
        .oauth("proto-id", "proto-secret")
        .maxInflightRecords(800)
        .compiledProto(descriptor)
        .multiplexed(8)
        .ackCallback(callback)
        .build();
    new StreamBuilder(sdk)
        .table("cat.sch.json")
        .headersProvider(provider)
        .json()
        .multiplexed(3)
        .build();
    new StreamBuilder(sdk)
        .table("cat.sch.avro")
        .oauth("avro-id", "avro-secret")
        .avro(schemaJson)
        .multiplexed(2)
        .build();

    ArgumentCaptor<StreamConfigurationOptions> opts =
        ArgumentCaptor.forClass(StreamConfigurationOptions.class);
    verify(sdk)
        .createMultiplexedStreamInternal(
            eq("cat.sch.proto"),
            eq(RecordFormat.PROTO),
            aryEq(descriptor.toByteArray()),
            eq(null),
            eq("proto-id"),
            eq("proto-secret"),
            eq(null),
            opts.capture(),
            eq(callback),
            eq(8),
            any());
    assertEquals(800, opts.getValue().maxInflightRecords());
    verify(sdk)
        .createMultiplexedStreamInternal(
            eq("cat.sch.json"),
            eq(RecordFormat.JSON),
            eq(null),
            eq(null),
            eq(null),
            eq(null),
            eq(provider),
            any(),
            eq(null),
            eq(3),
            any());
    verify(sdk)
        .createMultiplexedStreamInternal(
            eq("cat.sch.avro"),
            eq(RecordFormat.AVRO),
            eq(null),
            eq(schemaJson),
            eq("avro-id"),
            eq("avro-secret"),
            eq(null),
            any(),
            eq(null),
            eq(2),
            any());
    verifyNoMoreInteractions(sdk);
  }

  @Test
  void federatedMultiplexedBuildRoutesTokenThroughHeadersProviderSlot() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    FederatedToken token = FederatedToken.accountLevel(() -> "idp-token");

    new StreamBuilder(sdk).table("cat.sch.fed").federatedAuth(token).json().multiplexed(2).build();

    ArgumentCaptor<HeadersProvider> provider = ArgumentCaptor.forClass(HeadersProvider.class);
    verify(sdk)
        .createMultiplexedStreamInternal(
            eq("cat.sch.fed"),
            eq(RecordFormat.JSON),
            eq(null),
            eq(null),
            eq(null),
            eq(null),
            provider.capture(),
            any(),
            eq(null),
            eq(2),
            any());
    assertTrue(provider.getValue() instanceof FederatedAuthHeadersProvider);
    assertSame(token, ((FederatedAuthHeadersProvider) provider.getValue()).token());
    verifyNoMoreInteractions(sdk);
  }
}
