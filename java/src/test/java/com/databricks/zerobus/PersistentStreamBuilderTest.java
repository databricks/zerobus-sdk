package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import java.util.Collections;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * Unit tests for {@link PersistentStreamBuilder}.
 *
 * <p>Most tests verify required-field validation and configuration accumulation without the native
 * library. They exercise the builder up to (but not including) the native call, so a {@code null}
 * SDK reference is sufficient.
 *
 * <p>The routing tests ({@code *RoutesTo*}) verify that {@code build()} and {@code resume()}
 * dispatch to the correct {@code ZerobusSdk.createPersistent*StreamInternal} method with the right
 * table, credentials, options, and stream ID. They use a mocked SDK and are skipped when the native
 * library is unavailable, because mocking {@link ZerobusSdk} loads the native library.
 */
public class PersistentStreamBuilderTest {

  private static PersistentStreamBuilder builder() {
    return new PersistentStreamBuilder(null);
  }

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
    PersistentStreamBuilder b = builder().oauth("client-id", "client-secret");
    IllegalStateException ex = assertThrows(IllegalStateException.class, b::validateRequired);
    assertTrue(ex.getMessage().contains("table name is required"));
  }

  @Test
  void validateRequiredThrowsWithoutAuth() {
    PersistentStreamBuilder b = builder().table("cat.sch.tbl");
    IllegalStateException ex = assertThrows(IllegalStateException.class, b::validateRequired);
    assertEquals("authentication is required: call oauth() or headersProvider()", ex.getMessage());
  }

  @Test
  void validateRequiredPassesWithTableAndOauthOrHeadersProvider() {
    assertDoesNotThrow(
        () -> builder().table("cat.sch.tbl").oauth("id", "secret").validateRequired());
    assertDoesNotThrow(
        () ->
            builder()
                .table("cat.sch.tbl")
                .headersProvider(Collections::emptyMap)
                .validateRequired());
  }

  @Test
  void buildAndResumeValidateBeforeReachingTheSdk() {
    // The SDK is null, so reaching it would throw NullPointerException instead.
    assertThrows(IllegalStateException.class, () -> builder().table("cat.sch.tbl").json().build());
    assertThrows(
        IllegalStateException.class, () -> builder().oauth("id", "secret").json().resume("sid"));
    assertThrows(
        IllegalStateException.class,
        () -> builder().compiledProto(DescriptorProto.getDefaultInstance()).build());
  }

  @Test
  void resumeRejectsNullAndBlankStreamId() {
    PersistentStreamBuilder.PersistentJsonStreamBuilder json =
        builder().table("cat.sch.tbl").oauth("id", "secret").json();
    assertThrows(NullPointerException.class, () -> json.resume(null));
    assertThrows(IllegalArgumentException.class, () -> json.resume("  "));

    PersistentStreamBuilder.PersistentProtoStreamBuilder proto =
        builder()
            .table("cat.sch.tbl")
            .oauth("id", "secret")
            .compiledProto(DescriptorProto.getDefaultInstance());
    assertThrows(NullPointerException.class, () -> proto.resume(null));
    assertThrows(IllegalArgumentException.class, () -> proto.resume(""));
  }

  @Test
  void settersApplyStreamBuilderValidation() {
    assertThrows(NullPointerException.class, () -> builder().table(null));
    assertThrows(IllegalArgumentException.class, () -> builder().table(" "));
    assertThrows(IllegalArgumentException.class, () -> builder().oauth("", "secret"));
    assertThrows(NullPointerException.class, () -> builder().headersProvider(null));
    assertThrows(NullPointerException.class, () -> builder().compiledProto(null));
    assertThrows(NullPointerException.class, () -> builder().ackCallback(null));
    assertThrows(IllegalArgumentException.class, () -> builder().maxInflightRecords(0));
    assertThrows(IllegalArgumentException.class, () -> builder().recoveryTimeoutMs(0));
    assertThrows(IllegalArgumentException.class, () -> builder().serverLackOfAckTimeoutMs(0));
    assertThrows(IllegalArgumentException.class, () -> builder().flushTimeoutMs(0));
    assertThrows(IllegalArgumentException.class, () -> builder().recoveryBackoffMs(-1));
    assertThrows(IllegalArgumentException.class, () -> builder().recoveryRetries(-1));
    assertDoesNotThrow(() -> builder().recoveryBackoffMs(0).recoveryRetries(0));
  }

  // ==================== Options ====================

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
    assertFalse(options.getNewAckCallback().isPresent());
  }

  @Test
  void streamOptionsReflectSetters() {
    AckCallback callback =
        new AckCallback() {
          @Override
          public void onAck(long offsetId) {}

          @Override
          public void onError(long offsetId, String errorMessage) {}
        };
    StreamConfigurationOptions options =
        builder()
            .maxInflightRecords(123)
            .recovery(false)
            .recoveryTimeoutMs(11)
            .recoveryBackoffMs(22)
            .recoveryRetries(7)
            .serverLackOfAckTimeoutMs(33)
            .flushTimeoutMs(44)
            .ackCallback(callback)
            .toStreamOptions();

    assertEquals(123, options.maxInflightRecords());
    assertFalse(options.recovery());
    assertEquals(11, options.recoveryTimeoutMs());
    assertEquals(22, options.recoveryBackoffMs());
    assertEquals(7, options.recoveryRetries());
    assertEquals(33, options.serverLackOfAckTimeoutMs());
    assertEquals(44, options.flushTimeoutMs());
    assertSame(callback, options.getNewAckCallback().get());
  }

  // ==================== Offset ID seed ====================

  @Test
  void offsetIdSeedAcceptsTheRangeEndpoints() {
    assertDoesNotThrow(() -> builder().offsetIdSeed(0));
    assertDoesNotThrow(() -> builder().offsetIdSeed(1L << 62));
  }

  @Test
  void offsetIdSeedRejectsValuesOutsideTheRange() {
    IllegalArgumentException ex =
        assertThrows(IllegalArgumentException.class, () -> builder().offsetIdSeed(-1));
    assertEquals("offsetIdSeed must be from 0 to 2^62, got -1", ex.getMessage());
    assertThrows(IllegalArgumentException.class, () -> builder().offsetIdSeed(Long.MIN_VALUE));
    assertThrows(IllegalArgumentException.class, () -> builder().offsetIdSeed((1L << 62) + 1));
    assertThrows(IllegalArgumentException.class, () -> builder().offsetIdSeed(Long.MAX_VALUE));
  }

  @Test
  void resumeRejectsAnOffsetIdSeedEvenZeroBeforeTheSdk() {
    // The SDK is null, so reaching it would throw NullPointerException instead.
    PersistentStreamBuilder.PersistentJsonStreamBuilder json =
        builder().table("cat.sch.tbl").oauth("id", "secret").offsetIdSeed(0).json();
    IllegalStateException jsonEx =
        assertThrows(IllegalStateException.class, () -> json.resume("sid"));
    assertTrue(jsonEx.getMessage().contains("applies only to build()"));

    PersistentStreamBuilder.PersistentProtoStreamBuilder proto =
        builder()
            .table("cat.sch.tbl")
            .oauth("id", "secret")
            .offsetIdSeed(7)
            .compiledProto(DescriptorProto.getDefaultInstance());
    assertThrows(IllegalStateException.class, () -> proto.resume("sid"));
  }

  @Test
  void createRetriesIsUnsetByDefaultAndDistinctFromZero() {
    assertFalse(builder().toStreamOptions().createRetries().isPresent());
    assertEquals(OptionalInt.of(0), builder().createRetries(0).toStreamOptions().createRetries());
    assertEquals(OptionalInt.of(3), builder().createRetries(3).toStreamOptions().createRetries());
  }

  @Test
  void createRetriesRejectsNegativeButAllowsZero() {
    IllegalArgumentException ex =
        assertThrows(IllegalArgumentException.class, () -> builder().createRetries(-1));
    assertEquals("createRetries must not be negative, got: -1", ex.getMessage());
    assertDoesNotThrow(() -> builder().createRetries(0));
  }

  // ==================== Routing ====================

  @Test
  void jsonBuildRoutesToCreatePersistentJsonStreamInternal() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);

    new PersistentStreamBuilder(sdk)
        .table("cat.sch.json")
        .oauth("json-id", "json-secret")
        .maxInflightRecords(4242)
        .json()
        .build();

    ArgumentCaptor<StreamConfigurationOptions> opts =
        ArgumentCaptor.forClass(StreamConfigurationOptions.class);
    verify(sdk)
        .createPersistentJsonStreamInternal(
            eq("cat.sch.json"),
            eq("json-id"),
            eq("json-secret"),
            eq(null),
            opts.capture(),
            eq(null),
            eq(null));
    assertEquals(4242, opts.getValue().maxInflightRecords());
    verifyNoMoreInteractions(sdk);
  }

  @Test
  void jsonResumeRoutesTheStreamIdWithTheLastAuthSetter() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    HeadersProvider provider = () -> Collections.singletonMap("authorization", "Bearer token");

    new PersistentStreamBuilder(sdk)
        .table("cat.sch.json")
        .oauth("json-id", "json-secret")
        .headersProvider(provider)
        .json()
        .resume("stream-42");

    verify(sdk)
        .createPersistentJsonStreamInternal(
            eq("cat.sch.json"),
            eq(null),
            eq(null),
            eq(provider),
            any(StreamConfigurationOptions.class),
            eq(null),
            eq("stream-42"));
    verifyNoMoreInteractions(sdk);
  }

  @Test
  void protoBuildAndResumeRouteToCreatePersistentProtoStreamInternal() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);
    DescriptorProto descriptor = DescriptorProto.newBuilder().setName("Msg").build();

    PersistentStreamBuilder.PersistentProtoStreamBuilder proto =
        new PersistentStreamBuilder(sdk)
            .table("cat.sch.proto")
            .oauth("proto-id", "proto-secret")
            .recovery(false)
            .compiledProto(descriptor);
    proto.build();
    proto.resume("stream-7");

    ArgumentCaptor<StreamConfigurationOptions> opts =
        ArgumentCaptor.forClass(StreamConfigurationOptions.class);
    verify(sdk)
        .createPersistentProtoStreamInternal(
            eq("cat.sch.proto"),
            eq(descriptor),
            eq("proto-id"),
            eq("proto-secret"),
            eq(null),
            opts.capture(),
            eq(null),
            eq(null));
    verify(sdk)
        .createPersistentProtoStreamInternal(
            eq("cat.sch.proto"),
            eq(descriptor),
            eq("proto-id"),
            eq("proto-secret"),
            eq(null),
            any(StreamConfigurationOptions.class),
            eq(null),
            eq("stream-7"));
    assertFalse(opts.getValue().recovery());
    verifyNoMoreInteractions(sdk);
  }

  @Test
  void seededBuildRoutesTheSeedToTheSdk() {
    assumeNativeLibrary();
    ZerobusSdk sdk = mock(ZerobusSdk.class);

    // A seed of 0 is an explicit value, so it must reach the SDK as 0, not as null.
    new PersistentStreamBuilder(sdk)
        .table("cat.sch.json")
        .oauth("json-id", "json-secret")
        .offsetIdSeed(0)
        .json()
        .build();

    verify(sdk)
        .createPersistentJsonStreamInternal(
            eq("cat.sch.json"),
            eq("json-id"),
            eq("json-secret"),
            eq(null),
            any(StreamConfigurationOptions.class),
            eq(0L),
            eq(null));

    DescriptorProto descriptor = DescriptorProto.newBuilder().setName("Msg").build();
    new PersistentStreamBuilder(sdk)
        .table("cat.sch.proto")
        .oauth("proto-id", "proto-secret")
        .offsetIdSeed(7)
        .compiledProto(descriptor)
        .build();

    verify(sdk)
        .createPersistentProtoStreamInternal(
            eq("cat.sch.proto"),
            eq(descriptor),
            eq("proto-id"),
            eq("proto-secret"),
            eq(null),
            any(StreamConfigurationOptions.class),
            eq(7L),
            eq(null));
    verifyNoMoreInteractions(sdk);
  }
}
