package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Runs a proto stream against the in-process mock server through the native library. */
class NativeStreamStatsTest {

  private static final String TABLE = "test_catalog.test_schema.stats_table";

  @Test
  void protoStreamStatsFollowIngestFlushAndCloseThroughNativeLayer() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    String endpoint = NativeTestHelper.nativeTestStartStatsMockServer();
    NativeTestHelper.nativeTestInjectStatsScript(TABLE);

    DescriptorProto descriptor =
        DescriptorProto.newBuilder()
            .setName("StatsRow")
            .addField(
                FieldDescriptorProto.newBuilder()
                    .setName("id")
                    .setNumber(1)
                    .setType(FieldDescriptorProto.Type.TYPE_INT64)
                    .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL))
            .build();

    try (ZerobusSdk sdk = new ZerobusSdk(endpoint, "https://mock-uc.invalid")) {
      ZerobusProtoStream stream =
          sdk.streamBuilder()
              .table(TABLE)
              .headersProvider(staticHeaders())
              .compiledProto(descriptor)
              .build()
              .get(30, TimeUnit.SECONDS);

      assertEquals(0, stream.getStats().getRecordsInFlight());

      // The mock withholds its acknowledgment for 500 ms, so the records stay in flight.
      for (int i = 0; i < 3; i++) {
        stream.ingestRecordOffset(new byte[] {0x08, (byte) i});
      }
      StreamStats pending = stream.getStats();
      assertEquals(3, pending.getRecordsInFlight());
      assertFalse(pending.getLastAckedOffset().isPresent());

      stream.flush();
      StreamStats acked = stream.getStats();
      assertEquals(0, acked.getRecordsInFlight());
      assertEquals(OptionalLong.of(2), acked.getLastAckedOffset());
      assertEquals(0, acked.getReconnects());
      assertFalse(acked.getLastError().isPresent());

      stream.close();
      assertEquals(acked, stream.getStats());
      assertTrue(stream.isClosed());
      // A second close must not destroy the native handle again.
      stream.close();
      assertEquals(acked, stream.getStats());
    }
  }

  @Test
  void lastErrorCarriesStatusCodeAndRetryDelayFromServerStatus() throws Exception {
    // ResourceExhausted (8) with a 2.5 s RetryInfo delay.
    StreamStats.LastError error = failFirstRecord("stats_table_retry_info", 8, 2500);
    assertEquals(OptionalInt.of(8), error.getGrpcStatusCode());
    assertEquals(Optional.of(Duration.ofMillis(2500)), error.getRetryDelay());
  }

  @Test
  void lastErrorHasStatusCodeButNoDelayWithoutRetryInfo() throws Exception {
    // Unavailable (14) without a RetryInfo detail.
    StreamStats.LastError error = failFirstRecord("stats_table_no_retry_info", 14, -1);
    assertEquals(OptionalInt.of(14), error.getGrpcStatusCode());
    assertFalse(error.getRetryDelay().isPresent());
  }

  /** Opens a stream with recovery off, scripts a server failure, and returns the last error. */
  private static StreamStats.LastError failFirstRecord(String tableSuffix, int code, long delayMs)
      throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    String table = "test_catalog.test_schema." + tableSuffix;
    String endpoint = NativeTestHelper.nativeTestStartStatsMockServer();
    NativeTestHelper.nativeTestInjectStatsErrorScript(table, code, delayMs);

    DescriptorProto descriptor =
        DescriptorProto.newBuilder()
            .setName("StatsRow")
            .addField(
                FieldDescriptorProto.newBuilder()
                    .setName("id")
                    .setNumber(1)
                    .setType(FieldDescriptorProto.Type.TYPE_INT64)
                    .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL))
            .build();

    try (ZerobusSdk sdk = new ZerobusSdk(endpoint, "https://mock-uc.invalid")) {
      ZerobusProtoStream stream =
          sdk.streamBuilder()
              .recovery(false)
              .table(table)
              .headersProvider(staticHeaders())
              .compiledProto(descriptor)
              .build()
              .get(30, TimeUnit.SECONDS);
      stream.ingestRecordOffset(new byte[] {0x08, 1});
      assertThrows(ZerobusException.class, stream::flush);
      return stream.getStats().getLastError().orElseThrow(AssertionError::new);
    }
  }

  private static HeadersProvider staticHeaders() {
    return new HeadersProvider() {
      @Override
      public Map<String, String> getHeaders() {
        return Collections.singletonMap("Authorization", "Bearer test-token");
      }
    };
  }
}
