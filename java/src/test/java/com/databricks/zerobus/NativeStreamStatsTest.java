package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/** Runs a proto stream against the in-process mock server through the native library. */
class NativeStreamStatsTest {

  private static final String TABLE = "test_catalog.test_schema.stats_table";

  @Test
  void protoStreamStatsFollowIngestFlushAndCloseThroughNativeLayer() throws Exception {
    Open open = openGated(TABLE, 100, 2, -1);
    ZerobusProtoStream stream = open.stream;
    try {
      assertEquals(0, stream.getStats().getRecordsInFlight());

      // The mock holds its acknowledgment until the gate is released, so the records stay in
      // flight however long the assertions take.
      for (int i = 0; i < 3; i++) {
        stream.ingestRecordOffset(new byte[] {0x08, (byte) i});
      }
      StreamStats pending = stream.getStats();
      assertEquals(3, pending.getRecordsInFlight());
      assertFalse(pending.getLastAckedOffset().isPresent());

      NativeTestHelper.nativeTestReleaseStatsGate();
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
    } finally {
      NativeTestHelper.nativeTestReleaseStatsGate();
      open.close();
    }
  }

  @Test
  void statsReadCompletesOnAnotherThreadWhileIngestWaitsForCapacity() throws Exception {
    // One record of capacity: the second ingest blocks until the first is acknowledged.
    Open open = openGated("test_catalog.test_schema.stats_capacity", 1, 0, 1);
    ZerobusProtoStream stream = open.stream;
    ExecutorService owner = Executors.newSingleThreadExecutor();
    ExecutorService monitor = Executors.newSingleThreadExecutor();
    try {
      Future<?> ingest =
          owner.submit(
              () -> {
                stream.ingestRecordOffset(new byte[] {0x08, 1});
                stream.ingestRecordOffset(new byte[] {0x08, 2});
                return null;
              });
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (stream.getStats().getRecordsInFlight() == 0 && System.nanoTime() < deadline) {
        Thread.sleep(5);
      }
      Thread.sleep(200);
      assertFalse(ingest.isDone(), "the second ingest must be waiting for capacity");

      StreamStats whileBlocked = monitor.submit(stream::getStats).get(10, TimeUnit.SECONDS);
      assertEquals(1, whileBlocked.getRecordsInFlight());
      assertFalse(whileBlocked.getLastAckedOffset().isPresent());

      NativeTestHelper.nativeTestReleaseStatsGate();
      ingest.get(10, TimeUnit.SECONDS);
      stream.flush();
      assertEquals(OptionalLong.of(1), stream.getStats().getLastAckedOffset());
    } finally {
      NativeTestHelper.nativeTestReleaseStatsGate();
      owner.shutdownNow();
      monitor.shutdownNow();
      open.close();
    }
  }

  @Test
  void statsReadsOverlappingOwnerThreadCloseNeverFail() throws Exception {
    Open open = openGated("test_catalog.test_schema.stats_close", 100, 0, -1);
    ZerobusProtoStream stream = open.stream;
    ExecutorService monitor = Executors.newSingleThreadExecutor();
    AtomicBoolean stop = new AtomicBoolean();
    try {
      stream.ingestRecordOffset(new byte[] {0x08, 1});
      NativeTestHelper.nativeTestReleaseStatsGate();

      List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
      Future<Long> reads =
          monitor.submit(
              () -> {
                long count = 0;
                while (!stop.get()) {
                  try {
                    StreamStats stats = stream.getStats();
                    stream.isClosed();
                    assertTrue(stats.getRecordsInFlight() <= 1);
                    count++;
                  } catch (Throwable t) {
                    failures.add(t);
                    return count;
                  }
                }
                return count;
              });

      stream.flush();
      stream.close();
      StreamStats closed = stream.getStats();
      stop.set(true);
      assertTrue(reads.get(10, TimeUnit.SECONDS) > 0);
      assertTrue(failures.isEmpty(), "stats reads failed: " + failures);
      assertEquals(0, closed.getRecordsInFlight());
      assertEquals(OptionalLong.of(0), closed.getLastAckedOffset());
    } finally {
      stop.set(true);
      NativeTestHelper.nativeTestReleaseStatsGate();
      monitor.shutdownNow();
      open.close();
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

    try (ZerobusSdk sdk = new ZerobusSdk(endpoint, "https://mock-uc.invalid")) {
      ZerobusProtoStream stream =
          sdk.streamBuilder()
              .recovery(false)
              .table(table)
              .headersProvider(staticHeaders())
              .compiledProto(descriptor())
              .build()
              .get(30, TimeUnit.SECONDS);
      try {
        stream.ingestRecordOffset(new byte[] {0x08, 1});
        assertThrows(ZerobusException.class, stream::flush);
        return stream.getStats().getLastError().orElseThrow(AssertionError::new);
      } finally {
        closeQuietly(stream);
      }
    }
  }

  /**
   * Opens a stream whose first acknowledgment is held until the gate is released. The caller closes
   * the result.
   */
  private static Open openGated(String table, int maxInflight, long firstAck, long secondAck)
      throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    String endpoint = NativeTestHelper.nativeTestStartStatsMockServer();
    NativeTestHelper.nativeTestInjectStatsGatedScript(table, firstAck, secondAck);
    ZerobusSdk sdk = new ZerobusSdk(endpoint, "https://mock-uc.invalid");
    try {
      return new Open(
          sdk,
          sdk.streamBuilder()
              .maxInflightRecords(maxInflight)
              .table(table)
              .headersProvider(staticHeaders())
              .compiledProto(descriptor())
              .build()
              .get(30, TimeUnit.SECONDS));
    } catch (Throwable t) {
      NativeTestHelper.nativeTestReleaseStatsGate();
      sdk.close();
      throw t;
    }
  }

  /** An SDK and its stream, closed together. */
  private static final class Open {
    final ZerobusSdk sdk;
    final ZerobusProtoStream stream;

    Open(ZerobusSdk sdk, ZerobusProtoStream stream) {
      this.sdk = sdk;
      this.stream = stream;
    }

    void close() {
      closeQuietly(stream);
      sdk.close();
    }
  }

  private static void closeQuietly(ZerobusProtoStream stream) {
    try {
      stream.close();
    } catch (Exception ignored) {
      // The test already failed or the stream is closed; the handle is released either way.
    }
  }

  private static DescriptorProto descriptor() {
    return DescriptorProto.newBuilder()
        .setName("StatsRow")
        .addField(
            FieldDescriptorProto.newBuilder()
                .setName("id")
                .setNumber(1)
                .setType(FieldDescriptorProto.Type.TYPE_INT64)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL))
        .build();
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
