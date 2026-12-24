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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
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
    Open open = openGated("test_catalog.test_schema.stats_capacity", 1, 0, 1);
    ZerobusProtoStream stream = open.stream;
    ExecutorService owner = daemonExecutor();
    ExecutorService monitor = daemonExecutor();
    CountDownLatch firstQueued = new CountDownLatch(1);
    CountDownLatch startSecond = new CountDownLatch(1);
    Future<StreamStats> ingest =
        owner.submit(
            () -> {
              try {
                stream.ingestRecordOffset(new byte[] {0x08, 1});
                firstQueued.countDown();
                if (!startSecond.await(10, TimeUnit.SECONDS)) {
                  throw new AssertionError("second ingest was not started");
                }
                stream.ingestRecordOffset(new byte[] {0x08, 2});
                stream.flush();
                return stream.getStats();
              } finally {
                open.close();
              }
            });
    try {
      assertTrue(firstQueued.await(30, TimeUnit.SECONDS), "first ingest did not queue");
      NativeTestHelper.nativeTestArmIngestPending();
      startSecond.countDown();
      // The first ACK is gated and capacity is one, so this pending poll is the capacity wait.
      assertTrue(NativeTestHelper.nativeTestAwaitIngestPending(30_000), "ingest did not wait");
      assertFalse(ingest.isDone());
      // Only a hang watchdog: a getStats() that waited for ingest would block until the gate opens.
      StreamStats whileBlocked = monitor.submit(stream::getStats).get(30, TimeUnit.SECONDS);
      assertEquals(1, whileBlocked.getRecordsInFlight());
      assertFalse(whileBlocked.getLastAckedOffset().isPresent());

      NativeTestHelper.nativeTestReleaseStatsGate();
      assertEquals(OptionalLong.of(1), ingest.get(30, TimeUnit.SECONDS).getLastAckedOffset());
    } finally {
      startSecond.countDown();
      NativeTestHelper.nativeTestReleaseStatsHooks();
      NativeTestHelper.nativeTestReleaseStatsGate();
      awaitCompletion(ingest);
      owner.shutdownNow();
      monitor.shutdownNow();
    }
  }

  @Test
  void statsReadsOverlappingOwnerThreadCloseNeverFail() throws Exception {
    Open open = openGated("test_catalog.test_schema.stats_close", 100, 0, -1);
    ZerobusProtoStream stream = open.stream;
    ExecutorService owner = daemonExecutor();
    ExecutorService monitor = daemonExecutor();
    CountDownLatch ownerReady = new CountDownLatch(1);
    CountDownLatch startClose = new CountDownLatch(1);
    AtomicReference<Thread> ownerThread = new AtomicReference<>();
    Future<?> close =
        owner.submit(
            () -> {
              ownerThread.set(Thread.currentThread());
              try {
                stream.ingestRecordOffset(new byte[] {0x08, 1});
                NativeTestHelper.nativeTestReleaseStatsGate();
                stream.flush();
                ownerReady.countDown();
                if (!startClose.await(10, TimeUnit.SECONDS)) {
                  throw new AssertionError("close was not started");
                }
                stream.close();
              } finally {
                open.close();
              }
              return null;
            });
    try {
      assertTrue(ownerReady.await(10, TimeUnit.SECONDS), "owner did not flush");
      NativeTestHelper.nativeTestArmStatsRead();
      Future<StreamStats> read = monitor.submit(stream::getStats);
      assertTrue(NativeTestHelper.nativeTestAwaitStatsRead(30_000), "stats read did not park");
      java.lang.reflect.Field guardField = BaseZerobusStream.class.getDeclaredField("handleGuard");
      guardField.setAccessible(true);
      java.lang.reflect.Field lockField = NativeHandleGuard.class.getDeclaredField("lock");
      lockField.setAccessible(true);
      ReentrantReadWriteLock lock = (ReentrantReadWriteLock) lockField.get(guardField.get(stream));
      startClose.countDown();
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (!close.isDone()
          && (ownerThread.get() == null || !lock.hasQueuedThread(ownerThread.get()))
          && System.nanoTime() < deadline) {
        Thread.sleep(5);
      }
      assertFalse(close.isDone(), "close destroyed the handle while stats was in flight");
      assertTrue(lock.hasQueuedThread(ownerThread.get()), "close did not wait for the stats read");

      NativeTestHelper.nativeTestReleaseStatsHooks();
      StreamStats snapshot = read.get(30, TimeUnit.SECONDS);
      close.get(10, TimeUnit.SECONDS);
      assertEquals(OptionalLong.of(0), snapshot.getLastAckedOffset());
      assertEquals(snapshot, stream.getStats());
      assertTrue(stream.isClosed());
    } finally {
      startClose.countDown();
      NativeTestHelper.nativeTestReleaseStatsHooks();
      NativeTestHelper.nativeTestReleaseStatsGate();
      awaitCompletion(close);
      owner.shutdownNow();
      monitor.shutdownNow();
    }
  }

  private static ExecutorService daemonExecutor() {
    return Executors.newSingleThreadExecutor(
        task -> {
          Thread thread = new Thread(task);
          thread.setDaemon(true);
          return thread;
        });
  }

  private static void awaitCompletion(Future<?> future) {
    try {
      future.get(10, TimeUnit.SECONDS);
    } catch (ExecutionException | TimeoutException ignored) {
      // The owner closes both resources when it unwinds, even after this bounded wait.
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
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
      try {
        closeQuietly(stream);
      } finally {
        sdk.close();
      }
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
