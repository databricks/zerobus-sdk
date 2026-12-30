package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.google.protobuf.ByteString;
import com.google.protobuf.BytesValue;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** Tests that the {@code Iterable} batch overloads stop reading at the payload limit. */
class BatchPayloadsTest {

  private static final int MIB = 1024 * 1024;

  /** An endless {@code Iterable} that counts how many records were read from it. */
  private static <T> Iterable<T> endless(Supplier<T> next, AtomicInteger reads) {
    return () ->
        new Iterator<T>() {
          @Override
          public boolean hasNext() {
            return true;
          }

          @Override
          public T next() {
            reads.incrementAndGet();
            return next.get();
          }
        };
  }

  private static byte[] bytes(int length) {
    return new byte[length];
  }

  @Test
  void returnsWholeBatchWithinLimit() throws Exception {
    List<byte[]> payloads =
        BatchPayloads.encode(Arrays.asList(bytes(4), bytes(6)), record -> record, 10);

    assertEquals(2, payloads.size());
  }

  @Test
  void keepsReadingWhileTotalEqualsLimit() throws Exception {
    List<byte[]> payloads =
        BatchPayloads.encode(Arrays.asList(bytes(10), bytes(0), bytes(0)), record -> record, 10);

    assertEquals(3, payloads.size());
  }

  @Test
  void stopsAfterFirstRecordOverLimit() throws Exception {
    AtomicInteger reads = new AtomicInteger();

    List<byte[]> payloads = BatchPayloads.encode(endless(() -> bytes(4), reads), r -> r, 10);

    // 4 + 4 + 4 = 12 > 10: the third record goes to the core, which rejects the batch there.
    assertEquals(3, payloads.size());
    assertEquals(3, reads.get());
  }

  @Test
  void stopsAtOversizedFirstRecord() throws Exception {
    AtomicInteger reads = new AtomicInteger();

    List<byte[]> payloads = BatchPayloads.encode(endless(() -> bytes(11), reads), r -> r, 10);

    assertEquals(1, payloads.size());
    assertEquals(1, reads.get());
  }

  @Test
  void returnsEmptyListForEmptyIterable() throws Exception {
    assertEquals(
        0, BatchPayloads.encode(Collections.<byte[]>emptyList(), record -> record, 10).size());
  }

  @Test
  void passesEncoderErrorThrough() {
    NonRetriableException failure = new NonRetriableException("encode failed");

    NonRetriableException got =
        assertThrows(
            NonRetriableException.class,
            () ->
                BatchPayloads.encode(
                    Arrays.asList("a", "b"),
                    record -> {
                      throw failure;
                    },
                    10));

    assertSame(failure, got);
  }

  @Test
  void limitMatchesTheCoreDefault() {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");

    assertEquals(
        NativeTestHelper.nativeTestMaxIngestPayloadBytes(), BatchPayloads.MAX_INGEST_PAYLOAD_BYTES);
  }

  // A closed stream fails in the core's stream check, after the batch is encoded. Before, an
  // endless Iterable never got there.

  @Test
  void jsonStringsOverloadStopsReadingEndlessIterable() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    AtomicInteger reads = new AtomicInteger();
    char[] chars = new char[MIB];
    Arrays.fill(chars, 'x');
    String record = new String(chars);
    try (ZerobusJsonStream stream = new ZerobusJsonStream(0L, "table", null, "id", "secret")) {
      assertClosed(() -> stream.ingestRecordsOffset(endless(() -> record, reads)));
    }
    assertEquals(recordsToPassLimit(MIB), reads.get());
  }

  @Test
  void protoOverloadStopsReadingEndlessIterable() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    AtomicInteger reads = new AtomicInteger();
    BytesValue record = BytesValue.of(ByteString.copyFrom(bytes(MIB)));
    int encoded = record.getSerializedSize();
    try (ZerobusProtoStream stream =
        new ZerobusProtoStream(0L, "table", null, new byte[0], "id", "secret")) {
      assertClosed(() -> stream.ingestRecordsOffset(endless(() -> record, reads)));
    }
    assertEquals(recordsToPassLimit(encoded), reads.get());
  }

  @Test
  void countsJsonAsUtf8Bytes() throws Exception {
    // "é" is 2 bytes in UTF-8: 3 records are 6 bytes, over a limit of 5.
    List<byte[]> payloads =
        BatchPayloads.encode(
            Arrays.asList("é", "é", "é", "é"), json -> json.getBytes(StandardCharsets.UTF_8), 5);

    assertEquals(3, payloads.size());
    assertArrayEquals("é".getBytes(StandardCharsets.UTF_8), payloads.get(2));
  }

  private static int recordsToPassLimit(int recordBytes) {
    return (int) (BatchPayloads.MAX_INGEST_PAYLOAD_BYTES / recordBytes) + 1;
  }

  private static void assertClosed(org.junit.jupiter.api.function.Executable call) {
    NonRetriableException got = assertThrows(NonRetriableException.class, call);
    assertEquals("Stream is closed", got.getMessage());
  }
}
