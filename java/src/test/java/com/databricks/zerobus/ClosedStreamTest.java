package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/** Tests the exception thrown by calls on a closed stream. */
class ClosedStreamTest {

  @Test
  void protoStreamThrowsNonRetriableWhenClosed() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    try (ZerobusProtoStream stream =
        new ZerobusProtoStream(0L, "table", null, new byte[0], "id", "secret")) {
      byte[] bytes = {1};
      assertClosed(() -> stream.ingestRecordOffset(bytes), "Stream is closed");
      assertClosed(() -> stream.ingestRecordsOffset(List.of(bytes)), "Stream is closed");
      assertClosed(() -> stream.ingestRecordsOffset(List.<byte[]>of()), "Stream is closed");
      assertClosed(() -> stream.waitForOffset(0), "Stream is closed");
      assertClosed(stream::flush, "Stream is closed");
    }
  }

  @Test
  void jsonStreamThrowsNonRetriableBeforeSerializationWhenClosed() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    try (ZerobusJsonStream stream = new ZerobusJsonStream(0L, "table", null, "id", "secret")) {
      Object record = new Object();
      ZerobusJsonStream.JsonSerializer<Object> serializer =
          object -> {
            throw new AssertionError("serializer called");
          };
      assertClosed(() -> stream.ingestRecordOffset(record, serializer), "Stream is closed");
      assertClosed(
          () -> stream.ingestRecordsOffset(List.of(record), serializer), "Stream is closed");
      assertClosed(() -> stream.ingestRecordsOffset(List.of(), serializer), "Stream is closed");
    }
  }

  @Test
  void avroStreamThrowsNonRetriableBeforeEncoderCreationWhenClosed() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    try (ZerobusAvroStream stream =
        new ZerobusAvroStream(0L, "table", null, "not a schema", "id", "secret", null)) {
      Schema schema =
          new Schema.Parser()
              .parse(
                  "{\"type\":\"record\",\"name\":\"Item\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"}]}");
      GenericRecord record = new GenericData.Record(schema);
      record.put("id", 1L);
      assertClosed(() -> stream.ingestRecordOffset(record), "Stream is closed");
      assertClosed(() -> stream.ingestRecordsOffset(List.of(record)), "Stream is closed");
      assertClosed(() -> stream.ingestRecordsOffset(List.<GenericRecord>of()), "Stream is closed");
    }
  }

  @Test
  void arrowStreamThrowsNonRetriableWhenClosed() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    org.apache.arrow.vector.types.pojo.Schema schema =
        new org.apache.arrow.vector.types.pojo.Schema(
            List.of(
                org.apache.arrow.vector.types.pojo.Field.nullable(
                    "id", new ArrowType.Int(32, true))));
    try (ZerobusArrowStream stream =
            new ZerobusArrowStream(0L, "table", null, new byte[0], "id", "secret");
        BufferAllocator allocator = new RootAllocator();
        VectorSchemaRoot batch = VectorSchemaRoot.create(schema, allocator)) {
      batch.allocateNew();
      ((IntVector) batch.getVector("id")).setSafe(0, 1);
      batch.setRowCount(1);
      assertClosed(() -> stream.ingestBatch(batch), "Arrow stream is closed");
      assertClosed(() -> stream.ingestBatch(null), "Arrow stream is closed");
      assertClosed(() -> stream.waitForOffset(0), "Arrow stream is closed");
      assertClosed(stream::flush, "Arrow stream is closed");
    }
  }

  @Test
  @SuppressWarnings("deprecation")
  void recreationRejectsStreamsWhileCloseIsRunning() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    try (ZerobusSdk sdk = new ZerobusSdk("https://example.com", "https://example.com");
        ZerobusJsonStream json = new ZerobusJsonStream(0L, "table", null, "id", "secret");
        ZerobusProtoStream proto =
            new ZerobusProtoStream(0L, "table", null, new byte[0], "id", "secret");
        ZerobusAvroStream avro =
            new ZerobusAvroStream(0L, "table", null, "schema", "id", "secret", null);
        ZerobusStream<com.google.protobuf.Empty> legacy =
            new ZerobusStream<>(0L, null, null, "id", "secret");
        ZerobusArrowStream arrow =
            new ZerobusArrowStream(0L, "table", null, new byte[0], "id", "secret")) {
      Field closing = BaseZerobusStream.class.getDeclaredField("closing");
      closing.setAccessible(true);
      for (BaseZerobusStream stream : List.of(json, proto, avro, legacy)) {
        ((AtomicBoolean) closing.get(stream)).set(true);
        assertTrue(stream.isClosed());
        assertFalse(stream.isClosedForRecreation());
      }
      Field arrowClosing = ZerobusArrowStream.class.getDeclaredField("closing");
      arrowClosing.setAccessible(true);
      ((AtomicBoolean) arrowClosing.get(arrow)).set(true);
      assertTrue(arrow.isClosed());
      assertFalse(arrow.isClosedForRecreation());

      String closeNotReturned =
          "Stream must be closed, and close() must have returned, before recreation";
      assertEquals(
          closeNotReturned,
          assertThrows(IllegalStateException.class, () -> sdk.recreateStream(json)).getMessage());
      assertEquals(
          closeNotReturned,
          assertThrows(IllegalStateException.class, () -> sdk.recreateStream(proto)).getMessage());
      assertEquals(
          closeNotReturned,
          assertThrows(IllegalStateException.class, () -> sdk.recreateStream(avro)).getMessage());
      assertEquals(
          closeNotReturned,
          assertThrows(IllegalStateException.class, () -> sdk.recreateStream(legacy)).getMessage());
      assertEquals(
          "Arrow stream must be closed, and close() must have returned, before recreation",
          assertThrows(IllegalStateException.class, () -> sdk.recreateArrowStream(arrow))
              .getMessage());

      for (BaseZerobusStream stream : List.of(json, proto, avro, legacy)) {
        ((AtomicBoolean) closing.get(stream)).set(false);
        assertTrue(stream.isClosedForRecreation());
      }
      ((AtomicBoolean) arrowClosing.get(arrow)).set(false);
      assertTrue(arrow.isClosedForRecreation());
    }
  }

  @Test
  void staleHandleDoesNotDestroyCurrentHandle() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    try (ZerobusJsonStream json = new ZerobusJsonStream(0L, "table", null, "id", "secret");
        ZerobusArrowStream arrow =
            new ZerobusArrowStream(0L, "table", null, new byte[0], "id", "secret")) {
      assertStaleHandleIgnored(json, BaseZerobusStream.class);
      assertStaleHandleIgnored(arrow, ZerobusArrowStream.class);
    }
  }

  private static void assertStaleHandleIgnored(Object stream, Class<?> owner) throws Exception {
    Field handle = owner.getDeclaredField("nativeHandle");
    handle.setAccessible(true);
    java.lang.reflect.Method destroy = owner.getDeclaredMethod("destroyHandle", long.class);
    destroy.setAccessible(true);
    try {
      handle.setLong(stream, 1L);
      destroy.invoke(stream, 0L);
      assertEquals(1L, handle.getLong(stream));
    } finally {
      handle.setLong(stream, 0L);
    }
  }

  private static void assertClosed(Executable call, String message) {
    ZerobusException e = assertThrows(ZerobusException.class, call);
    assertEquals(NonRetriableException.class, e.getClass());
    assertEquals(message, e.getMessage());
  }
}
