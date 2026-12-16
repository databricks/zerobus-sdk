package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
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
            List.of(Field.nullable("id", new ArrowType.Int(32, true))));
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

  private static void assertClosed(Executable call, String message) {
    ZerobusException e = assertThrows(ZerobusException.class, call);
    assertEquals(NonRetriableException.class, e.getClass());
    assertEquals(message, e.getMessage());
  }
}
