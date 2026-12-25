package com.databricks.zerobus;

import com.google.protobuf.Message;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Persistent (Eos) stream for ingesting Protocol Buffer records into a table.
 *
 * <p><b>In development:</b> the persistent stream API in the Rust core can change in a minor
 * release.
 *
 * <p>The server records the identity and the committed offset of a persistent stream, so you can
 * resume it after a restart. Create or resume instances using {@link
 * ZerobusSdk#persistentStreamBuilder()}:
 *
 * <pre>{@code
 * PersistentStreamBuilder.PersistentProtoStreamBuilder builder = sdk.persistentStreamBuilder()
 *         .table("catalog.schema.table")
 *         .oauth(clientId, clientSecret)
 *         .compiledProto(MyProto.getDescriptor().toProto());
 *
 * // Create a new stream and save its ID. To resume it later, call resume(savedId) and send
 * // only the records after getResumeWatermark().
 * try (ZerobusPersistentProtoStream stream = builder.build().join()) {
 *     saveStreamId(stream.getStreamId());
 *
 *     for (MyProto record : records) {
 *         stream.ingestRecordOffset(record);
 *     }
 *     stream.flush();
 * }
 * }</pre>
 *
 * @see ZerobusSdk#persistentStreamBuilder()
 */
public class ZerobusPersistentProtoStream extends BasePersistentStream {

  /**
   * Package-private constructor. Use {@link ZerobusSdk#persistentStreamBuilder()} to create
   * instances.
   */
  ZerobusPersistentProtoStream(
      long nativeHandle, String tableName, StreamConfigurationOptions options) {
    super(nativeHandle, tableName, options);
  }

  // ==================== Single Record Ingestion ====================

  /**
   * Ingests a Protocol Buffer message and returns the offset immediately.
   *
   * <p>This is the main method for ingesting proto records. The message is automatically serialized
   * to bytes.
   *
   * <p>Returns as soon as the record is queued; the SDK sends it and tracks its acknowledgment in
   * the background. The idiomatic flow is to call this in a loop, then confirm durability once via
   * {@link #flush()} (or {@link #waitForOffset(long)} on the last returned offset).
   *
   * @param record the Protocol Buffer message to ingest
   * @param <T> the message type
   * @return the offset ID assigned to this record
   * @throws NonRetriableException if the stream is closed
   * @throws ZerobusException if the stream is not in a valid state or an error occurs
   */
  public <T extends Message> long ingestRecordOffset(T record) throws ZerobusException {
    return ingestEncoded(record.toByteArray());
  }

  /**
   * Ingests pre-encoded bytes and returns the offset immediately.
   *
   * <p>Use this method when you have already serialized the record to avoid double-encoding
   * overhead.
   *
   * @param encodedBytes the pre-encoded protobuf bytes
   * @return the offset ID assigned to this record
   * @throws NonRetriableException if the stream is closed
   * @throws ZerobusException if the stream is not in a valid state or an error occurs
   */
  public long ingestRecordOffset(byte[] encodedBytes) throws ZerobusException {
    return ingestEncoded(encodedBytes);
  }

  // ==================== Batch Ingestion ====================

  /**
   * Ingests multiple Protocol Buffer messages and returns the batch offset.
   *
   * <p>This is the main method for batch ingestion. All messages are automatically serialized.
   *
   * <p>Returns as soon as the batch is queued. The idiomatic flow is to ingest your batches in a
   * loop, then confirm durability once via {@link #flush()} (or {@link #waitForOffset(long)} on the
   * last offset).
   *
   * @param records the Protocol Buffer messages to ingest
   * @param <T> the message type
   * @return the offset ID for the batch, or empty if the iterable is empty
   * @throws NonRetriableException if the stream is closed
   * @throws ZerobusException if the stream is not in a valid state or an error occurs
   */
  public <T extends Message> Optional<Long> ingestRecordsOffset(Iterable<T> records)
      throws ZerobusException {
    List<byte[]> payloads = new ArrayList<>();
    for (T record : records) {
      payloads.add(record.toByteArray());
    }
    return ingestEncoded(payloads);
  }

  /**
   * Ingests multiple pre-encoded byte arrays and returns the batch offset.
   *
   * <p>Use this method when you have already serialized the records to avoid double-encoding
   * overhead.
   *
   * @param encodedRecords the pre-encoded protobuf byte arrays
   * @return the offset ID for the batch, or empty if the list is empty
   * @throws NonRetriableException if the stream is closed
   * @throws ZerobusException if the stream is not in a valid state or an error occurs
   */
  public Optional<Long> ingestRecordsOffset(List<byte[]> encodedRecords) throws ZerobusException {
    return ingestEncoded(encodedRecords);
  }
}
