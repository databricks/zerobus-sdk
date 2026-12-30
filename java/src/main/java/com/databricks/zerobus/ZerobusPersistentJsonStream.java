package com.databricks.zerobus;

import java.nio.charset.StandardCharsets;
import java.util.Optional;

/**
 * Persistent (Eos) stream for ingesting JSON records into a table.
 *
 * <p><b>Beta:</b> the persistent stream API in the Rust core can change in a minor release.
 *
 * <p>The server records the identity and the committed offset of a persistent stream, so you can
 * resume it after a restart. Create or resume instances using {@link
 * ZerobusSdk#persistentStreamBuilder()}:
 *
 * <pre>{@code
 * PersistentStreamBuilder.PersistentJsonStreamBuilder builder = sdk.persistentStreamBuilder()
 *         .table("catalog.schema.table")
 *         .oauth(clientId, clientSecret)
 *         .json();
 *
 * // Create a new stream and save its ID. To resume it later, call resume(savedId) and send
 * // only the records after getResumeWatermark().
 * try (ZerobusPersistentJsonStream stream = builder.build().join()) {
 *     saveStreamId(stream.getStreamId());
 *
 *     Gson gson = new Gson();
 *     for (MyData record : records) {
 *         stream.ingestRecordOffset(record, gson::toJson);
 *     }
 *     stream.flush();
 * }
 * }</pre>
 *
 * @see ZerobusSdk#persistentStreamBuilder()
 */
public class ZerobusPersistentJsonStream extends BasePersistentStream {

  /**
   * Package-private constructor. Use {@link ZerobusSdk#persistentStreamBuilder()} to create
   * instances.
   */
  ZerobusPersistentJsonStream(
      long nativeHandle, String tableName, StreamConfigurationOptions options) {
    super(nativeHandle, tableName, options);
  }

  // ==================== Single Record Ingestion ====================

  /**
   * Ingests an object as JSON and returns the offset immediately.
   *
   * <p>This is the main method for JSON ingestion. The object is serialized using the provided
   * serializer function.
   *
   * <p>Returns as soon as the record is queued; the SDK sends it and tracks its acknowledgment in
   * the background. The idiomatic flow is to call this in a loop, then confirm durability once via
   * {@link #flush()} (or {@link #waitForOffset(long)} on the last returned offset).
   *
   * @param object the object to serialize and ingest
   * @param serializer a function that converts the object to a JSON string
   * @param <T> the type of the object
   * @return the offset ID assigned to this record
   * @throws NonRetriableException if the stream is closed
   * @throws ZerobusException if the stream is not in a valid state or an error occurs
   */
  public <T> long ingestRecordOffset(T object, ZerobusJsonStream.JsonSerializer<T> serializer)
      throws ZerobusException {
    ensureOpen();
    return ingestEncoded(serializer.serialize(object).getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Ingests a JSON string and returns the offset immediately.
   *
   * <p>Use this method when you already have a JSON string.
   *
   * @param json the JSON string to ingest
   * @return the offset ID assigned to this record
   * @throws NonRetriableException if the stream is closed
   * @throws ZerobusException if the stream is not in a valid state or an error occurs
   */
  public long ingestRecordOffset(String json) throws ZerobusException {
    return ingestEncoded(json.getBytes(StandardCharsets.UTF_8));
  }

  // ==================== Batch Ingestion ====================

  /**
   * Ingests multiple objects as JSON and returns the batch offset.
   *
   * <p>This is the main method for batch JSON ingestion. Each object is serialized using the
   * provided serializer function.
   *
   * <p>Returns as soon as the batch is queued. The idiomatic flow is to ingest your batches in a
   * loop, then confirm durability once via {@link #flush()} (or {@link #waitForOffset(long)} on the
   * last offset).
   *
   * <p>A batch holds at most 10 MiB - 64 KiB of encoded records. The {@code Iterable} is read only
   * up to and including the first record that takes the batch over that limit. Then nothing is
   * ingested, and the call throws a {@link NonRetriableException} whose message names the index of
   * that record.
   *
   * @param objects the objects to serialize and ingest
   * @param serializer a function that converts each object to a JSON string
   * @param <T> the type of the objects
   * @return the offset ID for the batch, or empty if the iterable is empty
   * @throws NonRetriableException if the stream is closed, or the batch is over the payload limit
   * @throws ZerobusException if the stream is not in a valid state or an error occurs
   */
  public <T> Optional<Long> ingestRecordsOffset(
      Iterable<T> objects, ZerobusJsonStream.JsonSerializer<T> serializer) throws ZerobusException {
    ensureOpen();
    return ingestEncodedBatch(
        objects, obj -> serializer.serialize(obj).getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Ingests multiple JSON strings and returns the batch offset.
   *
   * <p>Use this method when you already have JSON strings.
   *
   * <p>A batch holds at most 10 MiB - 64 KiB of encoded records. The {@code Iterable} is read only
   * up to and including the first record that takes the batch over that limit. Then nothing is
   * ingested, and the call throws a {@link NonRetriableException} whose message names the index of
   * that record.
   *
   * @param jsonStrings the JSON strings to ingest
   * @return the offset ID for the batch, or empty if the iterable is empty
   * @throws NonRetriableException if the stream is closed, or the batch is over the payload limit
   * @throws ZerobusException if the stream is not in a valid state or an error occurs
   */
  public Optional<Long> ingestRecordsOffset(Iterable<String> jsonStrings) throws ZerobusException {
    return ingestEncodedBatch(jsonStrings, json -> json.getBytes(StandardCharsets.UTF_8));
  }
}
