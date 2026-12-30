package com.databricks.zerobus;

import java.util.ArrayList;
import java.util.List;

/**
 * Encodes the records of an {@link Iterable} batch overload, and stops at the payload limit.
 *
 * <p>The Rust core checks a batch against the payload limit only when it gets the whole list. This
 * class adds up the encoded sizes while it encodes, as the core does, and stops reading at the
 * first record that takes the batch over the limit. That record is the last one in the list, so the
 * core checks the stream first and then rejects the batch at that record with its usual error. The
 * rest of the {@code Iterable} is not read, so an oversized {@code Iterable}, or an endless one
 * whose records add up past the limit, is not encoded in full. A batch within the limit is returned
 * in full.
 */
final class BatchPayloads {

  /** Encodes one record of a batch. */
  @FunctionalInterface
  interface RecordEncoder<T> {
    byte[] encode(T record) throws ZerobusException;
  }

  private BatchPayloads() {}

  /**
   * The payload limit of a JSON, Protocol Buffer or Avro batch: the Rust core's default ({@code
   * MAX_INGEST_PAYLOAD_BYTES}). Java has no option for the limit, so every Java gRPC and persistent
   * stream uses this value. A native test checks that it matches the core.
   */
  static final long MAX_INGEST_PAYLOAD_BYTES = 10L * 1024 * 1024 - 64 * 1024;

  /**
   * Encodes {@code records} in order, and stops after the first record that takes the encoded total
   * over {@code maxBytes}.
   *
   * @param records the records to encode
   * @param encoder encodes one record
   * @param maxBytes the payload limit of the stream
   * @return the encoded records, up to and including the first one over the limit
   * @throws ZerobusException if {@code encoder} fails
   */
  static <T> List<byte[]> encode(
      Iterable<? extends T> records, RecordEncoder<? super T> encoder, long maxBytes)
      throws ZerobusException {
    List<byte[]> payloads = new ArrayList<>();
    long total = 0;
    for (T record : records) {
      byte[] payload = encoder.encode(record);
      payloads.add(payload);
      total += payload.length;
      if (total > maxBytes) {
        break;
      }
    }
    return payloads;
  }
}
