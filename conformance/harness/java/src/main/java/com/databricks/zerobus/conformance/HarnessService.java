package com.databricks.zerobus.conformance;

import com.databricks.zerobus.ConformanceTestingAccess;
import com.databricks.zerobus.HeadersProvider;
import com.databricks.zerobus.NonRetriableException;
import com.databricks.zerobus.ZerobusArrowStream;
import com.databricks.zerobus.ZerobusAvroStream;
import com.databricks.zerobus.ZerobusException;
import com.databricks.zerobus.ZerobusJsonStream;
import com.databricks.zerobus.ZerobusProtoStream;
import com.databricks.zerobus.ZerobusSdk;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.avro.generic.GenericRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import zerobus.conformance.harness.TestHarnessGrpc;
import zerobus.conformance.harness.TestHarnessOuterClass.ActionResponse;
import zerobus.conformance.harness.TestHarnessOuterClass.AwaitRequest;
import zerobus.conformance.harness.TestHarnessOuterClass.AwaitResponse;
import zerobus.conformance.harness.TestHarnessOuterClass.CloseRequest;
import zerobus.conformance.harness.TestHarnessOuterClass.CreateStreamRequest;
import zerobus.conformance.harness.TestHarnessOuterClass.CreateStreamResponse;
import zerobus.conformance.harness.TestHarnessOuterClass.Empty;
import zerobus.conformance.harness.TestHarnessOuterClass.FlushRequest;
import zerobus.conformance.harness.TestHarnessOuterClass.IngestRecordRequest;
import zerobus.conformance.harness.TestHarnessOuterClass.IngestRecordResponse;
import zerobus.conformance.harness.TestHarnessOuterClass.IngestRecordsRequest;
import zerobus.conformance.harness.TestHarnessOuterClass.IngestRecordsResponse;
import zerobus.conformance.harness.TestHarnessOuterClass.Protocol;
import zerobus.conformance.harness.TestHarnessOuterClass.RecordFormat;
import zerobus.conformance.harness.TestHarnessOuterClass.Unwired;
import zerobus.conformance.harness.TestHarnessOuterClass.SdkError;

/**
 * {@code TestHarness} service: maps each contract RPC onto the Java SDK.
 *
 * <p>Supported: {@code PROTOCOL_GRPC} with {@code RECORD_FORMAT_PROTO}, {@code RECORD_FORMAT_JSON}
 * or {@code RECORD_FORMAT_AVRO}, and {@code PROTOCOL_ARROW_FLIGHT} with {@code RECORD_FORMAT_ARROW}.
 * Every other combination is rejected (see {@link #checkSliceSupported}).
 *
 * <p>Pass-through: each RPC makes the SDK call the contract names. Anything the SDK throws ({@link
 * ZerobusException} or a plain runtime exception such as {@code IllegalArgumentException}) is
 * reported in the response body. Only a harness fault ({@link HarnessFault}: a failed input
 * conversion) becomes a gRPC status. The harness-side work is converting JSON records and schemas
 * into SDK inputs, mapping {@code stream_id} to the open SDK stream, and rejecting an empty batch
 * (the SDK assigns it no offset).
 *
 * <p>Concurrency: the Java SDK is <b>not thread-safe</b>. Every RPC that touches a stream runs under
 * that stream's lock (see {@link #callLocked}), which serializes ingest / await / flush / close per
 * stream. The stream map itself is a {@link ConcurrentHashMap}.
 *
 * <p>Auth: the mock checks no credentials, so each stream uses a headers provider that returns no
 * headers (equivalent to the Rust harness's {@code no_auth()}). The SDK is built through {@link
 * ConformanceTestingAccess} (plaintext, {@code http://} endpoint).
 */
final class HarnessService extends TestHarnessGrpc.TestHarnessImplBase {
  private static final Logger logger = LoggerFactory.getLogger(HarnessService.class);

  /** No auth headers at all. The mock accepts unauthenticated streams. */
  private static final HeadersProvider NO_AUTH_HEADERS =
      () -> Collections.<String, String>emptyMap();

  private final ConcurrentHashMap<String, StreamEntry> streams = new ConcurrentHashMap<>();
  private final AtomicLong nextStreamId = new AtomicLong();
  private final CountDownLatch shutdownRequested;

  /**
   * One open SDK stream. Subclasses hold the SDK stream of their protocol and the schema its records
   * are built against. Each method must be called with {@link #lock} held.
   */
  abstract static class StreamEntry {
    final ZerobusSdk sdk;
    /** Serializes all SDK calls on this stream (the Java SDK is not thread-safe). */
    final Object lock = new Object();
    /**
     * A pre-encoded proto stream: ingest forwards record_bytes to the SDK's byte-based ingest
     * unchanged, not record_json. Only a proto stream sets it.
     */
    boolean preencoded;

    StreamEntry(ZerobusSdk sdk) {
      this.sdk = sdk;
    }

    /** Queues one record (queue-only, no ack wait) and returns its offset. */
    abstract long ingest(String recordJson) throws ZerobusException;

    /** Queues a batch through the SDK's batch ingest. An empty batch gets no offset. */
    abstract Optional<Long> ingestBatch(List<String> recordJsons) throws ZerobusException;

    /** Queues one pre-encoded proto record. Only a proto stream supports this. */
    long ingestBytes(ByteString payload) throws ZerobusException {
      throw Status.INVALID_ARGUMENT
          .withDescription("pre-encoded bytes ingest is only valid on a proto/gRPC stream")
          .asRuntimeException();
    }

    /** Queues a batch of pre-encoded proto records. Only a proto stream supports this. */
    Optional<Long> ingestBytesBatch(List<ByteString> payloads) throws ZerobusException {
      throw Status.INVALID_ARGUMENT
          .withDescription("pre-encoded bytes ingest is only valid on a proto/gRPC stream")
          .asRuntimeException();
    }

    abstract void waitForOffset(long offset) throws ZerobusException;

    abstract void flush() throws ZerobusException;

    /**
     * Closes the SDK stream. The entry stays registered, so later calls reach the SDK and it reports
     * its own error. Caller holds the lock.
     */
    abstract void closeStream() throws ZerobusException;

    /**
     * Shutdown only: closes the stream, then the SDK handle (Java has no finalizers). Caller holds
     * the lock.
     */
    void release() throws ZerobusException {
      try {
        closeStream();
      } finally {
        sdk.close();
      }
    }
  }

  /**
   * {@code PROTOCOL_GRPC} + {@code RECORD_FORMAT_PROTO}: records are dynamic messages encoded by the
   * SDK.
   */
  static final class ProtoStreamEntry extends StreamEntry {
    final ZerobusProtoStream stream;
    final Descriptor descriptor;

    ProtoStreamEntry(ZerobusSdk sdk, ZerobusProtoStream stream, Descriptor descriptor) {
      super(sdk);
      this.stream = stream;
      this.descriptor = descriptor;
    }

    @Override
    long ingest(String recordJson) throws ZerobusException {
      // Queue only. This returns once the SDK has enqueued the record, not once it is
      // acknowledged. The SDK encodes the message itself.
      return stream.ingestRecordOffset(toMessage(recordJson));
    }

    @Override
    Optional<Long> ingestBatch(List<String> recordJsons) throws ZerobusException {
      List<Message> messages = new ArrayList<>(recordJsons.size());
      for (String recordJson : recordJsons) {
        messages.add(toMessage(recordJson));
      }
      return stream.ingestRecordsOffset(messages);
    }

    @Override
    long ingestBytes(ByteString payload) throws ZerobusException {
      // The SDK sends the pre-encoded proto bytes unchanged (ZerobusProtoStream's byte[] overload).
      return stream.ingestRecordOffset(payload.toByteArray());
    }

    @Override
    Optional<Long> ingestBytesBatch(List<ByteString> payloads) throws ZerobusException {
      List<byte[]> encoded = new ArrayList<>(payloads.size());
      for (ByteString payload : payloads) {
        encoded.add(payload.toByteArray());
      }
      return stream.ingestRecordsOffset(encoded);
    }

    private Message toMessage(String recordJson) {
      try {
        return Records.toMessage(descriptor, recordJson);
      } catch (InvalidProtocolBufferException e) {
        throw new HarnessFault(
            new IllegalArgumentException(
                "record_json does not match the schema: " + e.getMessage(), e));
      } catch (RuntimeException e) {
        throw new HarnessFault(e);
      }
    }

    @Override
    void waitForOffset(long offset) throws ZerobusException {
      stream.waitForOffset(offset);
    }

    @Override
    void flush() throws ZerobusException {
      stream.flush();
    }

    @Override
    void closeStream() throws ZerobusException {
      stream.close();
    }
  }

  /** {@code PROTOCOL_GRPC} + {@code RECORD_FORMAT_JSON}: the SDK ingests the record string as-is. */
  static final class JsonStreamEntry extends StreamEntry {
    final ZerobusJsonStream stream;

    JsonStreamEntry(ZerobusSdk sdk, ZerobusJsonStream stream) {
      super(sdk);
      this.stream = stream;
    }

    @Override
    long ingest(String recordJson) throws ZerobusException {
      // Queue only. The SDK validates and encodes the record string itself.
      return stream.ingestRecordOffset(recordJson);
    }

    @Override
    Optional<Long> ingestBatch(List<String> recordJsons) throws ZerobusException {
      return stream.ingestRecordsOffset(recordJsons);
    }

    @Override
    void waitForOffset(long offset) throws ZerobusException {
      stream.waitForOffset(offset);
    }

    @Override
    void flush() throws ZerobusException {
      stream.flush();
    }

    @Override
    void closeStream() throws ZerobusException {
      stream.close();
    }
  }

  /**
   * {@code PROTOCOL_GRPC} + {@code RECORD_FORMAT_AVRO}: the harness builds a {@link GenericRecord}
   * from the record JSON against the writer schema, and the SDK's AvroEncoder encodes it.
   */
  static final class AvroStreamEntry extends StreamEntry {
    final ZerobusAvroStream stream;
    final org.apache.avro.Schema avroSchema;

    AvroStreamEntry(ZerobusSdk sdk, ZerobusAvroStream stream, org.apache.avro.Schema avroSchema) {
      super(sdk);
      this.stream = stream;
      this.avroSchema = avroSchema;
    }

    @Override
    long ingest(String recordJson) throws ZerobusException {
      // Queue only. The SDK encodes the GenericRecord against the writer schema.
      return stream.ingestRecordOffset(toRecord(recordJson));
    }

    @Override
    Optional<Long> ingestBatch(List<String> recordJsons) throws ZerobusException {
      List<GenericRecord> records = new ArrayList<>(recordJsons.size());
      for (String recordJson : recordJsons) {
        records.add(toRecord(recordJson));
      }
      return stream.ingestRecordsOffset(records);
    }

    private GenericRecord toRecord(String recordJson) {
      try {
        return Records.toAvroRecord(avroSchema, recordJson);
      } catch (RuntimeException e) {
        throw new HarnessFault(e);
      }
    }

    @Override
    void waitForOffset(long offset) throws ZerobusException {
      stream.waitForOffset(offset);
    }

    @Override
    void flush() throws ZerobusException {
      stream.flush();
    }

    @Override
    void closeStream() throws ZerobusException {
      stream.close();
    }
  }

  /**
   * {@code PROTOCOL_ARROW_FLIGHT} + {@code RECORD_FORMAT_ARROW}: each batch is a {@link
   * VectorSchemaRoot} with one row per record. The SDK serializes the batch to IPC synchronously
   * inside {@code ingestBatch}, so the root is closed as soon as ingest returns.
   */
  static final class ArrowStreamEntry extends StreamEntry {
    final ZerobusArrowStream stream;
    final Schema schema;
    /**
     * Owns the batch buffers. Stays open until {@link #release()}, so calls after close still reach
     * the SDK instead of failing on a closed allocator.
     */
    final BufferAllocator allocator = new RootAllocator();

    ArrowStreamEntry(ZerobusSdk sdk, ZerobusArrowStream stream, Schema schema) {
      super(sdk);
      this.stream = stream;
      this.schema = schema;
    }

    @Override
    long ingest(String recordJson) throws ZerobusException {
      return ingestBatch(Collections.singletonList(recordJson))
          .orElseThrow(
              () ->
                  Status.INTERNAL
                      .withDescription("ingestBatch returned no offset for a one-row batch")
                      .asRuntimeException());
    }

    @Override
    Optional<Long> ingestBatch(List<String> recordJsons) throws ZerobusException {
      VectorSchemaRoot built;
      try {
        built = Records.batch(schema, allocator, recordJsons);
      } catch (RuntimeException e) {
        throw new HarnessFault(e);
      }
      try (VectorSchemaRoot batch = built) {
        return stream.ingestBatch(batch);
      }
    }

    @Override
    void waitForOffset(long offset) throws ZerobusException {
      stream.waitForOffset(offset);
    }

    @Override
    void flush() throws ZerobusException {
      stream.flush();
    }

    @Override
    void closeStream() throws ZerobusException {
      stream.close();
    }

    @Override
    void release() throws ZerobusException {
      try {
        super.release();
      } finally {
        allocator.close();
      }
    }
  }

  /** The SDK's reply to one call: {@code value} on success, or {@code error} when the SDK rejected it. */
  static final class SdkReply<T> {
    final T value;
    final SdkError error;

    private SdkReply(T value, SdkError error) {
      this.value = value;
      this.error = error;
    }
  }

  /**
   * A harness-side input conversion failed (record JSON or schema the harness could not turn into an
   * SDK input). The SDK was not called, so this maps onto a gRPC status, not an {@code SdkError}.
   */
  static final class HarnessFault extends RuntimeException {
    HarnessFault(Throwable cause) {
      super(cause.getMessage(), cause);
    }
  }

  /** One SDK call on a stream. */
  @FunctionalInterface
  interface SdkCall<T> {
    T call() throws ZerobusException;
  }

  /**
   * Runs one SDK call under the stream's lock. Anything the SDK throws becomes the reply's error. A
   * {@link HarnessFault} or a harness-built gRPC status propagates and maps onto a gRPC status.
   */
  static <T> SdkReply<T> callLocked(StreamEntry entry, SdkCall<T> call) {
    synchronized (entry.lock) {
      try {
        return new SdkReply<>(call.call(), null);
      } catch (HarnessFault | StatusRuntimeException e) {
        throw e;
      } catch (ZerobusException | RuntimeException e) {
        return new SdkReply<>(null, sdkError(e));
      }
    }
  }

  HarnessService(CountDownLatch shutdownRequested) {
    this.shutdownRequested = shutdownRequested;
  }

  @Override
  public void createStream(CreateStreamRequest req, StreamObserver<CreateStreamResponse> out) {
    try {
      checkSliceSupported(req.getProtocol(), req.getFormat());

      // Fail closed on an object-encoding mode the harness does not wire: the Java JSON path
      // ingests the record string as-is (no native-object path). Proto object encoding is wired
      // (protoOpener). Answer Unwired; the orchestrator checks it against its capability table.
      if (req.getFormat() == RecordFormat.RECORD_FORMAT_JSON && req.getJsonAsObject()) {
        out.onNext(
            CreateStreamResponse.newBuilder()
                .setUnwired(
                    Unwired.newBuilder()
                        .setReason("Java JSON ingest takes the record string as-is, no native-object path"))
                .build());
        out.onCompleted();
        return;
      }

      logger.info(
          "CreateStream protocol={} endpoint={} table={}",
          req.getProtocol(),
          req.getServerEndpoint(),
          req.getTablePath());
      // Harness-side schema decoding runs first. A failure here is a harness fault (gRPC status).
      StreamOpener opener;
      if (req.getProtocol() == Protocol.PROTOCOL_ARROW_FLIGHT) {
        opener = arrowOpener(req);
      } else if (req.getFormat() == RecordFormat.RECORD_FORMAT_JSON) {
        opener = jsonOpener(req);
      } else if (req.getFormat() == RecordFormat.RECORD_FORMAT_AVRO) {
        opener = avroOpener(req);
      } else {
        opener = protoOpener(req);
      }

      // From here on the calls are the SDK's: anything it throws is its rejection, sent in-band.
      // Building the test SDK is harness setup, not the action under test: a failure (e.g. a JNI
      // library built without the `testing` feature) is a build fault, not an SDK rejection.
      ZerobusSdk sdk;
      try {
        // The mock is a local plaintext server, so no TLS (`http://`) and no auth headers.
        sdk = ConformanceTestingAccess.createNoTlsSdk("http://" + req.getServerEndpoint());
      } catch (ZerobusException e) {
        throw Status.FAILED_PRECONDITION
            .withDescription("cannot create the no-TLS test SDK: " + e.getMessage())
            .withCause(e)
            .asRuntimeException();
      }
      StreamEntry entry;
      try {
        entry = opener.open(sdk);
      } catch (StatusRuntimeException e) {
        closeQuietly(sdk);
        throw e;
      } catch (Exception e) {
        closeQuietly(sdk);
        // stream_id stays unset.
        out.onNext(CreateStreamResponse.newBuilder().setError(sdkError(e)).build());
        out.onCompleted();
        return;
      } catch (Throwable t) {
        closeQuietly(sdk);
        throw t;
      }

      String streamId = "stream-" + nextStreamId.getAndIncrement();
      streams.put(streamId, entry);
      out.onNext(CreateStreamResponse.newBuilder().setStreamId(streamId).build());
      out.onCompleted();
    } catch (Throwable t) {
      out.onError(toStatus(t));
    }
  }

  /** Opens an SDK stream from already-decoded harness inputs. */
  @FunctionalInterface
  interface StreamOpener {
    StreamEntry open(ZerobusSdk sdk) throws Exception;
  }

  /** Parses the proto writer schema; the returned opener opens the gRPC stream. */
  private static StreamOpener protoOpener(CreateStreamRequest req)
      throws InvalidProtocolBufferException, DescriptorValidationException {
    Descriptor descriptor = Records.messageDescriptor(req.getFileDescriptorProtoBytes());
    return sdk -> {
      ProtoStreamEntry entry =
          new ProtoStreamEntry(
              sdk,
              awaitStream(
                  sdk.streamBuilder()
                      .table(req.getTablePath())
                      .headersProvider(NO_AUTH_HEADERS)
                      .compiledProto(descriptor.toProto())
                      .build()),
              descriptor);
      entry.preencoded = req.getPreencoded();
      return entry;
    };
  }

  /** The returned opener opens the gRPC JSON stream; the SDK takes the record string as-is. */
  private static StreamOpener jsonOpener(CreateStreamRequest req) {
    return sdk ->
        new JsonStreamEntry(
            sdk,
            awaitStream(
                sdk.streamBuilder()
                    .table(req.getTablePath())
                    .headersProvider(NO_AUTH_HEADERS)
                    .json()
                    .build()));
  }

  /** Parses the Avro writer schema; the returned opener opens the gRPC Avro stream. */
  private static StreamOpener avroOpener(CreateStreamRequest req) {
    org.apache.avro.Schema avroSchema =
        new org.apache.avro.Schema.Parser().parse(req.getAvroSchemaJson());
    return sdk ->
        new AvroStreamEntry(
            sdk,
            awaitStream(
                sdk.streamBuilder()
                    .table(req.getTablePath())
                    .headersProvider(NO_AUTH_HEADERS)
                    .avro(req.getAvroSchemaJson())
                    .build()),
            avroSchema);
  }

  /** Decodes the Arrow schema from IPC; the returned opener opens the Arrow Flight stream. */
  private static StreamOpener arrowOpener(CreateStreamRequest req) throws Exception {
    Schema schema = Records.arrowSchema(req.getArrowSchemaIpc());
    return sdk ->
        new ArrowStreamEntry(
            sdk,
            awaitStream(
                sdk.streamBuilder()
                    .table(req.getTablePath())
                    .headersProvider(NO_AUTH_HEADERS)
                    .arrow(schema)
                    .build()),
            schema);
  }

  private static void closeQuietly(ZerobusSdk sdk) {
    if (sdk == null) {
      return;
    }
    try {
      sdk.close();
    } catch (RuntimeException e) {
      logger.warn("closing SDK after a failed create failed: {}", e.toString());
    }
  }

  /**
   * Blocks on a stream-creation future and rethrows the SDK's failure unchanged (the caller reports
   * it in-band). Only an interrupt is a harness fault.
   */
  private static <T> T awaitStream(CompletableFuture<T> future) throws Exception {
    try {
      return future.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw Status.CANCELLED.withDescription("interrupted").asRuntimeException();
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      while (cause instanceof CompletionException && cause.getCause() != null) {
        cause = cause.getCause();
      }
      if (cause instanceof Exception) {
        throw (Exception) cause;
      }
      throw e;
    }
  }

  /**
   * Maps anything the SDK threw onto the contract's {@code SdkError}. The message passes through
   * verbatim. {@code retryable} follows the SDK's own classification: a {@link ZerobusException} is
   * retryable unless it is a {@link NonRetriableException}; a plain runtime exception (the SDK's
   * argument and state checks) is non-retryable.
   */
  static SdkError sdkError(Exception e) {
    return SdkError.newBuilder()
        // A null message becomes "": the SdkError's presence, not its text, marks the failure.
        .setMessage(Optional.ofNullable(e.getMessage()).orElse(""))
        .setRetryable(e instanceof ZerobusException && !(e instanceof NonRetriableException))
        .build();
  }

  @Override
  public void ingestRecord(IngestRecordRequest req, StreamObserver<IngestRecordResponse> out) {
    try {
      StreamEntry entry = lookup(req.getStreamId());
      SdkReply<Long> reply =
          callLocked(
              entry,
              () -> entry.preencoded ? entry.ingestBytes(req.getRecordBytes()) : entry.ingest(req.getRecordJson()));
      IngestRecordResponse.Builder response = IngestRecordResponse.newBuilder();
      if (reply.error != null) {
        response.setError(reply.error);
      } else {
        response.setOffset(reply.value);
      }
      out.onNext(response.build());
      out.onCompleted();
    } catch (Throwable t) {
      out.onError(toStatus(t));
    }
  }

  /**
   * Queues the batch through the SDK's batch ingest, which returns one offset for the whole batch.
   * The response carries that offset, or the SDK's error. The SDK gives an empty batch no offset, so
   * the harness rejects it as INVALID_ARGUMENT.
   */
  @Override
  public void ingestRecords(IngestRecordsRequest req, StreamObserver<IngestRecordsResponse> out) {
    try {
      StreamEntry entry = lookup(req.getStreamId());
      SdkReply<Optional<Long>> reply =
          callLocked(
              entry,
              () ->
                  entry.preencoded
                      ? entry.ingestBytesBatch(req.getRecordBytesList())
                      : entry.ingestBatch(req.getRecordJsonList()));
      IngestRecordsResponse.Builder response = IngestRecordsResponse.newBuilder();
      if (reply.error != null) {
        response.setError(reply.error);
      } else if (!reply.value.isPresent()) {
        throw Status.INVALID_ARGUMENT
            .withDescription("batch is empty: the SDK assigns no offset to an empty batch")
            .asRuntimeException();
      } else {
        response.setOffset(reply.value.get());
      }
      out.onNext(response.build());
      out.onCompleted();
    } catch (Throwable t) {
      out.onError(toStatus(t));
    }
  }

  @Override
  public void awaitWriteCompleted(AwaitRequest req, StreamObserver<AwaitResponse> out) {
    try {
      StreamEntry entry = lookup(req.getStreamId());
      SdkReply<Void> reply =
          callLocked(
              entry,
              () -> {
                entry.waitForOffset(req.getOffset());
                return null;
              });
      AwaitResponse.Builder response = AwaitResponse.newBuilder();
      // An unset error means the write was acknowledged.
      if (reply.error != null) {
        response.setError(reply.error);
      }
      out.onNext(response.build());
      out.onCompleted();
    } catch (Throwable t) {
      out.onError(toStatus(t));
    }
  }

  @Override
  public void flush(FlushRequest req, StreamObserver<ActionResponse> out) {
    try {
      StreamEntry entry = lookup(req.getStreamId());
      SdkReply<Void> reply =
          callLocked(
              entry,
              () -> {
                entry.flush();
                return null;
              });
      ActionResponse.Builder response = ActionResponse.newBuilder();
      if (reply.error != null) {
        response.setError(reply.error);
      }
      out.onNext(response.build());
      out.onCompleted();
    } catch (Throwable t) {
      out.onError(toStatus(t));
    }
  }

  @Override
  public void close(CloseRequest req, StreamObserver<ActionResponse> out) {
    try {
      // The entry stays registered after close, so later calls on this id reach the SDK. Only an id
      // that was never created is NOT_FOUND. The SDK handle is released at shutdown (closeAll).
      StreamEntry entry = lookup(req.getStreamId());
      SdkReply<Void> reply =
          callLocked(
              entry,
              () -> {
                entry.closeStream();
                return null;
              });
      ActionResponse.Builder response = ActionResponse.newBuilder();
      if (reply.error != null) {
        response.setError(reply.error);
      }
      logger.info("stream closed: {}", req.getStreamId());
      out.onNext(response.build());
      out.onCompleted();
    } catch (Throwable t) {
      out.onError(toStatus(t));
    }
  }

  @Override
  public void shutdown(Empty req, StreamObserver<Empty> out) {
    logger.info("Shutdown RPC received");
    // The server finishes this response before exiting (graceful shutdown, see Main).
    shutdownRequested.countDown();
    out.onNext(Empty.getDefaultInstance());
    out.onCompleted();
  }

  /** Releases every stream still registered. Called from Main during shutdown. */
  void closeAll() {
    for (Map.Entry<String, StreamEntry> e : streams.entrySet()) {
      synchronized (e.getValue().lock) {
        try {
          e.getValue().release();
        } catch (Throwable t) {
          logger.warn("closing stream {} failed: {}", e.getKey(), t.toString());
        }
      }
    }
  }

  private StreamEntry lookup(String streamId) {
    StreamEntry entry = streams.get(streamId);
    if (entry == null) {
      throw Status.NOT_FOUND
          .withDescription("unknown stream_id '" + streamId + "'")
          .asRuntimeException();
    }
    return entry;
  }

  /**
   * Rejects every protocol/format combination this harness does not support. An invalid pairing is
   * INVALID_ARGUMENT.
   */
  static void checkSliceSupported(Protocol protocol, RecordFormat format) {
    if (protocol == Protocol.PROTOCOL_GRPC && format == RecordFormat.RECORD_FORMAT_PROTO) {
      return;
    }
    if (protocol == Protocol.PROTOCOL_ARROW_FLIGHT && format == RecordFormat.RECORD_FORMAT_ARROW) {
      return;
    }
    if (protocol == Protocol.PROTOCOL_GRPC && format == RecordFormat.RECORD_FORMAT_JSON) {
      return;
    }
    if (protocol == Protocol.PROTOCOL_GRPC && format == RecordFormat.RECORD_FORMAT_AVRO) {
      return;
    }
    if (protocol == Protocol.PROTOCOL_GRPC && format == RecordFormat.RECORD_FORMAT_ARROW) {
      throw Status.INVALID_ARGUMENT
          .withDescription("GRPC + ARROW is not a valid pairing; ARROW rides ARROW_FLIGHT")
          .asRuntimeException();
    }
    if (protocol == Protocol.PROTOCOL_ARROW_FLIGHT) {
      throw Status.INVALID_ARGUMENT
          .withDescription("ARROW_FLIGHT carries only the ARROW format")
          .asRuntimeException();
    }
    throw Status.INVALID_ARGUMENT
        .withDescription("protocol and format must be specified")
        .asRuntimeException();
  }

  /**
   * Maps a harness fault (failed input conversion or a harness-built status) onto a gRPC status.
   * Never used for an SDK exception: those go in-band via {@link #sdkError}.
   */
  static StatusRuntimeException toStatus(Throwable t) {
    if (t instanceof StatusRuntimeException) {
      return (StatusRuntimeException) t;
    }
    if (t instanceof HarnessFault && t.getCause() != null) {
      t = t.getCause();
    }
    if (t instanceof InvalidProtocolBufferException || t instanceof DescriptorValidationException) {
      return Status.INVALID_ARGUMENT.withDescription(t.getMessage()).withCause(t).asRuntimeException();
    }
    if (t instanceof IllegalArgumentException) {
      return Status.INVALID_ARGUMENT.withDescription(t.getMessage()).withCause(t).asRuntimeException();
    }
    if (t instanceof IllegalStateException) {
      return Status.FAILED_PRECONDITION.withDescription(t.getMessage()).withCause(t).asRuntimeException();
    }
    return Status.INTERNAL.withDescription(String.valueOf(t.getMessage())).withCause(t).asRuntimeException();
  }
}
