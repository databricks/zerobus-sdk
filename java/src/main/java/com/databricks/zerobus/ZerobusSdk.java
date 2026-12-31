package com.databricks.zerobus;

import com.google.protobuf.Message;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The main entry point for the Zerobus SDK.
 *
 * <p>This class provides methods to create streams for ingesting records into Databricks tables. It
 * handles authentication, connection management, and stream lifecycle operations.
 *
 * <p>The SDK uses a native Rust implementation via JNI for optimal performance. The native library
 * is loaded automatically when the SDK is first used.
 *
 * <h3>Resource Management</h3>
 *
 * <p>This class holds native resources that are not automatically released by the garbage
 * collector. You <b>must</b> call {@link #close()} when done to avoid native memory leaks. Use
 * try-with-resources for automatic cleanup:
 *
 * <pre>{@code
 * try (ZerobusSdk sdk = new ZerobusSdk(serverEndpoint, unityCatalogEndpoint)) {
 *     // Use the SDK
 * }
 * }</pre>
 *
 * <h3>Thread Safety</h3>
 *
 * <p>This class is <b>not thread-safe</b>. Each instance should be used from a single thread, or
 * external synchronization must be provided. Do not call {@link #close()} concurrently with other
 * methods.
 *
 * <h3>Example Usage</h3>
 *
 * <p>Use {@link #streamBuilder()} to create streams. Find cloud-specific endpoint formats in the <a
 * href="https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id">connection
 * URL table</a>:
 *
 * <pre>{@code
 * try (ZerobusSdk sdk = new ZerobusSdk(
 *         serverEndpoint,
 *         workspaceUrl)) {
 *
 *     // For Protocol Buffer ingestion:
 *     try (ZerobusProtoStream protoStream = sdk.streamBuilder()
 *             .table("catalog.schema.table")
 *             .oauth(clientId, clientSecret)
 *             .compiledProto(descriptorProto)
 *             .build()
 *             .join()) {
 *         protoStream.ingestRecordOffset(myProtoMessage);
 *     }
 *
 *     // For JSON ingestion:
 *     try (ZerobusJsonStream jsonStream = sdk.streamBuilder()
 *             .table("catalog.schema.table")
 *             .oauth(clientId, clientSecret)
 *             .json()
 *             .build()
 *             .join()) {
 *         jsonStream.ingestRecordOffset(myObject, gson::toJson);
 *     }
 * }
 * }</pre>
 *
 * @see StreamBuilder
 * @see ZerobusJsonStream
 * @see ZerobusProtoStream
 * @see StreamConfigurationOptions
 */
public class ZerobusSdk implements AutoCloseable {
  private static final Logger logger = LoggerFactory.getLogger(ZerobusSdk.class);

  // Ensure native library is loaded.
  static {
    NativeLoader.ensureLoaded();
    // Initialize the stream base classes now, so a failed init can't strand a handle in wrap.
    BaseZerobusStream.initialize();
    BasePersistentStream.initialize();
  }

  private static final StreamConfigurationOptions DEFAULT_OPTIONS =
      StreamConfigurationOptions.getDefault();

  private static final ArrowStreamConfigurationOptions DEFAULT_ARROW_OPTIONS =
      ArrowStreamConfigurationOptions.getDefault();

  // Native handle to the Rust SDK object.
  private volatile long nativeHandle;

  private final String serverEndpoint;
  private final String unityCatalogEndpoint;

  /**
   * Creates a new ZerobusSdk instance.
   *
   * @param serverEndpoint The gRPC endpoint URL for the Zerobus service.
   * @param unityCatalogEndpoint The Databricks workspace URL, used for Unity Catalog and OAuth.
   * @throws ZerobusException if the SDK cannot be initialized
   */
  public ZerobusSdk(String serverEndpoint, String unityCatalogEndpoint) {
    this(serverEndpoint, unityCatalogEndpoint, null);
  }

  /**
   * Creates a new ZerobusSdk instance with configurable connection ownership.
   *
   * @param serverEndpoint The gRPC endpoint URL for the Zerobus service.
   * @param unityCatalogEndpoint The Databricks workspace URL, used for Unity Catalog and OAuth.
   * @param connectionPerStream Whether every JSON/protobuf stream receives a dedicated gRPC
   *     connection. Pass {@code false} to share one connection across streams.
   * @throws ZerobusException if the SDK cannot be initialized
   */
  public ZerobusSdk(
      String serverEndpoint, String unityCatalogEndpoint, boolean connectionPerStream) {
    this(serverEndpoint, unityCatalogEndpoint, null, connectionPerStream);
  }

  /**
   * Creates a new ZerobusSdk instance with an optional application identifier.
   *
   * @param serverEndpoint The gRPC endpoint URL for the Zerobus service.
   * @param unityCatalogEndpoint The Databricks workspace URL, used for Unity Catalog and OAuth.
   * @param applicationName Optional application identifier appended to the HTTP {@code user-agent}
   *     header, conventionally {@code "<product>/<version>"} (e.g. {@code "my-app/1.0"}). When set,
   *     the header becomes {@code "zerobus-sdk-java/<version> <applicationName>"}. Pass {@code
   *     null} to omit.
   * @throws ZerobusException if the SDK cannot be initialized
   */
  public ZerobusSdk(String serverEndpoint, String unityCatalogEndpoint, String applicationName) {
    this.serverEndpoint = serverEndpoint;
    this.unityCatalogEndpoint = unityCatalogEndpoint;
    this.nativeHandle = nativeCreate(serverEndpoint, unityCatalogEndpoint, applicationName);
    if (this.nativeHandle == 0) {
      throw new RuntimeException("Failed to create native SDK instance");
    }
    logger.debug("ZerobusSdk created for endpoint: {}", serverEndpoint);
  }

  /**
   * Creates a new ZerobusSdk instance with an optional application identifier and configurable
   * connection ownership.
   *
   * @param serverEndpoint The gRPC endpoint URL for the Zerobus service.
   * @param unityCatalogEndpoint The Databricks workspace URL, used for Unity Catalog and OAuth.
   * @param applicationName Optional application identifier appended to the HTTP {@code user-agent}
   *     header, or {@code null} to omit.
   * @param connectionPerStream Whether every JSON/protobuf stream receives a dedicated gRPC
   *     connection. This is {@code true} in the other constructors; pass {@code false} to share one
   *     connection across streams.
   * @throws ZerobusException if the SDK cannot be initialized
   */
  public ZerobusSdk(
      String serverEndpoint,
      String unityCatalogEndpoint,
      String applicationName,
      boolean connectionPerStream) {
    this.serverEndpoint = serverEndpoint;
    this.unityCatalogEndpoint = unityCatalogEndpoint;
    this.nativeHandle =
        nativeCreateWithConnectionPerStream(
            serverEndpoint, unityCatalogEndpoint, applicationName, connectionPerStream);
    if (this.nativeHandle == 0) {
      throw new RuntimeException("Failed to create native SDK instance");
    }
    logger.debug("ZerobusSdk created for endpoint: {}", serverEndpoint);
  }

  ZerobusSdk(
      String serverEndpoint,
      String unityCatalogEndpoint,
      String applicationName,
      String producerId,
      boolean connectionPerStream,
      TlsOptions tlsOptions) {
    this.serverEndpoint = serverEndpoint;
    this.unityCatalogEndpoint = unityCatalogEndpoint;
    logger.debug("Creating ZerobusSdk for endpoint: {}", serverEndpoint);
    this.nativeHandle =
        nativeCreateWithOptions(
            serverEndpoint,
            unityCatalogEndpoint,
            applicationName,
            producerId,
            connectionPerStream,
            tlsOptions);
    if (this.nativeHandle == 0) {
      throw new RuntimeException("Failed to create native SDK instance");
    }
  }

  /**
   * Returns a fluent {@link ZerobusSdkBuilder} for creating an SDK. Use it to set TLS options or a
   * producer id, which the constructors cannot express.
   *
   * @return a new SDK builder
   * @see ZerobusSdkBuilder
   * @see TlsOptions
   */
  public static ZerobusSdkBuilder builder() {
    return new ZerobusSdkBuilder();
  }

  /**
   * TESTING ONLY. Creates an SDK that connects over plaintext gRPC (no TLS) to an {@code http://}
   * endpoint, for conformance harnesses and local tests against a mock server. Requires a native
   * library built with the {@code testing} cargo feature; otherwise a {@link ZerobusException} is
   * thrown when the native handle is created.
   *
   * @param serverEndpoint Plaintext endpoint, e.g. {@code http://127.0.0.1:50051}.
   * @return a new SDK instance. Call {@link #close()} when done.
   * @throws ZerobusException if the native SDK cannot be created (for example, the native library
   *     was built without the {@code testing} feature)
   */
  static ZerobusSdk forTestingNoTls(String serverEndpoint) throws ZerobusException {
    long handle = nativeCreateNoTls(serverEndpoint);
    if (handle == 0) {
      throw new ZerobusException("Failed to create native SDK instance");
    }
    return new ZerobusSdk(handle, serverEndpoint, "");
  }

  private ZerobusSdk(long handle, String serverEndpoint, String unityCatalogEndpoint) {
    this.nativeHandle = handle;
    this.serverEndpoint = serverEndpoint;
    this.unityCatalogEndpoint = unityCatalogEndpoint;
  }

  // ==================== Stream Builder ====================

  /**
   * Returns a fluent {@link StreamBuilder} for creating a stream on this SDK.
   *
   * <p>This is the recommended way to create streams. It supports JSON, Protocol Buffer, and Arrow
   * Flight streams via a single chainable API.
   *
   * @return a new stream builder bound to this SDK
   * @see StreamBuilder
   */
  public StreamBuilder streamBuilder() {
    return new StreamBuilder(this);
  }

  /**
   * Returns a fluent {@link PersistentStreamBuilder} for creating or resuming a persistent (Eos)
   * stream on this SDK.
   *
   * <p><b>Beta:</b> the persistent stream API in the Rust core can change in a minor release.
   *
   * <p>A persistent stream records its identity and committed offset on the server. Save its stream
   * ID and call {@code resume(streamId)} to reconnect to the same stream after a restart.
   * Persistent streams support the JSON and Protocol Buffer record formats.
   *
   * @return a new persistent stream builder bound to this SDK
   * @see PersistentStreamBuilder
   */
  public PersistentStreamBuilder persistentStreamBuilder() {
    return new PersistentStreamBuilder(this);
  }

  // ==================== OAuth Token ====================

  /**
   * Fetches the table-scoped OAuth token the SDK uses for its streams, e.g. for a Kafka client's
   * SASL/OAUTHBEARER. Every call mints a new token. Blocks for at most 30 seconds.
   *
   * @throws NullPointerException if any argument is null
   * @throws NonRetriableException if the input is invalid or the request is rejected
   * @throws ZerobusException if the token endpoint fails or times out
   */
  public static OAuthToken getToken(
      String workspaceUrl,
      String tableName,
      String clientId,
      String clientSecret,
      String workspaceId)
      throws ZerobusException {
    Objects.requireNonNull(workspaceUrl, "workspaceUrl");
    Objects.requireNonNull(tableName, "tableName");
    Objects.requireNonNull(clientId, "clientId");
    Objects.requireNonNull(clientSecret, "clientSecret");
    Objects.requireNonNull(workspaceId, "workspaceId");
    long[] expiresAtOut = new long[1];
    String accessToken =
        nativeGetToken(workspaceUrl, tableName, clientId, clientSecret, workspaceId, expiresAtOut);
    Instant expiresAt = expiresAtOut[0] == 0 ? null : Instant.ofEpochMilli(expiresAtOut[0]);
    return new OAuthToken(accessToken, expiresAt);
  }

  // ==================== Proto Stream Creation ====================

  /**
   * Creates a new Protocol Buffer stream for ingesting proto records into a table.
   *
   * <p>Example usage:
   *
   * <pre>{@code
   * try (ZerobusProtoStream stream = sdk.streamBuilder()
   *         .table("catalog.schema.table")
   *         .oauth(clientId, clientSecret)
   *         .compiledProto(MyProto.getDescriptor().toProto())
   *         .build()
   *         .join()) {
   *     for (MyProto record : records) {
   *         stream.ingestRecordOffset(record);
   *     }
   *     stream.flush();
   * }
   * }</pre>
   *
   * @param tableName The fully qualified table name (catalog.schema.table).
   * @param descriptorProto The Protocol Buffer descriptor proto for the message type.
   * @param clientId The OAuth client ID for authentication.
   * @param clientSecret The OAuth client secret for authentication.
   * @return A CompletableFuture that completes with the ZerobusProtoStream when the stream is
   *     ready.
   * @deprecated Use {@link #streamBuilder()} instead, for example {@code
   *     sdk.streamBuilder().table(tableName).oauth(clientId,
   *     clientSecret).compiledProto(descriptorProto).build()}. This method will be removed in the
   *     next major release.
   */
  @Deprecated
  public CompletableFuture<ZerobusProtoStream> createProtoStream(
      String tableName,
      com.google.protobuf.DescriptorProtos.DescriptorProto descriptorProto,
      String clientId,
      String clientSecret) {
    return createProtoStreamInternal(
        tableName, descriptorProto, clientId, clientSecret, null, DEFAULT_OPTIONS);
  }

  /**
   * Creates a new Protocol Buffer stream for ingesting proto records into a table with custom
   * options.
   *
   * @param tableName The fully qualified table name (catalog.schema.table).
   * @param descriptorProto The Protocol Buffer descriptor proto for the message type.
   * @param clientId The OAuth client ID for authentication.
   * @param clientSecret The OAuth client secret for authentication.
   * @param options Configuration options for the stream.
   * @return A CompletableFuture that completes with the ZerobusProtoStream when the stream is
   *     ready.
   * @deprecated Use {@link #streamBuilder()} instead, for example {@code
   *     sdk.streamBuilder().table(tableName).oauth(clientId,
   *     clientSecret).compiledProto(descriptorProto).build()}. This method will be removed in the
   *     next major release.
   */
  @Deprecated
  public CompletableFuture<ZerobusProtoStream> createProtoStream(
      String tableName,
      com.google.protobuf.DescriptorProtos.DescriptorProto descriptorProto,
      String clientId,
      String clientSecret,
      StreamConfigurationOptions options) {
    return createProtoStreamInternal(
        tableName, descriptorProto, clientId, clientSecret, null, options);
  }

  /**
   * Shared implementation for creating a Protocol Buffer stream. Used by {@link #streamBuilder()}
   * and the deprecated {@code createProtoStream} overloads.
   */
  CompletableFuture<ZerobusProtoStream> createProtoStreamInternal(
      String tableName,
      com.google.protobuf.DescriptorProtos.DescriptorProto descriptorProto,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider,
      StreamConfigurationOptions options) {

    ensureOpen();

    StreamConfigurationOptions effectiveOptions = options != null ? options : DEFAULT_OPTIONS;

    logger.debug("Creating Proto stream for table: {}", tableName);

    byte[] descriptorProtoBytes = descriptorProto.toByteArray();
    String effectiveClientId = headersProvider == null ? clientId : "";
    String effectiveClientSecret = headersProvider == null ? clientSecret : "";

    CompletableFuture<Long> handleFuture =
        createNativeStream(
            nativeHandle,
            tableName,
            descriptorProtoBytes,
            null,
            effectiveClientId,
            effectiveClientSecret,
            headersProvider,
            effectiveOptions,
            RecordFormat.PROTO.code());

    return adoptStream(
        handleFuture,
        tableName,
        "Failed to create proto stream: null handle returned",
        BaseZerobusStream::nativeDestroy,
        handle -> {
          return new ZerobusProtoStream(
              handle,
              tableName,
              effectiveOptions,
              descriptorProtoBytes,
              effectiveClientId,
              effectiveClientSecret,
              headersProvider);
        },
        stream -> stream.discardFailedRecreation());
  }

  // ==================== JSON Stream Creation ====================

  /**
   * Creates a new JSON stream for ingesting JSON records into a table.
   *
   * <p>Example usage:
   *
   * <pre>{@code
   * try (ZerobusJsonStream stream = sdk.streamBuilder()
   *         .table("catalog.schema.table")
   *         .oauth(clientId, clientSecret)
   *         .json()
   *         .build()
   *         .join()) {
   *     // Main: Ingest objects with a serializer
   *     Gson gson = new Gson();
   *     for (MyData record : records) {
   *         stream.ingestRecordOffset(record, gson::toJson);
   *     }
   *     stream.flush();
   *
   *     // Or: Ingest raw JSON strings
   *     stream.ingestRecordOffset("{\"field\": \"value\"}");
   *     stream.flush();
   * }
   * }</pre>
   *
   * @param tableName The fully qualified table name (catalog.schema.table).
   * @param clientId The OAuth client ID for authentication.
   * @param clientSecret The OAuth client secret for authentication.
   * @return A CompletableFuture that completes with the ZerobusJsonStream when the stream is ready.
   * @deprecated Use {@link #streamBuilder()} instead, for example {@code
   *     sdk.streamBuilder().table(tableName).oauth(clientId, clientSecret).json().build()}. This
   *     method will be removed in the next major release.
   */
  @Deprecated
  public CompletableFuture<ZerobusJsonStream> createJsonStream(
      String tableName, String clientId, String clientSecret) {
    return createJsonStreamInternal(tableName, clientId, clientSecret, null, DEFAULT_OPTIONS);
  }

  /**
   * Creates a new JSON stream for ingesting JSON records into a table with custom options.
   *
   * @param tableName The fully qualified table name (catalog.schema.table).
   * @param clientId The OAuth client ID for authentication.
   * @param clientSecret The OAuth client secret for authentication.
   * @param options Configuration options for the stream.
   * @return A CompletableFuture that completes with the ZerobusJsonStream when the stream is ready.
   * @deprecated Use {@link #streamBuilder()} instead, for example {@code
   *     sdk.streamBuilder().table(tableName).oauth(clientId, clientSecret).json().build()}. This
   *     method will be removed in the next major release.
   */
  @Deprecated
  public CompletableFuture<ZerobusJsonStream> createJsonStream(
      String tableName, String clientId, String clientSecret, StreamConfigurationOptions options) {
    return createJsonStreamInternal(tableName, clientId, clientSecret, null, options);
  }

  /**
   * Shared implementation for creating a JSON stream. Used by {@link #streamBuilder()} and the
   * deprecated {@code createJsonStream} overloads.
   */
  CompletableFuture<ZerobusJsonStream> createJsonStreamInternal(
      String tableName,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider,
      StreamConfigurationOptions options) {

    ensureOpen();

    StreamConfigurationOptions effectiveOptions = options != null ? options : DEFAULT_OPTIONS;
    String effectiveClientId = headersProvider == null ? clientId : "";
    String effectiveClientSecret = headersProvider == null ? clientSecret : "";

    logger.debug("Creating JSON stream for table: {}", tableName);

    CompletableFuture<Long> handleFuture =
        createNativeStream(
            nativeHandle,
            tableName,
            null,
            null,
            effectiveClientId,
            effectiveClientSecret,
            headersProvider,
            effectiveOptions,
            RecordFormat.JSON.code());

    return adoptStream(
        handleFuture,
        tableName,
        "Failed to create JSON stream: null handle returned",
        BaseZerobusStream::nativeDestroy,
        handle -> {
          return new ZerobusJsonStream(
              handle,
              tableName,
              effectiveOptions,
              effectiveClientId,
              effectiveClientSecret,
              headersProvider);
        },
        stream -> stream.discardFailedRecreation());
  }

  // ==================== Persistent Stream Creation ====================

  /**
   * Shared implementation for creating or resuming a persistent JSON stream. Used by {@link
   * #persistentStreamBuilder()}. A {@code null} {@code resumeStreamId} creates a new stream. A
   * {@code null} {@code offsetIdSeed} leaves the offsets starting at 0.
   */
  CompletableFuture<ZerobusPersistentJsonStream> createPersistentJsonStreamInternal(
      String tableName,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider,
      StreamConfigurationOptions options,
      Long offsetIdSeed,
      String resumeStreamId) {

    ensureOpen();

    StreamConfigurationOptions effectiveOptions = options != null ? options : DEFAULT_OPTIONS;
    String effectiveClientId = headersProvider == null ? clientId : "";
    String effectiveClientSecret = headersProvider == null ? clientSecret : "";

    logger.debug(
        "{} persistent JSON stream for table: {}",
        resumeStreamId == null ? "Creating" : "Resuming",
        tableName);

    CompletableFuture<Long> handleFuture =
        nativeCreatePersistentStream(
            nativeHandle,
            tableName,
            null,
            effectiveClientId,
            effectiveClientSecret,
            headersProvider,
            effectiveOptions,
            RecordFormat.JSON.code(),
            resumeStreamId,
            offsetIdSeed == null ? 0L : offsetIdSeed,
            offsetIdSeed != null);

    return adoptStream(
        handleFuture,
        tableName,
        "Failed to create persistent JSON stream: null handle returned",
        BasePersistentStream::nativeDestroy,
        handle -> {
          return new ZerobusPersistentJsonStream(handle, tableName, effectiveOptions);
        },
        stream -> stream.discardUnreturnedStream());
  }

  /**
   * Shared implementation for creating or resuming a persistent Protocol Buffer stream. Used by
   * {@link #persistentStreamBuilder()}. A {@code null} {@code resumeStreamId} creates a new stream.
   * A {@code null} {@code offsetIdSeed} leaves the offsets starting at 0.
   */
  CompletableFuture<ZerobusPersistentProtoStream> createPersistentProtoStreamInternal(
      String tableName,
      com.google.protobuf.DescriptorProtos.DescriptorProto descriptorProto,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider,
      StreamConfigurationOptions options,
      Long offsetIdSeed,
      String resumeStreamId) {

    ensureOpen();

    StreamConfigurationOptions effectiveOptions = options != null ? options : DEFAULT_OPTIONS;
    String effectiveClientId = headersProvider == null ? clientId : "";
    String effectiveClientSecret = headersProvider == null ? clientSecret : "";

    logger.debug(
        "{} persistent Proto stream for table: {}",
        resumeStreamId == null ? "Creating" : "Resuming",
        tableName);

    CompletableFuture<Long> handleFuture =
        nativeCreatePersistentStream(
            nativeHandle,
            tableName,
            descriptorProto.toByteArray(),
            effectiveClientId,
            effectiveClientSecret,
            headersProvider,
            effectiveOptions,
            RecordFormat.PROTO.code(),
            resumeStreamId,
            offsetIdSeed == null ? 0L : offsetIdSeed,
            offsetIdSeed != null);

    return adoptStream(
        handleFuture,
        tableName,
        "Failed to create persistent proto stream: null handle returned",
        BasePersistentStream::nativeDestroy,
        handle -> {
          return new ZerobusPersistentProtoStream(handle, tableName, effectiveOptions);
        },
        stream -> stream.discardUnreturnedStream());
  }

  // ==================== Avro Stream Creation ====================

  /**
   * Shared implementation for creating an Avro stream. Used by {@link #streamBuilder()}.
   *
   * <p>Ingesting record objects requires Java 11+ and the {@code org.apache.avro:avro} dependency
   * on the classpath; the pre-encoded {@code byte[]} path needs neither.
   */
  CompletableFuture<ZerobusAvroStream> createAvroStreamInternal(
      String tableName,
      String avroSchemaJson,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider,
      StreamConfigurationOptions options) {

    ensureOpen();

    StreamConfigurationOptions effectiveOptions = options != null ? options : DEFAULT_OPTIONS;
    String effectiveClientId = headersProvider == null ? clientId : "";
    String effectiveClientSecret = headersProvider == null ? clientSecret : "";

    logger.debug("Creating Avro stream for table: {}", tableName);

    // The native layer validates the writer schema; a bad one fails the future below.
    CompletableFuture<Long> handleFuture =
        createNativeStream(
            nativeHandle,
            tableName,
            null,
            avroSchemaJson,
            effectiveClientId,
            effectiveClientSecret,
            headersProvider,
            effectiveOptions,
            RecordFormat.AVRO.code());

    return adoptStream(
        handleFuture,
        tableName,
        "Failed to create Avro stream: null handle returned",
        BaseZerobusStream::nativeDestroy,
        handle -> {
          return new ZerobusAvroStream(
              handle,
              tableName,
              effectiveOptions,
              avroSchemaJson,
              effectiveClientId,
              effectiveClientSecret,
              headersProvider);
        },
        stream -> stream.discardFailedRecreation());
  }

  /**
   * Recreates an Avro stream from a closed stream, re-ingesting unacknowledged records.
   *
   * <p>The original stream must be closed before calling this method.
   *
   * <p>Only one successful recreate can replay records from a source stream. The returned future
   * completes exceptionally with a {@link NonRetriableException} if another recreate is in progress
   * or the source stream has already been recreated. Recreate the stream returned by the call that
   * succeeded.
   *
   * <p>A recreate can be retried if its new stream fails to open or to take the replay, or if the
   * caller completes the returned future (for example with {@code cancel} or {@code orTimeout})
   * before the new stream opens. Completing the future after replay starts does not stop replay.
   * Recreate the source again to learn the outcome. If {@code get(timeout, unit)} times out, cancel
   * the future; if {@code cancel} returns false, join it and close the stream. If the error says
   * "the stream is already being recreated", try again later. If it says "the stream was already
   * recreated", replay and flush succeeded, and the SDK closed the new stream, so create a new
   * stream for later records. Otherwise, the call can replay the records; some may be written twice
   * if the first replay sent them before failing.
   *
   * @param closedStream the closed stream to recreate
   * @return a future that completes with the new stream after unacked records are re-ingested
   * @throws IllegalStateException if the original stream is not closed, or close() has not returned
   *     yet
   */
  public CompletableFuture<ZerobusAvroStream> recreateStream(ZerobusAvroStream closedStream) {
    if (!closedStream.isClosedForRecreation()) {
      throw new IllegalStateException(
          "Stream must be closed, and close() must have returned, before recreation");
    }

    ensureOpen();

    RecreateGuard.ClaimResult claimResult = closedStream.tryClaimRecreation();
    if (claimResult.getFailure() != null) {
      return failedFuture(claimResult.getFailure());
    }
    RecreateGuard.Claim claim = claimResult.getClaim();

    List<EncodedBatch> unackedBatches;
    try {
      unackedBatches = closedStream.cacheAndReleaseUnackedBatches();
    } catch (ZerobusException e) {
      claim.release();
      return failedFuture(e);
    } catch (RuntimeException | Error e) {
      claim.release();
      throw e;
    }

    CompletableFuture<Long> handleFuture =
        openWithClaim(
            claim,
            () ->
                createNativeStream(
                    nativeHandle,
                    closedStream.getTableName(),
                    null,
                    closedStream.getAvroSchemaJson(),
                    closedStream.getClientId(),
                    closedStream.getClientSecret(),
                    closedStream.getHeadersProvider(),
                    closedStream.getOptions(),
                    RecordFormat.AVRO.code()));

    return releaseIfAbandoned(
        claim,
        closedStream.getTableName(),
        handleFuture.thenApply(
            handle -> {
              if (handle == null || handle == 0) {
                claim.release();
                throw new RuntimeException("Failed to recreate Avro stream: null handle returned");
              }
              ZerobusAvroStream newStream;
              try {
                newStream =
                    new ZerobusAvroStream(
                        handle,
                        closedStream.getTableName(),
                        closedStream.getOptions(),
                        closedStream.getAvroSchemaJson(),
                        closedStream.getClientId(),
                        closedStream.getClientSecret(),
                        closedStream.getHeadersProvider());
              } catch (Throwable e) {
                claim.release();
                destroyRecreateStreamHandle(handle, false);
                throw e;
              }
              if (!claim.startReplay()) {
                // The caller completed the result first, which freed the claim: don't replay.
                destroyRecreateStreamHandle(handle, false);
                throw new CancellationException("The recreate was abandoned");
              }

              boolean replaySucceeded = false;
              try {
                for (EncodedBatch batch : unackedBatches) {
                  newStream.ingestRecordsOffset(batch.getRecords());
                }
                newStream.flush();
                claim.complete();
                replaySucceeded = true;
              } catch (ZerobusException e) {
                throw new RuntimeException("Failed to re-ingest unacked records", e);
              } finally {
                if (!replaySucceeded) {
                  // The records are unconfirmed, so a retry may replay them, as recovery does.
                  claim.release();
                  newStream.discardFailedRecreation();
                }
              }

              return newStream;
            }),
        BaseZerobusStream::discardFailedRecreation);
  }

  // ==================== Legacy Stream Creation (Deprecated) ====================

  /**
   * Creates a new stream for ingesting Protocol Buffer records into a table.
   *
   * @param tableProperties Configuration for the target table including table name and record type
   *     information.
   * @param clientId The OAuth client ID for authentication.
   * @param clientSecret The OAuth client secret for authentication.
   * @param options Configuration options for the stream.
   * @param <RecordType> The type of records to be ingested (must extend Message).
   * @return A CompletableFuture that completes with the ZerobusStream when the stream is ready.
   * @deprecated Use {@link #streamBuilder()} instead.
   */
  @Deprecated
  public <RecordType extends Message> CompletableFuture<ZerobusStream<RecordType>> createStream(
      TableProperties<RecordType> tableProperties,
      String clientId,
      String clientSecret,
      StreamConfigurationOptions options) {

    ensureOpen();

    StreamConfigurationOptions effectiveOptions = options != null ? options : DEFAULT_OPTIONS;

    logger.debug("Creating Proto stream for table: {}", tableProperties.getTableName());

    byte[] descriptorProtoBytes = tableProperties.getDescriptorProto().toByteArray();

    CompletableFuture<Long> handleFuture =
        createNativeStream(
            nativeHandle,
            tableProperties.getTableName(),
            descriptorProtoBytes,
            null,
            clientId,
            clientSecret,
            null,
            effectiveOptions,
            RecordFormat.PROTO.code());

    return adoptStream(
        handleFuture,
        tableProperties.getTableName(),
        "Failed to create stream: null handle returned",
        BaseZerobusStream::nativeDestroy,
        handle -> {
          return new ZerobusStream<>(
              handle, tableProperties, effectiveOptions, clientId, clientSecret);
        },
        stream -> stream.discardFailedRecreation());
  }

  /**
   * Creates a new stream for ingesting Protocol Buffer records into a table with default options.
   *
   * @param tableProperties Configuration for the target table.
   * @param clientId The OAuth client ID for authentication.
   * @param clientSecret The OAuth client secret for authentication.
   * @param <RecordType> The type of records to be ingested (must extend Message).
   * @return A CompletableFuture that completes with the ZerobusStream when the stream is ready.
   * @deprecated Use {@link #streamBuilder()} instead.
   */
  @Deprecated
  public <RecordType extends Message> CompletableFuture<ZerobusStream<RecordType>> createStream(
      TableProperties<RecordType> tableProperties, String clientId, String clientSecret) {
    return this.createStream(tableProperties, clientId, clientSecret, DEFAULT_OPTIONS);
  }

  // ==================== Arrow Stream Creation ====================

  /**
   * Creates a new Arrow Flight stream for ingesting Arrow record batches into a table.
   *
   * @param tableName The fully qualified table name (catalog.schema.table).
   * @param schema The Arrow schema describing the columns of the target table.
   * @param clientId The OAuth client ID for authentication.
   * @param clientSecret The OAuth client secret for authentication.
   * @return A CompletableFuture that completes with the ZerobusArrowStream when the stream is
   *     ready.
   * @deprecated Use {@link #streamBuilder()} instead, for example {@code
   *     sdk.streamBuilder().table(tableName).oauth(clientId, clientSecret).arrow(schema).build()}.
   *     This method will be removed in the next major release.
   */
  @Deprecated
  public CompletableFuture<ZerobusArrowStream> createArrowStream(
      String tableName, Schema schema, String clientId, String clientSecret) {
    return createArrowStreamInternal(
        tableName, schema, clientId, clientSecret, null, DEFAULT_ARROW_OPTIONS);
  }

  /**
   * Creates a new Arrow Flight stream for ingesting Arrow record batches into a table with custom
   * options.
   *
   * @param tableName The fully qualified table name (catalog.schema.table).
   * @param schema The Arrow schema describing the columns of the target table.
   * @param clientId The OAuth client ID for authentication.
   * @param clientSecret The OAuth client secret for authentication.
   * @param options Configuration options for the Arrow stream.
   * @return A CompletableFuture that completes with the ZerobusArrowStream when the stream is
   *     ready.
   * @deprecated Use {@link #streamBuilder()} instead, for example {@code
   *     sdk.streamBuilder().table(tableName).oauth(clientId, clientSecret).arrow(schema).build()}.
   *     This method will be removed in the next major release.
   */
  @Deprecated
  public CompletableFuture<ZerobusArrowStream> createArrowStream(
      String tableName,
      Schema schema,
      String clientId,
      String clientSecret,
      ArrowStreamConfigurationOptions options) {
    return createArrowStreamInternal(tableName, schema, clientId, clientSecret, null, options);
  }

  /**
   * Shared implementation for creating an Arrow Flight stream. Used by {@link #streamBuilder()} and
   * the deprecated {@code createArrowStream} overloads.
   */
  CompletableFuture<ZerobusArrowStream> createArrowStreamInternal(
      String tableName,
      Schema schema,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider,
      ArrowStreamConfigurationOptions options) {

    ensureOpen();

    ArrowStreamConfigurationOptions effectiveOptions =
        options != null ? options : DEFAULT_ARROW_OPTIONS;
    String effectiveClientId = headersProvider == null ? clientId : "";
    String effectiveClientSecret = headersProvider == null ? clientSecret : "";

    logger.debug("Creating Arrow stream for table: {}", tableName);

    byte[] schemaIpc;
    try {
      schemaIpc = ZerobusArrowStream.serializeSchemaToIpc(schema);
    } catch (ZerobusException e) {
      CompletableFuture<ZerobusArrowStream> failed = new CompletableFuture<>();
      failed.completeExceptionally(e);
      return failed;
    }

    CompletableFuture<Long> handleFuture =
        createNativeArrowStream(
            nativeHandle,
            tableName,
            schemaIpc,
            effectiveClientId,
            effectiveClientSecret,
            headersProvider,
            effectiveOptions);

    return adoptStream(
        handleFuture,
        tableName,
        "Failed to create Arrow stream: null handle returned",
        ZerobusArrowStream::nativeDestroy,
        handle -> {
          return new ZerobusArrowStream(
              handle,
              tableName,
              effectiveOptions,
              schemaIpc,
              effectiveClientId,
              effectiveClientSecret,
              headersProvider);
        },
        stream -> stream.discardFailedRecreation());
  }

  // ==================== Stream Recreation ====================

  /**
   * Recreates a Proto stream from a closed stream, re-ingesting unacknowledged records.
   *
   * <p>This method creates a new stream with the same configuration as the original stream, then
   * re-ingests any records that were not acknowledged before the stream was closed.
   *
   * <p>The original stream must be closed before calling this method.
   *
   * <p>Only one successful recreate can replay records from a source stream. The returned future
   * completes exceptionally with a {@link NonRetriableException} if another recreate is in progress
   * or the source stream has already been recreated. Recreate the stream returned by the call that
   * succeeded.
   *
   * <p>A recreate can be retried if its new stream fails to open or to take the replay, or if the
   * caller completes the returned future (for example with {@code cancel} or {@code orTimeout})
   * before the new stream opens. Completing the future after replay starts does not stop replay.
   * Recreate the source again to learn the outcome. If {@code get(timeout, unit)} times out, cancel
   * the future; if {@code cancel} returns false, join it and close the stream. If the error says
   * "the stream is already being recreated", try again later. If it says "the stream was already
   * recreated", replay and flush succeeded, and the SDK closed the new stream, so create a new
   * stream for later records. Otherwise, the call can replay the records; some may be written twice
   * if the first replay sent them before failing.
   *
   * @param closedStream the closed stream to recreate
   * @return a CompletableFuture that completes with the new stream after unacked records are
   *     re-ingested
   * @throws IllegalStateException if the original stream is not closed, or close() has not returned
   *     yet
   */
  public CompletableFuture<ZerobusProtoStream> recreateStream(ZerobusProtoStream closedStream) {
    if (!closedStream.isClosedForRecreation()) {
      throw new IllegalStateException(
          "Stream must be closed, and close() must have returned, before recreation");
    }

    ensureOpen();

    RecreateGuard.ClaimResult claimResult = closedStream.tryClaimRecreation();
    if (claimResult.getFailure() != null) {
      return failedFuture(claimResult.getFailure());
    }
    RecreateGuard.Claim claim = claimResult.getClaim();

    // Get unacked batches from the closed stream
    List<EncodedBatch> unackedBatches;
    try {
      unackedBatches = closedStream.cacheAndReleaseUnackedBatches();
    } catch (ZerobusException e) {
      claim.release();
      return failedFuture(e);
    } catch (RuntimeException | Error e) {
      claim.release();
      throw e;
    }

    // Create new stream with same parameters
    CompletableFuture<Long> handleFuture =
        openWithClaim(
            claim,
            () ->
                createNativeStream(
                    nativeHandle,
                    closedStream.getTableName(),
                    closedStream.getDescriptorProtoBytes(),
                    null,
                    closedStream.getClientId(),
                    closedStream.getClientSecret(),
                    closedStream.getHeadersProvider(),
                    closedStream.getOptions(),
                    RecordFormat.PROTO.code()));

    return releaseIfAbandoned(
        claim,
        closedStream.getTableName(),
        handleFuture.thenApply(
            handle -> {
              if (handle == null || handle == 0) {
                claim.release();
                throw new RuntimeException("Failed to recreate proto stream: null handle returned");
              }
              ZerobusProtoStream newStream;
              try {
                newStream =
                    new ZerobusProtoStream(
                        handle,
                        closedStream.getTableName(),
                        closedStream.getOptions(),
                        closedStream.getDescriptorProtoBytes(),
                        closedStream.getClientId(),
                        closedStream.getClientSecret(),
                        closedStream.getHeadersProvider());
              } catch (Throwable e) {
                claim.release();
                destroyRecreateStreamHandle(handle, false);
                throw e;
              }
              if (!claim.startReplay()) {
                // The caller completed the result first, which freed the claim: don't replay.
                destroyRecreateStreamHandle(handle, false);
                throw new CancellationException("The recreate was abandoned");
              }

              // Re-ingest unacked records
              boolean replaySucceeded = false;
              try {
                for (EncodedBatch batch : unackedBatches) {
                  newStream.ingestRecordsOffset(batch.getRecords());
                }
                newStream.flush();
                claim.complete();
                replaySucceeded = true;
              } catch (ZerobusException e) {
                throw new RuntimeException("Failed to re-ingest unacked records", e);
              } finally {
                if (!replaySucceeded) {
                  // The records are unconfirmed, so a retry may replay them, as recovery does.
                  claim.release();
                  newStream.discardFailedRecreation();
                }
              }

              return newStream;
            }),
        BaseZerobusStream::discardFailedRecreation);
  }

  /**
   * Recreates a JSON stream from a closed stream, re-ingesting unacknowledged records.
   *
   * <p>This method creates a new stream with the same configuration as the original stream, then
   * re-ingests any records that were not acknowledged before the stream was closed.
   *
   * <p>The original stream must be closed before calling this method.
   *
   * <p>Only one successful recreate can replay records from a source stream. The returned future
   * completes exceptionally with a {@link NonRetriableException} if another recreate is in progress
   * or the source stream has already been recreated. Recreate the stream returned by the call that
   * succeeded.
   *
   * <p>A recreate can be retried if its new stream fails to open or to take the replay, or if the
   * caller completes the returned future (for example with {@code cancel} or {@code orTimeout})
   * before the new stream opens. Completing the future after replay starts does not stop replay.
   * Recreate the source again to learn the outcome. If {@code get(timeout, unit)} times out, cancel
   * the future; if {@code cancel} returns false, join it and close the stream. If the error says
   * "the stream is already being recreated", try again later. If it says "the stream was already
   * recreated", replay and flush succeeded, and the SDK closed the new stream, so create a new
   * stream for later records. Otherwise, the call can replay the records; some may be written twice
   * if the first replay sent them before failing.
   *
   * @param closedStream the closed stream to recreate
   * @return a CompletableFuture that completes with the new stream after unacked records are
   *     re-ingested
   * @throws IllegalStateException if the original stream is not closed, or close() has not returned
   *     yet
   */
  public CompletableFuture<ZerobusJsonStream> recreateStream(ZerobusJsonStream closedStream) {
    if (!closedStream.isClosedForRecreation()) {
      throw new IllegalStateException(
          "Stream must be closed, and close() must have returned, before recreation");
    }

    ensureOpen();

    RecreateGuard.ClaimResult claimResult = closedStream.tryClaimRecreation();
    if (claimResult.getFailure() != null) {
      return failedFuture(claimResult.getFailure());
    }
    RecreateGuard.Claim claim = claimResult.getClaim();

    // Get unacked records from the closed stream
    List<String> unackedRecords;
    try {
      List<byte[]> encodedRecords = closedStream.cacheAndReleaseUnackedRecords();
      unackedRecords = new ArrayList<>(encodedRecords.size());
      for (byte[] record : encodedRecords) {
        unackedRecords.add(new String(record, StandardCharsets.UTF_8));
      }
    } catch (ZerobusException e) {
      claim.release();
      return failedFuture(e);
    } catch (RuntimeException | Error e) {
      claim.release();
      throw e;
    }

    // Create new stream with same parameters
    CompletableFuture<Long> handleFuture =
        openWithClaim(
            claim,
            () ->
                createNativeStream(
                    nativeHandle,
                    closedStream.getTableName(),
                    null,
                    null,
                    closedStream.getClientId(),
                    closedStream.getClientSecret(),
                    closedStream.getHeadersProvider(),
                    closedStream.getOptions(),
                    RecordFormat.JSON.code()));

    return releaseIfAbandoned(
        claim,
        closedStream.getTableName(),
        handleFuture.thenApply(
            handle -> {
              if (handle == null || handle == 0) {
                claim.release();
                throw new RuntimeException("Failed to recreate JSON stream: null handle returned");
              }
              ZerobusJsonStream newStream;
              try {
                newStream =
                    new ZerobusJsonStream(
                        handle,
                        closedStream.getTableName(),
                        closedStream.getOptions(),
                        closedStream.getClientId(),
                        closedStream.getClientSecret(),
                        closedStream.getHeadersProvider());
              } catch (Throwable e) {
                claim.release();
                destroyRecreateStreamHandle(handle, false);
                throw e;
              }
              if (!claim.startReplay()) {
                // The caller completed the result first, which freed the claim: don't replay.
                destroyRecreateStreamHandle(handle, false);
                throw new CancellationException("The recreate was abandoned");
              }

              // Re-ingest unacked records
              boolean replaySucceeded = false;
              try {
                for (String json : unackedRecords) {
                  newStream.ingestRecordOffset(json);
                }
                newStream.flush();
                claim.complete();
                replaySucceeded = true;
              } catch (ZerobusException e) {
                throw new RuntimeException("Failed to re-ingest unacked records", e);
              } finally {
                if (!replaySucceeded) {
                  // The records are unconfirmed, so a retry may replay them, as recovery does.
                  claim.release();
                  newStream.discardFailedRecreation();
                }
              }

              return newStream;
            }),
        BaseZerobusStream::discardFailedRecreation);
  }

  /**
   * Recreates an Arrow stream from a closed stream, re-ingesting unacknowledged batches.
   *
   * <p>Only one successful recreate can replay batches from a source stream. The returned future
   * completes exceptionally with a {@link NonRetriableException} if another recreate is in progress
   * or the source stream has already been recreated. Recreate the stream returned by the call that
   * succeeded.
   *
   * <p>A recreate can be retried if its new stream fails to open or to take the replay, or if the
   * caller completes the returned future (for example with {@code cancel} or {@code orTimeout})
   * before the new stream opens. Completing the future after replay starts does not stop replay.
   * Recreate the source again to learn the outcome. If {@code get(timeout, unit)} times out, cancel
   * the future; if {@code cancel} returns false, join it and close the stream. If the error says
   * "the stream is already being recreated", try again later. If it says "the stream was already
   * recreated", replay and flush succeeded, and the SDK closed the new stream, so create a new
   * stream for later records. Otherwise, the call can replay the batches; some may be written twice
   * if the first replay sent them before failing.
   *
   * @param closedStream the closed Arrow stream to recreate
   * @return a CompletableFuture that completes with the new stream after unacked batches are
   *     re-ingested
   * @throws IllegalStateException if the original stream is not closed, or close() has not returned
   *     yet
   */
  public CompletableFuture<ZerobusArrowStream> recreateArrowStream(
      ZerobusArrowStream closedStream) {
    if (!closedStream.isClosedForRecreation()) {
      throw new IllegalStateException(
          "Arrow stream must be closed, and close() must have returned, before recreation");
    }

    ensureOpen();

    RecreateGuard.ClaimResult claimResult = closedStream.tryClaimRecreation();
    if (claimResult.getFailure() != null) {
      return failedFuture(claimResult.getFailure());
    }
    RecreateGuard.Claim claim = claimResult.getClaim();

    List<byte[]> unackedBatches;
    try {
      unackedBatches = closedStream.cacheAndReleaseUnackedBatches();
    } catch (ZerobusException e) {
      claim.release();
      return failedFuture(e);
    } catch (RuntimeException | Error e) {
      claim.release();
      throw e;
    }

    CompletableFuture<Long> handleFuture =
        openWithClaim(
            claim,
            () ->
                createNativeArrowStream(
                    nativeHandle,
                    closedStream.getTableName(),
                    closedStream.getSchemaIpc(),
                    closedStream.getClientId(),
                    closedStream.getClientSecret(),
                    closedStream.getHeadersProvider(),
                    closedStream.getOptions()));

    return releaseIfAbandoned(
        claim,
        closedStream.getTableName(),
        handleFuture.thenApply(
            handle -> {
              if (handle == null || handle == 0) {
                claim.release();
                throw new RuntimeException("Failed to recreate Arrow stream: null handle returned");
              }
              ZerobusArrowStream newStream;
              try {
                newStream =
                    new ZerobusArrowStream(
                        handle,
                        closedStream.getTableName(),
                        closedStream.getOptions(),
                        closedStream.getSchemaIpc(),
                        closedStream.getClientId(),
                        closedStream.getClientSecret(),
                        closedStream.getHeadersProvider());
              } catch (Throwable e) {
                claim.release();
                destroyRecreateStreamHandle(handle, true);
                throw e;
              }
              if (!claim.startReplay()) {
                // The caller completed the result first, which freed the claim: don't replay.
                destroyRecreateStreamHandle(handle, true);
                throw new CancellationException("The recreate was abandoned");
              }

              boolean replaySucceeded = false;
              try {
                for (byte[] batchIpc : unackedBatches) {
                  newStream.ingestBatchIpc(batchIpc);
                }
                newStream.flush();
                claim.complete();
                replaySucceeded = true;
              } catch (ZerobusException e) {
                throw new RuntimeException("Failed to re-ingest unacked Arrow batches", e);
              } finally {
                if (!replaySucceeded) {
                  // The records are unconfirmed, so a retry may replay them, as recovery does.
                  claim.release();
                  newStream.discardFailedRecreation();
                }
              }

              return newStream;
            }),
        ZerobusArrowStream::discardFailedRecreation);
  }

  /**
   * Recreates a legacy stream from a closed stream, re-ingesting unacknowledged records.
   *
   * <p>This method creates a new stream with the same configuration as the original stream, then
   * re-ingests any records that were not acknowledged before the stream was closed.
   *
   * <p>The original stream must be closed before calling this method.
   *
   * <p>Only one successful recreate can replay records from a source stream. The returned future
   * completes exceptionally with a {@link NonRetriableException} if another recreate is in progress
   * or the source stream has already been recreated. Recreate the stream returned by the call that
   * succeeded.
   *
   * <p>A recreate can be retried if its new stream fails to open or to take the replay, or if the
   * caller completes the returned future (for example with {@code cancel} or {@code orTimeout})
   * before the new stream opens. Completing the future after replay starts does not stop replay.
   * Recreate the source again to learn the outcome. If {@code get(timeout, unit)} times out, cancel
   * the future; if {@code cancel} returns false, join it and close the stream. If the error says
   * "the stream is already being recreated", try again later. If it says "the stream was already
   * recreated", replay and flush succeeded, and the SDK closed the new stream, so create a new
   * stream for later records. Otherwise, the call can replay the records; some may be written twice
   * if the first replay sent them before failing.
   *
   * @param closedStream the closed stream to recreate
   * @param <RecordType> the Protocol Buffer message type
   * @return a CompletableFuture that completes with the new stream after unacked records are
   *     re-ingested
   * @throws IllegalStateException if the original stream is not closed, or close() has not returned
   *     yet
   * @deprecated Use {@link #recreateStream(ZerobusProtoStream)} instead.
   */
  @Deprecated
  public <RecordType extends Message> CompletableFuture<ZerobusStream<RecordType>> recreateStream(
      ZerobusStream<RecordType> closedStream) {
    if (!closedStream.isClosedForRecreation()) {
      throw new IllegalStateException(
          "Stream must be closed, and close() must have returned, before recreation");
    }

    ensureOpen();

    TableProperties<RecordType> tableProperties = closedStream.getTableProperties();
    String tableName = tableProperties.getTableName();

    RecreateGuard.ClaimResult claimResult = closedStream.tryClaimRecreation();
    if (claimResult.getFailure() != null) {
      return failedFuture(claimResult.getFailure());
    }
    RecreateGuard.Claim claim = claimResult.getClaim();

    // Snapshot and release the unacked records. A stream that failed on its own (and was not
    // closed first) has nothing cached yet, so read from the native stream, and fail the future
    // if that read fails, instead of recreating with an empty set and losing records.
    List<byte[]> unackedRecords;
    try {
      unackedRecords = closedStream.cacheAndReleaseUnackedRecords();
    } catch (ZerobusException e) {
      claim.release();
      return failedFuture(e);
    } catch (RuntimeException | Error e) {
      claim.release();
      throw e;
    }

    CompletableFuture<Long> handleFuture =
        openWithClaim(
            claim,
            () ->
                createNativeStream(
                    nativeHandle,
                    tableName,
                    tableProperties.getDescriptorProto().toByteArray(),
                    null,
                    closedStream.getClientId(),
                    closedStream.getClientSecret(),
                    null,
                    closedStream.getOptions(),
                    RecordFormat.PROTO.code()));

    return releaseIfAbandoned(
        claim,
        tableName,
        handleFuture.thenApply(
            handle -> {
              if (handle == null || handle == 0) {
                claim.release();
                throw new RuntimeException("Failed to recreate stream: null handle returned");
              }
              ZerobusStream<RecordType> newStream;
              try {
                newStream =
                    new ZerobusStream<>(
                        handle,
                        tableProperties,
                        closedStream.getOptions(),
                        closedStream.getClientId(),
                        closedStream.getClientSecret());
              } catch (Throwable e) {
                claim.release();
                destroyRecreateStreamHandle(handle, false);
                throw e;
              }
              if (!claim.startReplay()) {
                // The caller completed the result first, which freed the claim: don't replay.
                destroyRecreateStreamHandle(handle, false);
                throw new CancellationException("The recreate was abandoned");
              }

              // Re-ingest unacked records as raw bytes
              boolean replaySucceeded = false;
              try {
                for (byte[] record : unackedRecords) {
                  newStream.ingestEncoded(record);
                }
                newStream.flush();
                claim.complete();
                replaySucceeded = true;
              } catch (ZerobusException e) {
                throw new RuntimeException("Failed to re-ingest unacked records", e);
              } finally {
                if (!replaySucceeded) {
                  // The records are unconfirmed, so a retry may replay them, as recovery does.
                  claim.release();
                  newStream.discardFailedRecreation();
                }
              }

              return newStream;
            }),
        BaseZerobusStream::discardFailedRecreation);
  }

  /**
   * Closes the SDK and releases all resources.
   *
   * <p>After calling this method, the SDK cannot be used to create new streams.
   */
  public void close() {
    long handle = nativeHandle;
    if (handle != 0) {
      nativeHandle = 0;
      nativeDestroy(handle);
      logger.debug("ZerobusSdk closed");
    }
  }

  /**
   * Returns a future of the stream that {@code wrap} builds from the native handle.
   *
   * <p>A caller can complete the returned future first, for example with {@code cancel} or {@code
   * orTimeout}, while the native open still retries. A plain {@code thenApply} then skips its
   * function, so nothing owns the native stream and it is never closed. Here {@code wrap} always
   * runs, and a stream that the returned future can no longer deliver is closed. If {@code wrap}
   * throws, {@code destroy} releases the handle, and the returned future fails with the error. If
   * closing a stream that the future can no longer deliver throws, {@code discard} destroys its
   * handle without a flush, because nothing else holds the stream to retry the close.
   */
  static <T extends AutoCloseable> CompletableFuture<T> adoptStream(
      CompletableFuture<Long> handleFuture,
      String tableName,
      String nullHandleMessage,
      LongConsumer destroy,
      Function<Long, T> wrap,
      Consumer<T> discard) {
    Objects.requireNonNull(discard, "discard");
    CompletableFuture<T> result = new CompletableFuture<>();
    handleFuture.whenComplete(
        (handle, error) -> {
          if (error != null) {
            result.completeExceptionally(asCompletionException(error));
            return;
          }
          if (handle == null || handle == 0) {
            result.completeExceptionally(
                new CompletionException(new RuntimeException(nullHandleMessage)));
            return;
          }
          T stream;
          try {
            stream = wrap.apply(handle);
          } catch (Throwable t) {
            // No stream object owns the handle, so destroy it here. The native side can throw a
            // ZerobusException without a declaration, so catch every Throwable.
            try {
              destroy.accept(handle);
            } catch (Throwable destroyError) {
              t.addSuppressed(destroyError);
            }
            result.completeExceptionally(asCompletionException(t));
            return;
          }
          if (!result.complete(stream)) {
            try {
              stream.close();
            } catch (Throwable e) {
              // A close that fails to copy out the unacked records keeps the handle so that its
              // caller can retry, but nothing holds this stream. An OutOfMemoryError in that copy
              // is an Error, so catch every Throwable. The discard is a no-op once the handle is 0.
              try {
                discard.accept(stream);
              } catch (Throwable discardError) {
                e.addSuppressed(discardError);
              }
              logger.error(
                  "Failed to close a stream for table {} whose create future was already completed",
                  tableName,
                  e);
            }
          }
        });
    return result;
  }

  // Package-private so tests can verify cleanup when a constructor throws.
  void destroyRecreateStreamHandle(long handle, boolean arrow) {
    if (arrow) {
      ZerobusArrowStream.nativeDestroy(handle);
    } else {
      BaseZerobusStream.nativeDestroy(handle);
    }
  }

  private static CompletableFuture<Long> openWithClaim(
      RecreateGuard.Claim claim, Supplier<CompletableFuture<Long>> open) {
    CompletableFuture<Long> handleFuture;
    try {
      handleFuture = Objects.requireNonNull(open.get());
    } catch (Throwable e) {
      // The native create can throw a checked ZerobusException that the Supplier does not declare.
      claim.release();
      throw e;
    }
    return handleFuture.whenComplete(
        (handle, error) -> {
          if (error != null || handle == null || handle == 0) {
            claim.release();
          }
        });
  }

  /**
   * A caller can complete the returned future first, for example with {@code cancel} or {@code
   * orTimeout}. If the new stream still opens, nothing replays the records, and this frees the
   * claim so a later recreate can replay them. If the replay already started, it goes on; when it
   * succeeds, nobody can get the new stream, so this closes it instead of leaking its handle. If
   * the close fails, {@code discard} destroys what is left of the stream, because no caller can
   * retry the close. If the replay fails instead, this logs the error at warn level, because no
   * caller sees the future fail. Package-private for tests.
   */
  static <T extends AutoCloseable> CompletableFuture<T> releaseIfAbandoned(
      RecreateGuard.Claim claim,
      String tableName,
      CompletableFuture<T> recreate,
      Consumer<? super T> discard) {
    return releaseIfAbandoned(claim, tableName, recreate, discard, logger::warn);
  }

  /** As above, with the warn log replaced. Package-private for tests. */
  static <T extends AutoCloseable> CompletableFuture<T> releaseIfAbandoned(
      RecreateGuard.Claim claim,
      String tableName,
      CompletableFuture<T> recreate,
      Consumer<? super T> discard,
      BiConsumer<String, Throwable> warn) {
    Objects.requireNonNull(discard);
    Objects.requireNonNull(warn);
    CompletableFuture<T> result = new CompletableFuture<>();
    claim.track(result);
    result.whenComplete((stream, error) -> claim.abandon());
    recreate.whenComplete(
        (stream, error) -> {
          if (error != null) {
            if (!result.completeExceptionally(error)) {
              logUnreturnedFailure(tableName, error, warn);
            }
          } else if (!result.complete(stream)) {
            closeUnreturnedStream(tableName, stream, discard, warn);
          }
        });
    return result;
  }

  // Matches how thenApply reports a failure, so callers see the same exception as before.
  private static CompletionException asCompletionException(Throwable t) {
    return t instanceof CompletionException ? (CompletionException) t : new CompletionException(t);
  }

  private static void logUnreturnedFailure(
      String tableName, Throwable error, BiConsumer<String, Throwable> warn) {
    Throwable cause =
        error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    if (!(cause instanceof CancellationException)) {
      warn.accept(
          "A recreate of the stream for table "
              + tableName
              + " failed after the caller stopped waiting for it; recreate the source stream"
              + " again to learn the outcome",
          cause);
    }
  }

  private static <T extends AutoCloseable> void closeUnreturnedStream(
      String tableName, T stream, Consumer<? super T> discard, BiConsumer<String, Throwable> warn) {
    try {
      stream.close();
    } catch (Throwable e) {
      try {
        discard.accept(stream);
      } catch (Throwable discardError) {
        e.addSuppressed(discardError);
      }
      warn.accept(
          "Failed to close the recreated stream for table "
              + tableName
              + " after the caller stopped waiting for it; its replayed records were flushed,"
              + " so create a new stream for later records",
          e);
    }
  }

  private static <T> CompletableFuture<T> failedFuture(Throwable error) {
    CompletableFuture<T> future = new CompletableFuture<>();
    future.completeExceptionally(error);
    return future;
  }

  private void ensureOpen() {
    if (nativeHandle == 0) {
      throw new IllegalStateException("SDK has been closed");
    }
  }

  // Package-private so that tests can replace the native open.
  CompletableFuture<Long> createNativeStream(
      long sdkHandle,
      String tableName,
      byte[] descriptorProto,
      String avroSchemaJson,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider,
      Object options,
      int formatCode) {
    if (headersProvider instanceof FederatedAuthHeadersProvider) {
      FederatedToken token = ((FederatedAuthHeadersProvider) headersProvider).token();
      return nativeCreateStreamWithFederatedAuth(
          sdkHandle,
          tableName,
          descriptorProto,
          avroSchemaJson,
          token.getIdpTokenSupplier(),
          token.getClientId(),
          token.getCacheIdentity(),
          options,
          formatCode);
    }
    if (headersProvider instanceof PatAuthHeadersProvider) {
      return nativeCreateStreamWithPat(
          sdkHandle,
          tableName,
          descriptorProto,
          avroSchemaJson,
          ((PatAuthHeadersProvider) headersProvider).token(),
          options,
          formatCode);
    }
    if (headersProvider == null) {
      return nativeCreateStream(
          sdkHandle,
          tableName,
          descriptorProto,
          avroSchemaJson,
          clientId,
          clientSecret,
          options,
          formatCode);
    }
    return nativeCreateStreamWithHeadersProvider(
        sdkHandle,
        tableName,
        descriptorProto,
        avroSchemaJson,
        clientId,
        clientSecret,
        headersProvider,
        options,
        formatCode);
  }

  // Package-private so that tests can replace the native open.
  CompletableFuture<Long> createNativeArrowStream(
      long sdkHandle,
      String tableName,
      byte[] arrowSchema,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider,
      Object options) {
    if (headersProvider instanceof FederatedAuthHeadersProvider) {
      FederatedToken token = ((FederatedAuthHeadersProvider) headersProvider).token();
      return nativeCreateArrowStreamWithFederatedAuth(
          sdkHandle,
          tableName,
          arrowSchema,
          token.getIdpTokenSupplier(),
          token.getClientId(),
          token.getCacheIdentity(),
          options);
    }
    if (headersProvider == null) {
      return nativeCreateArrowStream(
          sdkHandle, tableName, arrowSchema, clientId, clientSecret, options);
    }
    return nativeCreateArrowStreamWithHeadersProvider(
        sdkHandle, tableName, arrowSchema, clientId, clientSecret, headersProvider, options);
  }

  // Native methods implemented in Rust

  private static native long nativeCreate(
      String serverEndpoint, String unityCatalogEndpoint, String applicationName);

  private static native long nativeCreateWithConnectionPerStream(
      String serverEndpoint,
      String unityCatalogEndpoint,
      String applicationName,
      boolean connectionPerStream);

  private static native long nativeCreateWithOptions(
      String serverEndpoint,
      String unityCatalogEndpoint,
      String applicationName,
      String producerId,
      boolean connectionPerStream,
      TlsOptions tlsOptions);

  // TESTING ONLY: see forTestingNoTls(). Requires the `testing` feature on zerobus-jni.
  private static native long nativeCreateNoTls(String serverEndpoint);

  private static native void nativeDestroy(long handle);

  private static native String nativeGetToken(
      String workspaceUrl,
      String tableName,
      String clientId,
      String clientSecret,
      String workspaceId,
      long[] expiresAtOut)
      throws ZerobusException;

  private native CompletableFuture<Long> nativeCreateStream(
      long sdkHandle,
      String tableName,
      byte[] descriptorProto,
      String avroSchemaJson,
      String clientId,
      String clientSecret,
      Object options,
      int formatCode);

  private native CompletableFuture<Long> nativeCreateStreamWithHeadersProvider(
      long sdkHandle,
      String tableName,
      byte[] descriptorProto,
      String avroSchemaJson,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider,
      Object options,
      int formatCode);

  private native CompletableFuture<Long> nativeCreateStreamWithFederatedAuth(
      long sdkHandle,
      String tableName,
      byte[] descriptorProto,
      String avroSchemaJson,
      IdpTokenSupplier idpTokenSupplier,
      String federatedClientId,
      String cacheIdentity,
      Object options,
      int formatCode);

  private native CompletableFuture<Long> nativeCreateStreamWithPat(
      long sdkHandle,
      String tableName,
      byte[] descriptorProto,
      String avroSchemaJson,
      String token,
      Object options,
      int formatCode);

  private native CompletableFuture<Long> nativeCreatePersistentStream(
      long sdkHandle,
      String tableName,
      byte[] descriptorProto,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider,
      Object options,
      int formatCode,
      String resumeStreamId,
      long offsetIdSeed,
      boolean hasOffsetIdSeed);

  private native CompletableFuture<Long> nativeCreateArrowStream(
      long sdkHandle,
      String tableName,
      byte[] arrowSchema,
      String clientId,
      String clientSecret,
      Object options);

  private native CompletableFuture<Long> nativeCreateArrowStreamWithHeadersProvider(
      long sdkHandle,
      String tableName,
      byte[] arrowSchema,
      String clientId,
      String clientSecret,
      HeadersProvider headersProvider,
      Object options);

  private native CompletableFuture<Long> nativeCreateArrowStreamWithFederatedAuth(
      long sdkHandle,
      String tableName,
      byte[] arrowSchema,
      IdpTokenSupplier idpTokenSupplier,
      String federatedClientId,
      String cacheIdentity,
      Object options);
}
