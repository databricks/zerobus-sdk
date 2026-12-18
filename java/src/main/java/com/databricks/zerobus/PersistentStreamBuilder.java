package com.databricks.zerobus;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Fluent builder for creating or resuming persistent (Eos) streams.
 *
 * <p><b>In development:</b> the persistent stream API in the Rust core can change in a minor
 * release.
 *
 * <p>A persistent stream records its identity and committed offset on the server. After a restart,
 * you resume the same stream by its stream ID. This builder mirrors the {@code
 * persistent_stream_builder()} API of the Rust SDK and has the same shared setters as {@link
 * StreamBuilder}. Select the record format with {@link #json()} or {@link
 * #compiledProto(DescriptorProto)}. Each typed sub-builder has two terminal methods:
 *
 * <ul>
 *   <li>{@code build()} opens a new persistent stream. The server assigns its stream ID.
 *   <li>{@code resume(streamId)} reconnects to an existing persistent stream. Use the same table
 *       and record format that the stream was created with.
 * </ul>
 *
 * <p>Persistent streams support the JSON and Protocol Buffer record formats, with OAuth or a custom
 * headers provider for authentication. They do not support Arrow Flight, Avro, or external-IdP
 * federation.
 *
 * <pre>{@code
 * PersistentStreamBuilder.PersistentJsonStreamBuilder builder = sdk.persistentStreamBuilder()
 *         .table("catalog.schema.table")
 *         .oauth(clientId, clientSecret)
 *         .json();
 *
 * ZerobusPersistentJsonStream stream =
 *     savedId == null ? builder.build().join() : builder.resume(savedId).join();
 * }</pre>
 *
 * <h3>Thread Safety</h3>
 *
 * <p>A {@code PersistentStreamBuilder} is not thread-safe and is intended to be configured and
 * built from a single thread.
 *
 * @see ZerobusSdk#persistentStreamBuilder()
 * @see ZerobusPersistentJsonStream
 * @see ZerobusPersistentProtoStream
 */
public final class PersistentStreamBuilder {

  private final ZerobusSdk sdk;

  // Shared settings, validation, and stream options are kept in a StreamBuilder, as the Rust
  // PersistentStreamBuilder keeps them in a Rust StreamBuilder.
  private final StreamBuilder base;

  /**
   * Package-private constructor. Use {@link ZerobusSdk#persistentStreamBuilder()} to create
   * instances.
   */
  PersistentStreamBuilder(ZerobusSdk sdk) {
    this.sdk = sdk;
    this.base = new StreamBuilder(sdk);
  }

  /**
   * Sets the fully qualified Unity Catalog table name (for example {@code "catalog.schema.table"}).
   *
   * @param tableName the fully qualified table name
   * @return this builder for method chaining
   */
  public PersistentStreamBuilder table(String tableName) {
    base.table(tableName);
    return this;
  }

  /**
   * Authenticates with OAuth client credentials.
   *
   * @param clientId the OAuth client ID
   * @param clientSecret the OAuth client secret
   * @return this builder for method chaining
   */
  public PersistentStreamBuilder oauth(String clientId, String clientSecret) {
    base.oauth(clientId, clientSecret);
    return this;
  }

  /**
   * Authenticates with a custom headers provider.
   *
   * @param headersProvider the provider for authentication and request headers
   * @return this builder for method chaining
   */
  public PersistentStreamBuilder headersProvider(HeadersProvider headersProvider) {
    base.headersProvider(headersProvider);
    return this;
  }

  /**
   * Enables or disables automatic stream recovery.
   *
   * @param recovery true to enable automatic recovery, false to disable
   * @return this builder for method chaining
   */
  public PersistentStreamBuilder recovery(boolean recovery) {
    base.recovery(recovery);
    return this;
  }

  /**
   * Sets the timeout for recovery operations.
   *
   * @param recoveryTimeoutMs the recovery timeout in milliseconds
   * @return this builder for method chaining
   * @throws IllegalArgumentException if {@code recoveryTimeoutMs} is not positive
   */
  public PersistentStreamBuilder recoveryTimeoutMs(int recoveryTimeoutMs) {
    base.recoveryTimeoutMs(recoveryTimeoutMs);
    return this;
  }

  /**
   * Sets the base backoff delay between retry attempts.
   *
   * <p>This is the base delay before retrying stream creation or recovery. The SDK waits at least
   * this long. Each wait is this value plus random jitter of up to the same amount, so it lies
   * between this value and twice this value. A longer server RetryInfo delay, or a token endpoint's
   * {@code Retry-After} after a 408 or 429 (honored up to 60 s), takes the place of this value in
   * both, so a 60 s delay waits 60 to 120 s. A value of 0 retries immediately unless the server
   * sends such a delay.
   *
   * @param recoveryBackoffMs the recovery backoff delay in milliseconds
   * @return this builder for method chaining
   * @throws IllegalArgumentException if {@code recoveryBackoffMs} is negative
   */
  public PersistentStreamBuilder recoveryBackoffMs(int recoveryBackoffMs) {
    base.recoveryBackoffMs(recoveryBackoffMs);
    return this;
  }

  /**
   * Sets the maximum number of recovery attempts.
   *
   * @param recoveryRetries the maximum number of recovery attempts
   * @return this builder for method chaining
   * @throws IllegalArgumentException if {@code recoveryRetries} is negative
   */
  public PersistentStreamBuilder recoveryRetries(int recoveryRetries) {
    base.recoveryRetries(recoveryRetries);
    return this;
  }

  /**
   * Sets the timeout for server acknowledgment.
   *
   * @param serverLackOfAckTimeoutMs the server acknowledgment timeout in milliseconds
   * @return this builder for method chaining
   * @throws IllegalArgumentException if {@code serverLackOfAckTimeoutMs} is not positive
   */
  public PersistentStreamBuilder serverLackOfAckTimeoutMs(int serverLackOfAckTimeoutMs) {
    base.serverLackOfAckTimeoutMs(serverLackOfAckTimeoutMs);
    return this;
  }

  /**
   * Sets the timeout for flush operations.
   *
   * @param flushTimeoutMs the flush timeout in milliseconds
   * @return this builder for method chaining
   * @throws IllegalArgumentException if {@code flushTimeoutMs} is not positive
   */
  public PersistentStreamBuilder flushTimeoutMs(int flushTimeoutMs) {
    base.flushTimeoutMs(flushTimeoutMs);
    return this;
  }

  /**
   * Sets the maximum number of in-flight records.
   *
   * <p>Maximum 10,000,000. A larger value makes stream creation fail with a non-retryable
   * exception.
   *
   * @param maxInflightRecords the maximum number of in-flight records
   * @return this builder for method chaining
   * @throws IllegalArgumentException if {@code maxInflightRecords} is not positive
   */
  public PersistentStreamBuilder maxInflightRecords(int maxInflightRecords) {
    base.maxInflightRecords(maxInflightRecords);
    return this;
  }

  /**
   * Sets the acknowledgment callback.
   *
   * @param ackCallback the acknowledgment callback
   * @return this builder for method chaining
   */
  public PersistentStreamBuilder ackCallback(AckCallback ackCallback) {
    base.ackCallback(ackCallback);
    return this;
  }

  /**
   * Selects the JSON record format.
   *
   * @return a {@link PersistentJsonStreamBuilder} that builds or resumes a {@link
   *     ZerobusPersistentJsonStream}
   */
  public PersistentJsonStreamBuilder json() {
    return new PersistentJsonStreamBuilder(this);
  }

  /**
   * Selects the Protocol Buffer record format.
   *
   * @param descriptorProto the Protocol Buffer descriptor proto for the message type
   * @return a {@link PersistentProtoStreamBuilder} that builds or resumes a {@link
   *     ZerobusPersistentProtoStream}
   */
  public PersistentProtoStreamBuilder compiledProto(DescriptorProto descriptorProto) {
    Objects.requireNonNull(descriptorProto, "descriptorProto");
    return new PersistentProtoStreamBuilder(this, descriptorProto);
  }

  // ==================== Package-private helpers ====================

  /** Validates that the required table name and authentication have been configured. */
  void validateRequired() {
    if (isBlank(base.getTableName())) {
      throw new IllegalStateException("table name is required: call table()");
    }
    if (base.getHeadersProvider() == null
        && (isBlank(base.getClientId()) || isBlank(base.getClientSecret()))) {
      throw new IllegalStateException(
          "authentication is required: call oauth() or headersProvider()");
    }
  }

  /** Builds the stream options, applying only the values that were explicitly set. */
  StreamConfigurationOptions toStreamOptions() {
    return base.toStreamOptions();
  }

  private static String requireStreamId(String streamId) {
    Objects.requireNonNull(streamId, "streamId");
    if (isBlank(streamId)) {
      throw new IllegalArgumentException("streamId must not be blank");
    }
    return streamId;
  }

  private static boolean isBlank(String value) {
    return value == null || value.trim().isEmpty();
  }

  // ==================== Typed sub-builders ====================

  /**
   * Builds or resumes a {@link ZerobusPersistentJsonStream}. Created via {@link
   * PersistentStreamBuilder#json()}.
   */
  public static final class PersistentJsonStreamBuilder {
    private final PersistentStreamBuilder parent;

    private PersistentJsonStreamBuilder(PersistentStreamBuilder parent) {
      this.parent = parent;
    }

    /**
     * Opens a new persistent JSON stream. The server assigns its stream ID; save {@link
     * ZerobusPersistentJsonStream#getStreamId()} to resume the stream later.
     *
     * @return a future that completes with the {@link ZerobusPersistentJsonStream} when ready
     * @throws IllegalStateException if the table name or authentication has not been set
     */
    public CompletableFuture<ZerobusPersistentJsonStream> build() {
      return open(null);
    }

    /**
     * Resumes an existing persistent JSON stream by its stream ID.
     *
     * <p>Use the same table and record format that the stream was created with. Offsets continue
     * after the offset that the server committed; see {@link
     * ZerobusPersistentJsonStream#getResumeWatermark()}.
     *
     * @param streamId the stream ID from {@link ZerobusPersistentJsonStream#getStreamId()}
     * @return a future that completes with the {@link ZerobusPersistentJsonStream} when ready
     * @throws IllegalArgumentException if {@code streamId} is blank
     * @throws IllegalStateException if the table name or authentication has not been set
     */
    public CompletableFuture<ZerobusPersistentJsonStream> resume(String streamId) {
      return open(requireStreamId(streamId));
    }

    private CompletableFuture<ZerobusPersistentJsonStream> open(String resumeStreamId) {
      parent.validateRequired();
      StreamBuilder base = parent.base;
      return parent.sdk.createPersistentJsonStreamInternal(
          base.getTableName(),
          base.getClientId(),
          base.getClientSecret(),
          base.getHeadersProvider(),
          parent.toStreamOptions(),
          resumeStreamId);
    }
  }

  /**
   * Builds or resumes a {@link ZerobusPersistentProtoStream}. Created via {@link
   * PersistentStreamBuilder#compiledProto}.
   */
  public static final class PersistentProtoStreamBuilder {
    private final PersistentStreamBuilder parent;
    private final DescriptorProto descriptorProto;

    private PersistentProtoStreamBuilder(
        PersistentStreamBuilder parent, DescriptorProto descriptorProto) {
      this.parent = parent;
      this.descriptorProto = descriptorProto;
    }

    /**
     * Opens a new persistent Protocol Buffer stream. The server assigns its stream ID; save {@link
     * ZerobusPersistentProtoStream#getStreamId()} to resume the stream later.
     *
     * @return a future that completes with the {@link ZerobusPersistentProtoStream} when ready
     * @throws IllegalStateException if the table name or authentication has not been set
     */
    public CompletableFuture<ZerobusPersistentProtoStream> build() {
      return open(null);
    }

    /**
     * Resumes an existing persistent Protocol Buffer stream by its stream ID.
     *
     * <p>Use the same table and record format that the stream was created with. Offsets continue
     * after the offset that the server committed; see {@link
     * ZerobusPersistentProtoStream#getResumeWatermark()}.
     *
     * @param streamId the stream ID from {@link ZerobusPersistentProtoStream#getStreamId()}
     * @return a future that completes with the {@link ZerobusPersistentProtoStream} when ready
     * @throws IllegalArgumentException if {@code streamId} is blank
     * @throws IllegalStateException if the table name or authentication has not been set
     */
    public CompletableFuture<ZerobusPersistentProtoStream> resume(String streamId) {
      return open(requireStreamId(streamId));
    }

    private CompletableFuture<ZerobusPersistentProtoStream> open(String resumeStreamId) {
      parent.validateRequired();
      StreamBuilder base = parent.base;
      return parent.sdk.createPersistentProtoStreamInternal(
          base.getTableName(),
          descriptorProto,
          base.getClientId(),
          base.getClientSecret(),
          base.getHeadersProvider(),
          parent.toStreamOptions(),
          resumeStreamId);
    }
  }
}
