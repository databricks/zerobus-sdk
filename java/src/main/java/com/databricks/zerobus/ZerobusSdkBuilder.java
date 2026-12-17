package com.databricks.zerobus;

import java.util.Objects;

/**
 * Fluent builder for {@link ZerobusSdk}.
 *
 * <p>Obtain a builder with {@link ZerobusSdk#builder()}. Use it to set TLS options with {@link
 * #tlsOptions(TlsOptions)}, a producer id with {@link #producerId(String)}, or any other setting
 * that the {@link ZerobusSdk} constructors accept. The constructors remain available and create an
 * SDK with the same defaults.
 *
 * <pre>{@code
 * try (ZerobusSdk sdk = ZerobusSdk.builder()
 *         .serverEndpoint(serverEndpoint)
 *         .unityCatalogEndpoint(workspaceUrl)
 *         .applicationName("my-app/1.0")
 *         .tlsOptions(TlsOptions.builder()
 *                 .addCaCertificateFile("/etc/zerobus/ca.pem")
 *                 .build())
 *         .build()) {
 *     // Create streams with sdk.streamBuilder()
 * }
 * }</pre>
 *
 * <h3>Thread Safety</h3>
 *
 * <p>A {@code ZerobusSdkBuilder} is not thread-safe and is intended to be configured and built from
 * a single thread.
 *
 * @see ZerobusSdk#builder()
 * @see TlsOptions
 */
public final class ZerobusSdkBuilder {

  private String serverEndpoint;
  private String unityCatalogEndpoint;
  private String applicationName;
  private String producerId;
  private boolean connectionPerStream = true;
  private TlsOptions tlsOptions;

  /** Package-private constructor. Use {@link ZerobusSdk#builder()} to create instances. */
  ZerobusSdkBuilder() {}

  /**
   * Sets the gRPC endpoint URL of the Zerobus service. Required.
   *
   * <p>Find cloud-specific endpoint formats in the <a
   * href="https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id">connection
   * URL table</a>.
   *
   * @param serverEndpoint the Zerobus endpoint URL
   * @return this builder for method chaining
   * @throws NullPointerException if {@code serverEndpoint} is null
   * @throws IllegalArgumentException if {@code serverEndpoint} is blank
   */
  public ZerobusSdkBuilder serverEndpoint(String serverEndpoint) {
    this.serverEndpoint = ArgumentChecks.requireNonBlank(serverEndpoint, "serverEndpoint");
    return this;
  }

  /**
   * Sets the Databricks workspace URL, used for Unity Catalog and OAuth. Required for OAuth
   * streams; streams that use a {@link HeadersProvider} may omit it.
   *
   * @param unityCatalogEndpoint the workspace URL
   * @return this builder for method chaining
   * @throws NullPointerException if {@code unityCatalogEndpoint} is null
   * @throws IllegalArgumentException if {@code unityCatalogEndpoint} is blank
   */
  public ZerobusSdkBuilder unityCatalogEndpoint(String unityCatalogEndpoint) {
    this.unityCatalogEndpoint =
        ArgumentChecks.requireNonBlank(unityCatalogEndpoint, "unityCatalogEndpoint");
    return this;
  }

  /**
   * Sets an application identifier appended to the HTTP {@code user-agent} header, conventionally
   * {@code "<product>/<version>"} (for example {@code "my-app/1.0"}). Pass {@code null}, or a value
   * that is blank after trimming, to omit it. Leading and trailing whitespace is removed. SDK
   * creation rejects a value that is still not a valid HTTP user-agent value after trimming, as it
   * does for the constructors.
   *
   * @param applicationName the application identifier, or {@code null}
   * @return this builder for method chaining
   */
  public ZerobusSdkBuilder applicationName(String applicationName) {
    this.applicationName = applicationName;
    return this;
  }

  /**
   * Sets a producer id: the name of the application or component that writes the data. Unlike
   * {@link #applicationName(String)}, which names the client software and its version (for example
   * {@code my-app/1.0}), the producer id is a stable name for the writer, with no version. The SDK
   * sends it as a {@code producer/<id>} token in the HTTP {@code user-agent} header, after the SDK
   * prefix and before the application name: {@code zerobus-sdk-java/<version>[ producer/<id>][
   * <applicationName>]}. Pass {@code null}, or a value that is blank after trimming, to omit it.
   * The last call wins. Leading and trailing whitespace is removed. After trimming, the value must
   * be at most 128 bytes of ASCII letters, digits and {@code !#$%&'*+-.^_`|~/}; otherwise {@link
   * #build()} throws {@link NonRetriableException}. {@link #build()} also throws it if a producer
   * id is set and the application name is not ASCII. A {@code user-agent} from a headers provider
   * must also be ASCII. The SDK cannot check it, and the server drops a non-ASCII {@code
   * user-agent}. If it holds a {@code producer/} token, the server uses that token, not the one set
   * with {@code producerId}. A {@code user-agent} value returned by a {@link HeadersProvider} is
   * sent before the SDK value in the same header.
   *
   * @param producerId the producer id, for example {@code "ingest-service-1"}, or {@code null}
   * @return this builder for method chaining
   */
  public ZerobusSdkBuilder producerId(String producerId) {
    this.producerId = producerId;
    return this;
  }

  /**
   * Sets whether every JSON and protobuf stream gets a dedicated gRPC connection. Defaults to
   * {@code true}. Pass {@code false} to share one connection across streams.
   *
   * @param connectionPerStream true for a dedicated connection per stream
   * @return this builder for method chaining
   */
  public ZerobusSdkBuilder connectionPerStream(boolean connectionPerStream) {
    this.connectionPerStream = connectionPerStream;
    return this;
  }

  /**
   * Sets the TLS options for the connection. When not set, the SDK trusts the operating system's CA
   * certificates and presents no client certificate.
   *
   * @param tlsOptions the TLS options
   * @return this builder for method chaining
   * @throws NullPointerException if {@code tlsOptions} is null
   */
  public ZerobusSdkBuilder tlsOptions(TlsOptions tlsOptions) {
    this.tlsOptions = Objects.requireNonNull(tlsOptions, "tlsOptions");
    return this;
  }

  /**
   * Creates the SDK. Close it with {@link ZerobusSdk#close()} or try-with-resources.
   *
   * <p>A {@link NonRetriableException} for an invalid setting is not declared by this method. Catch
   * it with {@code catch (Exception e)} and check {@code e instanceof NonRetriableException}.
   *
   * @return a new SDK instance
   * @throws IllegalStateException if the server endpoint has not been set
   * @throws NonRetriableException if a setting is invalid, such as the producer id
   */
  public ZerobusSdk build() {
    if (serverEndpoint == null) {
      throw new IllegalStateException("serverEndpoint is required: call serverEndpoint()");
    }
    String workspaceUrl = unityCatalogEndpoint == null ? "" : unityCatalogEndpoint;
    return new ZerobusSdk(
        serverEndpoint, workspaceUrl, applicationName, producerId, connectionPerStream, tlsOptions);
  }
}
