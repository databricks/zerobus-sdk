package com.databricks.zerobus;

import java.util.Map;

/**
 * Supplies custom request headers for a Zerobus stream. A {@code user-agent} value returned by a
 * {@link HeadersProvider} is sent before the SDK value in the same header. A {@code user-agent}
 * from a headers provider must also be ASCII. The SDK cannot check it, and the server drops a
 * non-ASCII {@code user-agent}. If it holds a {@code producer/} token, the server uses that token,
 * not the one set with {@link ZerobusSdkBuilder#producerId(String)}.
 *
 * <p>Implement this interface to use authentication other than the built-in OAuth client
 * credentials flow, such as a token from a custom identity provider. For a personal access token,
 * use {@link StreamBuilder#personalAccessToken(String)} instead. The SDK uses the returned headers
 * and adds no {@code authorization} header of its own, so return the headers your endpoint needs to
 * authenticate the request, usually {@code authorization}. Headers must be valid gRPC metadata; a
 * {@code -bin} name is decoded from its standard base64 value and sent as binary metadata. On gRPC
 * streams (JSON, protobuf, and Avro) the SDK does not add {@code x-databricks-zerobus-table-name}
 * either, so include it when the endpoint needs it, as the built-in providers do for the Databricks
 * endpoint. On Arrow Flight streams the SDK sets that header itself and ignores the provider's
 * value.
 *
 * <pre>{@code
 * HeadersProvider provider = () -> {
 *     Map<String, String> headers = new HashMap<>();
 *     headers.put("authorization", "Bearer " + fetchToken());
 *     headers.put("x-databricks-zerobus-table-name", "catalog.schema.table");
 *     return headers;
 * };
 *
 * ZerobusJsonStream stream = sdk.streamBuilder()
 *     .table("catalog.schema.table")
 *     .headersProvider(provider)
 *     .json()
 *     .build()
 *     .join();
 * }</pre>
 *
 * <p>Implementations must be thread-safe because methods may be called from internal SDK threads,
 * including during stream recovery.
 */
@FunctionalInterface
public interface HeadersProvider {

  /**
   * Returns the headers to attach to requests for the stream.
   *
   * <p>Header names must be valid gRPC metadata keys and should come from a small, fixed set.
   * Dynamically generated header names are not supported because names are retained for the
   * lifetime of the process and the SDK limits the number of distinct names.
   *
   * <p>A name ending in {@code -bin} carries binary metadata. Its value must be the standard base64
   * encoding of the bytes, padded or unpadded; the SDK decodes it and sends the raw bytes. Any
   * other value is sent as ASCII text. For example, {@code "x-context-bin"} with the value {@code
   * Base64.getEncoder().encodeToString(bytes)} sends {@code bytes} as binary metadata. Names that
   * begin with {@code grpc-} and end with {@code -bin} are reserved for gRPC and are rejected.
   *
   * <p>Exceptions are treated as retryable during automatic stream recovery. Throw {@link
   * NonRetriableException} for permanent failures that should stop recovery immediately. Instances
   * of {@link Error} are always treated as non-retryable.
   *
   * @return a non-null map of header names to values
   * @throws Exception if the headers cannot be produced
   */
  Map<String, String> getHeaders() throws Exception;

  /**
   * Invalidates cached authentication state.
   *
   * <p>The SDK calls this after an authentication rejection so the next {@link #getHeaders()} call
   * can refresh credentials. Providers without cached state can use the default no-op.
   */
  default void invalidate() {}
}
