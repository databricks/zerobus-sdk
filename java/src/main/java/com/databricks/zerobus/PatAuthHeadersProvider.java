package com.databricks.zerobus;

import java.util.Map;
import java.util.Objects;

/**
 * Internal carrier for a personal access token (Private Preview).
 *
 * <p>Streams keep their authentication as {@code (clientId, clientSecret, headersProvider)} so that
 * {@code recreateStream} can reopen them. Wrapping the token in this provider lets PAT auth reuse
 * that path unchanged. It is never invoked as a headers provider: {@link ZerobusSdk} detects it and
 * creates the stream through the native PAT path, where the Rust core sends the token.
 */
final class PatAuthHeadersProvider implements HeadersProvider {

  private final String token;

  PatAuthHeadersProvider(String token) {
    this.token = Objects.requireNonNull(token, "token");
  }

  String token() {
    return token;
  }

  /**
   * Always fails with a permanent error. If a create path ever missed the PAT dispatch, the stream
   * fails at once instead of retrying authentication until the recovery timeout.
   */
  @Override
  public Map<String, String> getHeaders() throws NonRetriableException {
    throw new NonRetriableException(
        "Personal access token authentication is handled by the native SDK");
  }

  @Override
  public String toString() {
    return "PatAuthHeadersProvider{token=<redacted>}";
  }
}
