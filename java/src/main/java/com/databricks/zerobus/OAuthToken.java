package com.databricks.zerobus;

import java.time.Instant;
import java.util.Optional;

/**
 * Returned by {@link ZerobusSdk#getToken(String, String, String, String, String)}. {@link
 * #toString()} redacts the token.
 */
public final class OAuthToken {
  private final String accessToken;
  private final Instant expiresAt;

  OAuthToken(String accessToken, Instant expiresAt) {
    this.accessToken = accessToken;
    this.expiresAt = expiresAt;
  }

  public String getAccessToken() {
    return accessToken;
  }

  /** Measured from when the request was sent; empty if the server reported no lifetime. */
  public Optional<Instant> getExpiresAt() {
    return Optional.ofNullable(expiresAt);
  }

  @Override
  public String toString() {
    return "OAuthToken{accessToken=<redacted>, expiresAt=" + expiresAt + "}";
  }
}
