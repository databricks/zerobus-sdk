# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Add TLS helper options for PEM bytes or files. Each CA helper adds its
  certificates to the same pool; a later client-identity helper replaces the
  earlier identity. `WithTLSConfig` is gRPC-only; it clears earlier helpers, and
  a helper after it discards that config. The helpers configure gRPC and
  SDK-managed HTTP requests. File sources are checked at `New` and read again for
  later TLS connections. Server certificates are checked against the dialed
  address, including IPs.

### Bug Fixes

- An invalid custom header key or value now fails stream creation and unary
  calls with a non-retryable error. Before, `Retryable` returned true and the
  SDK retried a header that can never be sent.
- A stream open attempt that times out after its stream RPC started on a dedicated
  per-stream connection that was up at that moment now closes that connection, so the
  next retry dials a new one. Previously every retry reused a connection that had
  stopped responding, so each attempt waited its full timeout and stream creation or
  recovery failed after all retries. An attempt that times out while still fetching
  headers, or on a connection that is still being dialed or only came up during the
  attempt, keeps the connection, so the retry reuses it or continues the dial.

### Documentation

### Internal Changes

### Breaking Changes

- A `HeadersProvider` value for a `-bin` key is now decoded from standard base64 (padded
  or unpadded) before it is sent, so the server gets the original bytes. Before, the
  base64 text itself was sent as the binary value. A value that is not valid base64 fails
  stream creation, a stream reconnect, or the unary call with a non-retryable error
  ([#1299](https://github.com/databricks/zerobus-sdk/issues/1299)). Migration:
  base64-encode the value your provider returned to send the same bytes as before.
  Trim surrounding spaces from it first: before, the SDK trimmed them from `-bin` values
  too.

### Deprecations

### API Changes

- Add `WithCACertificatePEM(pem []byte) Option` and
  `WithCACertificateFile(path string) Option`.
- Add `WithClientIdentityPEM(certPEM, keyPEM []byte) Option` and
  `WithClientIdentityFiles(certPath, keyPath string) Option`.
