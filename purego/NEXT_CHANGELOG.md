# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Add CA certificate and mutual-TLS client identity options for PEM bytes or
  files. The options configure gRPC and SDK-managed HTTP requests. File contents
  are read again for each later TLS connection, and a bad file then fails each
  new connection until it is fixed. Server certificates are checked against the
  dialed address, IP addresses included.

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
  `WithCACertificateFile(path string) Option`. Each adds CA certificates to the
  system roots for gRPC and SDK-managed HTTP requests.
- Add `WithClientIdentityPEM(certPEM, keyPEM []byte) Option` and
  `WithClientIdentityFiles(certPath, keyPath string) Option`. Each sets the
  client certificate and key for mutual TLS.
- `WithTLSConfig` and the helpers are ordered. `WithTLSConfig` clears earlier
  helpers. A helper after `WithTLSConfig` replaces that config, and later
  helpers add to it. `WithTLSConfig` applies to gRPC only.
