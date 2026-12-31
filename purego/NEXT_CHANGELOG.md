# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Add TLS helper options for PEM bytes or files. Each CA helper adds its
  certificates to the same pool; a later client-identity helper replaces the
  earlier identity. `WithTLSConfig` is gRPC-only; it clears earlier helpers, and
  a helper after it discards that config. The helpers configure gRPC and
  SDK-managed HTTP requests. File sources are checked at `New`. Server
  certificates are checked against the dialed address, including IPs.
- With TLS file options, the SDK reads the files before each stream open, stream
  recovery and unary attempt, and uses a new gRPC connection when they changed. A
  stream or call on the old connection keeps it until it ends. A gRPC connection
  uses the bytes read before its dial, also when grpc-go reconnects it, so a
  connection dialed with usable files keeps working. If the files cannot be read
  or parsed, or the key does not match the certificate, the current connection is
  kept. A missing or bad file fails a gRPC connection dialed while the files cannot
  be used, and each SDK-managed HTTP connection.

### Bug Fixes

- An invalid custom header key or value now fails stream creation and unary
  calls with a non-retryable error. Before, `Retryable` returned true and the
  SDK retried a header that can never be sent.
- `SDK.Close` cancels a `FetchProtoDescriptorFromUC` call in flight, which then
  returns a non-retryable "SDK is closed" error.
- A stream open attempt that times out after its stream RPC started on a dedicated
  per-stream connection that was up at that moment now closes that connection, so the
  next retry dials a new one. Previously every retry reused a connection that had
  stopped responding, so each attempt waited its full timeout and stream creation or
  recovery failed after all retries. An attempt that times out while still fetching
  headers, or on a connection that is still being dialed or only came up during the
  attempt, keeps the connection, so the retry reuses it or continues the dial.
- A late auth rejection of an OAuth stream no longer drops a newer token that another
  stream or unary client of the same SDK already fetched. The rejected attempt now
  invalidates only the token it sent, so the next attempt reuses the newer token instead
  of fetching another one ([#1332](https://github.com/databricks/zerobus-sdk/issues/1332)).
- Stream creation rejects a table name that is not `catalog.schema.table` with a
  non-retryable error before it connects, with any headers provider. Before, an OAuth
  stream failed only when it minted a token, and the error was retryable, so stream
  creation retried until its retries ran out
  ([#1331](https://github.com/databricks/zerobus-sdk/issues/1331)).
- Stream creation with `WithProto` rejects descriptor bytes that do not parse as a
  `DescriptorProto` with a non-retryable error before it connects. Before, the SDK sent
  them to the server, and the error came from the server or from the first JSON ingest
  ([#1281](https://github.com/databricks/zerobus-sdk/issues/1281)).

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
