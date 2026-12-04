# NEXT CHANGELOG

## Release v3.4.0

### Major Changes

### New Features and Improvements

- Behavior change (no API change): stream creation and recovery retries, and unary
  `InsertRecords` retries, now wait `recovery_backoff_ms` plus random jitter of up to
  the same amount, instead of a fixed `recovery_backoff_ms` interval. The wait is never
  shorter than `recovery_backoff_ms`; with the default 2 s it is 2–4 s per retry. If the
  server rejects a stream or a unary call with ResourceExhausted and sends a RetryInfo
  delay, the retry waits at least that delay, plus jitter. Recovery of a gRPC stream
  after a failure also waits once before its first reconnect (2–4 s by default), so
  streams the server drops together don't reconnect together. A gRPC stream that ends
  cleanly from the server reconnects immediately; an Arrow Flight rotation that
  winds down cleanly waits only 0–250 ms (see Bug Fixes).

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recovery_retries`.

### Bug Fixes

- Reconnect Arrow Flight streams within a random 0–250 ms (at most
  `recovery_backoff_ms`) after a server-requested graceful rotation, instead of
  waiting about `recovery_backoff_ms` (2 seconds by default) first. Ingestion no
  longer stalls for the backoff on every routine rotation, and streams rotated
  together still don't reconnect together. A failed reconnect and every real
  failure still back off.

### Documentation

### Internal Changes

- The SDK no longer depends on `tokio-retry`, and `tonic-types` is now a required
  dependency instead of one pulled in by the `arrow-flight` feature. Stream and unary
  retries share one retry loop that reads the server's `RetryInfo` delay.
- Added integration tests for the unary client against the mock server, which
  now scripts `InsertRecords` replies and records each call. They cover the
  request body and headers, client-side validation, retries and their backoff,
  authentication and headers provider failures, timeouts, connection sharing,
  reconnects, HTTP/2 keepalive through a black-holing proxy, and concurrent
  calls from many tasks and OS threads.
- Added live tests for the unary client against a real Zerobus server. Like
  the Java and TypeScript integration tests, they run only when the
  connection environment variables are set, including under `make test`.

### Breaking Changes

### Deprecations

### API Changes

- Added `ZerobusSdkBuilder::unary_keepalive()` behind the `testing` feature, for
  tests that need a dead unary connection detected quickly. Production unary
  clients always use a 30 s keepalive interval and a 10 s timeout.
