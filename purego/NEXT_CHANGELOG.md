# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Add federated authentication: `Federated`, with the `WithClientID` option of
  type `FederatedOption`. The SDK exchanges an identity provider token for a
  Databricks token (RFC 8693), for streams and unary clients. It supports
  account-level and workload identity federation.

### Bug Fixes

- A stream open attempt that times out after its stream RPC started on a dedicated
  per-stream connection that was up at that moment now closes that connection, so the
  next retry dials a new one. Previously every retry reused a connection that had
  stopped responding, so each attempt waited its full timeout and stream creation or
  recovery failed after all retries. An attempt that times out while still fetching
  headers, or on a connection that is still being dialed or only came up during the
  attempt, keeps the connection, so the retry reuses it or continues the dial.

- A stream or unary call whose `NewStaticHeadersProvider` has no headers now
  fails at once with the error "auth: static headers are empty", and
  `Retryable` reports `false` for it. Previously the SDK retried the open or
  the call, so stream creation with `WithWaitForReady` returned a deadline
  error, and the stream or the unary call failed after all retries.

### Documentation

### Internal Changes

### Breaking Changes

- Stream creation now waits for the first open, bounded by the caller context.
  Without a context deadline, the default retry budget allows five 15-second
  attempts and four backoffs of less than 4 seconds each, or less than 91
  seconds excluding scheduling and cleanup. A credential-refresh retry shares
  this budget. A server `RetryInfo` delay can make the wait longer.
  Migration: pass `WithAsyncOpen()` to restore the old background-open
  behavior.

### Deprecations

- Deprecate `WithWaitForReady`; waiting is now the default. It will be removed
  before v1.0.0.

- Deprecate `CreateStream`, `CreateStreamWithProvider` and
  `CreateStreamWithPersonalAccessToken`; use `CreateStreamWithAuth` with
  `OAuth`, `Headers` or `PersonalAccessToken`. Deprecate `NewUnaryClient` and
  `NewUnaryClientWithProvider`; use `NewUnaryClientWithAuth` with `OAuth` or
  `Headers`. They will be removed before v1.0.0.

### API Changes

- Add `WithAsyncOpen` to open streams in the background.

- Add `Federated` and `WithClientID` (type `FederatedOption`) for federated
  authentication.
- Add `Auth`, created with `OAuth`, `Federated`, `Headers` or
  `PersonalAccessToken` (`zerobus_pat` build tag), and `CreateStreamWithAuth` and
  `NewUnaryClientWithAuth`, which take it.
- Add `WithTokenCacheEnabled` to control the built-in OAuth and Federated token
  cache.
- Add `WithTokenRefreshBuffer` to set the built-in OAuth and Federated token
  refresh buffer.
- Add `WithSDKIdentifier` to override the SDK prefix in the gRPC user-agent.
  The identifier is trimmed; an empty or blank identifier keeps the default.
