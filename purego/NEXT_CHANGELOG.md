# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

### Bug Fixes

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

### Deprecations

- Deprecate `CreateStream`, `CreateStreamWithProvider` and
  `CreateStreamWithPersonalAccessToken`; use `CreateStreamWithAuth` with
  `OAuth`, `Headers` or `PersonalAccessToken`. Deprecate `NewUnaryClient` and
  `NewUnaryClientWithProvider`; use `NewUnaryClientWithAuth` with `OAuth` or
  `Headers`. They will be removed in a later major release.

### API Changes

- Add `Auth`, created with `OAuth`, `Headers` or `PersonalAccessToken`
  (`zerobus_pat` build tag), and `CreateStreamWithAuth` and
  `NewUnaryClientWithAuth`, which take it.
- Add `WithTokenCacheEnabled` to control the built-in OAuth token cache.
- Add `WithTokenRefreshBuffer` to set the built-in OAuth token refresh buffer.
- Add `WithSDKIdentifier` to override the SDK prefix in the gRPC user-agent.
