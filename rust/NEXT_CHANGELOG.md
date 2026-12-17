# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- A gRPC stream creation or recovery attempt that times out now opens a new
  connection for the next attempt. Previously every retry reused the same
  connection, so when a connection stopped responding without closing, each
  attempt waited its full `recovery_timeout_ms` and stream creation failed after
  all retries. With `connection_per_stream(false)`, streams already open on the
  shared connection keep using it, and later streams and attempts use the new one.
  Arrow Flight streams already opened a new connection on every attempt.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
