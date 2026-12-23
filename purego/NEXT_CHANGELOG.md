# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

### Bug Fixes

- A stream open attempt that times out on a dedicated per-stream connection that was
  already up when the attempt started now closes that connection, so the next retry
  dials a new one. Previously every retry reused a connection that had stopped
  responding, so each attempt waited its full timeout and stream creation or recovery
  failed after all retries. A connection that is still being dialed, or that only came
  up during the attempt, is kept, so the retry continues or reuses it.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
