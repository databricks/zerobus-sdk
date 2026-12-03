# NEXT CHANGELOG

## Release v3.4.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Reconnect Arrow Flight streams immediately after a server-requested graceful
  rotation instead of waiting `recovery_backoff_ms` (2 seconds by default) first.
  Ingestion no longer stalls for the backoff on every routine rotation. A failed
  reconnect and every real failure still back off.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
