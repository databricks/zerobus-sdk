# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

### Bug Fixes

### Documentation

### Internal Changes

- Add a shared-reference gRPC close hook in the unsupported `internal` module.
  Serialize task shutdown with a close-only mutex; ingestion takes no new locks.

### Breaking Changes

### Deprecations

### API Changes
