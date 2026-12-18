# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

### Bug Fixes

### Documentation

### Internal Changes

- Add shared-reference gRPC and Arrow close hooks in the unsupported `internal` module
  (feature `internal-arrow-c-data`, for Zerobus bindings only).
  Serialize task shutdown with a close-only mutex; ingestion takes no new locks.

### Breaking Changes

### Deprecations

### API Changes
