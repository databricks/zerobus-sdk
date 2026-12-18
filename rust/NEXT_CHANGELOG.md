# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

- `max_inflight_requests` above 10,000,000 and `max_inflight_batches` above
  1,000,000,000 now fail stream creation with a non-retryable `InvalidArgument`.
  Before, such values were accepted and either preallocated a very large queue or
  panicked.
  Migration: set a value at or below the limit; the defaults are far below it.

### Deprecations

### API Changes
