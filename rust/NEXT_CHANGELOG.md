# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- A `max_inflight_requests` above 10,000,000 is now rejected with a
  non-retryable `ZerobusError::InvalidArgument` when a gRPC stream is built,
  and a `max_inflight_batches` above 1,000,000,000 is rejected when an Arrow
  Flight stream is built. A huge value used to panic the core when it
  preallocated the landing zone (32 bytes per slot), or tried to allocate
  memory the process does not have.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
