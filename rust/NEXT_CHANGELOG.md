# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `ZerobusStream::close()` called again after an earlier `close()` was cancelled
  while teardown ran now resumes that teardown and returns its flush result. It used
  to flush again or return `Ok(())` at once, even with records still unacknowledged.

### Documentation

### Internal Changes

- Added an opt-in gRPC channel factory for Rust integrations that pin compatible
  SDK, tonic and Tower versions. The `internal-grpc-channel` feature is off by
  default. Existing builders keep their native transport.
- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

### Breaking Changes

### Deprecations

### API Changes
