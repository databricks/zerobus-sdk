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

- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.
- Native mux FFI async ingests use per-lane submit-order queues. Each call reserves its
  selected lane before return; flush reserves every lane, waits for all lanes at the
  same time, and shares one timeout across those waits and acknowledgment waits.

### Breaking Changes

### Deprecations

### API Changes
