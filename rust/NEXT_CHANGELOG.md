# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `ZerobusStream::close()` called again after an earlier `close()` was cancelled
  while teardown ran now resumes that teardown and returns its flush result. It used
  to flush again or return `Ok(())` at once, even with records still unacknowledged.
- `MultiplexedStream::close()` with `recovery(false)` no longer fails now and then with
  "closed by server without errors" when every record was acknowledged. The fix shipped
  in v3.5.0 without a changelog entry; this release adds regression tests for the gRPC
  and Arrow multiplexed streams ([#1125](https://github.com/databricks/zerobus-sdk/issues/1125)).

### Documentation

### Internal Changes

- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

### Breaking Changes

### Deprecations

### API Changes
