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
- Added regression tests for closing an idle `MultiplexedStream` with `recovery(false)`.
  The fix for its "closed by server without errors" close failure shipped in v3.5.0
  ([#1101](https://github.com/databricks/zerobus-sdk/pull/1101)). The Arrow multiplexed
  stream was not affected; its test checks `close()` parity
  ([#1125](https://github.com/databricks/zerobus-sdk/issues/1125)).

### Breaking Changes

### Deprecations

### API Changes
