# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `ZerobusStream::close()` called again after an earlier `close()` was cancelled
  while teardown ran now resumes that teardown and returns its flush result. It used
  to flush again or return `Ok(())` at once, even with records still unacknowledged.
- Behavior change (no API change): `ZerobusSdk::recreate_stream` and
  `ZerobusSdk::recreate_arrow_stream` now allow one recreate per source stream
  ([#1506](https://github.com/databricks/zerobus-sdk/issues/1506)). A second
  recreate of the same source, or one that starts while another runs, fails with a
  non-retryable `ZerobusError::InvalidStateError`. Before, each recreate replayed the
  same unacknowledged records again, so they were written twice. A recreate whose new
  stream fails to open or to take the replay, or whose future is dropped before it
  completes, leaves the source recreatable, so it can be retried. A failed or dropped
  replay may already have re-sent records, so a retry can write them twice.

  Migration: recreate the stream that `recreate_stream` or `recreate_arrow_stream`
  returned instead of the source again.

### Documentation

### Internal Changes

- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

### Breaking Changes

### Deprecations

### API Changes
