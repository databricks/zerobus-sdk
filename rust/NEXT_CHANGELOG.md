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
- Native bindings can run the checks of `ingest_record_offset` and
  `ingest_records_offset` (open stream, record type, payload limit) at the call and
  queue the checked batch later, so a nowait ingest reports these errors
  ([#1659](https://github.com/databricks/zerobus-sdk/issues/1659)).

### Breaking Changes

### Deprecations

### API Changes
