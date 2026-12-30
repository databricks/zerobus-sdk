# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Blocking SDK calls from an `AckCallback` now raise `NonRetriableException` with a
  clear message instead of `PanicException`
  ([#1241](https://github.com/databricks/zerobus-sdk/issues/1241)).

### Documentation

### Internal Changes

- The native Arrow IPC decoder rejects bytes after the end-of-stream marker. The SDK
  always passes one IPC stream with one batch, so ingest behavior does not change
  ([#1647](https://github.com/databricks/zerobus-sdk/issues/1647)).

### Breaking Changes

### Deprecations

### API Changes
