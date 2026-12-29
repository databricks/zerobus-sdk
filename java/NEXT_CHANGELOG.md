# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `isClosed()` returns without waiting for stream operations, reports `true` while the stream is closing, and works from an `AckCallback`. It is safe to call while another thread uses the stream. Other stream methods are still not thread-safe ([#1251](https://github.com/databricks/zerobus-sdk/issues/1251)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
