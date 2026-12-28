# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Batch record conversion errors now name the 0-based index of the failing record
  (`record 1: ...`) and keep the original exception as `__cause__`. This covers JSON,
  protobuf, and Avro records on sync and async streams and unary clients.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
