# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- When a native method fails to read a Java string (for example with an `OutOfMemoryError`
  while `ZerobusSdk` reads its endpoint strings), it no longer throws a second exception
  while the first one is pending. The caller gets the original exception.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
