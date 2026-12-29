# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- When a JNI call fails with a Java exception pending (for example an `OutOfMemoryError`
  while `ZerobusSdk` reads its endpoint strings), the native code no longer throws a second
  exception over it, which the JNI specification does not allow. The pending exception now
  reaches the caller.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
