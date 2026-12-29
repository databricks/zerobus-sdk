# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- When a JNI call fails with a Java exception pending (for example an `OutOfMemoryError`
  while `ZerobusSdk` reads its endpoint strings), the native code no longer makes further
  JNI calls while that exception is pending. The JNI specification does not allow them, and
  `-Xcheck:jni` reports them. The caller still gets the original exception.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
