# NEXT CHANGELOG

## Release v1.11.0

### Major Changes

### New Features and Improvements

### Bug Fixes

### Documentation

### Internal Changes

- Added a testing-only `nativeCreateNoTls` JNI export (plaintext, behind the JNI
  `testing` feature), reached only by the conformance harness via the
  package-private `ZerobusSdk.forTestingNoTls`. The native ABI version is now 5;
  release a `jni/v*` build from this source before the next Java release.

### Breaking Changes

### Deprecations

### API Changes
