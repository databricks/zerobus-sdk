# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `isClosed()` returns without waiting for stream operations, reports `true` while the stream is closing, and works from an `AckCallback`. It is safe to call while another thread uses the stream. It can return `true` before `close()` returns. Wait for `close()` to return before recreating the stream or calling `getUnacked*`. Other stream methods are still not thread-safe ([#1251](https://github.com/databricks/zerobus-sdk/issues/1251)).

- The deprecated `ZerobusStream.ingestRecord()` waits for queue space before returning and no longer waits for the previous record's acknowledgment ([#1251](https://github.com/databricks/zerobus-sdk/issues/1251)).

### Documentation

### Internal Changes

- Bumped the native JNI ABI version to 10 for the `isClosed` and deprecated `ingestRecord`
  native changes. Release a `jni/v*` build from this source before the Java release. A native
  library built for 1.12.0 or earlier (ABI 9) fails to load with this release.

### Breaking Changes

### Deprecations

### API Changes
