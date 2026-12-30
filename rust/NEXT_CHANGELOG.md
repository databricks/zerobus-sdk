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

- The JNI async creates free the new native stream when they cannot box its handle for
  Java. Release a `jni/v*` build from this source before the next Java release.
- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

- The JNI `isClosed` natives read the stream state with `try_read`, so Java `isClosed()`
  returns at once, and the deprecated `ingestRecord` native queues its record before it
  returns. The JNI ABI version is now 10. Release a `jni/v*` build from this source before the
  next Java release.

### Breaking Changes

### Deprecations

### API Changes
