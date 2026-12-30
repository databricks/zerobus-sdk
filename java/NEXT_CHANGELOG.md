# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- When a JNI call in a native method fails and leaves a Java exception pending (for example an
  `OutOfMemoryError` while `ZerobusSdk` reads its endpoint strings), the SDK no longer makes JNI
  calls to build a new exception while that one is pending. The JNI specification forbids those
  calls, and `-Xcheck:jni` reports them. The caller gets the original exception, as before.
- A panic in native code during an async operation (creating a stream, an Arrow stream or a persistent stream, or `ingestRecord`) now completes its `CompletableFuture` exceptionally with a `NonRetriableException`. Before, the future never completed. After such a failure of `ingestRecord`, the record may already be written.
- An async operation whose exception the SDK could not build, for example when the JVM is out of memory, now completes its `CompletableFuture` with the pending Java exception. Before, the future could stay incomplete. The SDK threads that complete futures also free their JNI local references now, so the boxed result of each async create no longer stays reachable until the thread exits.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
