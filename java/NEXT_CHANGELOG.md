# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- With an updated JNI library, stream creation with `trustSystemRoots(false)` and only CA
  entries that hold no certificate (for example a private key PEM) fails with a message that
  names the settings: "TLS settings trust no CA certificates: add a PEM CA certificate or keep
  the system CA certificates". Before, it named methods that the Java SDK does not have
  ([#1524](https://github.com/databricks/zerobus-sdk/issues/1524)).
- A panic in native code during an async operation (creating a stream, an Arrow stream or a persistent stream, or `ingestRecord`) now completes its `CompletableFuture` exceptionally with a `NonRetriableException`. Before, the future never completed. After such a failure of `ingestRecord`, the record may already be written.
- An async operation whose exception the SDK could not build, for example when the JVM is out of memory, now completes its `CompletableFuture` with the pending Java exception. Before, the future could stay incomplete. The SDK threads that complete futures also free their JNI local references now, so the boxed result of each async create no longer stays reachable until the thread exits.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
