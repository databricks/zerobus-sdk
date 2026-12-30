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
- Behavior change (no API change): stream creation now fails with a non-retryable
  exception when `StreamConfigurationOptions` sets `setMaxInflightRecords(0)` or
  `setServerLackOfAckTimeoutMs(0)`, or when `ArrowStreamConfigurationOptions` sets
  `setServerLackOfAckTimeoutMs(0)`. Before, a zero in-flight limit made the first
  ingest wait until the stream closed, and a zero timeout failed every attempt.
  Migration: use a value of at least 1.
- A panic in native code during an async operation (creating a stream, an Arrow stream or a persistent stream, or `ingestRecord`) now completes its `CompletableFuture` exceptionally with a `NonRetriableException`. Before, the future never completed. After such a failure of `ingestRecord`, the record may already be written.
- When the JVM cannot allocate the internal object that carries a new stream's native handle (for example on an `OutOfMemoryError`), creating a stream, an Arrow stream or a persistent stream now frees the native stream. The `CompletableFuture` still fails. Before, the native stream leaked ([#1615](https://github.com/databricks/zerobus-sdk/issues/1615)).
- An async operation whose exception the SDK could not build, for example when the JVM is out of memory, now completes its `CompletableFuture` with the pending Java exception. Before, the future could stay incomplete. The SDK threads that complete futures also free their JNI local references now, so the boxed result of each async create no longer stays reachable until the thread exits.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
