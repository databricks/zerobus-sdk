# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- A panic in native code during an async operation (creating a stream, an Arrow stream or a persistent stream, or `ingestRecord`) now completes its `CompletableFuture` exceptionally with a `NonRetriableException`. Before, the future never completed. After such a failure of `ingestRecord`, the record may already be written.
- When the JVM cannot allocate the internal object that carries a new stream's native handle (for example on an `OutOfMemoryError`), creating a stream, an Arrow stream or a persistent stream now frees the native stream. The `CompletableFuture` still fails. Before, the native stream leaked ([#1615](https://github.com/databricks/zerobus-sdk/issues/1615)).
- An async operation whose exception the SDK could not build, for example when the JVM is out of memory, now completes its `CompletableFuture` with the pending Java exception. Before, the future could stay incomplete. The SDK threads that complete futures also free their JNI local references now, so the boxed result of each async create no longer stays reachable until the thread exits.

### Documentation

### Internal Changes

- The native Arrow ingest rejects IPC data with more than one batch or with bytes after
  the end-of-stream marker; before, it ingested the first batch only. The SDK always
  sends one batch, so ingest behavior does not change ([#1647](https://github.com/databricks/zerobus-sdk/issues/1647)).

### Breaking Changes

### Deprecations

### API Changes
