# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- The `Iterable` batch overloads of `ingestRecordsOffset` (JSON objects with a serializer, JSON
  strings and Protocol Buffer messages on ephemeral and persistent streams, and Avro records on
  ephemeral streams) now stop reading the `Iterable` at the first record that takes the batch over
  the payload limit (10 MiB - 64 KiB of encoded records). The call throws the same
  `NonRetriableException` as before, which names the index of that record. A later record that
  cannot be encoded is no longer read, so its error is not thrown. Before, these overloads encoded
  the whole `Iterable` first, so an oversized batch was encoded in full, and an endless `Iterable`
  never returned ([#1658](https://github.com/databricks/zerobus-sdk/issues/1658)).

- A panic in native code during an async operation (creating a stream, an Arrow stream or a persistent stream, or `ingestRecord`) now completes its `CompletableFuture` exceptionally with a `NonRetriableException`. Before, the future never completed. After such a failure of `ingestRecord`, the record may already be written.
- An async operation whose exception the SDK could not build, for example when the JVM is out of memory, now completes its `CompletableFuture` with the pending Java exception. Before, the future could stay incomplete. The SDK threads that complete futures also free their JNI local references now, so the boxed result of each async create no longer stays reachable until the thread exits.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
