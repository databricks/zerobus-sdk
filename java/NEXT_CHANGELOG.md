# NEXT CHANGELOG

## Release v1.11.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Behavior change (no API change): `close()` on a stream other than an Arrow Flight
  stream, persistent streams included, now throws the stream's terminal error when a
  stream failure, such as a dropped connection with `recovery(false)`, closed the stream
  while records were still unacknowledged. It returned normally, so try-with-resources
  gave no sign that the records were lost, and a persistent stream has no `getUnacked*()`
  methods to find them. The native stream is still released, and `recreateStream()` still
  re-ingests the unacknowledged records. Arrow Flight streams already threw. If your code
  calls `close()` after handling the stream's failure, expect `close()` to throw that
  failure once, and make sure other cleanup, such as `sdk.close()`, still runs when it
  throws ([#1290](https://github.com/databricks/zerobus-sdk/issues/1290)).
- Treat OAuth token endpoint HTTP 408 and 429 as retryable. Stream creation and
  recovery honor `Retry-After` up to 60 s. Standalone token calls still make one
  attempt.
  Migration: the error is now `ZerobusException` instead of
  `NonRetriableException`; update code that caught `NonRetriableException` for a
  token 408 or 429.
- A closed-stream error (`"Stream is closed"` / `"Arrow stream is closed"`, thrown by the
  internal `ensureOpen` check) now throws `NonRetriableException` instead of the base
  `ZerobusException`. A closed stream is a permanent condition, but because
  `NonRetriableException extends ZerobusException`, code that classifies retryability by type
  read the base exception as retryable. No API change: `NonRetriableException` is a
  `ZerobusException`, so existing `catch (ZerobusException)` still catches it
  ([#1326](https://github.com/databricks/zerobus-sdk/issues/1326)).

### Documentation

### Internal Changes

- Added a testing-only `nativeCreateNoTls` JNI export (plaintext, behind the JNI
  `testing` feature), reached only by the conformance harness via the
  package-private `ZerobusSdk.forTestingNoTls`. The native ABI version is now 5;
  release a `jni/v*` build from this source before the next Java release.

### Breaking Changes

### Deprecations

### API Changes
