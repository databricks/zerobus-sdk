# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Behavior change (no API change): `recreateStream()` and `recreateArrowStream()` now
  allow one recreate per source stream
  ([#1506](https://github.com/databricks/zerobus-sdk/issues/1506)). A second recreate
  of the same stream, or one that starts while another runs, completes exceptionally
  with a `NonRetriableException`. Before, each recreate replayed the same
  unacknowledged records again, so they were written twice. A recreate whose new
  stream fails to open or to take the replay, or whose returned future is completed
  (for example with `cancel` or `orTimeout`) before the new stream opens, can be
  retried; a failed replay may already have re-sent records, so a retry can write them
  twice. Completing the returned future after replay starts does not stop replay; if
  that replay fails, the SDK logs the error at warn level. Recreate the source again
  to learn the outcome. If `get(timeout, unit)` times out, cancel the future; if
  `cancel` returns false, join it and close the stream. If the error says "the stream
  is already being recreated", try again later. If it says "the stream was already
  recreated", replay and flush succeeded, and the SDK closed the new stream, so create
  a new stream for later records. Otherwise, the call can replay the records; some may
  be written twice if the first replay sent them before failing.

  Migration: recreate the stream that the recreate returned instead of the original
  stream again.

- A stream create, persistent `build()` or `resume()`, `recreateStream` or
  `recreateArrowStream` whose returned future the caller completed first, for example with
  `cancel` or `orTimeout`, no longer leaks the native stream that the SDK's open retries
  still open after that. The SDK now closes that stream, and destroys it if the close throws.
  For a recreate cancelled before the new stream opens, it destroys the stream without
  replaying the old stream's records. Only completing the returned future itself counts: when
  a `get(timeout, unit)` times out, call `cancel` on the future so the SDK closes the stream
  when it opens. If `cancel` returns false, the future already completed: if it holds a
  stream, close it. The one-recreate entry above says what a later recreate of the old stream
  does ([#1507](https://github.com/databricks/zerobus-sdk/issues/1507)).
- When the Java stream object cannot be built after the native stream opens, for example on an
  `OutOfMemoryError`, a stream create or `recreateStream` / `recreateArrowStream` now destroys
  the native stream, and the returned future fails with the error. Before, the native stream and
  its connection leaked. This covers every stream kind, including Arrow and persistent streams
  ([#1652](https://github.com/databricks/zerobus-sdk/issues/1652)).

- `isClosed()` returns without waiting for stream operations, reports `true` while the stream is closing, and works from an `AckCallback`. It is safe to call while another thread uses the stream. It can return `true` before `close()` returns. Wait for `close()` to return before recreating the stream or calling `getUnacked*`. Other stream methods are still not thread-safe ([#1251](https://github.com/databricks/zerobus-sdk/issues/1251)).

- The deprecated `ZerobusStream.ingestRecord()` waits for queue space before returning and no longer waits for the previous record's acknowledgment ([#1251](https://github.com/databricks/zerobus-sdk/issues/1251)).

- When a JNI call in a native method fails and leaves a Java exception pending (for example an
  `OutOfMemoryError` while `ZerobusSdk` reads its endpoint strings), the SDK no longer makes JNI
  calls to build a new exception while that one is pending. The JNI specification forbids those
  calls, and `-Xcheck:jni` reports them. The caller gets the original exception, as before.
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

- Documented the application name option of the `ZerobusSdk` constructor in a README section, and
  `examples/json/SingleRecordExample.java` now sets it: the SDK appends it to the `user-agent`
  header, for example `zerobus-sdk-java/<version> my-app/1.0`
  ([#384](https://github.com/databricks/zerobus-sdk/issues/384)).

### Internal Changes

- Bumped the native JNI ABI version to 10 for the `isClosed` and deprecated `ingestRecord`
  native changes. Release a `jni/v*` build from this source before the Java release. A native
  library built for 1.12.0 or earlier (ABI 9) fails to load with this release.

### Breaking Changes

- A second recreate of a source stream now fails. See Bug Fixes for migration steps.

### Deprecations

### API Changes
