# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `isClosed()` returns without waiting for stream operations, reports `true` while the stream is closing, and works from an `AckCallback`. It is safe to call while another thread uses the stream. It can return `true` before `close()` returns. Wait for `close()` to return before recreating the stream or calling `getUnacked*`. Other stream methods are still not thread-safe ([#1251](https://github.com/databricks/zerobus-sdk/issues/1251)).

- The deprecated `ZerobusStream.ingestRecord()` waits for queue space before returning and no longer waits for the previous record's acknowledgment ([#1251](https://github.com/databricks/zerobus-sdk/issues/1251)).

- Each OAuth token request now times out after 30 seconds with `ZerobusException`; before,
  a token endpoint that never answered held stream creation or recovery until its
  own timeout ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).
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

- The OAuth token request no longer follows redirects, so the client secret is never
  re-sent to another URL. A redirect now fails with `NonRetriableException` and names
  the redirect target ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).
  Migration: if the workspace URL redirects, check that the target is your workspace
  URL (see ["Connection URLs and Workspace ID"](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
  in the top-level README), then set the workspace URL to its base URL (without
  `/oidc/v1/token`).

### Deprecations

### API Changes
