# NEXT CHANGELOG

## Release v1.11.0

### Major Changes

- This version requires a `libzerobus_jni` built from the same release. If you
  load the library from `java.library.path`, rebuild it before you upgrade. The
  SDK rejects an older library when it loads.

### New Features and Improvements

- Added `createRetries` to `StreamConfigurationOptions`, `ArrowStreamConfigurationOptions`,
  and `StreamBuilder` to set the retries for the first open of a stream on its own. The
  first open is the connection made when the stream is created. Unset by default, so it still
  uses `recoveryRetries` when `recovery` is on and makes one attempt when it is off. A value
  that is set applies even when `recovery` is off: the first open is retried up to that many
  times, and a lost stream is still not reconnected. `0` fails a refused open after one
  attempt and does not retry an authentication rejection, while reconnects still follow
  `recovery` and `recoveryRetries`. Use it to fail fast without
  turning off reconnects. A stream opened by `recreateStream` or
  `recreateArrowStream` is a first open too. `PersistentStreamBuilder` (in development)
  has `createRetries` too, which covers both `build()` and `resume()`. A retry of a
  persistent `build()` is not idempotent: the create request carries no client-supplied ID, so
  a lost response can leave an orphaned stream. A retry of `resume()` is safe. Use
  `createRetries(0)` to keep `build()` to one attempt; it also makes `resume()` on the same
  builder a single attempt, so use a builder without it for `resume()`. Each retry waits between
  `recoveryBackoffMs` and twice that (2-4 s by default). A longer server RetryInfo delay, or a
  token endpoint's `Retry-After` after a 408 or 429 (honored up to 60 s), takes its place in
  both. Without a longer server delay, `n` retries wait between `n` and `2n` times
  `recoveryBackoffMs`, plus the time spent on attempts. This release needs the matching
  `libzerobus_jni` (see Major Changes).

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
- Throw `NonRetriableException` instead of the retryable `ZerobusException` when an operation requires an open stream but the stream is closed, including an empty batch (ordinary, persistent, and Arrow streams) ([#1225](https://github.com/databricks/zerobus-sdk/issues/1225)).
  Migration: `catch (ZerobusException e)` still catches this subclass. Code that retries plain `ZerobusException` but stops on `NonRetriableException` now stops for a closed stream. Recover with `recreateStream(...)` or `recreateArrowStream(...)`. For persistent streams, follow [Recovering after a failure](https://github.com/databricks/zerobus-sdk/blob/main/java/README.md#recovering-after-a-failure): resume, then send again every record after `getResumeWatermark()`.

### Documentation

### Internal Changes

- The native ABI version is now 5, which covers two changes: a testing-only
  `nativeCreateNoTls` JNI export (plaintext, behind the JNI `testing` feature), reached only
  by the conformance harness via the package-private `ZerobusSdk.forTestingNoTls`, and the
  `createRetries()` read on the stream option objects. Release a `jni/v*` build from this
  source before the Java release, and rebuild any laptop-built macOS dylibs that
  `release-java.yml` imports through `macos-binaries-release`.

### Breaking Changes

### Deprecations

### API Changes

- New public API: `StreamBuilder.createRetries(int)`,
  `PersistentStreamBuilder.createRetries(int)`, `setCreateRetries(int)` on the stream and Arrow
  options builders, and `createRetries()` returning `OptionalInt` on both option classes. Unset
  is `OptionalInt.empty()`.
