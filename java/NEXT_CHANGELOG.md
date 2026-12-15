# NEXT CHANGELOG

## Release v1.11.0

### Major Changes

### New Features and Improvements

- Support relocating the entire `com.databricks.zerobus` Java package with a shading tool. The
  relocated classes register their native methods at load time and extract their bundled JNI
  library to a unique temporary file, allowing relocated and unrelocated copies to coexist in one
  JVM. Requires JNI ABI version 6 or later; see the README's Shading section.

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

- Added a testing-only `nativeCreateNoTls` JNI export (plaintext, behind the JNI
  `testing` feature), reached only by the conformance harness via the
  package-private `ZerobusSdk.forTestingNoTls`. The native ABI version is now 6; release a
  matching JNI library before using a custom native build with this Java SDK. The published Java
  JAR bundles the matching library.

### Breaking Changes

### Deprecations

### API Changes
