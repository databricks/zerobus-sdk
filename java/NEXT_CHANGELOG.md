# NEXT CHANGELOG

## Release v1.11.0

### Major Changes

- This version requires a `libzerobus_jni` built from the same release. If you
  load the library from `java.library.path`, rebuild it before you upgrade. The
  SDK rejects an older library when it loads.

### New Features and Improvements

- Support relocating the entire `com.databricks.zerobus` Java package with Maven Shade. Other
  shading tools that relocate class references and class-name strings should work. The relocated
  classes register their native methods at load time and can coexist with unrelocated copies in one
  JVM. Native loading prefers the library beside `NativeLoader`, then searches classloader resources
  when it is absent, allowing classes and native resources to live in separate JARs. See the README's
  Shading section.
- Added `ZerobusSdkBuilder.producerId(String)`, which sets a producer id: the
  name of the application or component that writes the data. The SDK sends it
  as a `producer/<id>` token in the `user-agent` header, after the SDK prefix
  and before the application name. `null` or a blank value means no producer
  id, and the last call wins. A value longer than 128 bytes after trimming or
  with a character outside ASCII letters, digits and ``!#$%&'*+-.^_`|~/`` makes
  `build()` throw `NonRetriableException`. `build()` also throws it if a
  producer id is set and the application name is not ASCII. The default
  `user-agent` is unchanged.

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
  package-private `ZerobusSdk.forTestingNoTls`. The native ABI version is now 5;
  release a `jni/v*` build from this source before the next Java release.
- JNI native methods are registered at library load time for the package containing the Java SDK.
  The ABI version is now 6; release a matching `jni/v*` build from this source before the next
  Java release. The bundled library already matches. If you provide `libzerobus_jni` through
  `java.library.path`, replace it with the matching JNI build, or remove it so the SDK loads the
  bundled one.
- Bumped the native JNI ABI version to 7 for the producer id option. Release a
  `jni/v*` build from this source before the Java release, and rebuild any
  local macOS dylibs used by the release build.

### Breaking Changes

### Deprecations

### API Changes

- New public API: `ZerobusSdkBuilder.producerId(String)`.
