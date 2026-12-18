# NEXT CHANGELOG

## Release v1.11.0

### Major Changes

### New Features and Improvements

- Support relocating the entire `com.databricks.zerobus` Java package with Maven Shade. Other
  shading tools that relocate class references and class-name strings should work. The relocated
  classes register their native methods at load time and can coexist with unrelocated copies in one
  JVM. Native loading prefers the library beside `NativeLoader`, then searches classloader resources
  when it is absent, allowing classes and native resources to live in separate JARs. See the README's
  Shading section.
- Native core log events (connection failures, recovery attempts, token refreshes, server
  errors) are now forwarded to SLF4J under `com.databricks.zerobus.core`, followed by the Rust
  module path; relocated copies use their relocated package as the prefix. Core events are filtered
  by the effective level of that logger. The level is
  inherited, so a root logger at DEBUG, including Logback without a configuration file, enables
  core DEBUG output. Per-record ingest events are at TRACE. Use DEBUG or TRACE for troubleshooting
  and set
  `com.databricks.zerobus.core` to INFO for routine use. The `zerobus-native-log-forwarder` daemon
  starts when logging is enabled and has no periodic idle wakeups. Bounded queue admission does
  not wait; admitted events are formatted on the emitting thread. See the Logging section of the
  README.

### Bug Fixes

- With an updated JNI library, a `TlsOptions.Builder.domainName` value that passes the Java
  builder's checks but is not a DNS name or an IP address now fails stream creation with a
  `NonRetriableException` that names the value. It previously gave a retryable TLS or channel
  creation error, so stream creation retried until its retries ran out.
- Behavior change (no API change): `flush()` and `waitForOffset()` on a failing stream now
  throw the stream's real error instead of a generic retryable "Stream closed" error, so a
  terminal cause throws `NonRetriableException`.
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

- Corrected the `HeadersProvider` Javadoc: the SDK uses the returned headers,
  subject to its metadata validation and encoding, and does not require an
  `authorization` header. On gRPC streams (JSON, protobuf, and Avro) the SDK does
  not add `x-databricks-zerobus-table-name`, so a custom provider includes it when
  the endpoint needs it; Arrow Flight streams set that header themselves and
  ignore the provider's value.

### Internal Changes

- Added a testing-only `nativeCreateNoTls` JNI export (plaintext, behind the JNI
  `testing` feature), reached only by the conformance harness via the
  package-private `ZerobusSdk.forTestingNoTls`.
- JNI native methods are registered at library load time for the package containing the Java SDK.
  The ABI version is now 7 for registration and native logging; release a matching `jni/v*` build
  from this source before the next Java release. The bundled library already matches. If you provide
  `libzerobus_jni` through `java.library.path`, replace it with the matching JNI build, or remove it
  so the SDK loads the bundled one. Rebuild any macOS dylibs imported by `release-java.yml` through
  `macos-binaries-release`.

### Breaking Changes

### Deprecations

### API Changes
