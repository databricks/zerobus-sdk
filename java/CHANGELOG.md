# Version changelog

## Release v1.12.0

### Major Changes

- This version requires a `libzerobus_jni` built from the same release. If you
  load the library from `java.library.path`, rebuild it before you upgrade. The
  SDK rejects an older library when it loads.

### New Features and Improvements

- Behavior change (no API change): a gRPC `FailedPrecondition` rejection is now
  non-retryable. Stream creation fails after one attempt and a lost stream is
  not reconnected when the server answers with `FailedPrecondition` ("the system
  is not in a state required for the operation's execution"), for example when
  ingestion is blocked for the workspace. The status stops recovery where the
  SDK classifies it as a stream error; the one unchanged exception is an error
  trailer answering a gRPC rotation's graceful close, still treated as a clean
  end. Reconnecting cannot change that state, so retrying only delayed the same
  failure while records stayed unacknowledged; the rejection now surfaces as a
  `NonRetriableException`.

  Callers who relied on the automatic retries for this status now get the error
  at once. Correct the failed condition before reopening the stream or calling
  again.

- Added `ZerobusSdkBuilder.producerId(String)`, which sets a producer id: the
  name of the application or component that writes the data. The SDK sends it as
  a `producer/<id>` token in the `user-agent` header, after the SDK prefix and
  before the application name. `null` or a blank value means no producer id, and
  the last call wins. `build()` trims the id, then throws
  `NonRetriableException` if it is longer than 128 bytes or holds a byte outside
  ASCII letters, digits and ``!#$%&'*+-.^_`|~/``. `build()` also throws it if a
  producer id is set and the application name is not ASCII. A `user-agent` from
  a headers provider must be ASCII: the SDK does not check it, and the server
  drops a non-ASCII `user-agent`. The default `user-agent` is unchanged.
- Added `PersistentStreamBuilder.offsetIdSeed(long)` (persistent streams, Beta),
  which sets the offset of the first record of a new stream. Without it the stream starts at 0,
  as before. The seed must be from 0 to 2^62; the setter throws `IllegalArgumentException`
  otherwise. A stream created with a seed above 0 reports `seed - 1` from
  `getResumeWatermark()`. `resume()` throws `IllegalStateException` when a seed is set, even
  0. A server without seed support ignores a seed above 0, and the stream then fails on its
  first record.
- Added `createRetries` to `StreamConfigurationOptions`, `ArrowStreamConfigurationOptions`,
  and `StreamBuilder` to set the retries for the first open of a stream on its own. The
  first open is the connection made when the stream is created. Unset by default, so it still
  uses `recoveryRetries` when `recovery` is on and makes one attempt when it is off. A value
  that is set applies even when `recovery` is off: the first open is retried up to that many
  times, and a lost stream is still not reconnected. `0` fails a refused open after one
  attempt and does not retry an authentication rejection, while reconnects still follow
  `recovery` and `recoveryRetries`. Use it to fail fast without
  turning off reconnects. A stream opened by `recreateStream` or
  `recreateArrowStream` is a first open too. `PersistentStreamBuilder` (Beta)
  has `createRetries` too, which covers both `build()` and `resume()`. A retry of a
  persistent `build()` is not idempotent: the create request carries no client-supplied ID, so
  a lost response can leave an orphaned stream. A retry of `resume()` is safe. Use
  `createRetries(0)` to keep `build()` to one attempt; it also makes `resume()` on the same
  builder a single attempt, so use a builder without it for `resume()`. Each retry waits between
  `recoveryBackoffMs` and twice that (2-4 s by default). A longer server RetryInfo delay, or a
  token endpoint's `Retry-After` after a 408 or 429 (honored up to 60 s), takes its place in
  both. Without a longer server delay, `n` retries wait between `n` and `2n` times
  `recoveryBackoffMs`, plus up to `n+1` attempts, each bounded by `recoveryTimeoutMs` (15 s by
  default).

### Bug Fixes

- When a stream creation or recovery attempt times out on a connection that had
  already opened a stream before the attempt started, the next attempt now uses a
  new connection. Previously every retry reused the same connection, so when a
  connection stopped responding without closing, each attempt waited its full
  `recoveryTimeoutMs` and stream creation failed after all retries. A connection
  that is still being set up, or that only came up during the attempt, is kept,
  so a slow dial can finish on a later attempt.
- Behavior change (no API change): when a non-persistent stream fails on its own,
  `ingestRecordOffset()`, `ingestRecordsOffset()`, Arrow `ingestBatch()`, the deprecated
  `ingestRecord()`, and the replay inside `recreateStream()` / `recreateArrowStream()`, now
  throw the stream's real cause instead of a generic `NonRetriableException("Stream is closed")`:
  a terminal failure throws
  `NonRetriableException`, a transient one a retryable `ZerobusException`. `flush()` and
  `waitForOffset()` throw that cause only while the records they wait for are still
  unacknowledged; once those records are acknowledged they return normally, and the next
  ingest call throws the cause. The stream stays closed, so recover with
  `recreateStream(...)` rather than retrying the call. `recreateStream()` /
  `recreateArrowStream()` surface that cause as the cause of the `RuntimeException` their
  future fails with. Using a stream after `close()` stays non-retryable, and persistent
  streams are unchanged.
- The deprecated `recreateStream(ZerobusStream)` now re-ingests the unacknowledged records of a
  stream that failed on its own and was not closed first. It previously replayed none of them,
  losing them. If they can't be read, its future fails.
- `flush()` and `waitForOffset()` no longer throw a retryable timeout error for an
  offset that the server acknowledged just before the timeout, so a retry does not
  write the record twice.
- A negative value from the legacy `setMaxInflightRecords` or `setMaxInflightBatches` reaches
  the native core as a huge value. Stream creation with it now fails with a non-retryable
  exception. Before, the create never completed.
- A `maxInflightRecords` value whose memory cannot be reserved now makes stream creation fail
  with a non-retryable exception. Before, it crashed the process.

### Documentation

- Persistent streams are now in Beta. The API can still change in a minor release.

- Built on Rust SDK 3.5.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.5.0.

- Added `examples/avro/README.md`, documenting the pre-encoded `byte[]` datum contract (a bare
  Avro binary datum written with the writer schema — not a container file, single-object, or
  Confluent-framed) and that union branch selection for an untagged scalar is
  implementation-defined and differs across SDKs.

### Internal Changes

- Bumped the native JNI ABI version to 9 for the producer id option and the persistent
  stream offset seed. Release a `jni/v*` build from this source before the Java release,
  and rebuild any local macOS dylibs used by the release build.
- Added the `nativeThrowTerminalCause` JNI export, which reads a failed stream's real cause so
  `ensureOpen()` can surface it.
- The current native ABI version also covers the `createRetries()` read on stream option objects.

### Breaking Changes

- Building `libzerobus_jni` from source now needs Rust 1.89, up from 1.88. The
  JNI build turns on the SDK's `avro` feature, which depends on apache-avro
  0.23. Published JARs and their bundled native libraries are unchanged; this
  affects only a local build of the native library.

### Deprecations

### API Changes

- New public API: `ZerobusSdkBuilder.producerId(String)`.
- New public API: `PersistentStreamBuilder.offsetIdSeed(long)` (Beta).
- New public API: `StreamBuilder.createRetries(int)`,
  `PersistentStreamBuilder.createRetries(int)`, `setCreateRetries(int)` on the stream and Arrow
  options builders, and `createRetries()` returning `OptionalInt` on both option classes. Unset
  is `OptionalInt.empty()`.

## Release v1.11.0

### Major Changes

### New Features and Improvements

- Support relocating the entire `com.databricks.zerobus` Java package with Maven Shade. Other
  shading tools that relocate class references and class-name strings should work. The relocated
  classes register their native methods at load time and can coexist with unrelocated copies in one
  JVM. Native loading prefers the library beside `NativeLoader`, then searches classloader resources
  when it is absent, allowing classes and native resources to live in separate JARs. See the README's
  Shading section.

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
- Built on Rust SDK 3.4.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.4.0.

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

### Breaking Changes

### Deprecations

### API Changes

## Release v1.10.0

### Major Changes

- This version requires a `libzerobus_jni` built from the same release. If you
  load the library from `java.library.path`, rebuild it before you upgrade. The
  SDK rejects an older library when it loads.

### New Features and Improvements

- Added persistent (Eos) streams *(in development)*. Call
  `ZerobusSdk.persistentStreamBuilder()`, select `json()` or
  `compiledProto(descriptorProto)`, and then call `build()` to open a new
  stream or `resume(streamId)` to reconnect to an existing one, also from a new
  process. The server records the stream's identity and committed offset.
  `ZerobusPersistentJsonStream` and `ZerobusPersistentProtoStream` have the
  same ingest methods as the ephemeral streams, plus `getStreamId()` and
  `getResumeWatermark()`, which is the offset the server had committed when the
  stream opened. Persistent streams support OAuth and a custom
  `HeadersProvider`; they do not support Arrow Flight, Avro, or external-IdP
  federation. The API can change in a minor release. See
  `examples/json/PersistentStreamExample.java`.

- Behavior change (no API change): stream creation and recovery retries now wait
  `recoveryBackoffMs` plus random jitter of up to the same amount, instead of a fixed
  `recoveryBackoffMs` interval. The wait is never shorter than `recoveryBackoffMs`; with
  the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation that winds down cleanly waits only 0–250 ms.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recoveryRetries`.
- Added personal access token (PAT) authentication (Private Preview). PAT
  authentication for Zerobus requires server-side enablement. Call
  `StreamBuilder.personalAccessToken(String)` with a PAT created with the
  `zerobus` API scope in the workspace that the Zerobus endpoint belongs to. The
  SDK sends it as a bearer token when it creates or recovers a stream and never
  exchanges, caches, or refreshes it, so once it expires or is revoked, creating
  or recovering a stream fails with `NonRetriableException`. Works with JSON,
  protobuf, and Avro streams, and `recreateStream` reuses the stream's token.
  Arrow Flight streams do not support it yet: `ArrowStreamBuilder.build()`
  throws `IllegalStateException`. See `examples/json/PatAuthExample.java`.

- `ZerobusSdk.getToken()` returns the table-scoped OAuth token the SDK uses for its
  streams, with its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token.

### Bug Fixes

### Documentation

### Internal Changes

- The JNI library enables the Rust SDK's `eos` feature and adds the native
  methods for persistent streams. The native ABI version is now 4.
- Native ABI version 4 also covers the new `nativeGetToken` method. Release a
  `jni/v*` build from this source before the Java release, and rebuild any
  laptop-built macOS dylibs that `release-java.yml` imports through
  `macos-binaries-release`.
- The JNI crate now enables the Rust SDK's `pat-auth` feature (Private
  Preview), so every `libzerobus_jni` build includes PAT authentication. Its
  native method is part of native ABI version 4.

### Breaking Changes

### Deprecations

### API Changes

- Add static `ZerobusSdk.getToken(String workspaceUrl, String tableName, String clientId,
  String clientSecret, String workspaceId)` and the `OAuthToken` class
  (`getAccessToken()`, `getExpiresAt()`), whose `toString()` redacts the access token.
- New public API (Private Preview): `StreamBuilder.personalAccessToken(String)`.

## Release v1.9.0

### Major Changes

- This version requires a `libzerobus_jni` built from the same release, even if
  you don't use federated auth. If you load the library from
  `java.library.path`, rebuild it before upgrading: the SDK tries that path
  first and fails to load an older library instead of falling back to the
  bundled one.

### New Features and Improvements

- Added external-IdP token federation (for example Microsoft Entra ID). Call
  `StreamBuilder.federatedAuth(FederatedToken)` to authenticate without a
  Databricks OAuth secret. The SDK exchanges the token from your
  `IdpTokenSupplier` for a Zerobus-scoped Databricks token (RFC 8693 token
  exchange), caches it, and refreshes it before it expires. Use
  `FederatedToken.accountLevel(supplier)` for account-level federation, or
  `FederatedToken.workloadIdentity(supplier, clientId)` for workload identity
  federation as a service principal. Works with JSON, protobuf, Avro, and Arrow
  streams, and `recreateStream` reuses the stream's `FederatedToken`. See
  `examples/json/FederatedAuthExample.java`.
- The regular JAR now works with an application-supplied protobuf-java runtime, tested with 3.25.9
  and 4.33.0. Declare `protobuf-java` in your own build file, and put `slf4j-api` on the classpath
  through an SLF4J implementation rather than declaring it directly. The regular JAR's POM does not
  declare either library. The fat JAR still bundles protobuf-java 4.33.0.
- Add `ZerobusSdk.builder()` returning a `ZerobusSdkBuilder`, which sets the endpoints, application
  name, connection mode, and TLS options. The existing `ZerobusSdk` constructors still work and
  keep their defaults.
- Add `TlsOptions` to configure TLS: trust only the CA certificates you add
  (`trustSystemRoots(false)`), add CA certificates as PEM text or as files, present a client
  certificate for mutual TLS as PEM text or as files, and override the server domain name.
  Certificate files are read on each new connection, so rotated files take effect without a restart.
  Previously the SDK always used the operating system's CA certificates. These settings apply to the
  Zerobus gRPC connection only. OAuth and federated token requests to the workspace URL trust the
  operating system's CA certificates and the SDK's bundled public roots, ignore TlsOptions, and
  present no client certificate.
- `HeadersProvider` header names ending in `-bin` are now accepted. The value must be the standard
  base64 encoding of the bytes, and the SDK sends the decoded bytes as binary gRPC metadata. Names
  beginning with `grpc-` and ending in `-bin` are reserved and rejected.

### Bug Fixes

- Fix `AckCallback` notifications being silently dropped after a callback throws. An exception from `onAck` or `onError` was left pending on the SDK thread that ran the callback, so every later callback on that thread, including callbacks of other streams, failed without reaching Java. The exception is now cleared and normally logged at ERROR level with its stack trace through the SDK's SLF4J logger (visible when an SLF4J binding is configured; if logging itself fails, the exception is dropped), and later callbacks are delivered. Callbacks also no longer leave the thrown exception and the `onError` message referenced by native code after they return.
- Fix the JVM aborting when the native library panics. A panic reaching the JNI boundary aborted the whole process. A panic during a native method call now surfaces as a `NonRetriableException`, and a panic while the library loads makes `System.load` fail with `UnsatisfiedLinkError`.
- Calling a blocking SDK or stream method, such as `flush()`, `close()`, `waitForOffset()`, or `isClosed()`, from an `AckCallback` now throws `IllegalStateException`. Previously it aborted the JVM. Hand such work to another thread instead.

### Documentation

- Built on Rust SDK 3.3.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.3.0.
- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, proto generator docs, and API docs link to it
  instead of repeating cloud-specific URLs.

### Internal Changes

- Bumped the native JNI ABI version to 3 for the new federated stream-creation
  methods and the TLS-options constructor. Release a `jni/v*` build from this
  source before the Java release, and rebuild any laptop-built macOS dylibs that
  `release-java.yml` imports through `macos-binaries-release`.

### Breaking Changes

### Deprecations

### API Changes

- The JAR now includes the generated `InsertRecordsRequest` and
  `InsertRecordsResponse` classes from the shared service proto. They are wire
  types, not a supported API.
- New public API: `ZerobusSdk.builder()` returning `ZerobusSdkBuilder`; `TlsOptions` and
  `TlsOptions.Builder` (created with `TlsOptions.builder()`). `ZerobusSdkBuilder.tlsOptions(...)` takes
  a `TlsOptions`.

## Release v1.8.1

### Major Changes

### New Features and Improvements

### Bug Fixes

### Documentation

- Built on Rust SDK 3.1.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.1.0.

### Internal Changes

- Bump `central-publishing-maven-plugin` from 0.11.0 to 0.12.0 so the Maven
  Central deployment bundle no longer includes Maven 3.10 local-repository
  files that caused Central to reject the upload.
- Set the JNI crate version to 1.8.1 so the wire user-agent is
  `zerobus-sdk-java/1.8.1`.

### Breaking Changes

### Deprecations

### API Changes

## Release v1.8.0

### Major Changes

### New Features and Improvements

- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `ArrowStreamConfigurationOptions.ipcCompression()` defaults to `IPCCompressionType.ZSTD` instead
  of `IPCCompressionType.NONE`, and `setIpcCompression(null)` now resets it to that default. To keep
  sending uncompressed payloads, pass `IPCCompressionType.NONE` to `ipcCompression(...)` or
  `setIpcCompression(...)`.
- Add Avro record format (Beta) via `streamBuilder().avro(schemaJson)`, producing a
  `ZerobusAvroStream`. Ingest `GenericRecord` objects (encoded against the writer schema) or
  pre-encoded Avro datums (`byte[]`), one at a time or in batches. Ingesting record objects requires
  Java 11+ and the `org.apache.avro:avro` dependency (supplied by the caller, like `arrow-vector`);
  the pre-encoded `byte[]` path and the rest of the SDK run on Java 8. A record's schema must match
  the writer schema (field order and namespace matter; metadata is ignored), and encode failures are
  non-retriable. See the README for the Java value each Avro type expects.

### Bug Fixes

### Documentation

- Built on Rust SDK 3.0.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.0.0.
  Rust 3.0.0 breaking changes (Arrow 60 type mixing, `tonic` types leaving the
  public API, `TlsConfig`, generated gRPC types, and `EncodedBatch` storage)
  do not change the Java public API.

### Internal Changes

- Set the JNI crate version to 1.8.0 so the wire user-agent is
  `zerobus-sdk-java/1.8.0`.

### Breaking Changes

### Deprecations

- `EncodedBatch(List<byte[]>, boolean)` — use `EncodedBatch(List<byte[]>, RecordFormat)` instead; the
  boolean cannot represent the Avro format (it maps `false` to Protocol Buffers).

### API Changes

- New public API: `RecordFormat` enum; `EncodedBatch.getFormat()` and the
  `EncodedBatch(List<byte[]>, RecordFormat)` constructor; and `ZerobusSdk.recreateStream(ZerobusAvroStream)`.

## Release v1.7.0

### Major Changes

### New Features and Improvements

- JSON and protobuf streams now use a dedicated gRPC connection by default.
  New `ZerobusSdk` constructor overloads accept a `connectionPerStream`
  boolean; pass `false` to share one HTTP/2 connection across streams.

### Bug Fixes

### Documentation

- Built on Rust SDK 2.9.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.9.0.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v1.6.0

### Major Changes

### New Features and Improvements

- Promoted Arrow Flight ingestion to general availability across its APIs,
  documentation, and examples.

### Bug Fixes

### Documentation

- Built on Rust SDK 2.8.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.8.0.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v1.5.0

### Major Changes

### New Features and Improvements

### Bug Fixes

### Documentation

- Updated dependency snippets to version 1.4.0 and corrected README and example
  code for stream cleanup, recreation, unique local variables, and a single
  durability barrier after queued ingestion. Clarified that acknowledgment
  callbacks fire once per logical ingest submission, including one callback per
  batch ingest call.
- Documented that published JARs support Java 8 while source builds need JDK 11,
  that macOS JNI artifacts are not in the current release set, that
  `recoveryRetries` defaults to 4, and that `flush()` waits for durability rather
  than callback completion.
- Maven Central snippets no longer tell users to redeclare compile-scope
  transitives (`protobuf-java`, `slf4j-api`). Stream-builder examples use
  try-with-resources. GenerateProto docs no longer claim STRUCT support, JAR
  examples use `zerobus-ingest-sdk` 1.4.0, and proto examples generate
  `AirQualityProto.java` with `protoc` instead of treating it as checked in.
  Example README snippets and the JSON/proto `SingleRecordExample` programs
  queue records or batches and call `flush()` once instead of
  `waitForOffset()` after a single ingest.
- Built on Rust SDK 2.7.1. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.7.1.

### Internal Changes

- Bumped `central-publishing-maven-plugin` from 0.5.0 to 0.11.0 so Maven Central
  deploy can parse the Portal status response that now includes a `warnings` field.
  0.5.0 crashed after a successful upload, which made the publisher job look failed
  even when the bundle was already in the Portal.
- The JNI and Java release workflows can optionally import laptop-built macOS
  dylibs from a GitHub Release when CI has no macOS runners.

### Breaking Changes

### Deprecations

### API Changes

## Release v1.4.0

### New Features and Improvements

- Added `HeadersProvider` support to `StreamBuilder` for custom authentication on JSON, Protocol Buffer, and Arrow streams, including stream recreation and credential invalidation callbacks.

### Bug Fixes

- Arrow builders now reject unsupported ACK callbacks instead of silently
  discarding them. Configuring `ackCallback` before calling `ArrowStreamBuilder.build()`
  throws `IllegalStateException`.
- Fixed proto, JSON, and Arrow stream recovery losing unacknowledged data during `close()`. Closed
  native streams now remain available until Java has cached their recovery records or batches, and
  recreation releases retained source streams after copying their recovery data. Failed recreation
  attempts also release their temporary native streams.

### API Changes

- Added `HeadersProvider` and `StreamBuilder.headersProvider()` for custom authentication.

## Release v1.3.0

### New Features and Improvements

- Built on Rust SDK 2.3.1: the JNI layer (`rust/jni/`) now depends on
  `databricks-zerobus-ingest-sdk = "2.3.1"` (was 2.0.1).
- Added native library support for Linux musl (Alpine) on x86_64 and aarch64. The libc flavor is detected automatically at runtime; override with `-Dzerobus.libc=musl|glibc`.
- Added `ZerobusSdk.streamBuilder()`, a fluent builder for creating streams that mirrors the Rust SDK's `stream_builder()`. It supports JSON, Protocol Buffer, and Arrow Flight streams through a single chainable API and is now the recommended way to create streams. See `StreamBuilder`.
- `ZerobusSdk` now has a three-argument constructor accepting an optional `applicationName`
  parameter. When set, it is appended to the HTTP `user-agent` header on gRPC requests to the
  Zerobus service (it is not sent on requests to the login service that mint the OAuth token),
  so callers can be identified in server-side telemetry. The wire value becomes
  `zerobus-sdk-java/<version> <applicationName>` (e.g. `zerobus-sdk-java/1.3.0 my-app/1.0`).
  The existing two-argument constructor is unchanged.

### Bug Fixes

- Lowered the glibc baseline for bundled Java JNI Linux artifacts to glibc 2.26, enabling the
  standard Java SDK JAR to run on Amazon Linux 2 environments such as Mule Runtime 4.11.6e without
  requiring customers to rebuild the native library.
- Fixed the `GenerateProto` tool rejecting `VARIANT` columns with `Unsupported column type` (and `Unsupported array/map element type` when nested). `VARIANT` now maps to `string` (unshredded JSON-encoded text) at the top level and inside `ARRAY`/`MAP`, matching the other SDKs.
- Fixed the default `recoveryRetries`, which was `3` instead of the `4` used by the Rust core and every other SDK (Go, TypeScript, C++). A stream left with the default now makes 4 recovery attempts on transient failures instead of 3, matching the documented cross-SDK behavior. Callers that set `recoveryRetries` explicitly are unaffected. (#438)

### Documentation

- Reworked README and Javadoc to steer users toward the high-throughput ingestion pattern: ingest with `ingestRecordOffset()` in a loop without waiting, then `flush()` (or `waitForOffset()` on the last offset) once. Added a performance callout warning against waiting for an acknowledgment after every record, documented `AckCallback` as the non-blocking alternative, and rewrote the Quick Start example to use the offset-based API instead of the deprecated `ingestRecord().join()` loop.

### Internal Changes

- The Java SDK now generates its protobuf classes from the canonical `rust/sdk/zerobus_service.proto` instead of a local copy under `src/main/proto/`. This reconciles schema drift: the generated classes now include the batch-ingest messages (`JsonRecordBatch`, `ProtoEncodedRecordBatch`, `IngestRecordBatchRequest`) that the canonical schema already defined. Purely additive — no change to the hand-written `com.databricks.zerobus` public API, and batch ingestion (`ingestRecordsOffset`) already worked via the JNI boundary.
- Added a `maven-enforcer-plugin` rule that fails `mvn package`/`install`/`deploy`
  if the JNI native libraries (`linux-x86_64`, `linux-aarch64`,
  `linux-musl-x86_64`, `linux-musl-aarch64`, `windows-x86_64`) aren't staged
  under `src/main/resources/native/`. v1.2.0 was published with an empty JAR
  because the release pipeline ran `mvn deploy` on a fresh checkout without
  staging natives; this guard makes that failure mode impossible going forward.
  Local Java-only builds that don't need packaged natives can skip this specific
  rule with `-Dzerobus.skipNativeLibCheck=true`.

### Deprecations

- Deprecated `ZerobusSdk.createJsonStream`, `ZerobusSdk.createProtoStream`, and
  `ZerobusSdk.createArrowStream` (all overloads) in favor of `ZerobusSdk.streamBuilder()`. The
  deprecated methods continue to work unchanged and are scheduled for removal in the next major
  release.

### API Changes

- Added `StreamBuilder` and its typed sub-builders (`StreamBuilder.JsonStreamBuilder`,
  `StreamBuilder.ProtoStreamBuilder`, `StreamBuilder.ArrowStreamBuilder`), returned by
  `ZerobusSdk.streamBuilder()`.
- Added a three-argument `ZerobusSdk(String serverEndpoint, String unityCatalogEndpoint, String
  applicationName)` constructor. The existing two-argument constructor delegates to it with a
  `null` application name.

## Release v1.2.0

### New Features and Improvements

- **Built on Rust SDK 2.0.1**: The JNI layer (`rust/jni/`) now depends on
  `databricks-zerobus-ingest-sdk = "2.0.1"` (was 2.0.0). The Java-facing API
  surface (`ZerobusSdk`, `ZerobusProtoStream`, `ZerobusJsonStream`,
  `ZerobusArrowStream`, `StreamConfigurationOptions`,
  `ArrowStreamConfigurationOptions`) is unchanged.
- **Arrow Flight promoted to Beta**: `ZerobusArrowStream` /
  `ArrowStreamConfigurationOptions` and the surrounding documentation
  (README, examples) are no longer labelled experimental. The API is
  stabilising but may still change before reaching GA. (Mirrors the Rust
  SDK 2.0.1 promotion.)
- **`ArrowStreamConfigurationOptions`**: Added `streamPausedMaxWaitTimeMs` for the maximum time (milliseconds) to wait in the paused state during graceful close (`-1` = full server duration, `0` = immediate recovery).
- **Java SDK identifier on the wire**: The SDK now reports itself as
  `zerobus-sdk-java/<version>` on the HTTP `user-agent` header (previously
  it inherited the Rust SDK identifier `zerobus-sdk-rs/<rust-version>`).
  Server-side telemetry can now distinguish Java clients from Rust clients.

### Behavior Changes

- **`StreamConfigurationOptions.maxInflightRecords` default raised from
  `50_000` to `1_000_000`** to match the Rust SDK 2.0.1 default. The Java
  wrapper previously hard-coded 50k while the Rust SDK quietly raised its
  default to 1M, so Java clients ran with a 20× lower in-flight ceiling
  than Rust clients. Callers who relied on the old cap can pin it back
  explicitly:

  ```java
  StreamConfigurationOptions.builder()
      .setMaxInflightRecords(50_000)
      .build();
  ```

### Documentation

- Updated `ArrowIngestionExample.java` to demonstrate all three IPC
  compression codecs end-to-end. Opens three streams in sequence (`NONE`,
  `LZ4_FRAME`, `ZSTD`), ingests 10 batches per stream, then
  `waitForOffset` + `flush` + `close`.
- Updated `README.md`, `examples/README.md`, `examples/arrow/README.md`,
  and Javadoc on `ZerobusArrowStream` / `ArrowStreamConfigurationOptions`
  / `ZerobusSdk.createArrowStream` to reflect the Beta promotion.
- Documented the JDK 9+ `--add-opens=java.base/java.nio=...` JVM flags
  required by `arrow-memory-netty` 17.x when using `ZerobusArrowStream`,
  in both the main README and the Arrow examples README.

### Internal Changes

- `maven-surefire-plugin` now passes the required `--add-opens` flags so
  Arrow integration tests run cleanly on JDK 9+ without per-developer
  setup.
- Bumped `zerobus-jni` crate version from `1.1.1` to `1.2.0` (used by the
  Java SDK identifier embedded at compile time via `CARGO_PKG_VERSION`).

## Release v1.1.1

### Bug Fixes

- Fixed `isClosed()` returning `false` after the stream internally closed due to non-retryable errors (e.g. server rejection, auth failure). The JNI layer now checks both the wrapper state and the Rust stream's internal closed flag. Affects both proto/JSON streams and Arrow streams.

## Release v1.1.0

### Major Changes

- **License: Migrated from the Databricks License to the Apache License 2.0**

### New Features and Improvements

- **Arrow Flight Support (Experimental)**: Added support for ingesting Apache Arrow `VectorSchemaRoot` batches via Arrow Flight protocol
  - **Note**: Arrow Flight is not yet supported by default from the Zerobus server side.
  - New `ZerobusArrowStream` class with `ingestBatch()`, `waitForOffset()`, `flush()`, `close()`, `getUnackedBatches()` methods
  - New `ArrowStreamConfigurationOptions` for configuring Arrow streams (max inflight batches, recovery, timeouts, IPC compression)
  - Configurable IPC compression via `ArrowStreamConfigurationOptions.setIpcCompression()` (supports `LZ4_FRAME` and `ZSTD`)
  - New `createArrowStream()` and `recreateArrowStream()` methods on `ZerobusSdk`
  - Accepts `VectorSchemaRoot` directly via `ingestBatch()` (IPC serialization handled internally)
  - Arrow is opt-in: add `arrow-vector` and `arrow-memory-netty` as dependencies (provided scope, `>= 15.0.0`)

### Bug Fixes

- **Classloader Isolation Compatibility**: Fixed `NoClassDefFoundError` when using the SDK inside Spring Boot. JNI class references are now cached as `GlobalRef`s during `JNI_OnLoad`, so native daemon threads no longer rely on `FindClass` through the system classloader.
- Fixed proto generation tool to skip reserved field numbers 19000-19999 for tables with more than 19000 columns

### Internal Changes

- Added `arrow-vector` 17.0.0 as provided dependency for Arrow Flight support
- Added `arrow-memory-netty` 17.0.0 as test dependency for integration tests
- Uses existing JNI Arrow Flight bindings from Rust SDK (`nativeCreateArrowStream`, `nativeIngestBatch`, etc.)

### API Changes

- Added `createArrowStream(String tableName, Schema schema, String clientId, String clientSecret)` to `ZerobusSdk`
- Added `createArrowStream(String tableName, Schema schema, String clientId, String clientSecret, ArrowStreamConfigurationOptions options)` to `ZerobusSdk`
- Added `recreateArrowStream(ZerobusArrowStream closedStream)` to `ZerobusSdk`
- Added `ZerobusArrowStream` class with methods: `ingestBatch()`, `waitForOffset()`, `flush()`, `close()`, `getUnackedBatches()`, `isClosed()`, `getTableName()`, `getOptions()`
- Added `ArrowStreamConfigurationOptions` class with fields: `maxInflightBatches`, `recovery`, `recoveryTimeoutMs`, `recoveryBackoffMs`, `recoveryRetries`, `serverLackOfAckTimeoutMs`, `flushTimeoutMs`, `connectionTimeoutMs`, `ipcCompression`
- Added `IPCCompressionType` enum with values: `NONE`, `LZ4_FRAME`, `ZSTD`
- Added optional dependency: `org.apache.arrow:arrow-vector >= 15.0.0` (provided scope)

## Release v1.0.1

### Bug Fixes
- Fixed TLS certificate validation failure when behind corporate VPN/proxy with MITM certificates (e.g., GlobalProtect). The underlying Rust native library now loads CA certificates from the OS native trust store (respecting `SSL_CERT_FILE` and system certificate stores) while keeping bundled Mozilla roots as a fallback.

## Release v1.0.0

GA release of the Databricks Zerobus Ingest SDK for Java.

### New Features and Improvements
- Added HTTP proxy support via standard environment variables (`grpc_proxy`, `https_proxy`, `http_proxy`), following gRPC core conventions. Proxied connections use HTTP CONNECT tunneling with end-to-end TLS. Supports `no_grpc_proxy` / `no_proxy` for bypass rules.

## Release v0.3.0

### Native Library Update

- Updated native Rust backend to v0.6.0
- Schemeless server endpoints now automatically get `https://` prepended
- All documentation and examples updated to explicitly use `https://` prefixed endpoints
- Added Linux aarch64 (ARM64) native library support

## Release v0.2.0

### Native Rust Backend (JNI Migration)
- The SDK now uses JNI (Java Native Interface) to call the Zerobus Rust SDK instead of pure Java gRPC calls
- Native library is automatically loaded from the classpath or system library path
- Token management and background processing handled by native code

### New Stream Classes

**ZerobusProtoStream** - Protocol Buffer ingestion with method-level generics:
- `ingestRecordOffset(T record)` - Auto-encoded: SDK encodes Message to bytes
- `ingestRecordOffset(byte[] bytes)` - Pre-encoded: User provides encoded bytes
- `ingestRecordsOffset(List<T> records)` - Batch auto-encoded ingestion
- `ingestRecordsOffset(List<byte[]> bytes)` - Batch pre-encoded ingestion
- `getUnackedRecords()` - Returns `List<byte[]>` of unacked records
- `getUnackedRecords(Parser<T>)` - Returns parsed `List<T>` of unacked records
- `getUnackedBatches()` - Returns `List<EncodedBatch>` preserving batch grouping

**ZerobusJsonStream** - JSON ingestion without Protocol Buffer dependency:
- `ingestRecordOffset(String json)` - Pre-serialized: User provides JSON string
- `ingestRecordOffset(T obj, JsonSerializer<T>)` - Auto-serialized: SDK serializes object
- `ingestRecordsOffset(List<String> jsons)` - Batch pre-serialized ingestion
- `ingestRecordsOffset(List<T> objs, JsonSerializer<T>)` - Batch auto-serialized ingestion
- `getUnackedRecords()` - Returns `List<String>` of unacked JSON records
- `getUnackedRecords(JsonDeserializer<T>)` - Returns parsed `List<T>` of unacked records
- `getUnackedBatches()` - Returns `List<EncodedBatch>` preserving batch grouping

### New Factory Methods

- `ZerobusSdk.createProtoStream(tableName, descriptorProto, clientId, clientSecret)` - Create proto stream
- `ZerobusSdk.createProtoStream(tableName, descriptorProto, clientId, clientSecret, options)` - With options
- `ZerobusSdk.createJsonStream(tableName, clientId, clientSecret)` - Create JSON stream
- `ZerobusSdk.createJsonStream(tableName, clientId, clientSecret, options)` - With options
- `ZerobusSdk.recreateStream(ZerobusProtoStream)` - Recreate proto stream with unacked record re-ingestion
- `ZerobusSdk.recreateStream(ZerobusJsonStream)` - Recreate JSON stream with unacked record re-ingestion
- `ZerobusSdk.recreateStream(ZerobusStream)` - Recreate legacy stream (deprecated)

### New Supporting Types

- `BaseZerobusStream` - Abstract base class with native JNI methods
- `JsonSerializer<T>` - Functional interface for object-to-JSON serialization
- `JsonDeserializer<T>` - Functional interface for JSON-to-object deserialization
- `EncodedBatch` - Represents a batch of encoded records for recovery
- `AckCallback` - Callback interface with `onAck(long)` and `onError(long, String)`

### Deprecated (Backward Compatible)

**ZerobusStream<T>** - Use `ZerobusProtoStream` instead:
- `ingestRecord(T record)` - Returns `CompletableFuture<Void>`, use `ingestRecordOffset()` instead
- `getStreamId()` - No longer exposed by native backend, returns empty string
- `getState()` - Returns `OPENED` or `CLOSED` only
- `getUnackedRecords()` - **Breaking:** Returns empty iterator (records stored in native, type erasure prevents deserialization). Use `ZerobusProtoStream.getUnackedRecords(Parser<T>)` for typed access, or use `recreateStream()` which handles re-ingestion automatically using cached raw bytes.

**StreamConfigurationOptions**:
- `setAckCallback(Consumer<IngestRecordResponse>)` - No longer invoked by native backend. Use `setAckCallback(AckCallback)` instead

### Removed

- `TokenFactory` - Token management now handled by native Rust SDK
- `BackgroundTask` - Background processing now handled by native Rust SDK
- `ZerobusSdkStubUtils` - gRPC stub utilities no longer needed with native backend

### Platform Support

- Linux x86_64: Supported
- Windows x86_64: Supported
- macOS x86_64: Supported
- macOS aarch64 (Apple Silicon): Supported

## Release v0.1.0

Initial release of the Databricks Zerobus Ingest SDK for Java.

### API Changes

- Added `ZerobusSdk` class for creating ingestion streams
- Added `ZerobusStream` class for managing stateful gRPC streams
- Added `RecordAcknowledgment` for blocking until record acknowledgment
- Added `TableProperties` for configuring table schema and name
- Added `StreamConfigurationOptions` for stream behavior configuration
- Added `ZerobusException` and `NonRetriableException` for error handling
- Added `StreamState` enum for tracking stream lifecycle
- Added utility methods in `ZerobusSdkStubUtils` for gRPC stub management
- Support for Java 8 and higher
