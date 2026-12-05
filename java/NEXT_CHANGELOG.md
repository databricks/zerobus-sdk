# NEXT CHANGELOG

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
