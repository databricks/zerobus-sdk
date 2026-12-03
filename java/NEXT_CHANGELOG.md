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

- Native core log events (connection failures, recovery attempts, token refreshes, server
  errors) are now forwarded to SLF4J under `com.databricks.zerobus.core`, followed by the Rust
  module path. Core events are filtered by the effective level of that logger. The level is
  inherited, so a root logger at DEBUG, including Logback without a configuration file, enables
  core DEBUG output, including per-record events. Use DEBUG for troubleshooting and set
  `com.databricks.zerobus.core` to INFO for routine use. The `zerobus-native-log-forwarder` daemon
  starts when logging is enabled and has no periodic idle wakeups. Bounded queue admission does
  not wait; admitted events are formatted on the emitting thread. See the Logging section of the
  README.

### Bug Fixes

### Documentation

### Internal Changes

- The JNI library enables the Rust SDK's `eos` feature and adds the native
  methods for persistent streams. The native ABI version is now 4.

- Bumped the native JNI ABI version to 4 for the native logging methods. Release a `jni/v*`
  build from this source before the Java release, and rebuild any macOS dylibs that
  `release-java.yml` imports through `macos-binaries-release`.

### Breaking Changes

### Deprecations

### API Changes
