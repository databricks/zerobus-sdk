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

### Bug Fixes

### Documentation

### Internal Changes

- The JNI library enables the Rust SDK's `eos` feature and adds the native
  methods for persistent streams. The native ABI version is now 4.

### Breaking Changes

### Deprecations

### API Changes
