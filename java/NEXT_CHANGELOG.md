# NEXT CHANGELOG

## Release v1.10.0

### Major Changes

### New Features and Improvements

- Behavior change (no API change): stream creation and recovery retries now wait
  `recoveryBackoffMs` plus random jitter of up to the same amount, instead of a fixed
  `recoveryBackoffMs` interval. The wait is never shorter than `recoveryBackoffMs`; with
  the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation waits 0.5–1.5× the base.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recoveryRetries`.

- Added `ZerobusSdkBuilder.producerId(String)`, which sets a producer id: the
  name of the application or component that writes the data. The SDK sends it
  as a `producer/<id>` token in the `user-agent` header, after the SDK prefix
  and before the application name. `null` or a blank value means no producer
  id, and the last call wins. A value longer than 128 bytes after trimming or
  with a character outside ASCII letters, digits and ``!#$%&'*+-.^_`|~/`` makes
  `build()` throw `NonRetriableException`. The default `user-agent` is unchanged.

### Bug Fixes

### Documentation

### Internal Changes

- Bumped the native JNI ABI version to 4 for the producer id option. Release a
  `jni/v*` build from this source before the Java release, and rebuild any
  local macOS dylibs used by the release build.

### Breaking Changes

### Deprecations

### API Changes

- New public API: `ZerobusSdkBuilder.producerId(String)`.
