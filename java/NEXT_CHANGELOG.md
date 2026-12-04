# NEXT CHANGELOG

## Release v1.10.0

### Major Changes

- This version requires a `libzerobus_jni` built from the same release, even if you don't set
  `createRetries`. If you load the library from `java.library.path`, rebuild it before
  upgrading: the SDK tries that path first and fails with an ABI mismatch error instead of
  falling back to the bundled library.

### New Features and Improvements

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

- Added `createRetries` to `StreamConfigurationOptions`, `ArrowStreamConfigurationOptions`,
  and `StreamBuilder` to set the retries for the first open of a stream on its own. The
  first open is the connection made when the stream is created. Unset by default, so it still
  uses `recoveryRetries` when `recovery` is on and makes one attempt when it is off. A value
  that is set applies even when `recovery` is off: the first open is retried up to that many
  times, and a lost stream is still not reconnected. `0` fails a refused open after one
  attempt, and an authentication rejection without the one-time credential refresh, while
  reconnects still follow `recovery` and `recoveryRetries`. Use it to fail fast without
  turning off reconnects. A stream opened by `recreateStream` or
  `recreateArrowStream` is a first open too. This release needs the matching
  `libzerobus_jni` (see Major Changes).

### Bug Fixes

### Documentation

### Internal Changes

- Bumped the native JNI ABI version to 4 for the `createRetries()` read on the stream option
  objects. Release a `jni/v*` build from this source before the Java release, and rebuild any
  laptop-built macOS dylibs that `release-java.yml` imports through `macos-binaries-release`.

### Breaking Changes

### Deprecations

### API Changes

- New public API: `StreamBuilder.createRetries(int)`, `setCreateRetries(int)` on the stream
  and Arrow options builders, and `createRetries()` returning `OptionalInt` on both option
  classes. Unset is `OptionalInt.empty()`.
