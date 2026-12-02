# NEXT CHANGELOG

## Release v1.10.0

### Major Changes

- This version requires a `libzerobus_jni` built from the same release, even if
  you don't use personal access token auth. If you load the library from
  `java.library.path`, rebuild it before upgrading: the SDK tries that path
  first and fails to load an older library instead of falling back to the
  bundled one.

### New Features and Improvements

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

### Bug Fixes

### Documentation

### Internal Changes

- Bumped the native JNI ABI version to 4 for the new personal access token
  stream-creation method. Release a `jni/v*` build from this source before the
  Java release, and rebuild any laptop-built macOS dylibs that
  `release-java.yml` imports through `macos-binaries-release`.
- The JNI crate now enables the Rust SDK's `pat-auth` feature (Private
  Preview), so every `libzerobus_jni` build includes PAT authentication.

### Breaking Changes

### Deprecations

### API Changes

- New public API (Private Preview): `StreamBuilder.personalAccessToken(String)`.
