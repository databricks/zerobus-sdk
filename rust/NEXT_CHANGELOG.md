# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

- With the `arrow-flight` feature, the crate re-exports the Arrow crates it is built
  against as `arrow_array`, `arrow_schema` and `arrow_ipc`. Import Arrow types from
  these paths to stay on the SDK's Arrow version without an Arrow dependency of your
  own. The Arrow example now uses them
  ([#914](https://github.com/databricks/zerobus-sdk/issues/914)).

### Bug Fixes

- `ZerobusStream::close()` called again after an earlier `close()` was cancelled
  while teardown ran now resumes that teardown and returns its flush result. It used
  to flush again or return `Ok(())` at once, even with records still unacknowledged.

### Documentation

### Internal Changes

- The JNI async creates free the new native stream when they cannot box its handle for
  Java. Release a `jni/v*` build from this source before the next Java release.
- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

### Breaking Changes

### Deprecations

### API Changes

- Added the `arrow_array`, `arrow_schema` and `arrow_ipc` re-exports (behind the
  `arrow-flight` feature).
