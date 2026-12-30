# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `ZerobusArrowStream::ingest_ipc_batch()` and the multiplexed Arrow
  `ingest_ipc_batch()` now return `InvalidArgument` when bytes follow the IPC
  end-of-stream marker, for example a second IPC stream joined to the first. Before,
  the call read up to the marker, queued the first batch and returned an offset, and
  the rest of the input was dropped without an error ([#1647](https://github.com/databricks/zerobus-sdk/issues/1647)).

- `ZerobusStream::close()` called again after an earlier `close()` was cancelled
  while teardown ran now resumes that teardown and returns its flush result. It used
  to flush again or return `Ok(())` at once, even with records still unacknowledged.

### Documentation

### Internal Changes

- The Java JNI Arrow ingest rejects IPC data with more than one batch or with bytes
  after the end-of-stream marker; before, it ingested the first batch only ([#1647](https://github.com/databricks/zerobus-sdk/issues/1647)).
  Release a `jni/v*` build before the next Java release to ship it.
- The JNI async creates free the new native stream when they cannot box its handle for
  Java. Release a `jni/v*` build from this source before the next Java release.
- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

### Breaking Changes

### Deprecations

### API Changes
