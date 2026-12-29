# NEXT CHANGELOG

## Release v3.6.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `ZerobusStream::close()` called again after an earlier `close()` was cancelled
  while teardown ran now resumes that teardown and returns its flush result. It used
  to flush again or return `Ok(())` at once, even with records still unacknowledged.
- The error for TLS settings that trust no CA certificate (native roots off and
  no usable CA certificate) now names the settings, not Rust methods: "TLS settings
  trust no CA certificates: add a PEM CA certificate or keep the system CA
  certificates". Wrappers that pass TLS settings to the core show this text
  ([#1524](https://github.com/databricks/zerobus-sdk/issues/1524)).

### Documentation

### Internal Changes

- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

### Breaking Changes

### Deprecations

### API Changes
