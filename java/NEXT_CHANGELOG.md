# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- With an updated JNI library, stream creation with `trustSystemRoots(false)` and only CA
  entries that hold no certificate (for example a private key PEM) fails with a message that
  names the settings: "TLS settings trust no CA certificates: add a PEM CA certificate or keep
  the system CA certificates". Before, it named methods that the Java SDK does not have
  ([#1524](https://github.com/databricks/zerobus-sdk/issues/1524)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
