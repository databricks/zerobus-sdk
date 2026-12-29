# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- A `HeadersProvider` that keeps a reference to its stream, Arrow stream, persistent
  stream or unary client is now freed by the garbage collector once the application
  drops both. Before, the native layer held the provider with a reference the
  garbage collector could not see, so the provider, the stream and its resources
  stayed in memory until the application broke the cycle
  ([#1543](https://github.com/databricks/zerobus-sdk/issues/1543)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
