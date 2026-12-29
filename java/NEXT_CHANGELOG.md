# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- A stream create, persistent `build()` or `resume()`, or `recreateStream` whose returned future
  the caller completed first, for example with `cancel` or `orTimeout`, no longer leaks the native
  stream that a later retry opens. The SDK now closes that stream; for `recreateStream`, it
  destroys the stream without replaying the old stream's records
  ([#1507](https://github.com/databricks/zerobus-sdk/issues/1507)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
