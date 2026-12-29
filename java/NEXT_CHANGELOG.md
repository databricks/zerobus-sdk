# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- A stream create, persistent `build()` or `resume()`, `recreateStream` or `recreateArrowStream`
  whose returned future the caller completed first, for example with `cancel` or `orTimeout`, no
  longer leaks the native stream that the SDK's open retries still open after that. The SDK now
  closes that stream. For a recreate cancelled before the new stream opens, it destroys the
  stream without replaying the old stream's records. A cancel during the replay does not stop
  it: the records are written, then the new stream is closed, so do not ingest them again or
  recreate the old stream again. If that replay fails, the SDK logs the error, and you can
  recreate the old stream again; records written before the failure are then written twice
  ([#1507](https://github.com/databricks/zerobus-sdk/issues/1507)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
