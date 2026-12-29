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
  it: the records are written, then the new stream is closed. After a cancel it is unknown
  whether the replay ran, so recreating the old stream again can write its records twice. Only
  completing the returned future itself counts: when a `get(timeout, unit)` times out, call
  `cancel` on the future so the SDK closes the stream when it opens. If the replay fails, the
  SDK discards the new stream, and fails the future or, after a cancel, logs the error. You can
  recreate the old stream again; the records written before the failure are then written twice
  ([#1507](https://github.com/databricks/zerobus-sdk/issues/1507)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
