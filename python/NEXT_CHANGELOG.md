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
- A `StreamConfigurationOptions` object and its acknowledgment callback are now
  freed by the garbage collector when the callback keeps a reference to the options
  ([#1543](https://github.com/databricks/zerobus-sdk/issues/1543)).
- Dropping the last reference to a sync stream or SDK no longer waits for background
  threads, so it cannot hang when a reconnect waits for the Python GIL. Collecting a sync
  SDK during a supplier or headers-provider call also no longer panics with
  `Cannot drop a runtime in a context where blocking is not allowed`
  ([#1534](https://github.com/databricks/zerobus-sdk/issues/1534)).
- Blocking SDK calls from an `AckCallback` now raise `NonRetriableException` with a
  clear message instead of `PanicException`
  ([#1241](https://github.com/databricks/zerobus-sdk/issues/1241)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
