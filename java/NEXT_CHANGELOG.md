# NEXT CHANGELOG

## Release v1.11.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Throw `NonRetriableException` instead of the retryable `ZerobusException` when an operation requires an open stream but the stream is closed (ordinary, persistent, and Arrow streams) ([#1225](https://github.com/databricks/zerobus-sdk/issues/1225)).
  Migration: `catch (ZerobusException e)` still catches this subclass. Code that retries plain `ZerobusException` but stops on `NonRetriableException` now stops for a closed stream. Recover with `recreateStream(...)` or `recreateArrowStream(...)`, or call `close()` then `resume(streamId)` for persistent streams.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
