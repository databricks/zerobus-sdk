# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- A panic in native code during an async operation (creating a stream, an Arrow stream or a persistent stream, or `ingestRecord`) now completes its `CompletableFuture` exceptionally with a `NonRetriableException`. Before, the future never completed.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
