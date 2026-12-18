# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Native bindings can close a gRPC stream while in-flight operations retain it. Only teardown takes the shutdown lock.

### Documentation

### Internal Changes

- Added a wrapper-only shared-reference close path for Arrow streams.

- Added wrapper-only admission hooks for Arrow flush and close.
- Preserve C Data shutdown when Arrow recreation shares foreign-backed batches.

### Breaking Changes

### Deprecations

### API Changes
