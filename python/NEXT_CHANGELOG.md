# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- `ZerobusSdk` (sync and async) now converts `host`, `unity_catalog_url` and
  `application_name` lossily: a lone surrogate, for example from an environment
  variable decoded with `surrogateescape`, becomes U+FFFD instead of raising
  `UnicodeEncodeError`. Where the SDK rejects the value, it raises its own
  `NonRetriableException`
  ([#1383](https://github.com/databricks/zerobus-sdk/issues/1383)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
