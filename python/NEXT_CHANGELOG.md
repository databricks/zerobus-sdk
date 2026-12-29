# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- String arguments such as endpoints, table names, credentials, and stream IDs now
  replace lone surrogates with U+FFFD instead of raising `UnicodeEncodeError`.
  Record payloads are unchanged
  ([#1383](https://github.com/databricks/zerobus-sdk/issues/1383)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
