# NEXT CHANGELOG

## Release v1.11.0

### New Features and Improvements

### Deprecations

### Bug Fixes

### Documentation

- Clarified the custom `HeadersProvider` docs: the SDK uses the returned headers,
  subject to its metadata validation and encoding, and does not require an
  `authorization` header. JSON and Protobuf streams need
  `x-databricks-zerobus-table-name` from the provider, while Arrow Flight streams
  set that header themselves and ignore the provider's value.

### Internal Changes

### API Changes
