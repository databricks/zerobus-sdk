# NEXT CHANGELOG

## Release v1.11.0

### New Features and Improvements

### Deprecations

### Bug Fixes

### Documentation

- Clarified the custom `HeadersProvider` docs: the SDK uses the returned headers,
  subject to its metadata validation and encoding, and does not require an
  `authorization` header. On gRPC streams (JSON and Protobuf) the SDK does not add
  `x-databricks-zerobus-table-name`, so a custom provider includes it when the
  endpoint needs it; Arrow Flight streams set that header themselves and ignore
  the provider's value.

### Internal Changes

### API Changes
