# NEXT CHANGELOG

## Release v1.11.0

### Major Changes

### New Features and Improvements

### Bug Fixes

### Documentation

- Corrected the `HeadersProvider` Javadoc: the SDK uses the returned headers,
  subject to its metadata validation and encoding, and does not require an
  `authorization` header. On gRPC streams (JSON, protobuf, and Avro) the SDK does
  not add `x-databricks-zerobus-table-name`, so a custom provider includes it when
  the endpoint needs it; Arrow Flight streams set that header themselves and
  ignore the provider's value.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
