# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

- Added a `producer_id` keyword argument to `ZerobusSdk` (sync and async). It sets
  a producer id: the name of the application or component that writes the data. The
  SDK sends it as a `producer/<id>` token in the `user-agent` header, after the SDK
  prefix and before the application name. A blank value means no producer id. The
  constructor raises `NonRetriableException` if the id is longer than 128 bytes or
  holds a byte outside ASCII letters, digits and ``!#$%&'*+-.^_`|~/``. The
  default `user-agent` is unchanged.

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- Added the `producer_id` keyword argument to `ZerobusSdk` (sync and async).
