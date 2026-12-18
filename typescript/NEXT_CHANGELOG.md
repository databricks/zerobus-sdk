# NEXT CHANGELOG

## Release v1.7.0

### Major Changes

### New Features and Improvements

- Added `ZerobusSdkOptions.producerId`, which sets a producer id: the name of
  the application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header, after the SDK prefix and
  before the application name. A blank value means no producer id. The
  `ZerobusSdk` constructor trims the id, then throws if it is longer than 128
  bytes or holds a byte outside ASCII letters, digits and ``!#$%&'*+-.^_`|~/``.
  It also throws if a producer id is set and the application name is not ASCII.
  A `user-agent` from a headers provider must be ASCII: the SDK does not
  check it, and the server drops a non-ASCII `user-agent`. The default
  `user-agent` is unchanged.

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- `ZerobusSdkOptions` gains `producerId`.
