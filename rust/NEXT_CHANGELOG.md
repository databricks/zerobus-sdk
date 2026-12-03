# NEXT CHANGELOG

## Release v3.4.0

### Major Changes

### New Features and Improvements

- Added `ZerobusSdkBuilder::producer_id`, which sets a producer id: the name of
  the application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header of every request, unary
  calls included, after the SDK prefix and before the application name. A
  blank value means no producer id, and the last call wins. A value longer
  than 128 bytes or with a character outside ASCII letters, digits and
  ``!#$%&'*+-.^_`|~/`` is rejected by `build()` with
  `ZerobusError::InvalidArgument`. The default `user-agent` is unchanged.

### Bug Fixes

### Documentation

- Corrected the `ZerobusSdkBuilder::application_name` and `HeadersProvider`
  docs: a `user-agent` value returned by a headers provider is sent before the
  SDK value, not ignored.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- Added `ZerobusSdkBuilder::producer_id`.
