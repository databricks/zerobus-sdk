# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

- Added `ZerobusSdkBuilder::producer_id`, which sets a producer id: the name of
  the application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header of every request, unary
  calls included, after the SDK prefix and before the application name. A
  blank value means no producer id, and the last call wins. `build()` trims
  the id, then fails with `ZerobusError::InvalidArgument` if it is longer than
  128 bytes or holds a character outside ASCII letters, digits and
  ``!#$%&'*+-.^_`|~/``. If a headers provider also sends a `producer/` token,
  the server uses the provider's token, because the provider value comes first
  in the header
  ([#1221](https://github.com/databricks/zerobus-sdk/issues/1221)). `build()`
  also fails if a producer id is set and the application name is not ASCII. A
  `user-agent` from a headers provider must be ASCII: the SDK does not check
  it, and the server drops a non-ASCII `user-agent`. The default `user-agent`
  is unchanged.

### Bug Fixes

- Avro (`avro` feature): reject a string written to a `decimal` field instead of silently storing
  its characters as the unscaled integer. Provide the unscaled value as `AvroValue::Decimal` or
  `AvroValue::Bytes`.
- Avro (`avro` feature): accept spec-valid minimal-width two's-complement `bytes` for a `decimal`
  field; they are sign-extended to the width the declared precision needs instead of being
  rejected.
- Avro (`avro` feature): a string default on a `bytes`/`fixed` field now encodes to the same bytes
  as an explicit value (Avro maps code points 0-255 to byte values) rather than its UTF-8 encoding.

### Documentation

- Corrected the `ZerobusSdkBuilder::application_name` and `HeadersProvider`
  docs: a `user-agent` value returned by a headers provider is sent before the
  SDK value, not ignored.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- Added `ZerobusSdkBuilder::producer_id`.
