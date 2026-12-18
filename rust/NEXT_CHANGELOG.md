# NEXT CHANGELOG

## Release v3.5.0

### Major Changes

### New Features and Improvements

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

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
