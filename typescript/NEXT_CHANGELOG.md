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

- Corrected the Avro value conventions in the README and `examples/avro/README.md`: a plain
  `number` that isn't a safe integer is rejected with an error on a `long` (and on
  `timestamp-micros`), not silently truncated — use a `BigInt`. Also noted that a `Date` carries
  only millisecond resolution on `timestamp-micros` / `local-timestamp-micros`; pass a `BigInt` of
  microseconds for sub-millisecond precision.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- `ZerobusSdkOptions` gains `producerId`.
