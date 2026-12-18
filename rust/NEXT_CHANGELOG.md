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
- Fixed gRPC streams failing with `Server ack timeout` although the server
  acknowledged the record in time. The timer restarted on every receiver loop
  iteration, so idle time before a send counted against the next record's
  deadline. `server_lack_of_ack_timeout_ms` now counts from when the oldest
  unacknowledged record was sent, or from the last server message if that is
  later. Idle time with nothing in flight no longer counts. Arrow Flight streams
  already worked this way.

### Documentation

- Corrected the `ZerobusSdkBuilder::application_name` and `HeadersProvider`
  docs: a `user-agent` value returned by a headers provider is sent before the
  SDK value, not ignored.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- Added `ZerobusSdkBuilder::producer_id`.
