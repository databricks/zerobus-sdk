# NEXT CHANGELOG

## Release v1.11.0

### New Features and Improvements

- Added `WithProducerID`, which sets a producer id: the name of the application or component that
  writes the data. The SDK sends it as a `producer/<id>` token in the user-agent header, after the
  SDK prefix and before the application name. `NewZerobusSdkWithOptions` returns a non-retryable
  error if the id is longer than 128 bytes or holds a byte outside ASCII letters, digits and
  ``!#$%&'*+-.^_`|~/``. It also returns one if a producer id is set and the application name is
  not ASCII. A blank id means no producer id, and the last `WithProducerID` wins.

### Deprecations

### Bug Fixes

### Documentation

### Internal Changes

### API Changes

- Added `WithProducerID`.
