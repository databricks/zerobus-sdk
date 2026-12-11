# NEXT CHANGELOG

## Release v1.12.0

### New Features and Improvements

- Added Beta multiplexed streams for higher throughput across sub-streams.
  `ZerobusSdk.CreateMultiplexedStream` opens 1 to 64 sub-streams to one table.
- Added OAuth and custom headers authentication for multiplexed streams.

### Deprecations

### Bug Fixes

### Documentation

### Internal Changes

### API Changes

- Added `ZerobusSdk.CreateMultiplexedStream`, `ZerobusMultiplexedStream`,
  `MultiplexedStreamOptions`, `MessageID`, `Auth`, `OAuth`, and `Headers`. The
  multiplexed stream API is in Beta.
