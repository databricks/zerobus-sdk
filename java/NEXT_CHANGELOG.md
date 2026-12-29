# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Behavior change (no API change): stream creation now fails with a non-retryable
  exception when `StreamConfigurationOptions` sets `setMaxInflightRecords(0)` or
  `setServerLackOfAckTimeoutMs(0)`, or when `ArrowStreamConfigurationOptions` sets
  `setServerLackOfAckTimeoutMs(0)`. Before, a zero in-flight limit made the first
  ingest wait until the stream closed, and a zero timeout failed every attempt.
  Migration: use a value of at least 1.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
