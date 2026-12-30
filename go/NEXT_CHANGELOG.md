# NEXT CHANGELOG

## Release v1.12.0

### New Features and Improvements

### Deprecations

### Bug Fixes

### Documentation

- The `IngestRecordNowait` and `IngestRecordsNowait` docs no longer say that `Flush()`
  or `Close()` makes a nowait record durable. Nothing reports when a nowait record is
  queued, and `Flush()` and `Close()` cover only records that are already queued. For
  durability, use `IngestRecordOffset` or `IngestRecordsOffset` in a loop, then call
  `Flush()` once.

### Internal Changes

### API Changes
