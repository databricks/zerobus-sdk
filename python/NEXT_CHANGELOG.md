# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Behavior change (no API change): stream creation now raises a non-retryable error
  when `StreamConfigurationOptions` sets `max_inflight_records=0` or
  `server_lack_of_ack_timeout_ms=0`, or when `ArrowStreamConfigurationOptions` sets
  `server_lack_of_ack_timeout_ms=0`. The persistent stream builder setters
  `server_lack_of_ack_timeout_ms(0)` and `max_ingest_payload_bytes(0)` now raise
  `ValueError`. Before, a zero in-flight limit made the first ingest wait until the
  stream closed, a zero timeout failed every attempt, and a zero payload limit failed
  every non-empty ingest. Migration: use a value of at least 1.
- Blocking SDK calls from an `AckCallback` now raise `NonRetriableException` with a
  clear message instead of `PanicException`
  ([#1241](https://github.com/databricks/zerobus-sdk/issues/1241)).

### Documentation

### Internal Changes

### Breaking Changes

- `ingest_record_nowait()` and `ingest_records_nowait()` (sync and async streams) now
  check the input at the call and raise the error that `ingest_record_offset()` and
  `ingest_records_offset()` raise for it: a record or batch over the payload limit, or
  a closed or failed stream. Before, the call returned and the detached task dropped
  the record with no error. While `close()` runs or waits to run, the call still cannot
  check the stream: it returns, and the record can be dropped with no error
  ([#1653](https://github.com/databricks/zerobus-sdk/issues/1653)).
  Migration: catch `ZerobusException` around a nowait call, as around the offset
  calls. Split a batch that raises the size error, or send a smaller record.

### Deprecations

### API Changes
