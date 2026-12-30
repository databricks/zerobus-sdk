# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- The Arrow stream `is_closed` property now answers at once and is `True` while
  `close()` runs. Before, on the async Arrow stream it raised `RuntimeError` while
  `close()` ran, and on the sync Arrow stream it waited until `close()` returned
  ([#1635](https://github.com/databricks/zerobus-sdk/issues/1635)).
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

### Deprecations

### API Changes
