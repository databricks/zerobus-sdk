# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- The Arrow stream `is_closed` property now answers at once and is `True` while
  `close()` runs. Before, on the async Arrow stream it raised `RuntimeError` while
  `close()` ran, and on the sync Arrow stream it waited until `close()` returned
  ([#1635](https://github.com/databricks/zerobus-sdk/issues/1635)).

- Behavior change (no API change): `recreate_stream()` and `recreate_arrow_stream()`
  now allow one recreate per source stream
  ([#1506](https://github.com/databricks/zerobus-sdk/issues/1506)). A second recreate
  of the same stream, or one that starts while another runs, raises
  `NonRetriableException`. Before, each recreate replayed the same unacknowledged
  records again, so they were written twice. A recreate whose new stream fails to
  open or to take the replay can be retried; a failed replay may already have
  re-sent records, so a retry can write them twice. An async recreate whose task is
  cancelled after it finished keeps the new stream; recreate the old stream again to
  get it. An async recreate that starts after the running one's task was cancelled
  waits for that recreate to end instead of raising
  ([#1662](https://github.com/databricks/zerobus-sdk/issues/1662)).

  Migration: recreate the stream that `recreate_stream()` or `recreate_arrow_stream()`
  returned instead of the original stream again. If the async recreate's task was
  cancelled, recreate the original stream again to get the new stream.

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
