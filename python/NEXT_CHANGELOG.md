# NEXT CHANGELOG

## Release v1.14.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Behavior change (no API change): `recreate_stream()` and `recreate_arrow_stream()`
  now allow one recreate per source stream
  ([#1506](https://github.com/databricks/zerobus-sdk/issues/1506)). A second recreate
  of the same stream, or one that starts while another runs, raises
  `NonRetriableException`. Before, each recreate replayed the same unacknowledged
  records again, so they were written twice. A recreate whose new stream fails to
  open or to take the replay can be retried; a failed replay may already have
  re-sent records, so a retry can write them twice.

  Migration: recreate the stream that `recreate_stream()` or `recreate_arrow_stream()`
  returned instead of the original stream again.
- An async `recreate_stream()` or `recreate_arrow_stream()` whose task is cancelled after
  the recreate finished no longer loses the new stream. Before, the new stream was
  dropped and the old stream counted as recreated, so its records could only be
  recovered with `get_unacked_records()` into a new stream, which could write them twice.
  Now a second recreate of the old stream returns the new stream, with no second replay
  ([#1662](https://github.com/databricks/zerobus-sdk/issues/1662)).
- Blocking SDK calls from an `AckCallback` now raise `NonRetriableException` with a
  clear message instead of `PanicException`
  ([#1241](https://github.com/databricks/zerobus-sdk/issues/1241)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
