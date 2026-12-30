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
- Blocking SDK calls from an `AckCallback` now raise `NonRetriableException` with a
  clear message instead of `PanicException`
  ([#1241](https://github.com/databricks/zerobus-sdk/issues/1241)).

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
