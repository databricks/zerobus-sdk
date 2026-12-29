# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Behavior change (no API change): `recreateStream()` and `recreateArrowStream()`
  now allow one recreate per source stream
  ([#1506](https://github.com/databricks/zerobus-sdk/issues/1506)). A second recreate
  of the same stream, or one that starts while another runs, completes exceptionally
  with a `NonRetriableException`. Before, each recreate replayed the same
  unacknowledged records again, so they were written twice. A recreate whose new
  stream fails to open or to take the replay can be retried.

  Migration: recreate the stream that the recreate returned instead of the original
  stream again.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes
