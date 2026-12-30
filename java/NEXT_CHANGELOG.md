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
  stream fails to open or to take the replay, or whose returned future is completed
  (for example with `cancel` or `orTimeout`) before the new stream opens, can be retried; a failed
  replay may already have re-sent records, so a retry can write them twice. Completing
  the returned future after replay starts does not stop replay. Recreate the source
  again to learn the outcome. If the error says "the stream is already
  being recreated", try again later. If it says "the stream was already recreated", replay
  and flush succeeded, and the SDK closed the new stream, so create a new stream for later
  records. Otherwise, the call can replay the records; some may be written twice if the
  first replay sent them before failing.

  Migration: recreate the stream that the recreate returned instead of the original
  stream again.

### Documentation

### Internal Changes

### Breaking Changes

- A second recreate of a source stream now fails. See Bug Fixes for migration steps.

### Deprecations

### API Changes
