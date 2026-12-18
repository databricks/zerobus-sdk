# NEXT CHANGELOG

## Release v1.12.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Behavior change (no API change): when a non-persistent stream fails on its own,
  `ingestRecordOffset()`, `ingestRecordsOffset()`, Arrow `ingestBatch()`, the deprecated
  `ingestRecord()`, and the replay inside `recreateStream()` / `recreateArrowStream()`, now
  throw the stream's real cause instead of a generic `NonRetriableException("Stream is closed")`:
  a terminal failure throws
  `NonRetriableException`, a transient one a retryable `ZerobusException`. `flush()` and
  `waitForOffset()` throw that cause only while the records they wait for are still
  unacknowledged; once those records are acknowledged they return normally, and the next
  ingest call throws the cause. The stream stays closed, so recover with
  `recreateStream(...)` rather than retrying the call. `recreateStream()` /
  `recreateArrowStream()` surface that cause as the cause of the `RuntimeException` their
  future fails with. Using a stream after `close()` stays non-retryable, and persistent
  streams are unchanged.
- The deprecated `recreateStream(ZerobusStream)` now re-ingests the unacknowledged records of a
  stream that failed on its own and was not closed first. It previously replayed none of them,
  losing them. If they can't be read, its future fails.

### Documentation

### Internal Changes

- Added the `nativeThrowTerminalCause` JNI export, which reads a failed stream's real cause so
  `ensureOpen()` can surface it. The native ABI version is now 7; release a matching `jni/v*`
  build from this source before the next Java release.

### Breaking Changes

### Deprecations

### API Changes
