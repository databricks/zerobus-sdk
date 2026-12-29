# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Add `Stream.Abort`, which stops a stream at once without a flush. After `Abort`,
  `GetUnackedRecords` and `GetUnackedBatches` return the records that were not
  acknowledged, so a caller can replay them after a failed `Flush`. A `Close` that
  is still waiting for its flush stops waiting.

### Bug Fixes

- `SDK.Close` no longer drops queued records. It now flushes every open stream, as
  `Stream.Close` does, before it tears the streams down, and returns the flush
  errors of all streams joined. Previously it stopped the streams without a flush
  and returned `nil`, so records that were not yet acknowledged were lost unless the
  caller read them from each stream. A second or concurrent `SDK.Close` now returns
  the result of the first; previously it returned `nil` at once.

- The JSON single-record example now calls `Abort` after a failed `Flush`, then
  replays the records that were not acknowledged. Previously `GetUnackedRecords`
  failed on the still-active stream and the example exited without its cleanup.

- A stream open attempt that times out after its stream RPC started on a dedicated
  per-stream connection that was up at that moment now closes that connection, so the
  next retry dials a new one. Previously every retry reused a connection that had
  stopped responding, so each attempt waited its full timeout and stream creation or
  recovery failed after all retries. An attempt that times out while still fetching
  headers, or on a connection that is still being dialed or only came up during the
  attempt, keeps the connection, so the retry reuses it or continues the dial.

### Documentation

### Internal Changes

### Breaking Changes

- `SDK.Close` now flushes every open stream before it closes it, so it can take up
  to the longest stream flush timeout (`WithFlushTimeout`) plus about 1 s of
  teardown instead of returning at once, and it returns an error if a flush fails.
  Migration: to keep the fast stop without a flush, call `Abort` on each stream
  before `SDK.Close`.

### Deprecations

### API Changes
