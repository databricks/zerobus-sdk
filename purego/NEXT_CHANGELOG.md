# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

### Bug Fixes

- A stream open attempt that times out after its stream RPC started on a dedicated
  per-stream connection that was up at that moment now closes that connection, so the
  next retry dials a new one. Previously every retry reused a connection that had
  stopped responding, so each attempt waited its full timeout and stream creation or
  recovery failed after all retries. An attempt that times out while still fetching
  headers, or on a connection that is still being dialed or only came up during the
  attempt, keeps the connection, so the retry reuses it or continues the dial.

### Documentation

- The README and godoc examples use the `Context` methods, such as
  `IngestRecordOffsetContext`, `FlushContext`, and `CloseContext`. Each example
  queues records in a loop and calls `FlushContext` once.

### Internal Changes

### Breaking Changes

- `IngestRecordsOffset`, `IngestRecordsOffsetContext`, `IngestJSONRecordsOffset`,
  and `IngestJSONRecordsOffsetContext` now return `(offset int64, ok bool, err error)`.
  Before, they returned `(int64, error)`, and an empty batch and a failed ingest
  both returned offset `-1`. Now an empty batch returns `(-1, false, nil)`, and a
  failed ingest returns `(-1, false, err)`. A queued batch returns `(offset, true, nil)`.
  Migration: replace `off, err := stream.IngestRecordsOffset(batch)` with
  `off, ok, err := stream.IngestRecordsOffsetContext(ctx, batch)`. Check `err`
  first, then use `off` only when `ok` is true.
- `WaitForOffset` and `WaitForOffsetContext` return a non-retryable error for a
  negative offset, at once, with the message
  `zerobus: WaitForOffset: offset -1 is negative; offsets start at 0`. Before,
  `WaitForOffset(-1)` returned nil at once, so the offset of an empty batch
  looked confirmed. Migration: call `WaitForOffsetContext` only with an offset
  that the matching ingest call returned with `ok == true`.

### Deprecations

### API Changes

- Add `Stream.CloseContext(ctx)`. Like `Close`, it flushes queued records and tears
  the stream down. `ctx` bounds the final flush wait. If `ctx` ends first, the
  stream is still torn down, the context error is returned, and unacknowledged
  records stay available from `GetUnackedRecords`. `Close` is unchanged.
