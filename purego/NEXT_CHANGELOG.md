# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

### Bug Fixes

- `Close` returns nil when the last acknowledgments arrive during teardown, also
  after `WithFlushTimeout` ended the flush wait or the stream failed later. When
  the flush wait ends first and the stream has failed, `Close` returns the
  stream's failure instead of the timeout error.
- A stream open attempt that times out after its stream RPC started on a dedicated
  per-stream connection that was up at that moment now closes that connection, so the
  next retry dials a new one. Previously every retry reused a connection that had
  stopped responding, so each attempt waited its full timeout and stream creation or
  recovery failed after all retries. An attempt that times out while still fetching
  headers, or on a connection that is still being dialed or only came up during the
  attempt, keeps the connection, so the retry reuses it or continues the dial.
- `Stream.Close` after `SDK.Close` no longer returns nil while records are
  unacknowledged. `SDK.Close` does not wait for acks, so `Close` now returns a
  non-retryable error. Get the records with `GetUnackedRecords`.

### Documentation

- The README and godoc examples use `Context` methods, such as
  `IngestRecordOffsetContext` and `FlushContext`. Their hot-path snippets queue
  records or batches before calling `FlushContext`, not after each ingest.

### Internal Changes

### Breaking Changes

- `IngestRecordOffset` and `IngestRecordOffsetContext` take a typed `Record`,
  and `IngestRecordsOffset` and `IngestRecordsOffsetContext` take a typed
  `Batch`. Build them with `ProtoRecord` /
  `ProtoBatch` for a `WithProto` stream and `JSONRecord` / `JSONBatch` for a
  `WithJSON` stream. Before, these methods took raw `[]byte` / `[][]byte` and did
  not check the encoding, so a JSON payload on a protobuf stream failed only at
  the server. Now a record or batch of the other encoding, or a zero `Record` /
  `Batch`, returns a non-retryable error and is not queued. The constructors do
  not copy the payload. Migration: replace `stream.IngestRecordOffset(data)` with
  `stream.IngestRecordOffset(zerobus.ProtoRecord(data))` (or `JSONRecord`), and
  `stream.IngestRecordsOffset(records)` with
  `stream.IngestRecordsOffset(zerobus.ProtoBatch(records))` (or `JSONBatch`).
  The `IngestJSON*` methods still take raw JSON bytes; their batch forms gain
  the `ok` result below.
- `IngestRecordsOffset`, `IngestRecordsOffsetContext`, `IngestJSONRecordsOffset`,
  and `IngestJSONRecordsOffsetContext` now return `(offset int64, ok bool, err error)`.
  Before, they returned `(int64, error)`, and an empty batch and a failed ingest
  both returned offset `-1`. Now an empty batch returns `(-1, false, nil)`, and a
  failed ingest returns `(-1, false, err)`. A queued batch returns `(offset, true, nil)`.
  Migration: replace `off, err := stream.IngestRecordsOffset(batch)` with
  `off, ok, err := stream.IngestRecordsOffset(batch)`. Check `err` first, then
  use `off` only when `ok` is true.

### Deprecations

### API Changes

- Added `Stream.CloseContext(ctx)`: `Close` with a `ctx` that bounds the final
  flush wait.
