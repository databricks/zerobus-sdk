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

- The README and godoc examples use `Context` methods, such as
  `IngestRecordOffsetContext` and `FlushContext`. Their hot-path snippets queue
  records or batches before calling `FlushContext`, not after each ingest.

### Internal Changes

### Breaking Changes

- `IngestRecordOffset` and `IngestRecordOffsetContext` take a typed `Record`,
  and `IngestRecordsOffset` and `IngestRecordsOffsetContext` take a typed
  `Batch`, as the Rust SDK takes a typed record. Build them with `ProtoRecord` /
  `ProtoBatch` for a `WithProto` stream and `JSONRecord` / `JSONBatch` for a
  `WithJSON` stream. Before, these methods took raw `[]byte` / `[][]byte` and did
  not check the encoding, so a JSON payload on a protobuf stream failed only at
  the server. Now a record or batch of the other encoding, or a zero `Record` /
  `Batch`, returns a non-retryable error and is not queued. The constructors do
  not copy the payload. Migration: replace `stream.IngestRecordOffset(data)` with
  `stream.IngestRecordOffset(zerobus.ProtoRecord(data))` (or `JSONRecord`), and
  `stream.IngestRecordsOffset(records)` with
  `stream.IngestRecordsOffset(zerobus.ProtoBatch(records))` (or `JSONBatch`).
  The `IngestJSON*` methods do not change.
- `IngestRecordsOffset`, `IngestRecordsOffsetContext`, `IngestJSONRecordsOffset`,
  and `IngestJSONRecordsOffsetContext` now return `(offset int64, ok bool, err error)`.
  Before, they returned `(int64, error)`, and an empty batch and a failed ingest
  both returned offset `-1`. Now an empty batch returns `(-1, false, nil)`, and a
  failed ingest returns `(-1, false, err)`. A queued batch returns `(offset, true, nil)`.
  Migration: replace `off, err := stream.IngestRecordsOffset(batch)` with
  `off, ok, err := stream.IngestRecordsOffset(batch)`. Check `err` first, then
  use `off` only when `ok` is true.
- `WaitForOffset` and `WaitForOffsetContext` return a non-retryable error for a
  negative offset, at once, with the message
  `zerobus: WaitForOffset: offset -1 is negative; offsets start at 0`. Before,
  `WaitForOffset(-1)` returned nil at once, so the offset of an empty batch
  looked confirmed. Migration: wait on a single-record offset only when its
  ingest returned `err == nil`; for a batch offset, also require `ok == true`.

### Deprecations

### API Changes

- Add `Stream.CloseContext(ctx)`. Like `Close`, it flushes queued records and tears
  the stream down. `ctx` bounds the final flush wait. If `ctx` ends first, teardown
  continues; the call returns nil when all admitted records are acknowledged and
  the stream has no terminal error, or returns the flush or terminal error
  otherwise. Records without an acknowledgement stay available from
  `GetUnackedRecords`; replay can duplicate a record if its acknowledgement was
  lost. CloseContext can return up to 500 ms after `ctx` ends while the stream
  drains. A CloseContext that runs while another close is in progress returns
  the `ctx` error if `ctx` ends before that close finishes. `Close` is
  unchanged.
