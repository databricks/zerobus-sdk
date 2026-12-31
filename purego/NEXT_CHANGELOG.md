# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Add a Beta Arrow Flight stream behind the `zerobus_arrow` build tag. Create it with
  `CreateArrowStream` or `CreateArrowStreamWithProvider`, then ingest arrow-go
  record batches or Arrow IPC streams. A batch larger than `WithMaxPayloadBytes` is
  split by rows. After a failure or close, `GetUnackedBatches` returns the batches to
  replay.

### Bug Fixes

- `GetUnackedRecords` and `GetUnackedBatches` called right after a `Flush` that failed
  with the stream's failure no longer return the "active stream" error. They wait
  for the failed stream's teardown to end, which takes a short time.
- `Stream.WaitForOffset` rejects a negative offset with a non-retryable error. Before,
  it returned nil at once, though no record has a negative offset.

- A stream open attempt that times out after its stream RPC started on a dedicated
  per-stream connection that was up at that moment now closes that connection, so the
  next retry dials a new one. Previously every retry reused a connection that had
  stopped responding, so each attempt waited its full timeout and stream creation or
  recovery failed after all retries. An attempt that times out while still fetching
  headers, or on a connection that is still being dialed or only came up during the
  attempt, keeps the connection, so the retry reuses it or continues the dial.

### Documentation

### Internal Changes

- CI now builds, vets and tests the `zerobus_arrow` build tag, alone and with
  `zerobus_pat`. Modules that import the SDK gain indirect Arrow compute
  requirements after `go mod tidy`; only `zerobus_arrow` builds compile them.

### Breaking Changes

### Deprecations

### API Changes

- Add the Beta `CreateArrowStream`, `CreateArrowStreamWithProvider`, and
  `ArrowStream` API behind the `zerobus_arrow` build tag. It uses arrow-go v18
  `*arrow.Schema` and `arrow.RecordBatch` types and supports replay with
  `GetUnackedBatches`. `ArrowStream.CloseContext` bounds the final flush wait.
  Configure streams with `StreamOption` values, including `WithArrowCompression`
  and `ArrowCompression`.
