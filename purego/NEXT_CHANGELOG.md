# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Add a Beta Arrow Flight stream behind the `zerobus_arrow` build tag. Ingest arrow-go
  record batches or Arrow IPC streams. A batch larger than `WithMaxPayloadBytes` is
  split by rows. See API Changes for the new API.

### Bug Fixes

- `GetUnackedRecords` and `GetUnackedBatches` called right after a `Flush` that failed
  with the stream's failure no longer return the "active stream" error. They wait
  for the failed stream's teardown to end, then return the unacknowledged records.
- A stream open attempt that times out after its stream RPC started on a dedicated
  per-stream connection that was up at that moment now closes that connection, so the
  next retry dials a new one. Previously every retry reused a connection that had
  stopped responding, so each attempt waited its full timeout and stream creation or
  recovery failed after all retries. An attempt that times out while still fetching
  headers, or on a connection that is still being dialed or only came up during the
  attempt, keeps the connection, so the retry reuses it or continues the dial.
- Every `Stream.Close` after teardown follows one rule, whether `Close` or
  `SDK.Close` ran teardown: nil when every record was acknowledged, also when
  the last acknowledgments arrive during teardown or the stream failed later;
  else the stream's own failure, instead of a timeout error; else a
  non-retryable error that the records were not flushed. Before, `Close` after
  `SDK.Close` returned nil while records were unacknowledged, or the stream's
  failure when every record was acknowledged. Get the unacknowledged records
  with `GetUnackedRecords`. `SDK.Close` returns each stream's failure and any
  error from closing a connection. It does not report unacknowledged records,
  also when a `Stream.Close` on the same stream is still flushing: check that
  `Close` result or `GetUnackedRecords`.
- `ErrPayloadTooLarge` errors are now non-retryable, because the same payload fails
  again. `Retryable` returned true for them before. A payload that does not fit only
  because the buffer is full at that moment stays retryable.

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
  `ArrowStream.Close` follows the same result rule as `Stream.Close`, whether
  `Close` or `Abort` ran teardown. `Abort` returns the stream's failure
  or the error from closing its connection, or nil.
  Configure streams with `StreamOption` values, including `WithArrowCompression`
  and `ArrowCompression`.
