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
