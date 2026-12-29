# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

### Bug Fixes

- Timeout errors for stream open and unary attempts now report
  `codes.DeadlineExceeded` through `status.Code`; they reported `codes.Unknown`.
  Lack-of-ack errors and the flush, `WaitForOffset` and close deadline errors report
  the same code. Error messages and retryability are unchanged
  ([#1215](https://github.com/databricks/zerobus-sdk/issues/1215)).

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

### Deprecations

### API Changes
