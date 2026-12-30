# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

### Bug Fixes

- Timeout errors for stream open and unary attempts now report
  `codes.DeadlineExceeded` through `status.Code`. They reported `codes.Unknown`, or
  for a unary attempt the inner RPC status, for example `codes.Canceled`.
  Lack-of-ack errors and the `WithFlushTimeout` deadline of `Flush`, `WaitForOffset`
  and `Close` report the same code. On a stream, a caller's context that ends first
  keeps its own error, and a server status that arrives as an open attempt times out keeps its
  code. Error messages and retryability are unchanged. Code that retries on
  `codes.DeadlineExceeded` should check `Retryable(err)`: the flush, wait and close
  deadline errors are not retryable
  ([#1215](https://github.com/databricks/zerobus-sdk/issues/1215)).

- `Flush`, `WaitForOffset` and `Close` no longer fail with a timeout or context error
  when the records they wait for are already acknowledged. Before, an ack that reached
  the target just as `WithFlushTimeout` or the caller's context ran out could still fail
  the wait, so an application that replays after a failed `Flush` wrote those records
  twice.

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
