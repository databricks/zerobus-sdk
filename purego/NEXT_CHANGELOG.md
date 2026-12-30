# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Add error values for use with `errors.Is`: `ErrClosed`,
  `ErrPayloadTooLarge`, `ErrStreamStillActive`, `ErrOffsetExhausted`, and
  `ErrInvalidArgument`. Use grpc-go `status.FromError` or `status.Code` to
  inspect a server gRPC status through an SDK error.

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

### Breaking Changes

- Invalid metadata headers are no longer retried. Stream payload limits, active
  stream unacknowledged-record reads, exhausted offsets, and a close before an
  offset is acknowledged now report non-retryable errors. Stop retrying these
  errors unchanged. Fix the input or stream state before trying again.

### Deprecations

- `(*Error).Retryable()` is deprecated. Use `zerobus.Retryable(err)`. The method
  will be removed in v1.0.0.

### API Changes

- Add `SDK.RecreateStream`, which opens a new stream with the table, headers
  provider and options of a closed or failed stream and queues its
  unacknowledged records, as the Rust SDK's `recreate_stream` does.
