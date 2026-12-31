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
- A late auth rejection of an OAuth stream no longer drops a newer token that another
  stream or unary client of the same SDK already fetched. The rejected attempt now
  invalidates only the token it sent, so the next attempt reuses the newer token instead
  of fetching another one ([#1332](https://github.com/databricks/zerobus-sdk/issues/1332)).
- Stream creation rejects a table name that is not `catalog.schema.table` with a
  non-retryable error before it connects, with any headers provider. Before, an OAuth
  stream failed only when it minted a token, and the error was retryable, so stream
  creation retried until its retries ran out
  ([#1331](https://github.com/databricks/zerobus-sdk/issues/1331)).
- Stream creation with `WithProto` rejects descriptor bytes that do not parse as a
  `DescriptorProto` with a non-retryable error before it connects. Before, the SDK sent
  them to the server, and the error came from the server or from the first JSON ingest
  ([#1281](https://github.com/databricks/zerobus-sdk/issues/1281)).
- An ingest that the stream's failure stops while it waits for stream capacity, while
  it encodes, or at the final append now returns the stream's failure, which matches
  `ErrClosed` and keeps its gRPC status. `Retryable(err)` follows that failure. Before,
  it returned a bare "buffer closed" error without the cause.

### Documentation

### Internal Changes

### Breaking Changes

- A `HeadersProvider` value for a `-bin` key is now decoded from standard base64 (padded
  or unpadded) before it is sent, so the server gets the original bytes. Before, the
  base64 text itself was sent as the binary value. A value that is not valid base64 fails
  stream creation, a stream reconnect, or the unary call with a non-retryable error
  ([#1299](https://github.com/databricks/zerobus-sdk/issues/1299)). Migration:
  base64-encode the value your provider returned to send the same bytes as before.
  Trim surrounding spaces from it first: before, the SDK trimmed them from `-bin` values
  too.

### Deprecations

- `(*Error).Retryable()` is deprecated. Use `zerobus.Retryable(err)`. The method
  will be removed in v1.0.0.

### API Changes

- Add error values for use with `errors.Is`: `ErrClosed`,
  `ErrPayloadTooLarge`, `ErrStreamStillActive`, `ErrOffsetExhausted`, and
  `ErrInvalidArgument`. Use grpc-go `status.FromError` or `status.Code` to
  inspect a server gRPC status through an SDK error.
- Add `SDK.RecreateStream`, which opens a new stream with the table, headers
  provider and options of a closed or failed stream and queues its
  unacknowledged records. Replay is at-least-once: a record that was not
  acknowledged may already be durable. Each stream can be recreated once; a
  second call returns an error that matches `ErrStreamRecreated`. When the
  stream failed, `RecreateStream` waits for its teardown to end, bounded by the
  context.
- Add `ErrStreamRecreated` for use with `errors.Is`.
