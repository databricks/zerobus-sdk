# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

- Add `Stream.Abort`, which stops a stream without a flush. After `Abort`,
  `GetUnackedRecords` and `GetUnackedBatches` return the records that were not
  acknowledged, so a caller can replay them after a failed `Flush`. A `Close`
  that is still waiting for its flush stops waiting. It returns nil if every
  record is acknowledged by the end of the teardown, also when the stream fails
  after the `Abort`. Otherwise it returns the stream failure, or an error that
  matches `ErrAborted` if the stream did not fail.

### Bug Fixes

- A stream open attempt that times out after its stream RPC started on a dedicated
  per-stream connection that was up at that moment now closes that connection, so the
  next retry dials a new one. Previously every retry reused a connection that had
  stopped responding, so each attempt waited its full timeout and stream creation or
  recovery failed after all retries. An attempt that times out while still fetching
  headers, or on a connection that is still being dialed or only came up during the
  attempt, keeps the connection, so the retry reuses it or continues the dial.
- Stream creation rejects a table name that is not `catalog.schema.table` with a
  non-retryable error before it connects, with any headers provider. Before, an OAuth
  stream failed only when it minted a token, and the error was retryable, so stream
  creation retried until its retries ran out
  ([#1331](https://github.com/databricks/zerobus-sdk/issues/1331)).
- Stream creation with `WithProto` rejects descriptor bytes that do not parse as a
  `DescriptorProto` with a non-retryable error before it connects. Before, the SDK sent
  them to the server, and the error came from the server or from the first JSON ingest
  ([#1281](https://github.com/databricks/zerobus-sdk/issues/1281)).

### Documentation

- The JSON single-record example now calls `Abort` after a failed `Flush`, then
  replays the records that were not acknowledged. Previously `GetUnackedRecords`
  failed on the still-active stream and the example exited without its cleanup.

### Internal Changes

### Breaking Changes

- `SDK.Close` now flushes every open stream, as `Stream.Close` does, before it
  tears the streams down, and returns the flush errors of all streams joined.
  Previously it stopped the streams without a flush and returned only teardown
  errors, so records that were not yet acknowledged were lost unless the caller
  read them from each stream. It can now take up to the longest stream flush
  timeout (`WithFlushTimeout`, default 5 minutes) plus about 1 s of teardown
  instead of returning at once. A second or concurrent `SDK.Close` now returns
  the result of the first; previously it returned `nil` at once. Migration: to
  keep the fast stop without a flush, call `Abort` on each stream before
  `SDK.Close`.

- `Stream.Close` and `SDK.Close` reuse a flush timeout (`WithFlushTimeout`)
  recorded by `Flush` or `WaitForOffset` for the last ingested record when no
  acknowledgment arrived since and the stream has not failed. They return that
  error at once, unless the teardown acknowledges every record. A wait ended by
  your context neither records nor clears a flush timeout. `Close` reuses an
  earlier timeout under those conditions; otherwise it waits up to the flush
  timeout.
  Previously `Close` waited a second full flush timeout.
  Migration: call `Flush` or `WaitForOffset` again before `Close` to wait for
  acknowledgments again.

- A `HeadersProvider` value for a `-bin` key is now decoded from standard base64 (padded
  or unpadded) before it is sent, so the server gets the original bytes. Before, the
  base64 text itself was sent as the binary value. A value that is not valid base64 fails
  stream creation, a stream reconnect, or the unary call with a non-retryable error
  ([#1299](https://github.com/databricks/zerobus-sdk/issues/1299)). Migration:
  base64-encode the value your provider returned to send the same bytes as before.
  Trim surrounding spaces from it first: before, the SDK trimmed them from `-bin` values
  too.

### Deprecations

### API Changes

- Add `(*Stream).Abort() error` in package `zerobus`.
- Add `ErrAborted` in package `zerobus`.
