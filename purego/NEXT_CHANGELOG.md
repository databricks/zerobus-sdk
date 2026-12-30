# NEXT CHANGELOG

## Release v0.3.0

### New Features and Improvements

### Bug Fixes

- A panic in an `AckCallback` method is now logged through `WithLogger` and
  counted in `Stream.Stats`. Previously the SDK dropped it without a trace. An
  `OnError` panic is never reported through `OnError`.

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
- `Stream.Close` now waits up to 5 seconds for queued and running `AckCallback`
  calls. Previously it returned without waiting, so
  callbacks could still run after `Close` returned. The wait starts after the
  flush and teardown, and repeated `Close` calls share one deadline. `SDK.Close`
  releases each stream's connection first, then waits the same way for its
  pending callbacks. Migration: pass
  `WithCallbackMaxWait(0)` to return without waiting.

### Deprecations

### API Changes

- Add `WithLogger` to log SDK events through a `*slog.Logger`: first-open
  retries, stream reconnects and their outcome (with the backoff delay used
  and a failure reason), server-requested reconnects, an exhausted recovery
  budget, terminal stream failures, unary `InsertRecords` retries, token mint
  outcomes and callback panics. Failure events name a reason — the gRPC code,
  an HTTP status code, or an error class — never the raw error text. A token
  mint failure event also names a trigger, the reason the mint ran. A stream
  that opened and then fails logs at Error; retries log at Warn. The SDK does
  not log by default.
- Add `(*Stream).Stats`, which returns a `StreamStats` snapshot (records in
  flight, last acknowledged offset, reconnects, last error as a
  `LastStreamError`, callback panics).
- Add `WithCallbackMaxWait` and `CallbackWaitUnbounded` to bound how long
  `Stream.Close` waits for callbacks.
