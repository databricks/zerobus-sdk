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

- `Retryable` now reports `false` for an out-of-range acknowledgment from the
  server, which fails the stream, and for an unusable server response, where it
  previously reported `true` and the stream reconnected and replayed into the
  same disagreement. An out-of-range acknowledgment after a failed send on the
  same connection still reconnects. It also reports `false` for a record or
  batch that is too large, an exhausted offset space, an unsupported record type
  and an invalid header from the headers provider, which a retry can never fix.

- After a send fails, the stream now applies a cumulative acknowledgment that
  covers the records sent before the failed one, and recovery replays only the
  rest. Previously recovery replayed those acknowledged records too, so they
  were written twice.

- A token endpoint response with HTTP status 408 or 429 is now retryable, for the
  OAuth token request and for both Unity Catalog requests of
  `FetchProtoDescriptorFromUC` (which already reported 429, but not 408, as
  retryable). Previously it was permanent, so stream creation, recovery and unary
  calls failed on a throttled token endpoint. The SDK honors a `Retry-After`
  header on such a response, as seconds or an HTTP date, capped at 60 seconds:
  stream creation, reconnects and unary retries wait between the larger of that
  delay and the backoff base and twice that, so at most 120 seconds when the
  base is at most 60 seconds. `GetToken` and `FetchProtoDescriptorFromUC` make
  one attempt and return the retryable error without waiting. The error message
  of a 408 or 429 from the OAuth token request now ends in `HTTP 408` or
  `HTTP 429`, without the OAuth error fields, and the one from
  `FetchProtoDescriptorFromUC` no longer includes the response body. A cached
  token that is still valid is used while the token request fails: after a
  failed refresh, also a 5xx with no `Retry-After`, the next refresh waits for
  the larger of the `Retry-After` delay and a short backoff, and never past the
  token's expiry.

- `FetchProtoDescriptorFromUC` no longer fails with "response exceeds 16384 bytes"
  when the token response is larger than 16 KiB, as it can be for a table-scoped
  token. The limit is now 1 MiB, the same as for the OAuth token request.

- A network timeout of a headers provider, such as an `http.Client` `Timeout`
  or a dial timeout (both match `context.DeadlineExceeded`), is now retryable
  while the SDK's own context is live, so stream creation, recovery and unary
  calls retry it. Previously it was permanent. A provider error that implements
  `IsRetryable() bool` keeps its own answer, and a deadline of your own context
  stays permanent.

### Documentation

### Internal Changes

### Breaking Changes

- `Retryable` is now an allowlist: only a known temporary error is retryable, and
  an error the SDK does not recognize is permanent. Previously every error that was
  not a terminal gRPC status, a validation error or a context error was retryable,
  so a stream reconnected after any unclassified failure and a unary call retried it.
  The temporary errors are non-terminal gRPC statuses, a lost connection
  (`io.EOF`, a network timeout, a failed connection and connection-level
  errors), the SDK's own timeouts, a `Flush` or `WaitForOffset` that `Close` or
  `SDK.Close` ended before its records were acknowledged, a retryable token
  endpoint failure and an error that implements `IsRetryable() bool` returning
  `true`; the README lists them under Error handling.
  Migration: if a custom `HeadersProvider` returns an error that a stream or unary
  call should retry and that is not one of these, such as a plain `errors.New`
  value, add `IsRetryable() bool { return true }` to its error type. The SDK
  then reconnects or retries as before.

- `Flush`, `WaitForOffset` and `Close` now report `Retryable` as `true` when the
  flush timeout runs out, because a later call can succeed once the server
  acknowledges. Previously they reported `false`. The error still matches
  `context.DeadlineExceeded`. A second `Close` returns the same error. A
  deadline of your own context stays not retryable.
  Migration: after a flush timeout from `Flush` or `WaitForOffset`, call `Flush`
  or `WaitForOffset` again; do not ingest the records again, which writes them
  twice. After a flush timeout from `Close`, replay `GetUnackedBatches` on a new
  stream.

### Deprecations

### API Changes

- Add `(*Error).RetryAfter() time.Duration` in package `zerobus`. It returns the
  wait that a token or Unity Catalog endpoint asked for with `Retry-After` on an
  HTTP 408 or 429 response, capped at 60 seconds, and 0 without one. Use it to
  wait before you retry `GetToken` or `FetchProtoDescriptorFromUC`.
