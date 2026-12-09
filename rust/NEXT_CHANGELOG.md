# NEXT CHANGELOG

## Release v3.4.0

### Major Changes

### New Features and Improvements

- Behavior change (no API change): stream creation and recovery retries, and unary
  `InsertRecords` retries, now wait `recovery_backoff_ms` plus random jitter of up to
  the same amount, instead of a fixed `recovery_backoff_ms` interval. The wait is never
  shorter than `recovery_backoff_ms`; with the default 2 s it is 2–4 s per retry. If the
  server rejects a stream or a unary call with ResourceExhausted and sends a RetryInfo
  delay, the retry waits at least that delay, plus jitter. Recovery of a gRPC stream
  after a failure also waits once before its first reconnect (2–4 s by default), so
  streams the server drops together don't reconnect together. A gRPC stream that ends
  cleanly from the server reconnects immediately; an Arrow Flight rotation that
  winds down cleanly waits only 0–250 ms (see Bug Fixes).

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recovery_retries`.

- Add `create_retries`, a retry count for the first open of a stream (`build()`,
  `build_arrow()`, `recreate_stream`, `recreate_arrow_stream`, or a persistent
  stream's `resume()`) that is separate from `recovery_retries`. Reconnects after a
  lost stream still follow `recovery` and `recovery_retries`. When unset, which is
  the default, nothing changes: the first open uses `recovery_retries` with
  `recovery(true)` and makes one attempt with `recovery(false)`. A value that is set
  applies even with `recovery(false)`, so `recovery(false).create_retries(3)` retries
  the first open up to 3 times but never reconnects. With `create_retries(0)`, a
  retryable error or an auth rejection on the first open fails at once, while a
  stream that has opened still reconnects under `recovery_retries`. An auth rejection
  on the first open always invalidates the rejected credential; the one-shot retry
  with a refreshed credential needs at least one first-open retry and a headers
  provider that can refresh.
  Applies to gRPC, Arrow Flight, multiplexed, and persistent streams (the persistent
  builder is part of the `eos` feature, which is in development). The unary client
  is unchanged.
- `DefaultTokenFactory::get_token_with_expiry` returns the table-scoped OAuth token
  the SDK uses for its streams, with its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token. Like
  `schema::fetch_uc_read_token`, it takes a `SchemaFetchOptions` (a 30-second
  timeout by default), requires an `https` workspace URL, doesn't follow redirects,
  and rejects invalid input before sending anything.
- Added `stats()` to `ZerobusStream`, `ZerobusArrowStream` and `PersistentStream`. It returns a
  `StreamStats` snapshot of records in flight, the last acknowledged offset, the number of
  successful automatic reconnects, and the most recent error (`LastStreamError`). The accessor
  reads atomic counters and does not wait on the stream's tasks. Multiplexed streams do not
  expose these counters. `LastStreamError::grpc_code()` and `retry_delay()` return the gRPC status
  code and the server's `RetryInfo` delay of the last error, as `None` when the error has none.
  `ZerobusError::grpc_status()` and `GrpcStatus::retry_delay()` are new public accessors. A
  server close that ends a stream with recovery off is recorded, rotations included. The retry
  delay is the server's hint, not the SDK's wait. For a server `InvalidArgument` that ends a gRPC
  stream, `last_error.error` keeps the original status while the terminal error that `flush`
  returns is `InvalidArgument`; a waiter that wakes just before it is published can still see
  the original.
  `stats_reader()` returns a `StreamStatsReader`, a cloneable handle that
  reads the same counters without borrowing the stream, for callers that cannot hold the stream.
  `LastStreamError` carries the typed `ZerobusError` in its `error` field, alongside the message.

### Bug Fixes

- Reconnect Arrow Flight streams within a random 0–250 ms (at most
  `recovery_backoff_ms`) after a server-requested graceful rotation, instead of
  waiting about `recovery_backoff_ms` (2 seconds by default) first. Ingestion no
  longer stalls for the backoff on every routine rotation, and streams rotated
  together still don't reconnect together. A failed reconnect and every real
  failure still back off.
- `FederatedTokenProvider` (and `StreamBuilder::federated_auth`) now fails with a
  non-retryable `ZerobusError::InvalidArgument` when the IdP token supplier
  returns an empty or whitespace-only token. Before, the SDK sent an empty
  `subject_token` to the token endpoint.
- `build_arrow()` now rejects a token set with `.personal_access_token(...)`
  (`pat-auth`, Private Preview) with `ZerobusError::InvalidArgument` before
  connecting. PAT authentication is not available for Arrow Flight streams yet;
  in 3.3.0 the failure only came back from the server after connecting.
- `DefaultTokenFactory::get_token` now fails with a retryable `TokenFetchError` if the
  token endpoint doesn't respond within 30 seconds; it could previously wait forever.
  Rust streams are unaffected, since their recovery timeout already bounds the mint.
- OAuth token requests now fail with a retryable `TokenFetchError` when the connection
  drops or times out while the token response is being read, or drops before any response
  arrives. They previously failed with a non-retryable `InvalidUCTokenError`. This applies
  to stream creation, `DefaultTokenFactory::get_token`, and `schema::fetch_uc_read_token`.

- Fix gRPC streams built with `recovery_retries(u32::MAX)` (or the new
  `create_retries(u32::MAX)`) in debug builds. Logging the attempt limit overflowed
  and panicked the stream's supervisor task on the first failed creation attempt:
  a refused first open made `build()` fail with `UnexpectedStreamResponseError`
  ("Supervisor task died before stream creation") instead of retrying, and after a
  failed reconnect attempt the stream was neither recovered nor failed, so `flush()`
  waited out `flush_timeout_ms`. Release builds logged `max_attempts=0`. The logged
  limit now saturates at `u32::MAX`.

### Documentation

### Internal Changes

- The SDK no longer depends on `tokio-retry`, and `tonic-types` is now a required
  dependency instead of one pulled in by the `arrow-flight` feature. Stream and unary
  retries share one retry loop that reads the server's `RetryInfo` delay.
- Added end-to-end tests for external-IdP token federation through
  `StreamBuilder::federated_auth`. They run against the mock token endpoint and
  mock gRPC server and cover the exchange request in both modes, token caching
  and isolation, refresh, auth rejection, and token-endpoint errors. The mock
  token endpoint now records each request.
- Added integration tests for the unary client against the mock server, which
  now scripts `InsertRecords` replies and records each call. They cover the
  request body and headers, client-side validation, retries and their backoff,
  authentication and headers provider failures, timeouts, connection sharing,
  reconnects, HTTP/2 keepalive through a black-holing proxy, and concurrent
  calls from many tasks and OS threads.
- Added live tests for the unary client against a real Zerobus server. Like
  the Java and TypeScript integration tests, they run only when the
  connection environment variables are set, including under `make test`.

### Breaking Changes

### Deprecations

### API Changes

- Added `StreamBuilder::create_retries(u32)`,
  `PersistentStreamBuilder::create_retries(u32)` (`eos` feature), and the
  `create_retries: Option<u32>` field on `StreamConfigurationOptions` and
  `ArrowStreamConfigurationOptions`. Both option structs are `#[non_exhaustive]`, so
  the field is additive.
- Add `DefaultTokenFactory::get_token_with_expiry(workspace_url, table_name,
  client_id, client_secret, workspace_id, options: &SchemaFetchOptions)` and the
  `OAuthToken` struct (`access_token`, `expires_at`), whose `Debug` output redacts
  the access token.
- Added `ZerobusSdkBuilder::unary_keepalive()` behind the `testing` feature, for
  tests that need a dead unary connection detected quickly. Production unary
  clients always use a 30 s keepalive interval and a 10 s timeout.
