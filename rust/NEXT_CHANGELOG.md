# NEXT CHANGELOG

## Release v4.0.0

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
- Added `UnaryClientBuilder::personal_access_token(token)` (Private Preview,
  `pat-auth` feature), the unary counterpart of
  `StreamBuilder::personal_access_token`. It is a shortcut for passing a
  `PatHeadersProvider` to `.headers_provider()`.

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

- `flush()` and `wait_for_offset()` on a failing stream now return the stream's real error
  instead of a generic retryable `StreamClosedError`, so a terminal cause seen while the
  stream is closing is no longer reported as retryable.
- `recreate_stream` and `recreate_arrow_stream` now return the replacement stream's real
  published failure when a replayed record fails and the replacement closes before the next
  replay enqueue. Previously that next enqueue returned the generic retryable
  `StreamClosedError` (gRPC `check_open`, or the Arrow equivalent), masking a terminal cause
  (such as `InvalidArgument`) as retryable — so a caller that retries on `is_retryable()` could
  loop on a record the server keeps rejecting. Behavior change (no API change): the error
  returned in this case changes from retryable to the real (possibly terminal) verdict.
- OAuth token endpoint responses with HTTP 408 (Request Timeout) or 429 (Too Many
  Requests) are now retried as transient failures instead of failing immediately as a
  non-retryable `InvalidUCTokenError`. They now return the new, retryable
  `ZerobusError::TokenTemporarilyUnavailable`. The response's `Retry-After` header
  (delta-seconds or HTTP-date) is honored as the retry's minimum wait, capped at 60
  seconds: a retry waits between the larger of the hint and `recovery_backoff_ms`, and
  twice that (60–120 seconds at the cap with the default 2-second backoff). The SDK's
  standalone `DefaultTokenFactory::get_token`, `get_token_with_expiry`, and
  `schema::fetch_uc_read_token` still make one attempt and don't retry; they now
  return the retryable variant
  ([#1126](https://github.com/databricks/zerobus-sdk/issues/1126)). Migration:
  update code that matched `InvalidUCTokenError` or relied on `!is_retryable()` for
  a token 408 or 429 to handle the retryable `TokenTemporarilyUnavailable`; stream
  creation (`build()`, `build_arrow()`) and unary calls now retry instead of failing
  immediately.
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
- `personal_access_token(...)` (`pat-auth`, Private Preview) on `StreamBuilder`,
  `PersistentStreamBuilder` and `UnaryClientBuilder` now rejects a whitespace-only
  token the way it rejects an empty one: `validate()` and the build methods fail
  with a non-retryable `ZerobusError::InvalidArgument` ("personal access token must
  not be empty") before connecting. Before, only an empty token was rejected there.
  The SDK still does not trim the token it sends. A `PatHeadersProvider` passed to
  `.headers_provider()` is not checked.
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
- A `TlsSettings::with_domain_name` value that isn't a DNS name or an IP
  address, such as one with a scheme or a port, now makes stream creation fail
  at once with a non-retryable `ZerobusError::InvalidArgument` that names the
  value. It used to give a retryable `FailedToEstablishTlsConnectionError` with
  no reason, or a retryable `ChannelCreationError` when the settings also loaded
  files, so stream creation retried it until the recovery retries ran out.

- Fix gRPC streams built with `recovery_retries(u32::MAX)` (or the new
  `create_retries(u32::MAX)`) in debug builds. Logging the attempt limit overflowed
  and panicked the stream's supervisor task on the first failed creation attempt:
  a refused first open made `build()` fail with `UnexpectedStreamResponseError`
  ("Supervisor task died before stream creation") instead of retrying, and after a
  failed reconnect attempt the stream was neither recovered nor failed, so `flush()`
  waited out `flush_timeout_ms`. Release builds logged `max_attempts=0`. The logged
  limit now saturates at `u32::MAX`.
- Behavior change (no API change): `ZerobusStream::close()` and
  `PersistentStream::close()` (`eos` feature) now return the terminal error when a stream
  failure, such as a dropped connection with `recovery(false)`, closed the stream while
  records were still unacknowledged. They returned `Ok(())`, so a caller that relied on
  `close()` to flush got no sign that the records were lost, and a persistent stream has
  no `get_unacked_records()` to find them. The first `close()` after the failure reports
  it; a repeated `close()` returns `Ok(())` as before. `get_unacked_records()`,
  `get_unacked_batches()` and `recreate_stream()` still work after the error. Arrow Flight
  and multiplexed streams already reported the failure. If your code calls `close()` after
  handling the stream's failure, expect that failure from `close()` once, and make sure
  other cleanup still runs when `close()` returns an error
  ([#1290](https://github.com/databricks/zerobus-sdk/issues/1290)).
- Batch ingest (`ingest_records_offset()`, and `ingest_records()` on multiplexed
  streams and the unary client) now checks `max_ingest_payload_bytes` while it
  builds the batch and stops at the first record that exceeds the limit, instead
  of encoding the whole batch first. The call still fails as a whole and queues
  or sends no records. The error now names the 0-based index of the first record
  over the limit and the total size up to it. For the unary client, the total
  still counts the whole request body, brackets and commas included.
  `UnaryClient::ingest_record()` sends its record through `ingest_records()`, so
  its size error now also names `record 0`.

### Documentation

- Clarified the custom `HeadersProvider` docs: the SDK uses the returned headers,
  subject to its metadata validation and encoding, and does not require an
  `authorization` header. On gRPC streams (JSON, Protobuf, and Avro) the SDK does
  not add `x-databricks-zerobus-table-name`, so a custom provider includes it when
  the endpoint needs it; Arrow Flight streams set that header themselves and
  ignore the provider's value.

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
- Added a hidden `AckCallback::as_any` method with a default implementation, so
  a binding can find its own callback type in a stream's options. It is not
  part of the public API.

### Breaking Changes

- Ingest after the caller starts `close()` returns the non-retryable
  `InvalidStateError`, not a retryable closed-stream error. Create a new stream instead
  of retrying on the closed one.
- Ingest after a background terminal failure returns the recorded cause with its gRPC
  status, through the same terminal error that `flush()` and `wait_for_offset()` report
  (usually `StreamClosedError` with the gRPC status), instead of a synthetic retryable
  closed-stream error. Causes such as `PermissionDenied`, `InvalidArgument`, and
  `InvalidSchema` are non-retryable, so code relying on `is_retryable()` may now stop
  retrying. Address the cause and recreate the stream when appropriate; the error
  describes the stream, not the rejected input.
- Stream closed by a retryable transport or server failure: once `is_closed()` is true,
  the SDK has stopped recovering, and every ingest returns the stored cause. Recreate
  the stream (for example with `recreate_stream`) and retry there. For a
  `PersistentStream`, `resume()` its saved `stream_id` instead and replay only the
  records above the resumed stream's `resume_watermark()`.
- On a closed or failed gRPC stream, `ingest_records_offset(vec![])` now returns an
  error rather than `Ok(None)`. Handle the error even for an empty batch. Also, a
  closed-stream error now takes precedence over payload type or size errors; validate
  the payload separately if those errors are needed after closure.
- A gRPC capacity wait interrupted by terminal shutdown now returns the terminal
  cause rather than a detailed synthetic message. The table, `max_inflight_requests`,
  and cause remain in the warning log. Move any message-parsing diagnostics to logs
  and handle the returned typed error instead.

### Deprecations

### API Changes

- Added `ZerobusError::TokenTemporarilyUnavailable { status, retry_after }`
  (`#[non_exhaustive]`), returned for a token endpoint 408 or 429. It is retryable,
  and `retry_after` holds the `Retry-After` wait, capped at 60 seconds.
- Added `StreamBuilder::create_retries(u32)`,
  `PersistentStreamBuilder::create_retries(u32)` (`eos` feature), and the
  `create_retries: Option<u32>` field on `StreamConfigurationOptions` and
  `ArrowStreamConfigurationOptions`. Both option structs are `#[non_exhaustive]`, so
  the field is additive.
- Add `DefaultTokenFactory::get_token_with_expiry(workspace_url, table_name,
  client_id, client_secret, workspace_id, options: &SchemaFetchOptions)` and the
  `OAuthToken` struct (`access_token`, `expires_at`), whose `Debug` output redacts
  the access token.
- Added `UnaryClientBuilder::personal_access_token` (behind `pat-auth`). A rejected token
  fails the call without a retry (Private Preview).
- Added `ZerobusSdkBuilder::unary_keepalive()` behind the `testing` feature, for
  tests that need a dead unary connection detected quickly. Production unary
  clients always use a 30 s keepalive interval and a 10 s timeout.
