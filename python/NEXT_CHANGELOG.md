# NEXT CHANGELOG

## Release v1.13.0

### Major Changes

### New Features and Improvements

- Added `stats()` (Beta) to every stream: `ZerobusStream`, `PersistentStream` and
  `ZerobusArrowStream`, sync and async. It returns a `StreamStats` snapshot with the
  records in flight (rows for an Arrow stream), the last acknowledged offset, the
  completed reconnects, and the last error the stream recorded as a `LastStreamError`
  (message, retryability, a UTC timestamp, the gRPC status code and the server's retry
  delay). It doesn't wait on the stream, so it works from any thread, during `flush()`
  and `close()`, and after the stream is closed. It is a plain method on async streams,
  with no `await`. See the Stream Statistics section of the README.

- Behavior change (no API change): a gRPC `FailedPrecondition` rejection is now
  non-retryable. Stream creation fails after one attempt and a lost stream is
  not reconnected when the server answers with `FailedPrecondition` ("the system
  is not in a state required for the operation's execution"), for example when
  ingestion is blocked for the workspace. The status stops recovery where the
  SDK classifies it as a stream error; the one unchanged exception is an error
  trailer answering a gRPC rotation's graceful close, still treated as a clean
  end. Reconnecting cannot change that state, so retrying only delayed the same
  failure while records stayed unacknowledged; the rejection now surfaces as a
  `NonRetriableException`.

  Callers who relied on the automatic retries for this status now get the error
  at once. Correct the failed condition before reopening the stream or calling
  again.

- Behavior change (no API change): stream creation and recovery retries now wait
  `recovery_backoff_ms` plus random jitter of up to the same amount, instead of a fixed
  `recovery_backoff_ms` interval. The wait is never shorter than `recovery_backoff_ms`;
  with the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation that winds down cleanly waits only 0–250 ms.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `recovery_retries`.
- Added `create_retries` to `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions`,
  and `create_retries(n: int)` to `PersistentStreamBuilder`. It bounds retries for a first open
  separately from reconnects, including stream creation, persistent `build()` and `resume()`,
  and `recreate_stream()` / `recreate_arrow_stream()`. Before this option, limiting first-open
  retries meant lowering `recovery_retries` (which also limits reconnect retries) or disabling
  recovery (no reconnects). With the option unset, the previous behavior remains: the first
  open follows `recovery_retries` when `recovery=True` and is not retried when `recovery=False`.
  An integer `n` retries the first open up to `n` times regardless of `recovery`; other
  non-retryable errors are not retried. While the first open has at least one retry, one
  auth rejection is retried once after the credential is refreshed (not with a personal
  access token, which can't be refreshed), and that retry uses one of the retries; with `0`
  an auth rejection is not retried. Reconnects still follow `recovery` and
  `recovery_retries`. A retry of a persistent `build()` is not idempotent: if the server
  creates the stream but the response is lost, the retry creates a second stream. Use
  `create_retries(0)` on the builder to keep `build()` to one attempt; it also makes
  `resume()` on that builder a single attempt, so use a builder without it for `resume()`.

- Added `PersistentStreamBuilder.offset_id_seed(seed)`, which sets the offset of the first
  record of a new persistent stream (in development, like the rest of persistent streams).
  Without it the stream starts at 0, as before. A seed must be from 0 to 2^62; another value
  raises `ValueError`. A stream created with a seed above 0 reports `seed - 1` as its
  `resume_watermark`. It needs a server with seed support: a server without it ignores a
  seed above 0, and the stream then fails on its first record. `resume()` raises
  `NonRetriableException` when the seed is set, even to 0, because a resumed stream
  continues after its committed offset.

- `get_token()` returns the table-scoped OAuth token the SDK uses for its streams,
  with its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token.

- Added a `producer_id` keyword argument to `ZerobusSdk` (sync and async). It sets
  a producer id: the name of the application or component that writes the data. The
  SDK sends it as a `producer/<id>` token in the `user-agent` header, after the SDK
  prefix and before the application name. A blank value means no producer id. The
  constructor trims the id, then raises `NonRetriableException` if it is longer
  than 128 bytes or holds a byte outside ASCII letters, digits and
  ``!#$%&'*+-.^_`|~/``. It also raises it if a producer id is set and the
  application name is not ASCII. A `user-agent` from a headers provider must be
  ASCII: the SDK does not check it, and the server drops a non-ASCII
  `user-agent`. The default `user-agent` is unchanged.

- Added a unary client to the synchronous and async SDKs:
  `ZerobusSdk.create_unary_client(table_name, auth, options=None)` returns a
  `UnaryClient` whose `ingest_records(records)` and `ingest_record(record)` send JSON
  records in one request, without opening a stream, and return an empty
  `UnaryIngestResult` once the records are durable. It suits sparse traffic; use a
  stream for continuous or high-volume ingestion. `auth` is required: an
  `OAuthCredentials(client_id, client_secret)` (new), a `PersonalAccessToken`, a
  `FederatedToken`, or a `HeadersProvider` instance, which is called before every
  attempt. OAuth credentials and `table_name` reject non-string, empty, or
  whitespace-only values with `ValueError`. Any other auth type also raises `ValueError`.
  A sync unary client can be shared across threads; calls can run in parallel. The new
  `UnaryClientOptions` takes `recovery`, `recovery_retries`, `recovery_backoff_ms`,
  `server_lack_of_ack_timeout_ms`, `max_ingest_payload_bytes` and `record_type`, with
  the Rust defaults. The timeout and the payload limit must be greater than 0 and
  `record_type` must be `UNSPECIFIED` or `JSON`, else creating the client raises
  `ValueError`. An integer option outside the 64-bit range raises `ValueError` and a
  `bool` raises `TypeError`, both at once. With recovery on, a retried batch can be
  written more than once (at-least-once). In the async SDK,
  `create_unary_client`, `ingest_records` and `ingest_record` are awaited. After a
  cancelled async call it is unknown whether the batch was written, so sending it again
  can write it twice, even with `recovery=False`. Use an async client on the event loop
  that created it.

### Bug Fixes

- `flush()` and `wait_for_offset()` no longer raise a retryable timeout error for an
  offset that the server acknowledged just before the timeout, so a retry does not
  write the record twice.
- When a stream creation or recovery attempt times out on a connection that had
  already opened a stream before the attempt started, the next attempt now uses a
  new connection. Previously every retry reused the same connection, so when a
  connection stopped responding without closing, each attempt waited its full
  `recovery_timeout_ms` and stream creation failed after all retries. A connection
  that is still being set up, or that only came up during the attempt, is kept,
  so a slow dial can finish on a later attempt.
- Behavior change (no API change): `flush()` and `wait_for_offset()` on a failing stream now
  raise the stream's real error instead of a generic retryable "Stream closed" error, so a
  terminal cause raises `NonRetriableException`.
- Behavior change (no API change): when a replayed record fails during recovery,
  `recreate_stream()` now raises the replacement stream's real error instead of a generic
  retryable "Stream closed" error, so a terminal cause raises `NonRetriableException`. The
  Arrow Flight recovery path is fixed the same way.
- `PersistentStreamBuilder.max_inflight_requests` above 576,460,752,303,423,487 on 64-bit
  targets (268,435,455 on 32-bit targets) now makes stream creation raise a non-retryable
  error, and so do `max_inflight_records` above 268,435,455 and `max_inflight_batches` above
  536,870,911 on 32-bit targets. Before, a `max_inflight_requests` value up to
  1,152,921,504,606,846,975 on 64-bit targets, or a `max_inflight_requests` or
  `max_inflight_records` value up to 536,870,911 on 32-bit targets, crashed the process; a
  larger one, and any `max_inflight_batches` value above its maximum, raised a generic panic
  exception. A value below the maximum whose memory cannot be reserved
  also makes stream creation raise a non-retryable error; on Linux, the OS can still kill the
  process later if it overcommits memory.
- Ingest after `close()` now raises the non-retryable `NonRetriableException` instead
  of the retryable `ZerobusException`. It still subclasses `ZerobusException`, so broad
  `except` handlers keep working. Ingest after a terminal stream failure now surfaces
  the stream's real cause with the correct retryability, the same error `flush()` and
  `wait_for_offset()` raise. Empty batches are unaffected: they return `None` without
  touching the stream.
  Migration: ingest on a failed stream can now raise a non-retryable cause such as
  `PermissionDenied`; stop retrying it and recreate the stream instead.
- Treat OAuth token endpoint HTTP 408 and 429 as retryable. Stream creation and
  recovery honor `Retry-After` up to 60 s. Standalone token calls still make one
  attempt.
  Migration: the error is now `ZerobusException` instead of
  `NonRetriableException`; update code that caught `NonRetriableException` for a
  token 408 or 429.

- A `FederatedToken` whose `idp_token_supplier` returns an empty or
  whitespace-only string now fails `create_stream` with `NonRetriableException`.
  Before, the SDK sent an empty `subject_token` to the token endpoint.
- `PersonalAccessToken` and `PersistentStreamBuilder.personal_access_token()` (Private
  Preview) now raise `ValueError` for a whitespace-only token, as they already did for
  an empty one. Before, such a token was passed on to stream creation. The SDK still
  does not strip the token it sends.
- Behavior change (no API change): `close()`, sync and async, on a stream other than an
  Arrow Flight stream, persistent streams included, now raises the stream's terminal error
  when a stream failure, such as a dropped connection with `recovery=False`, closed the
  stream while records were still unacknowledged. It returned `None`, so a caller that
  relied on `close()` to flush got no sign that the records were lost. A repeated
  `close()` returns `None` as before. `get_unacked_records()`, `get_unacked_batches()` and
  `recreate_stream()` still work after the error. Arrow Flight streams already raised. If
  your code calls `close()` after handling the stream's failure, expect `close()` to raise
  that failure once, and make sure other cleanup still runs when it raises
  ([#1290](https://github.com/databricks/zerobus-sdk/issues/1290)).

### Documentation

- Corrected the `HeadersProvider` docs: the SDK uses the returned headers,
  subject to its metadata validation and encoding, and does not require an
  `authorization` header. On gRPC streams (JSON, Protobuf, and Avro) the SDK does
  not add `x-databricks-zerobus-table-name`, so a custom provider includes it when
  the endpoint needs it; Arrow Flight streams set that header themselves and
  ignore the provider's value.
- Documented the pre-encoded Avro datum contract (a bare Avro binary datum written with the
  writer schema — not a container file, single-object, or Confluent-framed), added a raw-bytes
  example, and noted that union branch selection for an untagged scalar is implementation-defined
  and differs across SDKs (use a `(branch_name, value)` tuple to be explicit), in
  `examples/README.md` and `examples/sync_example_avro.py`.

### Internal Changes

- Added end-to-end tests for `FederatedToken` that call `create_stream` against a
  mock token endpoint, covering the exchange request in both modes, token caching
  and isolation, refresh, supplier errors, and token-endpoint errors, on the sync
  and async SDKs.
- Added testing-only private `_no_tls` and `_no_auth` hooks to the sync `ZerobusSdk`
  for the Layer-1 conformance test harness. They work only in a wheel built with
  `--features testing`; otherwise they raise `ValueError`.

### Breaking Changes

- Building from source now needs Rust 1.89 (was 1.88). The wrapper always compiles the Rust SDK
  with the `avro` feature, which pulls `apache-avro` 0.23 (edition 2024, Rust 1.89). This affects a
  source build only — `pip install` from a prebuilt wheel, and the published wheels, are unchanged;
  an sdist fallback build on Rust 1.88 now fails.

### Deprecations

### API Changes

- Added `stats()` (Beta) to `ZerobusStream`, `PersistentStream` and `ZerobusArrowStream`
  in `zerobus.sdk.sync` and `zerobus.sdk.aio`, and the read-only `StreamStats` and
  `LastStreamError` classes to `zerobus`, `zerobus.sdk`, `zerobus.sdk.sync`,
  `zerobus.sdk.aio` and `zerobus.sdk.shared`.
- Added `ZerobusSdk.create_unary_client(table_name, auth, options=None)` to the sync
  and async SDKs, with separate `zerobus.sdk.sync.UnaryClient` and
  `zerobus.sdk.aio.UnaryClient` classes. `zerobus` exports the sync client.
  Added `UnaryClientOptions` and `UnaryIngestResult` to `zerobus`, `zerobus.sdk.sync`,
  `zerobus.sdk.aio` and `zerobus.sdk.shared`, and `OAuthCredentials` to `zerobus`
  and `zerobus.sdk.shared`.
- Added `create_retries: Optional[int] = None` to `StreamConfigurationOptions` and
  `ArrowStreamConfigurationOptions`, and `PersistentStreamBuilder.create_retries(n: int)`.
  The options accept `None` (unset); the builder method takes an integer only. A
  non-integer value, including `bool`, raises `TypeError`; an integer outside
  `0..=4294967295` raises `ValueError`.
- Add `get_token(workspace_url, table_name, client_id, client_secret, workspace_id)`
  to `zerobus` and `zerobus.sdk.sync`, its async counterpart `zerobus.sdk.aio.get_token`,
  and the `OAuthToken` dataclass (`access_token`, `expires_at`), whose `repr` omits
  the access token.
- Added the `producer_id` keyword argument to `ZerobusSdk` (sync and async).
- Added `PersistentStreamBuilder.offset_id_seed(seed: int)`. It accepts an integer from 0 to
  2^62 (a `bool` or other non-integer raises `TypeError`) and is used only by `build()`.
