# Version changelog

## Release v3.5.0

### Major Changes

### New Features and Improvements

- Behavior change (no API change): a gRPC `FailedPrecondition` rejection is now
  non-retryable. Stream creation fails after one attempt, a lost stream is not
  reconnected, and a unary `InsertRecords` call is not retried, when the server
  answers with `FailedPrecondition` ("the system is not in a state required for
  the operation's execution"), for example when ingestion is blocked for the
  workspace. The status stops recovery where the SDK classifies it as a stream
  error; the one unchanged exception is an error trailer answering a gRPC
  rotation's graceful close, still treated as a clean end. Reconnecting cannot
  change that state, so retrying only delayed the same failure while records
  stayed unacknowledged.

  Callers who relied on the automatic retries for this status now get the error
  at once. Correct the failed condition before reopening the stream or calling
  again; where the stream type exposes them, retrieve the unacknowledged records
  so nothing is lost.

- Added `ZerobusSdkBuilder::producer_id`, which sets a producer id: the name of
  the application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header of every request, unary
  calls included, after the SDK prefix and before the application name. A
  blank value means no producer id, and the last call wins. `build()` trims
  the id, then fails with `ZerobusError::InvalidArgument` if it is longer than
  128 bytes or holds a character outside ASCII letters, digits and
  ``!#$%&'*+-.^_`|~/``. If a headers provider also sends a `producer/` token,
  the server uses the provider's token, because the provider value comes first
  in the header
  ([#1221](https://github.com/databricks/zerobus-sdk/issues/1221)). `build()`
  also fails if a producer id is set and the application name is not ASCII. A
  `user-agent` from a headers provider must be ASCII: the SDK does not check
  it, and the server drops a non-ASCII `user-agent`. The default `user-agent`
  is unchanged.
- Added `PersistentStreamBuilder::offset_id_seed`, which sets the offset of the
  first record of a new persistent stream (Beta, `eos` feature).
  Without it the stream starts at 0, as before. The value must be from 0 to
  2^62; `build()` with another value and `resume()` with any value fail with
  `ZerobusError::InvalidArgument` before connecting. A stream created with a
  seed above 0 reports `seed - 1` as its `resume_watermark()`. A server without
  seed support ignores a seed above 0, and the stream then fails on its first
  record.
- Added `ArrowSchemaOptions::omit_columns_with_defaults` (`arrow-flight` feature).
  When set, `arrow_schema_from_uc_columns_with_options` and
  `arrow_schema_from_uc_schema_with_options` leave out top-level columns that have a
  column `DEFAULT` value, so the server can fill the default for them. The default is
  `false`, so existing callers see no change; it may become `true` in a future release.
- Added `stats()` to `ZerobusStream`, `ZerobusArrowStream` and `PersistentStream`. It returns a
  `StreamStats` snapshot of records in flight, the last acknowledged offset, the number of
  successful automatic reconnects, and the most recent error (`LastStreamError`). The accessor
  reads atomic counters and does not wait on the stream's tasks. Multiplexed streams do not
  expose these counters. `LastStreamError::grpc_code()` and `retry_delay()` return the gRPC status
  code and the server's `RetryInfo` delay of the last error, as `None` when the error has none.
  `ZerobusError::grpc_status()` and `GrpcStatus::retry_delay()` give the same values for any
  error. A server close that ends a stream with recovery off is recorded, rotations included.
  A `close()` whose flush times out is not recorded, and after a terminal failure `last_error`
  keeps the terminal cause. The retry delay is the server's hint, not the SDK's wait. For a
  server `InvalidArgument` that ends a gRPC
  stream, `last_error.error` keeps the original status while the terminal error that `flush`
  returns is `InvalidArgument`.
  `stats_reader()` returns a `StreamStatsReader`, a cloneable handle that
  reads the same counters without borrowing the stream, for callers that cannot hold the stream.
  `LastStreamError` carries the typed `ZerobusError` in its `error` field, alongside the message.

### Bug Fixes

- `flush()` and `wait_for_offset()` no longer return a retryable timeout error for an
  offset that the server acknowledged just before the timeout, so a retry does not
  write the record twice. Both re-read the ACK watermark before they report the
  timeout.
- When a gRPC stream creation or recovery attempt times out on a connection that
  had already opened a stream before the attempt started, the next attempt now
  uses a new connection. Previously every retry reused the same connection, so
  when a connection stopped responding without closing, each attempt waited its
  full `recovery_timeout_ms` and stream creation failed after all retries. A
  connection that is still being set up, or that only came up during the attempt,
  is kept, so a slow dial can finish on a later attempt, and so is the connection
  when the attempt timed out while fetching headers. With
  `connection_per_stream(false)`, streams already open on the shared connection
  keep using it, and later streams and attempts use the new one. Arrow Flight
  streams already opened a new connection on every attempt.

- Avro (`avro` feature, Beta): minimal-width two's-complement `decimal` bytes are now accepted.
  An `AvroValue::Bytes` (or `AvroValue::Decimal`) shorter than the declared precision needs now
  encodes correctly; it was rejected before. This comes from upgrading the `apache-avro`
  dependency from 0.22 to 0.23, whose `decimal` check counts digits rather than byte length.

- `max_inflight_requests` above 576,460,752,303,423,487 on 64-bit targets and
  `max_inflight_batches` above 2,305,843,009,213,693,951 on 64-bit targets (both lower on
  32-bit targets: 268,435,455 and 536,870,911) now fail stream creation with a
  non-retryable `InvalidArgument`. Before, a `max_inflight_requests` value up to
  1,152,921,504,606,846,975 on 64-bit targets (536,870,911 on 32-bit targets) aborted the
  process on allocation failure; a larger one, and any `max_inflight_batches` value above its
  maximum, panicked the core. A value below the maximum whose memory cannot be reserved also
  fails stream creation with a non-retryable `InvalidArgument`; on Linux, the OS can still
  kill the process later if it overcommits memory. In-flight batches allocate nothing up
  front. A multiplexed Arrow stream checks each lane's share of `max_inflight_batches` in
  `validate()`, before any lane opens.
- Fixed an Arrow Flight `close()` that could fail with `Supervisor task panicked before close
  finalization` when it was called during a graceful server rotation that read an error or the
  end of the stream. The close now ends on the rotation error.

### Documentation

- Persistent streams are now in Beta. The API can still change in a minor release.

- Corrected the `ZerobusSdkBuilder::application_name` and `HeadersProvider`
  docs: a `user-agent` value returned by a headers provider is sent before the
  SDK value, not ignored.
- Documented the pre-encoded `AvroBytes` datum contract (a bare Avro binary datum written with
  the writer schema — not a container file, single-object, or Confluent-framed) and that union
  branch selection for an untagged scalar is implementation-defined and differs across SDKs, in
  `examples/avro/README.md`.

### Internal Changes

- Added an internal submit-order queue and ordered flush and close for native async Arrow
  calls, and a submit-order queue and ordered flush for native async gRPC calls.

- Added a JNI accessor, `nativeThrowTerminalCause`, that reads a failed stream's terminal
  cause. It is backed by two internal getters, `ZerobusStream::published_error()` and the
  Arrow stream's `terminal_error()`, that return the cause if the stream failed on its own.
  Both getters are `#[doc(hidden)]` and for the bindings only, not user API. The native ABI
  is now 7; release a `jni/v*` build from this source before the next Java release.

- Added an internal shared-reference Arrow close for native bindings.

- Added an internal IPC batch decoder for native bindings, so they can decode
  before scheduling an async ingest.

- Added an internal Arrow recreate from an already checked unacknowledged-batch
  snapshot for native bindings.

### Breaking Changes

- Avro (`avro` feature, Beta): the encode path now rejects, and corrects, apache-avro coercions
  that silently diverged from the Avro spec and other Zerobus SDKs. This is a broader encode
  correctness fix, not only a `decimal` change.
  - A string written to a `decimal` field now fails with a non-retryable `AvroEncodingError`
    instead of being stored as its code points (the unscaled integer), which silently corrupted
    the value. Migration: pass the unscaled value as `AvroValue::Decimal` or `AvroValue::Bytes`
    (minimal-width two's-complement bytes are accepted).
  - A top-level non-ASCII string default on a `bytes`/`fixed` field now encodes to the same bytes
    as an explicit value — Avro maps code points 0-255 to byte values — where apache-avro wrote it
    as UTF-8. Migration: a consumer of a record that omitted such a field now reads the spec bytes
    (for example a `"ÿ"` default on a `bytes` field is one byte `0xFF`, not the two UTF-8 bytes
    `0xC3 0xBF`).
  - `AvroValue` is re-exported from `apache-avro`, so it is now the 0.23 `Value`. If you build
    values through your own direct `apache-avro` dependency, move it to 0.23, or use
    `databricks_zerobus_ingest_sdk::AvroValue`, or the types will not match at `AvroRecord(value)`.
  - The `avro` feature now requires Rust 1.89 (was 1.88) and pulls an edition-2024 dependency
    (`apache-avro` 0.23). The floor applies only when `avro` is enabled; the base crate keeps its
    lower MSRV.

  These corrections apply to a plain field and a nullable field (a union with one non-null branch).
  A value on a union with more than one non-null branch is unchanged: `resolve` picks the branch
  from the value's kind, not the `AvroValue::Union` tag, so pass the exact typed value there. An
  omitted field's default still binds to the union's first branch, so a top-level non-ASCII string
  default is materialized when that branch is `bytes` or `fixed`. A string default nested inside a
  composite (record/array/map) default is left to `resolve`, so a nested `bytes`/`fixed` string
  default keeps apache-avro's UTF-8 bytes.

### Deprecations

### API Changes

- Added `ZerobusSdkBuilder::producer_id`.
- Added `PersistentStreamBuilder::offset_id_seed` (`eos` feature) and the
  `offset_id_seed` field of `CreatePersistentStreamRequest` in
  `zerobus_service.proto`.
- Added `StreamStats`, `LastStreamError` and `StreamStatsReader`, and `stats()` and
  `stats_reader()` on `ZerobusStream`, `ZerobusArrowStream` and `PersistentStream`.
- Added `ZerobusError::grpc_status()`, and made `GrpcStatus::retry_delay()` public.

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

## Release v3.3.0

### Major Changes

### New Features and Improvements

- Added personal access token (PAT) authentication (Private Preview) behind the new
  opt-in `pat-auth` feature. PAT authentication for Zerobus requires server-side
  enablement and is not available for Arrow Flight streams yet. Call
  `.personal_access_token(token)` on `StreamBuilder` or `PersistentStreamBuilder` to
  authenticate with a Databricks PAT created with the `zerobus` API scope. The SDK
  sends the token as given and never refreshes it, and never includes it in `Debug`
  output. An authentication rejection while creating the stream fails immediately
  instead of spending the one-shot credential-refresh retry.
- Added a unary ingestion client for sparse traffic:
  `ZerobusSdk::unary_client_builder()` builds a `UnaryClient` whose
  `ingest_records()` sends one batch per `InsertRecords` call and returns once it
  is durable. JSON only. Retries are on by default, so a batch can be written
  twice after a timeout; `.recovery(false)` sends each batch at most once.
- Added `schema::fetch_uc_table_schema`, which fetches a table's schema from the
  Unity Catalog REST API (`GET /api/2.1/unity-catalog/tables/{table}`) with a
  bearer token and returns a `UcTableSchema`, and `schema::fetch_uc_read_token`,
  which mints that token from client credentials, limited to reading the one
  table. Both take a `SchemaFetchOptions` (a 30-second timeout per request by
  default), require an `https` workspace URL, and reject invalid input before
  sending anything. Feed the schema into the existing `descriptor_from_uc_schema`
  (dynamic protobuf) or `arrow_schema_from_uc_schema` (Arrow Flight) to resolve a
  table's schema at runtime without pre-generating a `.proto` file. See the new
  `proto_dynamic_uc_schema` example.

### Bug Fixes

- `ParseError::UnknownTypeName` now omits the schema type name from its
  `Display` message.

### Documentation

- Documented the unary client in the Rust README, with a usage section, API
  reference entries, and a runnable example (`examples/json/unary.rs`).

### Internal Changes

- Added the `InsertRecords` RPC to the service proto.
- The SDK build script now regenerates the gRPC code when
  `zerobus_service.proto` changes in builds with the `zeroparser` feature
  (such as `cargo test --workspace` and `--all-features` builds), and the test
  mock server's build script regenerates its code on any change to that proto.
  Both used to keep the stale generated code until the next clean build.

### Breaking Changes

### Deprecations

### API Changes

- Added `StreamBuilder::personal_access_token` and
  `PersistentStreamBuilder::personal_access_token` (behind `pat-auth`; the persistent
  builder also needs `eos`). An empty token is rejected with
  `ZerobusError::InvalidArgument`; as with the other authentication setters, the last
  call wins (Private Preview).
- Added `PatHeadersProvider` (behind `pat-auth`), a `HeadersProvider` that sends a
  personal access token (Private Preview).
- Added `HeadersProvider::can_refresh`, a defaulted method returning `true`. A provider
  with a fixed credential returns `false` to skip the one-shot auth retry during stream
  creation or a unary call; `PatHeadersProvider` does. Existing implementations are
  unaffected.
- Added `ZerobusSdk::unary_client_builder()`, `UnaryClientBuilder`, `UnaryClient`,
  and `UnaryIngestResult`.
- Added `ZerobusError::UnaryIngestError(GrpcStatus)`, returned when an
  `InsertRecords` call fails with a gRPC status. `ZerobusError` is
  `#[non_exhaustive]`, so this is not a breaking change.
- Added `schema::fetch_uc_table_schema`, `schema::fetch_uc_read_token`, and
  `schema::SchemaFetchOptions`.
- Added the `ZerobusError::SchemaFetchError { message, status, retryable }`
  variant, returned by `schema::fetch_uc_table_schema`. `status` is the HTTP
  status of a non-success response. The enum is `#[non_exhaustive]`, so this is
  an additive change.

## Release v3.2.0

### Major Changes

### New Features and Improvements

- `HeadersProvider` can now send binary gRPC metadata on both gRPC and Arrow Flight
  streams. Header names ending in `-bin` take a standard base64 value, with or
  without padding. The SDK decodes it and sends the bytes as sensitive binary
  metadata. Previously, these headers failed to send.
- Added `StreamBuilder::dictionary_handling(ArrowDictionaryHandling)` for Arrow
  Flight streams. The default, `Hydrate`, decodes dictionary-encoded columns on
  the client, as before. `Resend` sends them as Arrow IPC dictionaries. `Delta`
  also sends dictionaries, but when a batch's dictionary starts with the
  previous batch's values for that column, it sends only the new values.
  Zerobus does not support Arrow dictionaries yet, so keep the default. Until
  it does, `Resend` or `Delta` with dictionary-encoded columns makes stream
  creation fail with `ZerobusError::InvalidSchema`.
- Added `TlsSettings::with_ca_certificate_file` and
  `TlsSettings::with_client_identity_files` to load CA certificates and the
  mutual TLS client identity from PEM files, so rotated certificates take
  effect without a restart or a custom `TlsConfig`. A missing, unreadable,
  non-regular or oversized file gives a non-retryable
  `ZerobusError::InvalidArgument` with the path. Unusable content read from a
  file, such as a certificate that doesn't match the key, gives a retryable
  `ZerobusError::ChannelCreationError`.
- The SDK now calls `TlsConfig::tls_settings()` before it reuses a gRPC channel
  for a new stream or a recovery attempt, and opens a new channel when the
  settings changed. Rotated certificates now reach a shared channel
  (`connection_per_stream` off) and gRPC recovery, which used to keep the
  certificates the channel was opened with. If the settings can't be read or
  applied at that point, the SDK keeps the current channel and logs a warning.
  A gRPC stream now opens its first channel inside the recovery retry loop, as
  Arrow Flight streams already did, so a retryable error there is retried when
  recovery is enabled.

### Bug Fixes

- An endpoint that isn't a valid URI now gives a non-retryable
  `ZerobusError::InvalidZerobusEndpointError`, and an SDK identifier that isn't
  a valid `user-agent` header value gives a non-retryable
  `ZerobusError::InvalidArgument`. Both used to give a retryable
  `ChannelCreationError`, so Arrow Flight stream creation retried them until
  the recovery retries ran out.

### Documentation

- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, schema generator, and API docs link to it instead
  of repeating cloud-specific URLs.
- The examples read their connection settings from the `ZEROBUS_SERVER_ENDPOINT`,
  `DATABRICKS_WORKSPACE_URL`, `ZEROBUS_TABLE_NAME`, `DATABRICKS_CLIENT_ID`, and
  `DATABRICKS_CLIENT_SECRET` environment variables instead of constants in the
  source.

### Internal Changes

- Moved the table, authentication, record format, and shared retry settings of
  `StreamBuilder` into a private builder core that other client builders can
  reuse. Stream behavior is unchanged.

### Breaking Changes

### Deprecations

### API Changes

- Added `ArrowDictionaryHandling`, `StreamBuilder::dictionary_handling`, and
  `ArrowStreamConfigurationOptions::dictionary_handling` (behind the
  `arrow-flight` feature).

## Release v3.1.1

### Major Changes

### New Features and Improvements

- Added the `webpki-version-floor` Cargo feature, enabled by default. It
  carries the `rustls-webpki` 0.103.16 and `webpki-roots` 1.0.11 minimum
  versions added in 3.0.0, which stop trusting the compromised eMudhra (emSign)
  CAs. Default builds are unchanged. Builds with `default-features = false` no
  longer require those versions, so they must enable `webpki-version-floor` or
  get the eMudhra distrust some other way.

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v3.1.0

### Major Changes

### New Features and Improvements
- Added `StreamBuilder::compression` and `ArrowCompression` (`IpcZstd`,
  `IpcLz4`, `GrpcZstd`, or `Uncompressed`) to choose Arrow Flight payload
  compression with one setting. `GrpcZstd` compresses each whole gRPC request
  message, including the IPC header and alignment padding that IPC compression
  leaves raw, which sends fewer bytes for wide or sparse schemas. Its buffers
  are sent without IPC compression and with 8-byte alignment, and it can use
  more client CPU than `IpcZstd`. With it, `BatchStats::approximate_wire_bytes`
  counts bytes after gRPC compression. The default leaves the wire format
  unchanged.

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

- Deprecated `StreamBuilder::ipc_compression` and the
  `ArrowStreamConfigurationOptions::ipc_compression` field in favor of
  `StreamBuilder::compression` and the `compression` field. They keep working:
  of the two setters, the last call wins, and the deprecated field applies while
  `compression` is `ArrowCompression::FallbackToLegacy`, its default. That
  variant is deprecated too and will be removed with the field.

### API Changes

## Release v3.0.0

### Major Changes

### New Features and Improvements

- Arrow Flight streams with IPC compression now pad IPC buffers to a multiple
  of 8 bytes instead of 64. With compression, 64-byte alignment gives no
  benefit and only adds padding bytes to the payload. Uncompressed payloads
  keep 64-byte alignment.
- Zeroparser's `MessageRegistry` is now aligned to 128 bytes. When threads
  share one registry and clone its `Arc` for every record, the reference
  counts were on the same cache line as the registry fields that the parser
  reads, which made parsing several times slower on many threads.

### Bug Fixes

- The crate now requires `rustls-webpki` 0.103.16 or later and `webpki-roots`
  1.0.11 or later. These releases stop trusting the compromised eMudhra (emSign)
  CAs: rustls-webpki rejects chains through the emSign G3 issuing CAs, and the
  bundled root set no longer includes the emSign G3, C3 and C1 roots.
  Upgrading the SDK is enough to pick up the fix. The crate does not use either
  dependency directly; it declares them only to set the minimum versions.

### Documentation

- Documented persistent streams (behind the `eos` feature) in the Rust README,
  with a usage section, API reference entries, and a runnable JSON example that
  creates a durable stream, ingests in a loop with one `flush()`, and resumes by
  `stream_id`.

### Internal Changes

- Added a stateful persistent-stream mock and integration coverage for create,
  flush, resume offset continuity, and unknown stream IDs.

- The mock gRPC server used by the repository's tests moved to an unpublished
  `test-support` crate that generates its own server bindings, and the SDK no
  longer generates gRPC server code.

### Breaking Changes

- Bumped the Arrow dependencies (`arrow-array`, `arrow-schema`, `arrow-ipc`, and
  the vendored `arrow-flight` fork) from `59.2` to `60.0`. The vendored
  `arrow-flight` crate was re-synced to upstream `60.0.0` with the slice-aware
  batch-split fix (arrow-rs#9388 / #5352) re-applied. Because the SDK re-exports
  Arrow types through its public API, consumers using the `arrow-flight`
  feature that exchange those types with the SDK must upgrade their own Arrow
  dependency to `60.x`; Arrow `59` and `60` types cannot be mixed in the same
  build. Arrow `60` requires Rust 1.88 or newer. Consumers on the default build
  (without the `arrow-flight` feature) are unaffected.

- Added `#[non_exhaustive]` to the `EncodedRecord`, `EncodedBatch`, and
  `EncodedBatchIter` enums, and to the doc-hidden `PreparedInput`. Enabling the
  `avro` feature anywhere in a build, or adding a record format in a later
  release, no longer breaks exhaustive matches in other crates
  ([#909](https://github.com/databricks/zerobus-sdk/issues/909)).

  Migration: add a `_ => { … }` arm to any `match` on these enums, such as one
  over the records returned by `get_unacked_records()` or
  `get_unacked_batches()`.

- Removed `tonic` types from the public API. `tonic` is pre-1.0, and each 0.x
  minor release is a breaking change, so a `tonic` upgrade no longer breaks the
  SDK API. Two parts of the API named `tonic` types:

  - `ZerobusError::CreateStreamError` and `ZerobusError::StreamClosedError` now
    carry a `GrpcStatus` instead of a `tonic::Status`. `GrpcStatus::code()`
    returns a `GrpcCode` (`#[non_exhaustive]`, 17 gRPC status codes) and
    `GrpcStatus::message()` returns the message. The `Display` output is the
    same as the output of `tonic::Status` today, so error strings do not change.
    Retry and authentication classification do not change. The status no longer
    exposes `tonic::Status` details and metadata.

    Migration: compare `status.code()` with `GrpcCode` and not with
    `tonic::Code`. For example, replace `tonic::Code::Unauthenticated` with
    `GrpcCode::Unauthenticated`.

  - `TlsConfig::configure_endpoint(&self, Endpoint) -> ZerobusResult<Endpoint>`
    is now `TlsConfig::tls_settings(&self) -> ZerobusResult<TlsSettings>`.
    `TlsSettings` describes the TLS setup of the channel: the system CA
    certificates (the default), more CA certificates, a client identity for
    mutual TLS, a domain-name override, and plaintext for tests. The SDK
    applies the settings to the endpoint and calls `tls_settings()` for every
    new channel, so an implementation can still rotate certificates.
    `SecureTlsConfig` and `NoTlsConfig` keep their behavior.

    Migration: return a `TlsSettings` from `tls_settings()`. For example,
    replace `ClientTlsConfig::new().ca_certificate(Certificate::from_pem(pem))`
    with `TlsSettings::new().without_native_roots().with_ca_certificate_pem(pem)`.
    `ClientTlsConfig::new()` trusts no system CA certificates, and
    `TlsSettings::new()` does, so `without_native_roots()` keeps the old
    behavior. A `TlsConfig` can no longer change settings of the gRPC endpoint
    that are not TLS settings.
    You no longer need a `tonic` dependency to implement `TlsConfig`.

    The SDK now checks the TLS settings when it applies them. With
    `without_native_roots()`, it rejects a CA entry that holds no PEM
    certificate, because the channel would otherwise trust no server. It also
    reports a CA or a client identity that it cannot use as
    `ZerobusError::InvalidArgument`, which is not retryable, so recovery does
    not retry the mistake. `FailedToEstablishTlsConnectionError` is still the
    error for other TLS setup failures.

- `schema::UcColumn` and `schema::UcTableSchema` are now `#[non_exhaustive]`,
  so they can no longer be built with struct literals outside the SDK. Use
  `UcColumn::new(name, type_name)` with the `with_type_text`, `with_type_json`,
  `with_nullable`, and `with_position` setters, and
  `UcTableSchema::new(catalog_name, schema_name, name, columns)`. Fields stay
  public for reading, and deserializing from the Unity Catalog API response is
  unchanged. New Unity Catalog fields can now be added in minor releases.

- The generated protobuf/gRPC types are no longer public:
  `databricks_zerobus_ingest_sdk::databricks::zerobus` has been removed
  ([#822](https://github.com/databricks/zerobus-sdk/issues/822)), so later
  additions to the wire protocol aren't breaking changes.
  `StreamConfigurationOptions::record_type` is now the SDK-owned `RecordType`
  (`Proto`, `Json`, and `Avro` with the `avro` feature), which is
  `#[non_exhaustive]` and has no `Unspecified` variant. Import
  `databricks_zerobus_ingest_sdk::RecordType` instead. The stream builder API
  and the other-language SDKs are unaffected.

- `EncodedBatch` variants now hold the SDK-owned `BatchRecords<T>` instead of
  `smallvec::SmallVec<[T; 1]>`, and `EncodedBatchIter` variants hold
  `BatchRecordsIntoIter<T>` instead of `smallvec::IntoIter<[T; 1]>`, so a
  `smallvec` upgrade no longer breaks the SDK API
  ([#912](https://github.com/databricks/zerobus-sdk/issues/912)). A
  single-record batch is still stored inline.

  Migration: `BatchRecords` derefs to `[T]`, implements `IntoIterator`,
  `FromIterator`, `From<Vec<T>>`, `AsRef<[T]>`, `Borrow<[T]>`, and `Hash`, and
  converts to a `Vec` with `into_vec()` or `Vec::from`. Replace `smallvec![..]`
  or `SmallVec::from_vec(v)` with `v.into()`, and `as_slice()` with
  `&records[..]`. `BatchRecords` is read-only, so assigning through an index,
  `sort()`, `iter_mut()`, and other mutating slice methods no longer compile.
  To modify records, call `into_vec()`, edit the `Vec`, and convert it back
  with `.into()`.

### Deprecations

### API Changes

- Added `GrpcStatus` and `GrpcCode`. Use them to inspect
  `ZerobusError::CreateStreamError` and `ZerobusError::StreamClosedError`.
- Added `TlsSettings`. It implements `TlsConfig`, so you can pass it to
  `ZerobusSdkBuilder::tls_config` in an `Arc`. Its `Debug` output does not print
  key or certificate material.
- Added `UcColumn::new`, `UcColumn::with_type_text`, `UcColumn::with_type_json`,
  `UcColumn::with_nullable`, `UcColumn::with_position`, and
  `UcTableSchema::new`.
- Added `RecordType`.
- Added `BatchRecords` and `BatchRecordsIntoIter`.

## Release v2.12.0

### Major Changes

### New Features and Improvements

- Added the feature-gated `PersistentStream` API for creating durable ingestion
  streams and resuming them by `stream_id` from the last committed offset.
- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `ArrowStreamConfigurationOptions::ipc_compression` defaults to
  `Some(CompressionType::ZSTD)` instead of `None`. To keep sending uncompressed
  payloads, call `.ipc_compression(None)` on the stream builder.

- Added Rust-only multiplexed Arrow Flight streams via
  `.arrow(schema).multiplexed(n).build_arrow()`. Whole batches route round-robin
  with a mux-wide `max_inflight_batches` budget, lane-local recovery, and the
  existing mux poisoning and message-ID semantics.

- Standard gRPC streams (JSON and Protocol Buffers) send fewer duplicate
  records after a server close signal and after `close()`. When records are
  still unacknowledged after the graceful-close wait, the SDK now half-closes the
  stream and applies the acknowledgments the server sends for up to 500 ms. If
  you set `stream_paused_max_wait_time_ms(Some(0))`, recovery can take up to
  500 ms longer when records are unacknowledged and the server has not ended the
  stream.

### Bug Fixes

- Arrow `ingest_batch` calls blocked on `max_inflight_batches` now fail as soon as
  `close()` starts instead of waiting for close to finish.

### Documentation

- Documented Arrow mux lifecycle, capacity, partial-ack recovery, and telemetry
  restrictions; added the `arrow_multiplexed` example.

### Internal Changes

- Extracted a private transport-generic mux core and lane contract. The gRPC
  mux keeps its existing behavior, while each lane owns its close and recovery
  paths.

### Breaking Changes

### Deprecations

### API Changes

- Added `MultiplexedArrowStream` and `MultiplexedStreamBuilder::build_arrow()`
  behind the `arrow-flight` feature, with batch and IPC ingestion, message waits,
  flush, close, and unacknowledged-batch retrieval.

## Release v2.11.0

### Major Changes

### New Features and Improvements

- Added Avro support to `StreamBuilder::multiplexed(n)` (Beta) when the `avro`
  feature is enabled; every lane shares the configured writer schema.
- Added first-class external-IdP token federation (`FederatedTokenProvider`,
  `IdpTokenSupplier`) alongside the existing OAuth client-credentials path. It
  exchanges an external IdP token (for example an Entra ID token) for a
  Zerobus-scoped Databricks token via the RFC 8693 token-exchange grant, caches
  and refreshes it through the existing `TokenCache`, and supports both
  account-level federation (no `client_id`, identity synced via Automatic
  Identity Management) and workload identity federation (a service principal
  `client_id` with no secret). Opt in via `StreamBuilder::federated_auth(supplier,
  client_id)`, where `client_id` is `None` for account-level federation or the
  service principal id for workload identity. The client-credentials and
  token-exchange grants now share one request-shaping path, keeping them at
  parity. The cached lifetime of an exchanged token is additionally capped at the
  subject JWT's remaining life (`min(expires_in, exp - now)`), so it is never
  served past the point its subject token expired. The shared token cache is
  partitioned by identity so entries never collide — workload keys by its service
  principal `client_id`, account-level by the supplier's own identity — so two
  distinct identities driven from one SDK instance never serve each other's token
  on the same table, without the caller passing a partition key (clone one
  supplier across streams to share its cached token; pass a distinct supplier to
  isolate). Existing `oauth(...)` and `headers_provider(...)` paths are unchanged.

### Bug Fixes

- Fixed Avro (`avro` feature, Beta) encoding of `fixed(16)` + `logicalType:
  "uuid"` columns. Bumped `apache-avro` to 0.22, which preserves the `fixed(16)`
  backing (`Schema::Uuid(UuidSchema::Fixed)`) and encodes `AvroValue::Uuid` as 16
  raw bytes instead of the 37-byte hyphenated string a `fixed(16)` server column
  could not decode. `string` + `uuid` columns are unchanged.

### Documentation

- Added a multiplexed Avro example using loop-then-flush ingestion.

### Internal Changes

- Added the feature-gated persistent gRPC transport, durable wire offsets,
  resume-watermark reconciliation after a lost acknowledgment, and validation
  for setup responses, acknowledgment bounds, and offset overflow.

### Breaking Changes

### Deprecations

### API Changes

## Release v2.10.0

### Major Changes

### New Features and Improvements

- Added `StreamBuilder::multiplexed(n)` (Beta) for JSON and protobuf streams, with
  concurrent construction, a shared in-flight budget, and a separate
  `multiplexed_ack_callback` for `MessageId` notifications. Existing ordinary
  `ack_callback` usage is unchanged.
- Multi-lane multiplexed construction opens sub-streams concurrently with
  bounded random startup jitter and cleans up successful opens if construction
  fails or is cancelled. A single lane opens immediately.
- Multiplexed streams divide the mux-wide `max_inflight_requests` budget evenly
  across sub-streams.

### Bug Fixes

- Restored the established gRPC stream error contract after exhausted recovery:
  `wait_for_offset()`, `flush()`, and an in-progress `close()` now report the
  final recovery setup failure as `StreamClosedError` while preserving its gRPC
  status. Initial stream construction still reports `CreateStreamError`.

- Cancelled gRPC stream construction now cancels and aborts supervisor,
  callback, sender, and receiver tasks before ownership is returned. This
  applies to ordinary and multiplexed stream builds.

### Documentation

- Added multiplexed-stream guidance and a complete compiled-protobuf example
  with queued ingestion, periodic flushing, `MessageId` callbacks, and close.

### Internal Changes

- Made gRPC graceful-close deadline tests deterministic with a paused clock and
  acknowledgment barriers, avoiding false failures from Windows scheduling delays.

### Breaking Changes

### Deprecations

### API Changes

- Exported `MultiplexedStream`, `MultiplexedStreamBuilder`, and `MessageId` with
  default features.
- Added `StreamBuilder::multiplexed_ack_callback` for `MessageId` callbacks
  while preserving `ack_callback` for ordinary `OffsetId` callbacks; each
  terminal mode rejects the other mode's callback.
- Added `MultiplexedStream::new_record()` for dynamic-protobuf records.

## Release v2.9.0

### Major Changes

### New Features and Improvements

- Add Avro record format (Beta), behind the off-by-default `avro` feature. Select it with
  `StreamBuilder::avro(schema_json)`, then ingest an `AvroRecord(AvroValue)` the stream
  encodes against the writer schema, or a pre-encoded `AvroBytes`. Ephemeral streams only;
  requires Rust 1.85 (via `apache-avro`); feature in development.

- JSON and protobuf streams now use a dedicated gRPC connection by default.
  Use `ZerobusSdk::builder().connection_per_stream(false)` to retain the prior
  shared HTTP/2 connection behavior. Arrow Flight streams are unchanged.
- Added pluggable Arrow Flight telemetry (Beta) for batch sizes, send attempts,
  acknowledgments, and reconnect reasons, via `StatsExporter` and `channel_exporter`.

### Bug Fixes

- Bounded the post-abort supervisor wait during gRPC stream close, including
  when a synchronous credentials callback is blocked.

### Documentation

### Internal Changes

- Updated multiplexed-stream failure handling to reject new ingestion after a
  mux operation observes a failed lane, preserve typed lane errors, wait for
  healthy lanes during flush, and close lanes concurrently. Healthy lanes stay
  active until explicit close or drop. Message acknowledgment waits remain
  scoped to their own lane.
- Fixed interrupted mux close so retrying finishes callback draining and lane
  finalization without repeating a completed flush attempt or losing the
  terminal error, preserving access to unacknowledged records.

### Breaking Changes

- **Adding the Avro record type extends the publicly re-exported gRPC types, which
  can break compilation for some downstream crates.** The additions
  (`RecordType::AVRO`, `CreateIngestStreamRequest.avro_schema_json`,
  `IngestRecordRequest.avro_encoded_record`, `IngestRecordBatchRequest.avro_batch`, and
  the new `AvroRecordBatch`) are wire-compatible — no runtime or behavior change. But
  because the crate re-exports the prost-generated types
  (`databricks_zerobus_ingest_sdk::databricks::zerobus`), code that matches or builds
  them exhaustively will no longer compile. The builder API (`.json()`,
  `.compiled_proto()`, `.dynamic_proto()`) and the other-language SDKs are unaffected.
  The long-term fix (hiding these generated types) is tracked in
  [#822](https://github.com/databricks/zerobus-sdk/issues/822).

  Migration — every fix is additive:
  - Exhaustive `match` on `RecordType` with no `_` arm → add `_ => { … }` (or a
    `RecordType::Avro` arm). (E0004)
  - Exhaustive `match` on the `ingest_record_request::Record` or
    `ingest_record_batch_request::Batch` oneof → add a `_ => { … }` arm. (E0004)
  - Full-field struct literal of `CreateIngestStreamRequest` → add
    `..Default::default()`. (E0063)
  - Full-field struct pattern/destructuring of `CreateIngestStreamRequest`
    (e.g. `let CreateIngestStreamRequest { table_name, descriptor_proto, record_type } = req`)
    → add `..`. (E0027)
  - **Only in crates that enable the `avro` feature:** the SDK's own `EncodedRecord` /
    `EncodedBatch` enums (not `#[non_exhaustive]`) gain an `Avro` variant. Exhaustive
    `match` on either with no `_` arm → add an `EncodedRecord::Avro(..)` /
    `EncodedBatch::Avro(..)` arm (or `_ => { … }`). (E0004)

  Unaffected: `x == RecordType::Json`, any `match` that already has a `_` arm, and
  struct literals/patterns that already use `..`.

### Deprecations

### API Changes

- Added the Avro wire surface to the generated gRPC types (`RecordType::AVRO`,
  `CreateIngestStreamRequest.avro_schema_json`, `IngestRecordRequest.avro_encoded_record`,
  `IngestRecordBatchRequest.avro_batch`, `AvroRecordBatch`). See **Breaking Changes** for
  the downstream-compilation impact and migration.

- `ZerobusStream::ingest_record_offset` / `ingest_records_offset` (and the `testing`-only
  multiplexed equivalents) now accept `impl Into<PreparedInput>` instead of
  `impl Into<EncodedRecord>`. A blanket `From<T: Into<EncodedRecord>>` keeps every existing
  caller compiling unchanged; the wider bound is what lets an Avro record object
  (`AvroRecord`) be ingested. `PreparedInput` is `#[doc(hidden)]`.

## Release v2.8.0

### Major Changes

### New Features and Improvements

- Promoted Arrow Flight ingestion to general availability across its APIs,
  documentation, and examples. The `arrow-flight` Cargo feature remains opt-in.

### Bug Fixes

- Fixed multiplexed-stream admission during terminal sub-stream failure so
  accepted records are retained for recovery, capacity waiters keep their FIFO
  position, and waits fail after 30 seconds with actionable timeout context.
- The OAuth `expires_in` field is now parsed from a quoted integer (`"3600"`) in
  addition to a plain JSON integer. A value that is missing or does not represent
  a positive integer still yields no token lifetime, as before.
- OAuth token lifetime is now anchored to when the token request starts rather
  than when the response arrives, so a slow response no longer makes the SDK treat
  a token as valid longer than the issuer does. A token already past its
  (start-anchored) expiry is dead on arrival and surfaces a retryable
  `TokenFetchError` when there is no still-valid cached token to serve instead,
  including when the token cache is disabled.
- A stalled proactive token refresh no longer hangs stream creation. For streams
  built with `.oauth(...)`, the refresh is capped at half the stream's configured
  setup budget (`recovery_timeout_ms`) — but only when the cached token has more
  life left than that cap, so a hung endpoint becomes a prompt failure and the
  still-valid cached token is served in time. When too little of the token's life
  remains for that fallback to help, the refresh runs unbounded (like a cold miss)
  so a slow-but-working mint isn't cut off early.
- When a proactive token refresh fails — for any error, including a non-retryable
  one such as revoked credentials — the still-valid cached token is served rather
  than failing the caller. The token was validly issued and hasn't expired, and the
  server re-validates it on every connection, so the error surfaces only when there
  is no still-valid token to fall back to. A refresh that returns a dead-on-arrival
  token falls back the same way.
- After a proactive refresh falls back to the cached token, a short backoff paces
  further attempts so a burst of stream creations cannot turn one token-endpoint
  failure into a mint stampede. The interval scales with the configured token
  refresh buffer and shrinks as the token nears expiry, down to a floor, and never
  extends past expiry.
- OAuth credential invalidation after an auth rejection is more precise and never
  waits on an in-flight mint. Each cached token carries a monotonic generation, and
  invalidation records the rejected generation on the cache entry with a lock-free
  atomic, so it never takes the per-token lock or detaches a mint. A token at or
  below the recorded generation is dropped before its next use and is never refreshed
  from, so the next fetch re-mints; a newer token installed by a concurrent refresh
  has a higher generation and is kept and reused.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- Added the in-development persistent-stream protobuf contract for creating,
  resuming, ingesting into, and retiring durable streams.

## Release v2.7.1

### Major Changes

### New Features and Improvements

### Bug Fixes

- Arrow Flight now rolls back logical offsets and record ranges when an enqueue
  fails with recovery disabled. `ingest_batch()` waits for terminal finalization
  and returns the request-stream error; `flush()` and `close()` no longer wait on
  the withdrawn offset. An already-acknowledged flush target still succeeds, while
  `close()` preserves the terminal error and retained batches are immediately available.

### Documentation

- Corrected README and rustdoc examples so their dependencies, feature flags,
  imports, and mutable stream bindings compile as shown.
- Batch examples and primary rustdoc now queue all records and wait once with
  `flush()` or the last offset, and no longer refer to removed `ingest_record()`
  / `ingest_records()` methods.
- Example READMEs and `get_unacked_*` rustdoc now name `ingest_record_offset()` /
  `ingest_records_offset()`. The generate-files tool README quoting is valid shell.
  Arrow example docs place schema validation at stream creation, not the first batch.
- Updated the Arrow example to use application-sized batches and queue them before
  one `flush()`, clarified logical versus wire offsets and partial acknowledgments,
  and added an Arrow Flight architecture guide covering lifecycle, recovery, close,
  and concurrency invariants.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v2.7.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Arrow builders now reject unsupported ACK callbacks instead of silently
  discarding them. Remove `.ack_callback(...)` before calling `build_arrow()`;
  otherwise it returns `InvalidArgument`.
- Arrow Flight acknowledgment deadlines are pending-relative: no timer runs
  while a stream is idle. During normal stream operation, each batch receives
  an absolute deadline when it becomes pending; responses and partial
  acknowledgments do not extend it. Recovery refreshes the deadline when
  the full replay completes and ACK processing can resume on the replacement
  connection.
- Arrow Flight rejects unrepresentable timeout values: stream creation returns
  `InvalidArgument` when ACK, recovery, or flush deadlines exceed the platform
  monotonic-clock range. Server-advertised graceful-rotation periods are capped
  at one year.
- Arrow Flight close is cancellation-safe and half-closes the active request before
  bounded response draining. ACK success is decided when the durable watermark is
  applied relative to the original flush deadline. Close during recovery cancels the
  attempt, retains the unacknowledged suffix, and returns the error that triggered the
  current attempt. Close during an existing recovery or server-requested rotation keeps
  that trigger even if every record is durable, so an error can coexist with an empty
  unacknowledged-batch set. After a request-send failure, one ready response may still
  be applied; later stream items are not discarded in order to start recovery.
- Fixed Arrow Flight recovery sender lifetime: replacement senders are now published
  only after pending replay succeeds, while initial supervisor handoff and failed or
  cancelled replay promptly drop redundant senders instead of retaining incomplete
  `DoPut` request channels until later teardown.

### Documentation

### Internal Changes

- Updated Arrow crates and the vendored `arrow-flight` fork from `59.1` to
  `59.2` while retaining the slice-aware batch-splitting patch.
- Added Arrow C Data `RecordBatch` conversion behind a disabled-by-default
  wrapper-only SDK feature so current and future native bindings can share one
  ownership implementation. No supported Rust SDK or Flight behavior changed.
- Reorganized Arrow Flight under `stream/arrow/` with focused API, connection,
  ACK, supervisor, and batch modules and no public API changes. Its tracing
  target now follows the module path:
  `databricks_zerobus_ingest_sdk::stream::arrow`.

### Breaking Changes

### Deprecations

### API Changes

## Release v2.6.0

### Major Changes

### New Features and Improvements

- Arrow Flight: new `arrow_schema_from_uc_columns_with_options` /
  `arrow_schema_from_uc_schema_with_options` accept an `ArrowSchemaOptions`. When
  `annotate_variant_extension` is set, `VARIANT` fields (top-level and nested
  inside structs, arrays, and maps) are annotated with the canonical
  `arrow.parquet.variant` Arrow extension marker (`ARROW:extension:name` + empty
  `ARROW:extension:metadata`), so downstream consumers can recover which fields
  are variants — previously lost when a UC schema was converted to Arrow. The
  physical `Struct<metadata, value>` shape is unchanged. The option defaults to
  off (and `arrow_schema_from_uc_columns` / `arrow_schema_from_uc_schema` are
  unchanged) because the Arrow Flight server's target schema is unmarked, so a
  marked schema forces a per-batch server-side cast; enable it only when a
  consumer needs the annotation and that cost is acceptable.

### Bug Fixes

- **Arrow Flight — invalid acknowledgment watermarks are rejected** (Beta): ack progress is now monotonic, so delayed or duplicate responses cannot move the durable watermark backward. A response claiming more records than were actually submitted on the active connection is rejected without making buffered, unsent records appear durable.
- Fixed server-initiated Arrow Flight rotation to wait only for records submitted on the active connection, half-close its request, and drain late acknowledgments or peer status before reconnecting. `stream_paused_max_wait_time_ms = Some(0)` skips the ACK wait but still performs bounded transport cleanup. Explicit close and teardown of incomplete replacement connections retain their existing best-effort behavior.

### Documentation

- README: document the opt-in variant extension annotation
  (`ArrowSchemaOptions`) for the Arrow Flight UC→Arrow schema conversion.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v2.5.0

### Major Changes

### New Features and Improvements

- Arrow Flight: schema-validation rejections now surface as the new
  `ZerobusError::InvalidSchema` variant (carrying the server-reported `causes` as
  typed `SchemaValidationCause` values) instead of a generic `CreateStreamError`.
  This lets callers detect a table/stream schema mismatch — e.g. a column added
  to or dropped from the target table — and re-resolve their schema rather than
  treating it as an opaque invalid-argument failure. The variant is not
  SDK-retryable. This applies both to initial stream setup and to mid-stream
  reconnects: on a reconnect, the typed error flows through the terminal
  recovery path (a non-retriable failure ends recovery and is reported as-is),
  so a schema change detected during recovery is surfaced to a blocked
  `wait_for_offset` / `flush` as `InvalidSchema` — letting callers rebuild the
  stream without downtime — rather than being retried until the recovery budget
  drains and reported as a generic failure.
- Added dynamic protobuf support: build and ingest records against a descriptor known only at runtime (for example one fetched from Unity Catalog or built with `schema::descriptor_from_uc_columns`), with no compiled `prost::Message` type. Resolve the descriptor with `message_descriptor()`, pass it to `StreamBuilder::dynamic_proto()` (also available from `ZerobusStream::message_descriptor()`), fill records field-by-field with `DynamicRecord`, and `encode()` them (which enforces proto2 `required` fields) for ingestion. See the new `proto_dynamic_single` example.

### Bug Fixes

- **Proxy target TLS is now applied exactly once**: Standard and Arrow Flight streams now keep the CONNECT tunnel raw after establishing an HTTP or HTTPS proxy connection, allowing tonic to apply endpoint TLS once instead of attempting a second TLS handshake for HTTPS targets.
- **Arrow Flight — proxy configuration now applies to all connections** (Beta): Arrow streams now honor the same `grpc_proxy`/`https_proxy`/`http_proxy`, `no_grpc_proxy`/`no_proxy`, and caller-supplied `connector_factory` policy as standard streams, including replacement channels created during recovery.
- **Initial setup refreshes one stale credential**: an `Unauthenticated` or `PermissionDenied` response during initial stream setup previously failed after invalidating the rejected credential. When recovery is enabled and a recovery retry remains, initial setup now spends at most one such retry so the headers provider can refresh the credential; a repeated auth rejection remains terminal, and auth errors remain globally non-retryable. Provider invalidation shares the setup deadline and preserves the auth rejection if it stalls instead of consuming the remaining budget as generic timeout retries. This applies to both standard (gRPC) and Arrow Flight streams; reconnect behavior is unchanged on both.
- **Arrow Flight — `close()` now propagates flush errors and survives cancellation** (Beta): `ZerobusArrowStream::close()` previously swallowed a failed final `flush()` and always returned `Ok(())`, contradicting its documentation and diverging from the proto stream's `close()`. It now returns the flush error after still tearing down the stream and moving pending batches to the failed set (retrievable via `get_unacked_batches()`). If the close future is cancelled after teardown starts, the stream enters a non-ingestable `Closing` state and a later `close()` resumes teardown without waiting for another flush.
- **Arrow Flight — `max_inflight_batches` now bounds batches awaiting acknowledgment** (Beta): it previously limited only the pre-encode channel, so pending batches could grow unbounded under a slow-acking server. `ingest_batch` now holds a permit until the batch is acked, applying backpressure (it blocks) at the configured limit. `max_inflight_batches = 0` is now rejected with `InvalidArgument` instead of panicking.
- **Arrow Flight — recovery replay is now failure-safe** (Beta): if a batch send failed while replaying after a reconnect, the pending set was drained and lost (unrecoverable via automatic replay or `get_unacked_batches()`). Pending batches (and their in-flight accounting) are now retained so the next recovery attempt replays them.
- **Arrow Flight — no spurious ingest error during recovery handoff** (Beta): a race between starting recovery and an in-flight `ingest_batch` could make ingest return a "stream sender is closed" error for a batch that was actually retained and replayed. The pause and sender-detach is now atomic with respect to ingest, so ingest either sends or buffers (returns `Ok`).
- **Arrow Flight — records ingested during recovery are always replayed** (Beta): `reconnect` reset the recovery counters before rebuilding the pending record ranges, so a record ingested in that window could be assigned a stale range and skipped by replay as already acknowledged. The counter reset and range rebuild are now applied atomically, so a record ingested during a recovery handoff is always replayed.
- **Arrow Flight — unacknowledged batches no longer duplicate durably-acked records** (Beta): after a terminal failure, a partially-acknowledged auto-chunked batch was retained whole, so retrying it via `get_unacked_batches()` re-sent the already-persisted prefix. Retained batches are now sliced to their un-acknowledged suffix, and `get_unacked_batches()` returns a consistent, idempotent snapshot: closure and the terminal drain are serialized with `ingest_batch`, so a batch accepted concurrently with recovery/close is included rather than omitted from the first snapshot and revealed by a later call.
- **Arrow Flight — `flush()`/`wait_for_offset()`/`close()` return the real terminal error** (Beta): on a terminal failure a blocked `flush()`/`wait_for_offset()` could return a generic "timed out" or "stream is closed" error instead of the actual cause. All terminal paths — mid-stream server error, server stream end, and ack timeout — now publish the error and wake waiters with it. `close()` likewise returns the terminal error when the stream was already closed by a background failure (rather than `Ok(())`), so the common ingest-then-`close()` pattern no longer hides failed batches. Additionally, an acknowledgment that lands just before the stream closes now resolves as `Ok(())` instead of a spurious closed error (which could otherwise trigger a duplicate retry of an already-durable batch).
- **Arrow Flight — empty (zero-row) batches are rejected** (Beta): `ingest_batch()`/`ingest_ipc_batch()` now return `InvalidArgument` for a zero-row `RecordBatch`. Previously it entered the pending set but the Flight encoder emits no data message for zero rows, so it was never sent or acknowledged and `flush()`/`wait_for_offset()` would hang until they timed out.
- **Arrow Flight — recovery surfaces the original reconnect failure** (Beta): after reconnect attempts were exhausted, the stream terminated with a synthetic "Reconnection failed" error, losing the underlying cause and its retry classification. The real reconnect error is now carried through: its message is surfaced, an auth rejection still invalidates cached credentials and retries (so a fresh token can be minted), and if retries are exhausted the original error is reported rather than a synthetic one. A single `recovery_timeout_ms` deadline bounds reconnect plus credential invalidation, and terminal cleanup is bounded separately; a stalled custom provider therefore cannot hang recovery or leave the supervisor alive indefinitely.
- **Arrow Flight — authorization metadata is now sensitive** (Beta): Bearer credentials are marked sensitive in tonic metadata, matching the standard gRPC stream and preventing token values from appearing in metadata debug output. Invalid authorization header values now return `InvalidUCTokenError` instead of `InvalidArgument`, also matching the standard gRPC stream.

### Documentation

### Internal Changes

- Added a test-only `test-hooks` Cargo feature that exposes deterministic synchronization seams in the Arrow stream for recovery-race tests. It has zero footprint in default and FFI builds.

### Breaking Changes

### Deprecations

### API Changes

- Added `StreamBuilder::dynamic_proto()`, `ZerobusStream::message_descriptor()`, and `ZerobusStream::new_record()`.
- Added dynamic-proto types at the crate root: `DynamicRecord` (with `set()` and a `required`-field-checking `encode()`), the `IntoDynamicValue` conversion trait, the `message_descriptor()` resolver, the `missing_required_fields()` helper, and re-exports of `prost_reflect::{DynamicMessage, MessageDescriptor, Value}`.


## Release v2.4.0

### Major Changes

### New Features and Improvements

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

- Bumped the Arrow dependencies (`arrow-array`, `arrow-schema`, `arrow-ipc`, and
  the vendored `arrow-flight` fork) from `58.3` to `59.1`. The vendored
  `arrow-flight` crate was re-synced to upstream `59.1.0` with the slice-aware
  batch-split fix (arrow-rs#9388 / #5352) re-applied. Because the SDK re-exports
  Arrow types through its public API, consumers using the Beta `arrow-flight`
  feature that exchange the re-exported Arrow types with the SDK **must upgrade
  their own Arrow dependency to `59.x`** — Arrow `58` and `59` types cannot be
  mixed in the same build. Consumers on the default build (without the
  `arrow-flight` feature) are unaffected.

### Deprecations

### API Changes


## Release v2.3.2

### Major Changes

### New Features and Improvements

- Added the callback bridge used by multiplexed streams to report `MessageId`
  values while preserving the existing `AckCallback` API. Each sub-stream
  callback converts its stream-local `OffsetId` into a message ID containing
  both the sub-stream index and offset.

### Bug Fixes

- Fixed `VARIANT` columns in Arrow Flight schemas generated from Unity Catalog
  metadata. `arrow_schema_from_uc_columns` / `arrow_schema_from_uc_schema` now
  project `VARIANT` as `Struct<metadata: LargeBinary not null, value:
  LargeBinary not null>` instead of `LargeUtf8`, matching the server's expected
  binary variant representation. Protobuf descriptor generation continues to
  expose `VARIANT` as `string`.

### Documentation

### Internal Changes

- Add a `testing`-feature-gated `CallbackHandlerHarness` that drives the real callback-handler task and reproduces `close()`'s teardown, and split the callback drain-then-abort / wait-indefinitely logic out of `shutdown_all_tasks_gracefully` into `ZerobusStream::shutdown_callback_task` so it can be exercised in isolation. Test-only; no change to shipped behavior or the default (non-`testing`) build.

### Breaking Changes

### Deprecations

### API Changes

- Generalized `AckCallback` over its identifier type while preserving
  `OffsetId` as the default for existing single-stream callbacks. Multiplexed
  callbacks use the same trait with `MessageId` as the identifier type.


## Release v2.3.1

### Major Changes

### New Features and Improvements

### Bug Fixes

- Fixed `VARIANT` columns nested inside a `STRUCT`, `ARRAY`, or `MAP` failing with `unknown primitive type 'variant'` when building a descriptor from a Unity Catalog schema. Nested `VARIANT` now maps to `string` (unshredded JSON-encoded text) at any depth, matching the top-level behavior. Applies to both the protobuf and Arrow Flight schema paths (`descriptor_from_uc_columns` / `arrow_schema_from_uc_columns`).

### Documentation

- Reworked ingestion docs to lead with the high-throughput pattern (ingest in a loop, then `flush()` once) and explicitly warn against calling `wait_for_offset()` after every record. Updated the README, crate- and method-level doc comments (`ingest_record_offset`, `ingest_records_offset`, `wait_for_offset`, `flush`), and the `json`/`proto` single-record examples accordingly.

### Internal Changes

- Established `rust/sdk/zerobus_service.proto` as the single canonical gRPC schema, now referenced directly by the cgo Go SDK tests and the Java SDK build instead of their own duplicated (and drifted) copies. No schema or behavior change for the Rust core — the file stays where it was.

### Breaking Changes

### Deprecations

### API Changes

## Release v2.3.0

### Major Changes

### New Features and Improvements

- Token caching for the default OAuth path. Tokens obtained via `.oauth(...)` are now cached per table on the `ZerobusSdk` instance and reused across stream creations and recoveries until they near expiry, instead of minting a fresh token on every stream. This reduces load on the Unity Catalog token endpoint for clients that create many short-lived streams. Caching is on by default and can be tuned via `ZerobusSdkBuilder::token_cache_enabled` and `ZerobusSdkBuilder::token_refresh_buffer`.
- On a server-side authentication rejection during stream creation, the cached token is invalidated so the next attempt re-mints (re-checking grants at Unity Catalog), rather than reusing a rejected token until the refresh window.
- `OAuthHeadersProvider::new` now caches tokens for the lifetime of the returned provider (previously it minted a fresh token on every call). Behavior is unchanged for the common path of constructing streams through `ZerobusSdk`, which already shares a cache.
- Add `StreamBuilder::no_auth()` and `NoAuthHeadersProvider` for local testing
  against Zerobus endpoints that do not enforce authentication. Both are gated
  behind the `testing` feature flag.
- Add `ZerobusSdkBuilder::no_tls()` convenience method as a shortcut for
  `.tls_config(Arc::new(NoTlsConfig))` when connecting to plaintext `http://`
  endpoints. Gated behind the `testing` feature flag.
- Added a configurable payload size limit per `ingest_record_offset` / `ingest_records_offset` call. Attempts to ingest more than the limit of encoded record data in a single call now return `ZerobusError::InvalidArgument` immediately, before any network I/O. The default is set slightly below the 10 MiB server limit to leave headroom for the request envelope (protobuf framing/stream metadata), so payloads accepted client-side are not later rejected by the server's transport layer. The limit is tunable per stream via `StreamBuilder::max_ingest_payload_bytes` (gRPC JSON/proto streams only; Arrow Flight streams do not enforce it and log a warning if it is set before `build_arrow()`).
- Added stream lifecycle logging to make recovery observable. The SDK now logs (at `info`) when recovery starts and how many records are pending, and when a recovered stream re-sends unacknowledged records and how many. Each failed stream-creation attempt is logged (at `warn`) with its attempt number and retryability, and a non-retryable failure logs (at `error`) how many records were left unacknowledged (these are retained for retrieval via `get_unacked_records`/`get_unacked_batches`). These counts now distinguish in-flight batches from the true record count they carry (a single `ingest_records` can be one batch but many records), and a terminal recovery failure now always emits a single `error` even when no records remain pending.
- `ZerobusSdkBuilder::application_name` is now normalized and validated in `build()`: the value is trimmed of surrounding whitespace, a blank value is ignored (the default `zerobus-sdk-rs/<version>` identifier is used), and a value that is not a valid `user-agent` header value (for example one containing a newline or other control byte) is rejected with `ZerobusError::InvalidArgument`. The validity rule mirrors `http::HeaderValue` exactly, so this rejects only values tonic would reject anyway — it surfaces the error early at `build()` as `InvalidArgument` instead of later as a channel-creation error on first connect. Centralizing this in the core means all wrapper SDKs inherit the same handling.

### Bug Fixes
- Redacted the OAuth authorization token from an error log and error message on the gRPC stream-setup path; a malformed token value is no longer written to logs.
- A UC token that cannot be encoded as an HTTP `authorization` header value is now rejected at mint time rather than cached, so it cannot poison the cache and fail every stream creation until its refresh window.
- Arrow Flight stream errors now preserve the server's gRPC status code instead of flattening it to `Unknown`. Previously a `FlightError` was wrapped via `tonic::Status::from_error`, which dropped the inner code, so non-retryable rejections (for example `PermissionDenied`) were misclassified as retryable and auth-rejection detection did not fire on the Arrow path.
- Fixed Arrow Flight streams over-splitting batches that were deserialized from Arrow IPC bytes. The zero-copy IPC reader makes every column buffer report its whole allocation size, so the Flight encoder's `split_batch_for_grpc_response` over-estimated batch size and split it into many small `FlightData` messages — inflating message counts and rendering IPC compression ineffective. The encoder now sizes batches with a slice-aware calculation (`ArrayData::get_slice_memory_size`) so already-sliced/IPC-decoded batches are measured accurately, with no extra data copy. Shipped via a vendored `arrow-flight` (`58.3.0`) referenced as a workspace `path` dependency (see `rust/third_party/arrow-flight`); fixes [arrow-rs#9388](https://github.com/apache/arrow-rs/issues/9388) / [#5352](https://github.com/apache/arrow-rs/issues/5352).

### Documentation

### Internal Changes

- Added `ZerobusStream::signal_shutdown` (crate-private), a `&self`-callable
  helper that flips `is_closed` and cancels the cancellation token. Lets
  `MultiplexedStream` tear down sub-stream background tasks from its poison
  path and `Drop` without needing `&mut`. JoinHandle reaping still happens in
  `close` or the existing `Drop` impl.
- Split `sdk/src/lib.rs` into per-concern modules (`sdk.rs`, `stream/grpc/`). No public API change — all `pub use` re-exports preserved. The new layout separates transport-agnostic logic (ingestion, ack tracking, teardown, callback dispatch) from gRPC-specific code (connection setup, sender/receiver tasks, supervisor) and places the gRPC transport under `stream/grpc/`, leaving room for `stream/arrow/` and a shared `stream/` core in follow-ups.

### Breaking Changes

### Deprecations

### API Changes

- Added `ZerobusSdkBuilder::token_cache_enabled(bool)` to enable or disable OAuth token caching (default enabled).
- Added `ZerobusSdkBuilder::token_refresh_buffer(Duration)` to configure how long before a cached token's expiry it is refreshed (default 5 minutes).
- Added `HeadersProvider::invalidate` with a default no-op implementation; the SDK calls it when the server rejects the supplied credentials so a provider can drop cached auth state. Existing trait implementations are unaffected.

## Release v2.2.2

### Major Changes

### New Features and Improvements

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v2.2.1

### Major Changes

### New Features and Improvements

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v2.2.0

### Major Changes

### New Features and Improvements

- Added a process-wide stream churn warning: logs a `WARN` when 100 or more streams for the same table are opened within a 60-second sliding window, which may indicate a "one stream per record" misuse pattern. Applies to `ZerobusStream` and `ZerobusArrowStream`. Set `ZEROBUS_SDK_WARNINGS_ENABLED=false` to suppress.

### Bug Fixes

### Documentation

### Internal Changes

- `DefaultTokenFactory` now requests OAuth tokens scoped to the `zerobuswrite` operation by including `"operations": ["zerobuswrite"]` in the token mint authorization details. Tightens token scope on the target table; transparent to callers using `ZerobusSdkBuilder::oauth(...)`.

### Breaking Changes

### Deprecations

### API Changes

## Release v2.1.1

### Major Changes

### New Features and Improvements

### Bug Fixes

- Fix the Arrow Flight example so it works against the prerequisite `orders`
  table — corrected the schema to `LargeUtf8` for `STRING`,
  `Timestamp(Microsecond, Some("UTC"))` for `TIMESTAMP`, and `nullable: true`.
  All four `examples/{json,proto}/{batch,single}.rs` now use
  `timestamp_micros()` so `created_at` / `updated_at` land at the current
  time instead of January 1970 (the server stores any int64 in a TIMESTAMP
  column without unit validation).

### Documentation

- Enable `all-features` on docs.rs so `arrow-flight` and `zeroparser` are
  visible. Re-export `TimeUnit` from the SDK root.
- Refresh `rust/README.md`: correct `prost` / `tokio` versions in the
  install snippet, fix the schema-tool build command, advertise the
  `arrow-flight` Beta feature, and update Repository Structure.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v2.1.0

### Major Changes

### New Features and Improvements

- **`zeroparser` (opt-in Cargo feature): zero-copy, descriptor-driven
  protobuf parser** for ingestion paths where the schema is only known at
  runtime. Exposes `databricks_zerobus_ingest_sdk::zeroparser`. Off by
  default; see `sdk/src/zeroparser/README.md`.

### Bug Fixes

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v2.0.1

### Major Changes

### New Features and Improvements

### Bug Fixes

- **Arrow Flight: fix race condition causing stale wire offsets after non-close-signal
  recovery.** When a stream broke via a server error or ack timeout (rather than a graceful
  close signal), the supervisor did not set the ingest-pause gate before starting reconnect.
  A concurrent `ingest_batch` call could send a batch with a pre-recovery wire offset,
  which the server rejects with error code 4002 (`NonIncrementalOffset`), exhausting
  recovery retries and failing the entire stream. Fix: set `is_paused = true` immediately
  when entering the retriable-error retry branch, symmetric with the existing close-signal
  path.

- **Arrow Flight: restore automatic batch chunking at 2 MiB.** Reverted the manual
  zero-copy IPC encoding introduced in v2.0.0 back to `FlightDataEncoderBuilder`, which
  automatically chunks large `RecordBatch` values at 2 MiB. The zero-copy refactor had
  removed this chunking, causing large batches to exceed the server's message size limit of 10MB and be rejected. `ingest_ipc_batch` now deserialises IPC bytes into a `RecordBatch`
  before encoding, so it correctly benefits from the same chunking and supports streams
  with `ipc_compression` enabled.

### Documentation

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v2.0.0

### New Features and Improvements

- **Arrow Flight ingestion promoted to Beta**: The `arrow-flight` feature
  (`ZerobusArrowStream`, `ArrowStreamConfigurationOptions`, and related types)
  is no longer labelled experimental/unsupported. The API is stabilising but
  may still change before reaching GA.
- **Arrow schema from UC schema** (feature `arrow-flight`):
  `schema::arrow_schema_from_uc_columns` and `schema::arrow_schema_from_uc_schema`
  build an `arrow_schema::Schema` directly from Unity Catalog metadata, parallel
  to the existing `descriptor_from_uc_*` functions. Emits native Arrow types
  (`Date32`, `Timestamp(Microsecond, ..)`, `LargeUtf8`, `LargeBinary`,
  `Map("entries", Struct{keys,values})`) matching the canonical Arrow schema
  the Databricks Arrow Flight server builds from Delta.
- **`ZerobusSdkBuilder::application_name`**: Set a custom application identifier
  appended to the HTTP `user-agent` header (sent on the underlying tonic
  `Endpoint`) on every request. The default `zerobus-sdk-rs/<version>` prefix
  is preserved for server-side telemetry, so the wire value becomes
  `zerobus-sdk-rs/<version> <application_name>`. The previous `x-zerobus-sdk`
  gRPC metadata header is no longer emitted; downstream consumers that parsed
  it should switch to reading `user-agent`.
- **`ZerobusSdkBuilder::sdk_identifier`**: Override the SDK prefix of the
  HTTP `user-agent` header, replacing the default `zerobus-sdk-rs/<version>`.
  Intended for wrapper SDKs that need to replace the SDK identification; most
  callers should prefer `application_name`, which preserves the SDK version
  prefix. When both are set, `application_name` is still appended, so the wire value becomes `<sdk_identifier> <application_name>`.

### Bug Fixes

- Corrected the values returned by the C FFI `zerobus_get_default_config()`
  for `callback_max_wait_time_ms` / `has_callback_max_wait_time_ms`. The
  function previously reported `0 / false` (i.e., "no callback timeout"),
  while the actual Rust SDK default is `Some(5000ms)`. The C-side defaults
  now correctly mirror the Rust defaults (`5000 / true`).

### Documentation

- Updated `rust/README.md`, `rust/examples/README.md`,
  `rust/examples/json/README.md`, and `rust/examples/proto/README.md` to
  remove all references to the deleted future-based APIs. The
  "Future-based API (Deprecated)" example sections and the deprecated
  method entries in the API Reference were removed.
- Added an Arrow Flight example under `examples/arrow/` (`example_arrow`)
  demonstrating both `ingest_batch` (RecordBatch) and `ingest_ipc_batch`
  (Arrow IPC bytes).

### Internal Changes

- Consolidated Cargo workspace dependencies under `[workspace.dependencies]`
  in `rust/Cargo.toml`; member crates now use `dep.workspace = true` so
  versions are pinned in one place.
- Collapsed the four example packages (`example_json_{single,batch}`,
  `example_proto_{single,batch}`) into two packages,
  `rust-examples-json` and `rust-examples-proto`, each exposing two
  `[[example]]` targets. Examples are invoked as
  `cargo run -p rust-examples-json --example json_{single,batch}` and
  `cargo run -p rust-examples-proto --example proto_{single,batch}`.
- Bumped `prost` and `prost-types` from 0.13 to 0.14; `prost-reflect` from
  0.14 to 0.16. Public APIs that name `prost::Message` (e.g.
  `ProtoMessage<T: prost::Message>`) now require callers to use prost 0.14
  messages.
- Bumped `tonic` from 0.13 to 0.14. The 0.14 release splits code generation
  into separate crates: build-time codegen now uses `tonic-prost-build`
  (replacing `tonic-build`), and the runtime depends on the new
  `tonic-prost` crate for the prost codec. `sdk/build.rs`, `tests/build.rs`,
  and `tools/generate_files/src/generate.rs` were updated accordingly.
- Bumped Arrow crates (`arrow-flight`, `arrow-array`, `arrow-schema`,
  `arrow-ipc`) from 56.2.0 to 58.2. Switched `IpcDataGenerator::encoded_batch`
  to the non-deprecated `encode` API which takes an explicit
  `CompressionContext`.
- Raised minimum-version floors on several non-breaking dependencies to
  current latest minor: `tokio` 1.42 → 1.52, `tokio-stream` 0.1.16 →
  0.1.18, `tokio-util` 0.7.17 → 0.7.18, `once_cell` 1.19 → 1.21,
  `bytes` 1 → 1.11, `tempfile` 3.21 → 3.27, `clap` 4 → 4.6,
  `urlencoding` 2 → 2.1.
- Migrated the FFI and JNI crates off the deleted stream-creation methods.
  Both wrappers now build streams via `StreamBuilder`. Default config in
  `zerobus_get_default_config()` / `zerobus_arrow_get_default_config()`
  now reads `stream_options::defaults::*` constants directly instead of
  constructing `*ConfigurationOptions` (no longer needed at the FFI layer).
  No C ABI or JNI signature changes.
- FFI and JNI no longer construct `StreamConfigurationOptions` /
  `ArrowStreamConfigurationOptions`. They read C/Java struct fields
  directly and apply each via builder setters.

### Breaking Changes

- Removed `ZerobusSdk::create_stream()` (in deprecation since v1.3.0).
  Use `sdk.stream_builder().table(name).oauth(id, secret).json()` /
  `.compiled_proto(desc).build().await` instead. Removed from all
  examples, documentation, and tests.
- Removed `ZerobusSdk::create_stream_with_headers_provider()` (in
  deprecation since v1.3.0). Use
  `sdk.stream_builder().table(name).headers_provider(p).json()` /
  `.compiled_proto(desc).build().await` instead. Removed from all
  examples, documentation, and tests.
- Removed `ZerobusSdk::create_arrow_stream()` _(feature `arrow-flight`)_
  (in deprecation since v1.3.0). Use
  `sdk.stream_builder().table(name).oauth(id, secret).arrow(schema).build_arrow().await`
  instead. Removed from all examples, documentation, and tests.
- Removed `ZerobusSdk::create_arrow_stream_with_headers_provider()`
  _(feature `arrow-flight`)_ (in deprecation since v1.3.0). Use
  `sdk.stream_builder().table(name).headers_provider(p).arrow(schema).build_arrow().await`
  instead. Removed from all examples, documentation, and tests.
- Removed `ZerobusStream::ingest_record()` (in deprecation since v0.4.0).
  Use `stream.ingest_record_offset(payload).await?` followed by
  `stream.wait_for_offset(offset).await?` to wait for acknowledgment.
  Removed from all examples, documentation, and tests.
- Removed `ZerobusStream::ingest_records()` (in deprecation since v0.4.0).
  Use `stream.ingest_records_offset(payloads).await?` followed by
  `stream.wait_for_offset(offset).await?`. Removed from all examples,
  documentation, and tests.
- Removed `ZerobusSdk::new()` (in deprecation since v0.5.0). Use
  `ZerobusSdk::builder().endpoint(...).unity_catalog_url(...).build()?`
  instead.
- Removed the `ZerobusSdk::use_tls` field (in deprecation since v0.5.0).
  TLS is controlled via `ZerobusSdkBuilder::tls_config(...)`. The C FFI
  `zerobus_sdk_set_use_tls()` function is retained as a no-op for ABI
  compatibility.
- Removed the `test_proto_stream_creation_without_descriptor_fails` test
  — the typestate `StreamBuilder` makes that scenario impossible at
  compile time.
- Added `#[non_exhaustive]` to `StreamConfigurationOptions`. External
  crates can no longer construct the struct via struct-literal syntax;
  all configuration must go through `StreamBuilder` setters. Field reads
  via `stream.options.*` are unaffected. Adding new config fields in
  future releases is now non-breaking.
- Added `#[non_exhaustive]` to `ArrowStreamConfigurationOptions`. Same
  semantics as above; reads via `stream.options().*` are unaffected.
- Added `#[non_exhaustive]` to `ZerobusError`, `StreamType`, and
  `SchemaError` enums. External `match` expressions on these types now
  require a `_ =>` wildcard arm. Adding new variants is non-breaking.
- Added `#[non_exhaustive]` to `ZerobusSdk`, `ZerobusStream`, and
  `ZerobusArrowStream` structs. Adding new fields to these top-level
  handle types is non-breaking.
- `TableProperties` and `ArrowTableProperties` are now `pub(crate)` and
  no longer part of the public API. They are only used internally by
  `StreamBuilder`; after the deletion of the deprecated
  `create_*_stream()` methods there are no external constructors.
- Removed `ZerobusArrowStream::table_properties()` getter (returned the
  now-private `ArrowTableProperties`). Use the existing `table_name()`
  and `schema()` getters instead.
- Major-version bumps of `prost` (0.13 → 0.14), `tonic` (0.13 → 0.14),
  `prost-reflect` (0.14 → 0.16), and the Arrow crates (56 → 58). Downstream
  consumers that directly handle SDK-exported `prost::Message` or
  `arrow_array::RecordBatch` values must move to the matching major
  versions of those crates.

## Release v1.3.0

### New Features and Improvements

- **Arrow Flight — graceful stream close**: When the server signals that the stream will close, the SDK enters a paused state: it stops sending new batches, drains in-flight acknowledgments up to a configurable wait, then recovers.
- **`stream_paused_max_wait_time_ms`** on `ArrowStreamConfigurationOptions`: Optional cap (milliseconds) on how long to wait during that paused phase (`None` = use full server duration, `Some(0)` = recover immediately, `Some(x)` = wait up to `min(x, server_duration)`).
- Added `ZerobusSdkBuilder::connector_factory` for programmatic proxy
  configuration. Callers can install a `ConnectorFactory` (a
  `Fn(&str) -> Option<ProxyConnector>` closure) that fully overrides the
  default env-var proxy detection — useful for embedders that already model
  proxy config in their own configuration system (e.g. Vector's `ProxyConfig`).
  When no factory is installed, the existing `grpc_proxy` / `https_proxy` /
  `http_proxy` env-var behavior is unchanged.
- The env-var proxy path now supports `https://` proxy URLs. The client→proxy
  hop does a TLS handshake using the system trust store; the CONNECT tunnel
  still carries raw TCP so tonic applies end-to-end TLS to the target endpoint
  on top.
- **`StreamBuilder` API**: New fluent builder for creating ingestion streams.
  Setters can be called in any order; the builder validates at `build()` time
  that both authentication and format have been configured.

### Bug Fixes

- **gRPC / HTTP/2 teardown on close and recovery**: Receive and send tasks now shut down with a per-stream `CancellationToken`, bounded waits before `abort`, and a separate `recv_drain_token` on the receiver. This avoids racing **`RST_STREAM` / `CANCEL`** from the client against **`END_STREAM`** from the server—failure modes that could show up as HTTP/2 protocol errors or broken pipe on the server.
- After the inbound receive loop exits, the response-stream drain is now split by exit reason: the close path (`recv_drain_token`) drains **inline** so the server sees `END_STREAM` before the client process exits and the runtime tears down; the recovery / error paths drain in a **detached** task so `flush()` and stream recovery aren't delayed.
- **`StreamBuilder::stream_paused_max_wait_time_ms`**: Now updates Arrow stream settings (`arrow_config`) as well as JSON/proto gRPC settings, so `.build_arrow()` respects this option (previously only JSON/proto streams saw the value).

### Internal Changes

- Reduced log verbosity in `wait_for_offset` / `wait_for_acks` polling loops.
  Per-iteration progress logs are now emitted at `trace` level, and the
  one-shot "completed" log is now at `debug` level (previously `info`). This
  removes repeated `info`-level noise observed when callers wait for flushes
  or graceful close.

### Deprecations

- **`ZerobusSdk::create_stream()`**: Use `sdk.stream_builder(table).oauth(id, secret).json().build().await` instead
- **`ZerobusSdk::create_stream_with_headers_provider()`**: Use `sdk.stream_builder(table).headers_provider(p).json().build().await` instead
- **`ZerobusSdk::create_arrow_stream()`**: Use `sdk.stream_builder(table).oauth(id, secret).arrow(schema).build_arrow().await` instead
- **`ZerobusSdk::create_arrow_stream_with_headers_provider()`**: Use `sdk.stream_builder(table).headers_provider(p).arrow(schema).build_arrow().await` instead

### API Changes

- New public exports: `ProxyConnector`, `ConnectorFactory`, `StreamBuilder`.
- New builder method: `ZerobusSdkBuilder::connector_factory`.
- New entry point: `ZerobusSdk::stream_builder()`.
- Changed `ZerobusSdk` fields `workspace_id` and `tls_config` to `pub(crate)` visibility (no public API impact).

## Release v1.2.0

### Major Changes

- **License: Migrated from the Databricks License to the Apache License 2.0**

### New Features and Improvements

- Added the `schema` module with `descriptor_from_uc_columns` /
  `descriptor_from_uc_schema`, which convert a Unity Catalog table schema
  (including nested `STRUCT`, `ARRAY`, and `MAP` columns via `type_json`) into
  a `prost_types::DescriptorProto` that can be passed to
  `TableProperties::descriptor_proto`. Enables building descriptors at runtime
  without pre-generating `.proto` files.

### Internal Changes

- The `generate_files` CLI tool now delegates schema → descriptor conversion
  to the SDK's new `schema` module instead of its own hand-rolled DDL-string
  parser, and renders the resulting `DescriptorProto` back to proto2 text.

### Breaking Changes

- `generate_files`: the emitted `.proto` files have changed shape for
  non-trivial schemas. Consumers regenerating existing files should expect:
  - Field numbers now follow Unity Catalog's `position + 1` (so gaps from
    `DROP COLUMN` under Delta column-mapping are preserved) instead of the
    previous 1,2,3… sequential numbering with a 19000-range skip.
  - Nested struct messages use path-based names (e.g. `OuterInner` instead of
    `Inner`) and are emitted hierarchically inside their parent message.
  - Struct field nullability now honors Unity Catalog's `nullable` flag
    instead of being forced to `optional`.

## Release v1.1.0

### New Features and Improvements

- **[Experimental Arrow Flight] Zero-copy IPC ingestion via `ingest_ipc_batch`**: Added `ZerobusArrowStream::ingest_ipc_batch(Bytes)` for FFI callers (Go, Python, Java, TypeScript) that already hold Arrow IPC stream bytes. Raw bytes are forwarded directly to the Flight wire format without deserialising to a `RecordBatch` and re-serialising, eliminating one IPC round-trip per batch compared to `ingest_batch`. The existing `ingest_batch` API is unchanged.

### Bug Fixes

- Fixed proto generation tool to skip reserved field numbers 19000-19999 for tables with more than 19000 columns

## Release v1.0.1

### Bug Fixes

- Fixed TLS certificate validation failure when behind corporate VPN/proxy with MITM certificates (e.g., GlobalProtect). Changed `reqwest` TLS configuration from `rustls-tls` to `rustls-tls-native-roots` + `rustls-tls-webpki-roots`, so the SDK now loads CA certificates from the OS native trust store (respecting `SSL_CERT_FILE` and system certificate stores) while keeping bundled Mozilla roots as a fallback for minimal environments.

### New Features and Improvements

- Exported `OAuthHeadersProvider` in the public API, allowing clients to directly construct and use the built-in OAuth 2.0 headers provider.

## Release v1.0.0

GA release of the Databricks Zerobus Ingest SDK for Rust.

### New Features and Improvements

- Added HTTP proxy support via standard environment variables (`grpc_proxy`, `https_proxy`, `http_proxy`), following gRPC core conventions. Proxied connections use HTTP CONNECT tunneling with end-to-end TLS. Supports `no_grpc_proxy` / `no_proxy` for bypass rules.

### Deprecations

### Bug Fixes

- Fixed a rare race condition in `wait_for_offset_internal` where the actual server error (e.g., `InvalidArgument`) was lost and replaced by a generic `StreamClosedError`. This occurred when `error_rx.changed()` fired but `is_closed` had not yet been set by the supervisor, causing the error to be missed on the next loop iteration.

## Release v0.6.0

### New Features and Improvements

- **Automatic `https://` scheme prepending**: Endpoints without a scheme now automatically get `https://` prepended. Previously, schemeless endpoints would fail with `InvalidUri` (builder) or fail to extract the workspace ID (deprecated `new()` constructor).

### Documentation

- Updated all examples to consistently include `https://` in endpoint URLs

## Release v0.5.0

### New Features and Improvements

- **Builder Pattern for SDK Initialization**: Added `ZerobusSdk::builder()` for fluent SDK configuration
  - `.endpoint()` - Set the Zerobus endpoint (~~scheme is optional, defaults work with or without `https://`~~ `https://` is required; schemeless endpoints are auto-prepended since v0.6.0)
  - `.unity_catalog_url()` - Set the Unity Catalog URL (optional when using custom headers providers)
  - `.tls_config()` - Provide a custom `TlsConfig` implementation (defaults to `SecureTlsConfig`)
- **Configurable TLS via `TlsConfig` trait**: TLS is now configured through a strategy pattern
  - `SecureTlsConfig` (default) - Production TLS with system CA certificates
  - `NoTlsConfig` - No-op TLS for testing with plaintext `http://` endpoints (requires `testing` feature)
  - Implement `TlsConfig` trait for custom certificate handling
- **SDK Identifier Header**: Renamed `user-agent` header to `x-zerobus-sdk` for clearer SDK identification in gRPC metadata
- **Type Widening for Record Ingestion**: Added wrapper types for record ingestion
  - **`ProtoMessage<T>`**: SDK handles encoding - pass any `prost::Message` directly
  - **`JsonValue<T>`**: SDK handles serialization - pass any `serde::Serialize` type directly
  - **`ProtoBytes`**: Client handles encoding - explicit wrapper for pre-encoded protobuf bytes
  - **`JsonString`**: Client handles serialization - explicit wrapper for pre-serialized JSON strings
  - **Backward compatible**: existing code using `Vec<u8>` and `String` continues to work
  - Works with both single record and batch ingestion methods

### Deprecations

- **`ZerobusSdk::new()`**: Use `ZerobusSdk::builder()` instead
- **`ZerobusSdk.use_tls` field**: TLS is now controlled via the `TlsConfig` trait passed to the builder

### Bug Fixes

- **[Experimental] Record-based acknowledgment tracking for Arrow Flight streams**: Added cumulative record counting to support proper ack tracking and correct recovery when batches are auto-chunked.

### Documentation

- Reorganized examples directory structure: `json/single`, `json/batch`, `proto/single`, `proto/batch`
- Added separate README files for JSON and Protocol Buffers examples with comprehensive documentation
- Updated all examples to demonstrate three data-passing approaches: auto-encoding/serializing wrappers, pre-encoded/serialized wrappers, and backward-compatible raw types

### Internal Changes

### API Changes

- **Added `ZerobusSdkBuilder`** for fluent SDK configuration (replaces `ZerobusSdk::new()`)
- **Added `TlsConfig` trait** with `SecureTlsConfig` (default) and `NoTlsConfig` (behind `testing` feature)
- **Renamed header** from `user-agent` to `x-zerobus-sdk` in gRPC metadata
- **Added type widening wrapper types** (backward compatible):
  - Added `ProtoMessage<T: prost::Message>` - SDK handles encoding for protobuf messages
  - Added `JsonValue<T: serde::Serialize>` - SDK handles serialization for JSON objects
  - Added `ProtoBytes` - for pre-encoded protobuf bytes (client handles encoding)
  - Added `JsonString` - for pre-serialized JSON strings (client handles serialization)
  - All new types implement `Into<EncodedRecord>` for seamless integration
  - Existing `Vec<u8>` and `String` types continue to work (backward compatible)

## Release v0.4.0

### New Features and Improvements

- **Acknowledgment Callbacks**: Added callback support for receiving notifications when records are acknowledged
  - New `AckCallback` trait with `on_ack()` and `on_error()` methods
  - Configurable via `ack_callback` field in `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions`

- Added support for `TINYINT/BYTE`, `TIMESTAMP_NTZ`, and `VARIANT` data types in the proto generation tool

- **Alternative Ingestion API with Direct Offset Return**: Added `ingest_record_offset()` and `ingest_records_offset()` methods
  - Return `OffsetId` (logical offset) directly as an integer (after queuing) instead of wrapping it in a Future
  - Can be used with new `wait_for_offset()` method to block on acknowledgment when needed
  - Allows decoupling record ingestion from acknowledgment tracking
  - Useful for scenarios where you want to collect offsets and wait on them selectively

### Deprecations

- **Deprecated `ingest_record()` and `ingest_records()` methods**: Use `ingest_record_offset()` and `ingest_records_offset()` instead
  - The new methods return offsets directly (after queuing) without Future wrapping for a cleaner API
  - Use with `wait_for_offset()` to explicitly wait for acknowledgments when needed
  - Old methods will continue to work but may be removed in a future version

### Bug Fixes

- Improved error propagation in `wait_for_offset()` and `flush()`: errors from the server are now detected and returned immediately instead of waiting for timeout, providing faster feedback and more accurate error messages

- Improved error classification in OAuth token retrieval: 5xx server errors and network failures are now retryable, while 4xx client errors (invalid credentials, etc.) are non-retryable

### Documentation

### Internal Changes

- Refactored `wait_for_offset_internal` to remove unnecessary double loop
- Optimized gRPC channel reuse: `ZerobusSdk` now reuses a single gRPC channel across multiple stream creations instead of creating a new channel for each stream, improving connection efficiency and reducing resource overhead
- Enhanced background tasks with `is_closed` checks and proper error broadcasting to the shared error channel, ensuring timely shutdown and accurate error reporting

- Added `user-agent` header to all gRPC requests for SDK version tracking

- Refactored `flush()` and `wait_for_offset()` to share common waiting logic via `wait_for_offset_internal()`, reducing code duplication and ensuring consistent behavior

- Improved graceful close mechanism: when server signals stream closure, SDK now continues processing acknowledgments for in-flight records while pausing new record transmission until timeout.

### API Changes

- [**BREAKING**] Added `callback_max_wait_time_ms` to `StreamConfigurationOptions` to limit how long callbacks may run after stream closure (`None` = infinite, `Some(x)` = `x` ms).
- Added `ack_callback: Option<Arc<dyn AckCallback>>` field to `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions` for acknowledgment callbacks
- Added `AckCallback` trait with `on_ack(offset_id)` and `on_error(offset_id, error_message)` methods

- Added Arrow IPC compression support via `ipc_compression: Option<CompressionType>` in `ArrowStreamConfigurationOptions` (supports `LZ4_FRAME` and `ZSTD`, default: `None`)
- **[BREAKING]** Changed `ZerobusArrowStream::ingest_batch()` to return `OffsetId` directly instead of `Future<Output = OffsetId>`. Use `wait_for_offset(offset)` to explicitly wait for acknowledgment
- Added `ZerobusArrowStream::wait_for_offset()` method to wait for acknowledgment of a specific offset
- Added `is_closed` check at the beginning of `flush()` for both `ZerobusStream` and `ZerobusArrowStream`

- Added `ingest_record_offset()` method to `ZerobusStream` for direct offset return without Future wrapping
- Added `ingest_records_offset()` method to `ZerobusStream` for batch ingestion with direct offset return
- Added `wait_for_offset()` method to `ZerobusStream` to wait for acknowledgment of a specific offset

- [**BREAKING**] Added `stream_paused_max_wait_time_ms` to `StreamConfigurationOptions` to configure maximum wait time during graceful stream close (`None` = wait for full server duration, `Some(0)` = immediate recovery, `Some(x)` = wait up to min(x, server_duration) milliseconds)

## Release v0.3.0

### New Features and Improvements

- **Arrow Flight Ingestion (Experimental)**: Added experimental Arrow Flight support for high-throughput Apache Arrow record batch ingestion
  - Opt-in feature: enable with `features = ["arrow-flight"]` in Cargo.toml
  - Transmits Arrow RecordBatches in native IPC format (no format conversion required)
  - Same recovery and retry semantics as gRPC streams
  - **Note**: This feature is currently experimental and unsupported

## Release v0.2.0

### New Features and Improvements

- **Batch Ingestion API**: Added `ingest_records()` method for ingesting multiple records at once
  - All-or-nothing semantics: entire batch succeeds or fails as a unit
  - Ingesting an empty batch is a no-op.
- **JSON Serialization Support**: Added support for JSON record serialization alongside Protocol Buffers (default)
  - No protobuf schema compilation required
- Added `HeadersProvider`, a trait for flexible authentication strategies
- Implemented `OAuthHeadersProvider` for OAuth 2.0 Client Credentials flow (default authentication method used by `create_stream()`)

### Bug Fixes

### Documentation

- Added JSON and protobuf serialization examples for batch ingestion
- Enhanced API Reference with batch ingestion documentation
- Added JSON and protobuf serialization examples
- Updated README's.
- Enhanced API Reference with JSON mode documentation
- Added Azure workspace and endpoint URL examples

### Internal Changes

- [**BREAKING**] Changed backpressure mechanism to track in-flight requests instead of in-flight records

### API Changes

- [**BREAKING**] changed `max_inflight_records` to `max_inflight_requests` in `StreamConfigurationOptions` as we now track in-flight requests
- [**BREAKING**] `get_unacked_records()` method now returns `impl Iterator<Item = EncodedRecord>` instead of `Vec<Vec<u8>>` - flattens all batches into individual records
- Added `get_unacked_batches()` method to `ZerobusStream` that returns `Vec<EncodedBatch>` to preserve batch structure - records ingested together remain grouped
- Added `ingest_records()` method to `ZerobusStream` for bulk record ingestion
- `recreate_stream` method in `ZerobusSdk` now accepts a reference to a stream, instead of taking ownership of it.
- `TableProperties` struct now has `descriptor_proto` field as optional (**breaking change**).
- Added `HeadersProvider` trait for custom header strategies
- Added `OAuthHeadersProvider` struct for OAuth 2.0 authentication with Databricks OIDC endpoint
- Added `create_stream_with_headers_provider` method to `ZerobusSdk` for custom authentication header providers

## Release v0.1.1

- Added comprehensive API documentation and fixed Cargo.toml metadata for crates.io publication

## Release v0.1.0

Initial release of the Databricks Zerobus Ingest SDK for Rust.

### API Changes

- Added `ZerobusSdk` struct for creating ingestion streams.
- Added `ZerobusStream` struct for managing the stateful gRPC stream.
- The `ingest_record` method returns a future that resolves to the record's acknowledgment offset.
- Added `TableProperties` for configuring the target table schema and name.
- Added `StreamConfigurationOptions` for fine-tuning stream behavior like recovery and timeouts.
- Added `ZerobusError` enum for detailed error handling, including a `is_retryable()` method.
- The SDK is built on `tokio` and is fully asynchronous.
