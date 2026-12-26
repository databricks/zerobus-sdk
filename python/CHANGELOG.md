# Version changelog

## Release v1.13.0

### Major Changes

### New Features and Improvements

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
  record of a new persistent stream (Beta, like the rest of persistent streams).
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

- Persistent streams are now in Beta. The API can still change in a minor release.

- Built on Rust SDK 3.5.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.5.0.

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

## Release v1.12.0

### Major Changes

### New Features and Improvements

- Added personal access token (PAT) authentication (Private Preview). PAT
  authentication for Zerobus requires server-side enablement.
  Pass `auth=PersonalAccessToken(token)` to `create_stream()` (sync and async), or call
  `personal_access_token(token)` on the persistent stream builder, to authenticate with
  a Databricks PAT created with the `zerobus` API scope. The token stays in the Rust
  core, so no Python callback runs per request, and it is never shown in `repr()`. It
  is compiled into the wheel; no extra is needed. See `examples/sync_example_pat.py`.

### Bug Fixes

### Documentation

- Built on Rust SDK 3.3.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.3.0.
- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, proto generator, and API docs link to it instead
  of repeating cloud-specific URLs.
- The examples exit with an error naming the missing environment variable instead of
  falling back to placeholder values.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

- Added `PersonalAccessToken`, exported from `zerobus` and `zerobus.sdk.shared`. It
  raises `ValueError` for an empty token (Private Preview).
- `create_stream(auth=...)` now accepts a `PersonalAccessToken` as well as a
  `FederatedToken`. As before, `auth=` cannot be combined with
  `client_id`/`client_secret` (Private Preview).
- Added `PersistentStreamBuilder.personal_access_token(token)`, taking the token string or
  a `PersonalAccessToken`. It replaces an earlier `oauth()` or `headers_provider()` call,
  and they replace it (Private Preview).

## Release v1.11.0

### Major Changes

### New Features and Improvements

- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `ArrowStreamConfigurationOptions.ipc_compression` defaults to
  `IPCCompression.ZSTD` instead of `IPCCompression.NONE`. To keep sending
  uncompressed payloads, pass `ipc_compression=IPCCompression.NONE`.
- Added persistent (Eos) streams. Call `sdk.persistent_stream_builder()` on the sync or
  async `ZerobusSdk`, set the table, authentication (`oauth()` or `headers_provider()`),
  and record format (`json()` or `compiled_proto()`), then call `build()` to create a stream
  or `resume(stream_id)` to reconnect to one. A persistent stream records its identity and
  committed offset on the server, so delivery into Delta stays exactly-once across restarts.
  Persistent streams do not support the Avro format or external-IdP federation. This API is
  experimental because the persistent stream API in the Rust core is in development.

### Bug Fixes

- Updated the native extension's transitive `rustls-webpki` to 0.103.16 and
  `webpki-roots` to 1.0.11, which stop trusting the compromised eMudhra (emSign)
  CAs.
- The package now requires `certifi>=2026.10.19`. `generate_proto` sends OAuth
  client credentials through `requests`, which trusts the installed `certifi`
  bundle. This version drops the emSign ECC Root CA - G3 root.

### Documentation

- Built on Rust SDK 3.0.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.0.0.
  Rust 3.0.0 breaking changes (Arrow 60 type mixing, `tonic` types leaving the
  public API, `TlsConfig`, generated gRPC types, and `EncodedBatch` storage)
  do not change the Python public API.

### Internal Changes

- Updated `certifi` to 2026.10.19 and, on Python 3.10+, `pip` to 26.2.2 in
  `requirements-dev.lock`; both drop the emSign ECC Root CA - G3 root.

### Breaking Changes

### Deprecations

### API Changes

- Added `PersistentStreamBuilder` and `PersistentStream` to `zerobus.sdk.sync` and
  `zerobus.sdk.aio`, and `ZerobusSdk.persistent_stream_builder()`. `PersistentStream` has
  `stream_id`, `resume_watermark`, `is_closed`, `ingest_record_offset()`,
  `ingest_records_offset()`, `wait_for_offset()`, `flush()`, and `close()`.

## Release v1.10.0

### Major Changes

### New Features and Improvements

- Added `FederatedToken` for external-IdP (for example Entra ID) authentication.
  Pass `auth=FederatedToken(idp_token_supplier=..., databricks_client_id=...)`
  to `create_stream` and the SDK exchanges the external IdP token for a
  Zerobus-scoped Databricks token (RFC 8693 token exchange), caching and
  refreshing it. Supports account-level federation (omit `databricks_client_id`,
  identity synced via Automatic Identity Management) and workload identity
  federation (set `databricks_client_id` to the service principal, no secret).
  The `idp_token_supplier` callback may be synchronous or asynchronous. A
  transient failure in the callback (it raised) surfaces as a retryable
  `ZerobusException`, matching OAuth mint failures; caller misuse (a non-string
  return, or an async callback on the sync SDK) surfaces as a non-retryable
  `NonRetriableException`. Under account-level federation the shared token cache
  is partitioned by `FederatedToken` identity, so two different identities used
  from one `ZerobusSdk` do not collide and serve each other's token, while
  reusing the same `FederatedToken` across streams keeps its cached token shared
  — no partition key to pass. Existing `client_id`/`client_secret` and
  `headers_provider` calls are unchanged.
- Added an optional `HeadersProvider.invalidate()` hook (a no-op on the base class)
  and forwarded it through the Python bridge, so a custom provider can drop cached
  auth state when the server rejects a token.

### Bug Fixes

- Avro encoding of `fixed(16)` + `logicalType: "uuid"` columns now writes 16 raw
  bytes instead of a hyphenated string (from Rust SDK 2.11.0).

### Documentation

- Built on Rust SDK 2.11.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.11.0.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v1.9.0

### Major Changes

### New Features and Improvements
- Add Avro record format support. Create an Avro stream with `TableProperties(..., avro_schema=json_schema)`; records can be passed as dicts (encoded via fastavro — install the `avro` extra) or pre-encoded bytes (no extra needed).
- `TableProperties` exposes a read-only `record_format` property (`"proto"`, `"json"`, or `"avro"`).

- JSON and protobuf streams now use a dedicated gRPC connection by default.
  Pass `connection_per_stream=False` to the synchronous or asynchronous
  `ZerobusSdk` constructor to share one HTTP/2 connection across streams.

### Bug Fixes
- Records are now coerced strictly by the stream's declared format instead of being inferred from each payload's type. A payload that doesn't match the stream — e.g. a `str` on a proto stream — now raises `TypeError` rather than being silently mis-encoded.

### Documentation
- Built on Rust SDK 2.9.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.9.0.

### Internal Changes

### Breaking Changes
- `StreamConfigurationOptions.record_type` was previously ignored; it is now validated against the format inferred from `TableProperties`. An explicit `record_type` that disagrees — e.g. `RecordType.PROTO` on a table with no descriptor (a JSON stream), or `RecordType.JSON` on a descriptor table — now raises `ValueError` at stream creation. Migration: omit `record_type` (it defaults to `RecordType.UNSPECIFIED`), or set it to match `TableProperties.record_format`.

### Deprecations

### API Changes
- `RecordType` gains `UNSPECIFIED` (the default for `StreamConfigurationOptions.record_type`) and `AVRO`. When set to a value other than `UNSPECIFIED`, `record_type` is validated against the stream's schema and must agree with it.

## Release v1.8.0

### Major Changes

### New Features and Improvements

- Promoted Arrow Flight ingestion to general availability across its APIs,
  documentation, and examples.

### Bug Fixes

### Documentation

- Built on Rust SDK 2.8.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.8.0.

### Internal Changes

### Breaking Changes

### Deprecations

### API Changes

## Release v1.7.0

### Major Changes

### New Features and Improvements

### Bug Fixes

- Map non-retryable Rust errors to `NonRetriableException` instead of always
  raising `ZerobusException`. Retryability follows `ZerobusError::is_retryable()`
  (invalid credentials, missing table, schema/argument errors, and other fatal
  conditions). `NonRetriableException` remains a subclass of `ZerobusException`.

### Documentation

- Corrected README, example, and docstring snippets for record-format selection,
  exception handling, recovery, iterator return values, custom headers, async
  contexts, and durability-aware throughput measurement.
- Documented that `get_unacked_records()` and `recreate_stream()` require an already
  closed stream. An enqueue failure leaves the stream active and that payload was
  never queued, so it is not recovered; close first only to inspect records that
  were already accepted.
- Removed nowait APIs from featured examples. Those calls spawn detached tasks and
  are not safely synchronized with `flush()`. Recommend `ingest_records_offset()`
  plus one `flush()` for bulk ingestion.
- Built on Rust SDK 2.7.1. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.7.1.

### Internal Changes

- The Python release workflow can optionally import laptop-built macOS wheels from
  a GitHub Release when CI has no macOS runners.

### Breaking Changes

### Deprecations

### API Changes

## Release v1.6.1

### Bug Fixes

- Fix `ZerobusStream.wait_for_offset(offset)` raising `TypeError: missing 1 required positional argument: 'timeout_sec'` on the synchronous record stream (issue #726). The PyO3 0.20 → 0.29 upgrade dropped the implicit `None` default for `Option<T>` arguments, which silently made `timeout_sec` required. Restored the default via `#[pyo3(signature = ...)]`. The same fix restores optional arguments on `RecordAcknowledgment.wait_for_ack`, `ZerobusSdk.create_stream`, and `ZerobusSdk.create_stream_with_headers_provider`.

### Documentation

- Document `stream_paused_max_wait_time_ms` on `ArrowStreamConfigurationOptions` in the Arrow type stub so it matches the already-supported runtime option.

## Release v1.6.0

### New Features and Improvements

- Built on the monorepo Rust SDK (2.6.0+) via a path dependency (was crates.io
  2.3.1). Pulls in Arrow Flight improvements and fixes from Rust 2.4–2.6,
  including variant extension annotation options, invalid-ack watermark
  rejection, and rotation/ACK drain behavior. Direct Arrow dependencies are
  bumped from `58.x` to `59.1` to match the Rust SDK (Arrow 58 and 59 types
  cannot be mixed). Also picks up the vendored `arrow-flight` slice-aware
  batch-split fix (`rust/third_party/arrow-flight`, arrow-rs#9388 / #5352),
  which crates.io builds do not ship.

### Internal Changes

- `databricks-zerobus-ingest-sdk` is now
  `{ path = "../../rust/sdk", version = "2.6.0", features = ["arrow-flight"] }`
  so wheel builds compile against the local Rust core and its workspace
  `arrow-flight` path dependency.

## Release v1.5.0

### New Features and Improvements

- Added support for CPython 3.13 and 3.14. Both versions now run in CI, on Linux
  and on Windows.
- The `arrow` extra now selects `pyarrow` by Python version. pyarrow dropped
  CPython 3.9 before it added CPython 3.14, so no single version covers the range
  this SDK supports: 21.0.0 is the last release with 3.9 wheels and 22.0.0 is the
  first with 3.14 wheels. The extra now requires `pyarrow < 22.0` below Python
  3.14 and `pyarrow >= 22.0` from 3.14 up. Arrow ingestion works on 3.14; the
  previous `< 20.0` ceiling excluded every version that supports it.

### Bug Fixes

- Fixed a segmentation fault on CPython 3.14. The SDK used PyO3 0.20, which
  supports CPython up to 3.12. The wheel targets the stable ABI (`abi3`), so pip
  installed it on 3.14 and the process crashed when you created a `ZerobusSdk`.
  The bindings now use PyO3 0.29, which supports 3.14.
- `requires-python` is now `>=3.9,<3.15`, so pip no longer installs the SDK on a
  CPython version it has not been tested against. The package declared no upper
  bound before, which is what let pip pick the `abi3` wheel on 3.14 and crash
  rather than report that the version is unsupported. The bound moves up as each
  new CPython version is added to CI.
- Updated the native extension's transitive `quinn-proto`, `rustls-webpki`, and
  `rand` dependencies to patched releases.

### Internal Changes

- Migrated the PyO3 bindings from 0.20 to 0.29. This replaces the removed
  GIL-reference API with the `Bound<'py, T>` API, renames `Python::with_gil` to
  `Python::attach` and `Python::allow_threads` to `Python::detach`, and replaces
  `downcast` with `cast`.
- Replaced the deprecated `pyo3-asyncio` crate with `pyo3-async-runtimes` 0.29.
- `StreamConfigurationOptions` now implements `Clone` by hand. `Py<T>` is no
  longer unconditionally `Clone` in PyO3 0.29, and the hand-written impl attaches
  the interpreter to copy the `ack_callback` handle. This avoids PyO3's `py-clone`
  feature, which panics when the interpreter is detached — the exact state of the
  async stream-builder paths.
- The wrapper crate now declares `rust-version = "1.88"`, matching the effective
  requirement from Tonic 0.14.6. This does not change the Rust core SDK's own MSRV.
- The Arrow test module now skips itself when `pyarrow` is absent. `pyarrow` is an
  optional dependency, but the module imported it at the top level, so the whole
  test suite failed to collect on an install without the `arrow` extra.
- Added Dependabot coverage for the Python extension's Rust crate under `python/rust`.

## Release v1.4.0

### New Features and Improvements

- **`ZerobusSdk(application_name=...)`**: Both the sync and async `ZerobusSdk`
  constructors accept an optional `application_name` argument. When set, it is
  appended to the HTTP `user-agent` header on gRPC requests to the Zerobus
  server (it is not sent on the requests to the login service that mint the
  OAuth token), so callers can be identified in server-side telemetry. The SDK
  prefix is preserved, so the wire value becomes
  `zerobus-sdk-py/<version> <application_name>`. By convention use
  `<product>/<version>` (e.g. `"my-app/1.0"`).

### Bug Fixes

- Fixed the default `recovery_retries`, which was `3` instead of the `4` used by the Rust core and every other SDK (Go, TypeScript, C++). A stream left with the default now makes 4 recovery attempts on transient failures instead of 3, matching the documented cross-SDK behavior. Callers that pass `recovery_retries` explicitly are unaffected. (#438)

### Documentation

- README: documented the `application_name` constructor argument.
- Examples: all examples under `examples/` now demonstrate `application_name`.
- Documented the high-throughput ingestion pattern across the README, docstrings, and
  examples: ingest records in a loop without waiting, then `flush()` once, rather than
  calling `wait_for_offset()` after every record. Added a prominent performance callout
  to the README, throughput notes to the `ingest_record_offset`, `ingest_record_nowait`,
  `wait_for_offset`, and `flush` docstrings (sync and async, including Arrow streams), and
  steering comments to the examples. Added a "Client code patterns" section to
  `python/CLAUDE.md`.

### API Changes

- `ZerobusSdk.__init__` gains an optional `application_name: Optional[str] = None`
  parameter (sync and async). Strictly additive; existing two-argument callers
  are unaffected.

## Release v1.3.0

### New Features and Improvements

- **Built on Rust SDK 2.0.1**: The Python wrapper now depends on
  `databricks-zerobus-ingest-sdk = "2.0.1"` from crates.io (was 1.2.0).
  Internal PyO3 binding was rewritten to use the new `StreamBuilder`
  typestate API exclusively. The Python-facing API surface
  (`TableProperties`, `create_stream(client_id, client_secret,
  table_properties, options, headers_provider)`, `ingest_record`,
  `RecordAcknowledgment`, etc.) is unchanged.
- **Arrow Flight promoted to Beta**: `ZerobusArrowStream` /
  `ArrowStreamConfigurationOptions` and the surrounding documentation are
  no longer labelled experimental/unsupported. The API is stabilising but
  may still change before reaching GA. (Mirrors the Rust SDK 2.0.1
  promotion.)
- **Arrow Flight — graceful stream close**: On server signaled close, the client pauses sending, drains in-flight acks within a bounded wait, then recovers.
- **`stream_paused_max_wait_time_ms`** on `ArrowStreamConfigurationOptions`: Optional milliseconds cap for the paused wait (`None` = full server duration, `0` = immediate recovery).
- **Python SDK identifier on the wire**: The SDK now reports itself as
  `zerobus-sdk-py/<version>` on the HTTP `user-agent` header
  (previously it inherited the Rust SDK identifier
  `zerobus-sdk-rs/<rust-version>`). Server-side telemetry can now tell
  Python clients apart from Rust clients.
- **`AckCallback.on_error` is now delivered to Python**: The PyO3 binding
  previously only logged ack errors via `eprintln!`; subclasses overriding
  `on_error` would never see the call. They will now.

### Behavior Changes

- **`StreamConfigurationOptions.record_type` is no longer applied**: Format
  is now set on the stream builder from `TableProperties` (proto descriptor
  present → Proto, absent → JSON). The field is kept for API compatibility.

- **`StreamConfigurationOptions.max_inflight_records` default raised from
  `50_000` to `1_000_000`** to match the Rust SDK 2.0.1 default. Previously the
  Python wrapper hard-coded 50k while the Rust SDK quietly raised its default
  to 1M, so Python clients ran with a 20× lower in-flight ceiling than Rust
  clients for no good reason. Callers who relied on the old cap can pin it
  back explicitly:

  ```python
  StreamConfigurationOptions(max_inflight_records=50_000)
  ```

### Bug Fixes

- `TableProperties(name, MyMessage.DESCRIPTOR)` proto-descriptor
  selection now picks the message by name when a
  `google.protobuf.descriptor.Descriptor` object is passed. Previously
  the first message in the `FileDescriptorProto` was always chosen, which
  silently mis-routed schemas for `.proto` files containing multiple
  messages. Raw-bytes input still falls back to the first message (no
  name hint is available).

### Documentation

- Updated docstrings, the Arrow example files, and `zerobus.sdk.shared.arrow`
  to reflect the Beta promotion.

### Internal Changes

- Bumped Rust dependencies to match the Rust SDK 2.0.1 workspace:
  `prost` / `prost-types` 0.13 → 0.14, `tonic` 0.13 → 0.14, `arrow-ipc` /
  `arrow-schema` / `arrow-array` 56.2 → 58.2.
- Removed the in-tree `[patch.crates-io]` redirect for
  `databricks-zerobus-ingest-sdk` — the 2.0.1 release is now resolved
  from crates.io.
- `StreamConfigurationOptions` and `ArrowStreamConfigurationOptions`
  fields are now applied via `StreamBuilder` setters because the
  underlying Rust structs are `#[non_exhaustive]` in 2.0.1.
- Bounded the `HeadersProviderWrapper` static-key leak: header names are
  now interned in a process-wide table so each distinct name is leaked at
  most once, instead of once per `get_headers()` call.
- Shared payload-extraction, options-application, and the `AckCallback`
  bridge moved into `python/rust/src/common.rs`, removing duplicated code
  between `sync_wrapper.rs` and `async_wrapper.rs`.
- `ZerobusSdk.set_use_tls(...)` is retained as a no-op for backwards
  compatibility. Rust SDK 2.0.1 removed the underlying TLS toggle; TLS is
  always controlled via the SDK builder.

## Release v1.2.0

### Major Changes

- **License: Migrated from the Databricks License to the Apache License 2.0**

### New Features and Improvements

- **Arrow Flight Support (Experimental)**: Added support for ingesting `pyarrow.RecordBatch` and `pyarrow.Table` objects via Arrow Flight protocol
  - **Note**: Arrow Flight is not yet supported by default from the Zerobus server side.
  - New `ZerobusArrowStream` class (sync in `zerobus.sdk.sync`, async in `zerobus.sdk.aio`) with `ingest_batch()`, `wait_for_offset()`, `flush()`, `close()`, `get_unacked_batches()` methods
  - New `ArrowStreamConfigurationOptions` for configuring Arrow streams (max inflight batches, recovery, timeouts)
  - New `create_arrow_stream()` and `recreate_arrow_stream()` methods on both sync and async `ZerobusSdk`
  - Accepts both `pyarrow.RecordBatch` and `pyarrow.Table` (Tables are combined to a single batch internally)
  - Arrow is opt-in: install via `pip install databricks-zerobus-ingest-sdk[arrow]` (requires `pyarrow>=14.0.0`)
  - Arrow types gated behind `_core.arrow` submodule — not loaded unless pyarrow is installed
  - Available from both `zerobus.sdk.sync` and `zerobus.sdk.aio`, and re-exported from top-level `zerobus` package

### Bug Fixes

- Fixed proto generation tool to skip reserved field numbers 19000-19999 for tables with more than 19000 columns

### Internal Changes

- Bumped Rust SDK dependency to v1.0.1 with `arrow-flight` feature
- Added `arrow-ipc`, `arrow-schema`, `arrow-array` (v56.2.0) Rust dependencies for IPC serialization
- Added PyO3 arrow module (`arrow.rs`) with `ArrowStreamConfigurationOptions`, `ZerobusArrowStream`, `AsyncZerobusArrowStream` pyclasses
- Added Python-side serialization helpers in `zerobus.sdk.shared.arrow` (`_serialize_schema`, `_serialize_batch`, `_deserialize_batch`)

### API Changes

- Added `create_arrow_stream(table_name, schema, client_id, client_secret, options=None, headers_provider=None)` to sync and async `ZerobusSdk`
- Added `recreate_arrow_stream(old_stream)` to sync and async `ZerobusSdk`
- Added `ZerobusArrowStream` class (sync and async variants) with methods: `ingest_batch()`, `wait_for_offset()`, `flush()`, `close()`, `get_unacked_batches()`, properties: `is_closed`, `table_name`
- Added `ArrowStreamConfigurationOptions` class with fields: `max_inflight_batches`, `recovery`, `recovery_timeout_ms`, `recovery_backoff_ms`, `recovery_retries`, `server_lack_of_ack_timeout_ms`, `flush_timeout_ms`, `connection_timeout_ms`
- Added optional dependency: `pyarrow>=14.0.0` via `pip install databricks-zerobus-ingest-sdk[arrow]`

## Release v1.1.0

### New Features and Improvements
- Added HTTP proxy support via standard environment variables (`grpc_proxy`, `https_proxy`, `http_proxy`), following gRPC core conventions. Proxied connections use HTTP CONNECT tunneling with end-to-end TLS. Supports `no_grpc_proxy` / `no_proxy` for bypass rules.

## Release v1.0.0

GA release of the Databricks Zerobus Ingest SDK for Python.

### Breaking Changes

- **v0.3.0 was yanked** due to a breaking change introduced in that release: the `server_endpoint` parameter was changed to require the `https://` prefix, whereas v0.2.0 accepted URLs without it. v1.0.0 resolves this by accepting `server_endpoint` both with and without the `https://` prefix.

## Release v0.3.0 (YANKED)

### Major Changes

- **Rust-Backed Implementation**: Complete rewrite of the Python SDK as a thin wrapper around the [Databricks Zerobus Rust SDK](https://github.com/databricks/zerobus-sdk-rs)
  - All core logic (gRPC, authentication, recovery, stream management) now handled by native Rust code
  - Python bindings built using PyO3 and maturin
  - Significant performance improvements: 2-5x throughput, lower latency, reduced memory footprint
  - Single source of truth: Python SDK automatically inherits all Rust SDK improvements
  - **Architecture**: Native Rust core with PyO3 bindings and full type stubs (`_zerobus_core.pyi`)
  - **Build System**: Migrated from setuptools to maturin for Rust/Python integration
  - **Benefits**: Native performance, Rust's memory safety guarantees, easier maintenance, consistent behavior across all SDK languages


### New Features and Improvements

- **Configurable Logging**: Added support for `RUST_LOG` environment variable to control log levels
  - Users can now set `RUST_LOG=debug` or `RUST_LOG=trace` for detailed diagnostics
  - Default level is `info` when not specified
  - Supports granular control: `RUST_LOG=zerobus_sdk=trace,tokio=info`
- **Flexible Record Serialization**: `ingest_record()` now accepts multiple input types, giving clients control over serialization:
  - **JSON mode**: Accepts both `dict` (SDK serializes) and `str` (pre-serialized JSON string)
  - **Protobuf mode**: Accepts both `Message` objects (SDK serializes) and `bytes` (pre-serialized)
  - This allows clients to optimize serialization separately or use custom serialization logic while maintaining backward compatibility

### Bug Fixes

### Documentation

- Updated README with new Delta type mappings (TIMESTAMP_NTZ, VARIANT)
- Updated `ingest_record()` API documentation to show all accepted record types
- Added inline examples demonstrating both serialization approaches (SDK-controlled vs. client-controlled)
- Updated examples README with clear explanations of serialization options

### Internal Changes

- **Implemented `get_unacked_records()` and `get_unacked_batches()`**: Return actual unacknowledged records/batches (as bytes) for recovery and monitoring
  - `get_unacked_records()` returns `List[bytes]` of unacknowledged record payloads
  - `get_unacked_batches()` returns `List[List[bytes]]` where each batch contains record payloads
  - Available in both sync and async APIs
  - Useful for implementing custom retry logic or monitoring stream health
- Added `env-filter` feature to `tracing-subscriber` dependency for `RUST_LOG` support

- **generate_proto tool**: Added support for TIMESTAMP_NTZ and VARIANT data types
  - TIMESTAMP_NTZ maps to int64 (timestamp without timezone, microseconds since epoch)
  - VARIANT maps to string (unshredded, JSON string format)
- **generate_proto tool**: Added comprehensive unit tests for all pure functions (84 tests covering type parsing, type mapping, field validation, and proto file generation)
- Enhanced `ingest_record()` type validation to accept wider range of input types
- Added test coverage for both high-level objects (dict/Message) and pre-serialized data (str/bytes)

### Breaking Changes

- **BREAKING**: Host endpoints now require `https://` scheme
  - **Impact**: `SERVER_ENDPOINT` and `UNITY_CATALOG_ENDPOINT` must include `https://` prefix
  - **Migration**: Update endpoint URLs to include `https://`
  - Old: `SERVER_ENDPOINT = "your-shard-id.zerobus.region.cloud.databricks.com"`
  - New: `SERVER_ENDPOINT = "https://your-shard-id.zerobus.region.cloud.databricks.com"`

- **BREAKING**: Removed `create_stream_with_headers_provider()` method
  - **Migration**: Use `create_stream()` with the `headers_provider` parameter instead
  - Old: `sdk.create_stream_with_headers_provider(custom_provider, table_properties, options)`
  - New: `sdk.create_stream(client_id, client_secret, table_properties, options, headers_provider=custom_provider)`

- **BREAKING**: Removed `StreamState` enum
  - **Reason**: Internal state management now handled by Rust SDK
  - **Impact**: `get_state()` method no longer returns a meaningful state enum
  - **Migration**: Not typically used in primary workflows; remove any code that depends on `StreamState`

- **Changed**: `get_unacked_records()` implementation (backward compatible)
  - **Old**: Returned `Iterator` that yielded record payloads from the Python wrapper's internal queue
  - **New**: Returns `Iterator[bytes]` that yields unacknowledged record payloads directly from the Rust SDK
  - **Migration**: No migration needed - iteration pattern remains the same: `for record in stream.get_unacked_records():`
  - **Benefit**: Direct access to Rust SDK's unacked records; more accurate representation of what hasn't been acknowledged by the server
  - **Note**: Still returns an iterator for backward compatibility and memory efficiency

- **BREAKING**: Changed `ack_callback` signature in `StreamConfigurationOptions`
  - **Old**: Callback received detailed acknowledgment response object
  - **New**: Callback receives single `offset: int` parameter
  - **Migration**: Update callback signature from `def on_ack(self, response)` to `def on_ack(self, offset: int)`
  - **Impact**: Simplified API; offset is the primary acknowledgment information needed

### Deprecations

- **DEPRECATED**: `ingest_record()` method (both sync and async)
  - **Reason**: Offers significantly lower throughput compared to `ingest_record_offset()` and `ingest_record_nowait()`
  - **Migration**:
    - For sync API: Use `ingest_record_offset()` for offset tracking or `ingest_record_nowait()` for maximum throughput
    - For async API: Use `ingest_record_offset()` with batched `asyncio.gather()` pattern or `ingest_record_nowait()` for maximum throughput
  - **Performance Impact**: New methods are 2-40x faster depending on record size
  - **Note**: Method remains available for backward compatibility but will be removed in a future major version

### API Changes

- Added optional `headers_provider` parameter to `create_stream()` methods
  - Defaults to internal OAuth 2.0 Client Credentials authentication when not provided
- Widened `ingest_record()` type signature to accept:
  - JSON mode: `Union[dict, str]` (previously `str` only)
  - Protobuf mode: `Union[Message, bytes]` (previously `Message` only)
- All changes except removal of `create_stream_with_headers_provider()` are backward compatible

## Release v0.2.0

### New Features and Improvements

- Loosened protobuf dependency constraint to support versions >= 4.25.0 and < 7.0
- **JSON Serialization Support**: Added support for JSON record serialization alongside Protocol Buffers (default)
  - New `RecordType.JSON` mode for ingesting JSON-encoded strings
  - No protobuf schema compilation required
- Added `HeadersProvider` abstraction for flexible authentication strategies
- Implemented `OAuthHeadersProvider` for OAuth 2.0 Client Credentials flow (default authentication method used by `create_stream()`)

### Bug Fixes

- **generate_proto tool**: Fixed uppercase field names bug for nested fields
- **generate_proto tool**: Added validation for unsupported nested type combinations
  - Now properly rejects: `array<array<...>>`, `array<map<...>>`, `map<map<...>, ...>`, `map<array<...>, ...>`, `map<..., map<...>>`, `map<..., array<...>>`
- **Logging**: Fixed false alarm "Retriable gRPC error" logs when calling `stream.close()`
  - CANCELLED errors during intentional stream closure are no longer logged as errors
- **Logging**: Unified log messages between sync and async SDK implementations
  - Both SDKs now produce consistent logging output with same verbosity and format
- **Error handling**: Improved error messages to distinguish between recoverable and non-recoverable errors
  - "Stream closed due to a non-recoverable error" vs "Stream failed permanently after failed recovery attempt"

### Documentation

- Added JSON and protobuf serialization examples for both sync and async APIs
- Restructured Quick Start guide to present JSON first as the simpler option
- Enhanced API Reference with JSON mode documentation
- Added Azure workspace and endpoint URL examples

### Internal Changes

- **Build system**: Loosened setuptools requirement from `>=77` to `>=61`xw
- **License format**: Changed license specification to PEP 621 table format for setuptools <77 compatibility
  - Changed from `license = "LicenseRef-Proprietary"` to `license = {text = "LicenseRef-Proprietary"}`
- **generate_proto tool**: Added support for TINYINT and BYTE data types (both map to int32)
- **Logging**: Added detailed initialization logging to async SDK to match sync SDK
  - "Starting initializing stream", "Attempting retry X out of Y", "Sending CreateIngestStreamRequest", etc.

### API Changes

- **StreamConfigurationOptions**: Added `record_type` parameter to specify serialization format
  - `RecordType.PROTO` (default): For protobuf serialization
  - `RecordType.JSON`: For JSON serialization
  - Example: `StreamConfigurationOptions(record_type=RecordType.JSON)`
- **ZerobusStream.ingest_record**: Now accepts JSON strings (when using `RecordType.JSON`) in addition to protobuf messages and bytes
- Added `RecordType` enum with `PROTO` and `JSON` values
- Added `HeadersProvider` abstract base class for custom header strategies
- Added `OAuthHeadersProvider` class for OAuth 2.0 authentication with Databricks OIDC endpoint
- Added `create_stream_with_headers_provider` method to `ZerobusSdk` and `aio.ZerobusSdk` for custom authentication header providers
  - **Note**: Custom headers providers must include both `authorization` and `x-databricks-zerobus-table-name` headers

## Release v0.1.0

Initial release of the Databricks Zerobus Ingest SDK for Python.

### API Changes

- Added `ZerobusSdk` class for creating ingestion streams
- Added `ZerobusStream` class for managing stateful gRPC streams
- Added `RecordAcknowledgment` for blocking until record acknowledgment
- Added asynchronous versions: `zerobus.sdk.aio.ZerobusSdk` and `zerobus.sdk.aio.ZerobusStream`
- Added `TableProperties` for configuring table schema and name
- Added `StreamConfigurationOptions` for stream behavior configuration
- Added `ZerobusException` and `NonRetriableException` for error handling
- Added `StreamState` enum for tracking stream lifecycle
- Support for Python 3.9, 3.10, 3.11, 3.12, and 3.13
