# NEXT CHANGELOG

## Release v0.5.0

### New Features and Improvements

- Behavior change (no API change): a gRPC `FailedPrecondition` rejection is now
  non-retryable. Stream creation fails after one attempt and a lost stream is
  not reconnected when the server answers with `FailedPrecondition` ("the system
  is not in a state required for the operation's execution"), for example when
  ingestion is blocked for the workspace. The status stops recovery where the
  SDK classifies it as a stream error; the one unchanged exception is an error
  trailer answering a gRPC rotation's graceful close, still treated as a clean
  end. Reconnecting cannot change that state, so retrying only delayed the same
  failure while records stayed unacknowledged; the rejection now reports
  `is_retryable() == false`.

  Callers who relied on the automatic retries for this status now get the error
  at once. Correct the failed condition before reopening the stream or calling
  again.

- Building an `SdkBuilder`, calling `get_token` or calling
  `ProtoSchema::from_uc_json` now checks the native library's ABI version first
  and throws `ZerobusException` naming the expected and the actual version when
  the linked `libzerobus_ffi` is incompatible.
- Configure up to n first-open retries independently of reconnect retries for
  gRPC and Arrow streams. Unset preserves existing behavior; zero fails fast.
  Before this option, turning off first-open retries meant setting the recovery retry
  count to 0 (which also removes reconnect retries) or disabling recovery (no
  reconnects). Temporary headers-provider errors on the first open use this limit
  too, even when recovery is off.

- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `ArrowStreamOptions::ipc_compression` defaults to `IpcCompression::Zstd` instead of
  `IpcCompression::NoCompression`. To keep sending uncompressed payloads, set it to
  `IpcCompression::NoCompression`.
- `zerobus::get_token()` returns the table-scoped OAuth token the SDK uses for its
  streams, with its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token.
- Added personal access token (PAT) authentication for JSON and protobuf streams
  (Private Preview). PAT authentication for Zerobus requires server-side
  enablement, and it is opt-in at build time: configure the SDK with
  `-DZEROBUS_PAT_AUTH=ON` (off by default; builds without it are unchanged).
  With the option on, a prebuilt FFI library passed with `-DZEROBUS_FFI_LIBRARY`
  must be built with the FFI's `pat-auth` feature, as the C++ release bundle's
  archive is; CMake checks it with `nm` at configure time. Pass a
  `zerobus::PersonalAccessToken` to `Sdk::create_stream()` to authenticate with a
  Databricks PAT created with the `zerobus` API scope; the builder's
  `unity_catalog_url()` is then optional. The SDK cannot refresh a PAT, so an
  expired or revoked token fails stream creation or recovery with a
  non-retryable `ZerobusException`. Not yet available for Arrow Flight streams.
  See `examples/json/pat.cpp`.

- Added `SdkBuilder::producer_id`, which sets a producer id: the name of the
  application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header, after the SDK prefix and
  before the application name. `build()` trims the id, then throws
  `ZerobusException` if it is longer than 128 bytes or holds a byte outside
  ASCII letters, digits and ``!#$%&'*+-.^_`|~/``. `build()` also throws if a
  producer id is set and the application name is not ASCII. A `user-agent` from
  a headers provider must be ASCII: the SDK does not check it, and the server
  drops a non-ASCII `user-agent`. A blank value means no producer id, and the
  last call wins.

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

### Bug Fixes

- Each OAuth token request now times out after 30 seconds with a retryable
  `ZerobusException` (`is_retryable()` true); before, a token endpoint that never
  answered held stream creation or recovery until its own timeout
  ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).

- Behavior change (no API change): stream creation now throws a non-retryable
  `ZerobusException` when `StreamOptions::max_inflight_requests` is 0, or when
  `StreamOptions::server_lack_of_ack_timeout_ms` or
  `ArrowStreamOptions::server_lack_of_ack_timeout_ms` is 0. Before, a zero in-flight
  limit made the first ingest wait until the stream closed, and a zero timeout failed
  every attempt. Migration: use a value of at least 1.

- A slow `HeadersProvider` no longer stalls other streams: the native library now runs
  it on a blocking thread, not on a shared runtime worker. A stream still runs one
  provider call at a time; a call that starts while an earlier one still runs waits for
  it. A `get_headers()` call can still be running after `create_stream` throws; state it
  uses must stay valid until it returns. A call from a failed create can still be
  running when a later create calls the same provider, so calls can overlap.
  Migration: make `get_headers()` safe for concurrent calls
  ([#1494](https://github.com/databricks/zerobus-sdk/issues/1494)).
- `flush()` and `wait_for_offset()` no longer throw a retryable timeout error for an
  offset that the server acknowledged just before the timeout, so a retry does not
  write the record twice.
- `StreamOptions::max_inflight_requests` above 576,460,752,303,423,487 on 64-bit targets and
  `ArrowStreamOptions::max_inflight_batches` above 2,305,843,009,213,693,951 on 64-bit
  targets (both lower on 32-bit targets: 268,435,455 and 536,870,911) now make stream creation
  throw a non-retryable `ZerobusException`. Before, on 64-bit targets a `max_inflight_requests`
  value up to 1,152,921,504,606,846,975 crashed the process; a larger one, and any
  `max_inflight_batches` value above its maximum, made stream creation throw a generic panic
  `ZerobusException`. A value below the maximum whose memory cannot be reserved also makes
  stream creation throw a non-retryable `ZerobusException`; on Linux, the OS can still kill
  the process later if it overcommits memory. In-flight batches allocate nothing up front.
- When a stream creation or recovery attempt times out on a connection that had
  already opened a stream before the attempt started, the next attempt now uses a
  new connection. Previously every retry reused the same connection, so when a
  connection stopped responding without closing, each attempt waited its full
  `recovery_timeout_ms` and stream creation failed after all retries. A connection
  that is still being set up, or that only came up during the attempt, is kept,
  so a slow dial can finish on a later attempt.
- Behavior change (no API change): `flush()` and `wait_for_offset()` on a failing stream now
  return the stream's real error instead of a generic retryable "Stream closed" error, so a
  terminal cause has `is_retryable() == false`.
- Ingest on a stream already failed by a terminal error now throws the real cause with
  the correct `is_retryable()`, the same `ZerobusException` `flush()`/`wait_for_offset()`
  throw, instead of a synthetic retryable "Stream is closed" error. Ingest after a
  *failed* `close()`, which keeps the handle for recovery, now throws a non-retryable
  `ZerobusException` instead of a retryable one; after a successful `close()` or a
  move, ingest still throws the non-retryable `ZerobusException("Stream has been
  closed")` before reaching the core. Empty batches are still a no-op returning -1.
  Migration: ingest on a failed stream can now throw a non-retryable cause such as
  `PermissionDenied`; stop retrying it and recreate the stream instead.
- Behavior change (no API change): `Stream::close()` now throws `ZerobusException` with
  the stream's terminal error when a stream failure, such as a dropped connection with
  `recovery = false`, closed the stream while records were still unacknowledged. It
  returned normally and freed the handle, so a caller that relied on `close()` to flush
  got no sign that the records were lost. As after any failed `close()`, the handle stays
  alive for `get_unacked_records()`, and a retried `close()` succeeds and frees it.
  `ArrowStream::close()` already threw. If your code calls `close()` after handling the
  stream's failure, expect `close()` to throw that failure once, and make sure other
  cleanup still runs when it throws
  ([#1290](https://github.com/databricks/zerobus-sdk/issues/1290)).
- Treat OAuth token endpoint HTTP 408 and 429 as retryable. Stream creation and
  recovery honor `Retry-After` up to 60 s. Standalone token calls still make one
  attempt.
  Migration: `ZerobusException::is_retryable()` is now `true` for this error;
  update code that treated a token 408 or 429 as non-retryable.
- Destroying a `Stream` no longer frees its `AckCallback` while a callback runs
  on it. A successful `close()`, the destructor and move-assignment now wait
  for a running ack callback to return, with any `callback_wait_policy`, so no
  callback runs after they return. A callback that never returns now blocks
  them. A callback can still run after a `close()` that throws
  ([#1323](https://github.com/databricks/zerobus-sdk/issues/1323)).
  Migration: ack callbacks must return, and must not wait on the thread that
  frees or closes the stream.

### Documentation

- Corrected the custom `HeadersProvider` example docs: the SDK uses the returned
  headers and does not require an `authorization` header. The SDK does not add
  `x-databricks-zerobus-table-name` on gRPC streams, so a custom provider includes
  it when the endpoint needs it; Arrow Flight streams set that header themselves
  and ignore the provider's value.
- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, and API docs link to it instead of repeating
  cloud-specific URLs.

### Internal Changes

- Initialize the result size and update the headers callback for native ABI 5;
  no API or behavior change.
- Builds against the grown option structs of native ABI 5: the payload limit
  fields in `CStreamConfigurationOptions` and `dictionary_handling` in
  `CArrowStreamConfigurationOptions` keep their FFI defaults. No API or
  behavior change.
- Builds against the Arrow options struct grown by the native stats callback
  fields, left unset. No API or behavior change.

- Tracks the FFI's growable `CStreamConfigurationOptions` and
  `CArrowStreamConfigurationOptions`: the SDK sets `struct_size`, passes
  `max_inflight_batches` as `std::uint64_t`, reads Arrow defaults through the
  out-param `zerobus_arrow_get_default_config`, and expects native ABI version
  5. No API or behavior change.

### Breaking Changes

- The OAuth token request no longer follows redirects, so the client secret is never
  re-sent to another URL. A redirect now fails with a non-retryable `ZerobusException`
  (`is_retryable()` false) that names the redirect target
  ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).
  Migration: if the workspace URL redirects, check that the target is your workspace
  URL (see ["Connection URLs and Workspace ID"](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
  in the top-level README), then set the workspace URL to its base URL (without
  `/oidc/v1/token`).
- A custom `HeadersProvider` can now report a temporary failure. Throw
  `ZerobusException` with `is_retryable` set to true from `get_headers()` and
  the SDK retries it when `recovery` is enabled and retry attempts remain
  (`recovery_retries`). Other exceptions stay permanent. Migration: a provider
  that already throws a retryable `ZerobusException` was failing the stream at
  once; it now retries. Throw a non-retryable `ZerobusException` or another
  exception type to keep the old behavior. When recovery is off or retries are
  spent, the caller gets the retryable error `Token fetch failed: Headers
  provider error: <msg>`, not `Invalid argument: Headers provider error:
  <msg>.`. A prebuilt `ZEROBUS_FFI_LIBRARY` must match the C++ SDK version;
  replace it with the matching library when upgrading.
- Arrow stream creation errors report the right `is_retryable()` value. A
  temporary failure, such as a retryable headers provider error, throws
  `ZerobusException` with `is_retryable()` true. Bad input stays non-retryable.
  Migration: check `is_retryable()` and retry temporary creation errors.

### Deprecations

### API Changes

- Added `create_retries` to `StreamOptions` and `ArrowStreamOptions`. The FFI
  fields are appended to growable configuration structs; callers built against
  an older header continue to work with the previous retry behavior. To enable
  `create_retries`, use a library that knows the new fields; an older FFI library
  rejects non-zero unknown fields instead of reading beyond its known layout.
- Add `zerobus::get_token` and the `zerobus::OAuthToken` struct (`access_token`,
  `expires_at`) in `zerobus/token.hpp`, included by `zerobus/zerobus.hpp`.
- Added `zerobus::PersonalAccessToken` and the
  `Sdk::create_stream(const TableProperties&, const PersonalAccessToken&, const StreamOptions& = {})`
  overload (Private Preview). Both are declared in every build; without
  `-DZEROBUS_PAT_AUTH=ON` the overload throws a non-retryable
  `ZerobusException` that names the option.
- Added `SdkBuilder::producer_id`.
