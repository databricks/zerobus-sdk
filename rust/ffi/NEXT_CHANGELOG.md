# NEXT CHANGELOG

## Release v2.0.0

### Major Changes

- This release breaks the C ABI so later minor releases can grow it. See
  Breaking Changes for migration steps.

### New Features and Improvements

- Added TLS setters to the SDK builder: CA certificates and a client identity
  (PEM bytes or files), the TLS domain name, and turning off the system CA
  certificates ([#1130](https://github.com/databricks/zerobus-sdk/issues/1130)).
  Certificate files are read again on each connect. With the system CA
  certificates turned off and no CA entry that holds a certificate, stream
  creation fails with "TLS settings trust no CA certificates: add a PEM CA
  certificate or keep the system CA certificates".
- Behavior change (no API change): a gRPC `FailedPrecondition` rejection is now
  non-retryable. Stream creation fails after one attempt and a lost stream is
  not reconnected when the server answers with `FailedPrecondition` ("the system
  is not in a state required for the operation's execution"), for example when
  ingestion is blocked for the workspace. The status stops recovery where the
  SDK classifies it as a stream error; the one unchanged exception is an error
  trailer answering a gRPC rotation's graceful close, still treated as a clean
  end. Reconnecting cannot change that state, so retrying only delayed the same
  failure while records stayed unacknowledged; the rejection now reports
  `CResult.is_retryable == false`.

  Callers who relied on the automatic retries for this status now get the error
  at once and must correct the failed condition before retrying. Where the
  stream type exposes them, the unacknowledged records are available through
  the retrieval calls, so nothing is silently re-sent.

- Added `zerobus_proto_schema_fetch_async` to fetch a Unity Catalog table
  schema with OAuth client credentials and build a `CZerobusProtoSchema`, so a C
  caller no longer makes the table request itself.
- Added `CStreamAuth` to select stream authentication in one struct. PAT
  authentication requires the `pat-auth` feature.
- Added `zerobus_sdk_create_stream_with_auth` and
  `zerobus_sdk_create_stream_with_auth_async` for JSON and protobuf streams,
  including asynchronous federated authentication.
- Added `zerobus_sdk_create_arrow_stream_with_auth` for Arrow streams. PAT is
  not supported for Arrow streams.
- Added `zerobus_sdk_create_persistent_stream_with_auth` for persistent streams
  (`eos`, Beta). PAT requires the `pat-auth` feature; federated
  authentication is not supported.
- Configure up to n first-open retries separately from reconnect retries for gRPC,
  Arrow, and persistent (Beta) streams. Unset preserves existing behavior; zero
  fails fast. For gRPC, `zerobus_sdk_recreate_stream` is also a first open and reuses the
  stream's saved options. A persistent `build` or `resume` uses the same limit. Before this option, turning off first-open retries meant setting the
  recovery retry count to 0 (which also removes reconnect retries) or disabling
  recovery (no reconnects). Temporary headers-provider errors on the first open
  use this limit too, even when recovery is off.

- Added `zerobus_arrow_stream_ingest_batch_async`,
  `zerobus_arrow_stream_ingest_c_data_async`,
  `zerobus_arrow_stream_wait_for_offset_async`, `zerobus_arrow_stream_flush_async`,
  and `zerobus_arrow_stream_close_async` for callback-based Arrow operations.
  Sequential async ingest, flush and close calls take effect in submission order.
  Flush and close cover earlier successful ingests. If the budget runs out before a
  close gets its turn, close publishes anyway, so earlier ingests that have not queued
  their batch fail. See [Stream options](README.md#stream-options) for the ordering,
  timeout and callback details.
- Added `zerobus_sdk_recreate_arrow_stream`,
  `zerobus_sdk_recreate_arrow_stream_async`, and
  `CreateArrowStreamAsyncCallback` to recreate closed Arrow streams. Recreation
  rejects sources that imported C Data. To recreate such a source, use the Beta
  `zerobus_sdk_recreate_arrow_stream_with_copy` and `_with_copy_async`.
- Added `zerobus_sdk_create_arrow_stream_with_auth_async` to create Arrow
  streams without blocking, and `zerobus_arrow_stream_get_unacked_batches_async`
  to read the unacknowledged batches of a closed or failed Arrow stream without
  blocking, also from a callback. PAT is not supported for Arrow streams.
- Added `zerobus_set_log_callback` to route native logs to a callback with a
  configurable level.
- Added an Arrow stream stats callback (Beta) that reports batches handed to
  the transport, acknowledgments and automatic reconnects. Added
  `ZEROBUS_STRUCT_STREAM_STAT` for the event's size query.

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
- Added `zerobus_sdk_create_stream_with_pat` and
  `zerobus_sdk_create_stream_with_pat_async` (Private Preview) to create JSON and
  protobuf streams authenticated with a personal access token. PAT
  authentication requires server-side enablement and a PAT created with the
  `zerobus` API scope. An empty or whitespace-only token fails with a
  non-retryable error before connecting. Not available for Arrow Flight streams
  yet. Both are behind the new off-by-default `pat-auth` Cargo feature
  (`cargo build -p zerobus-ffi --features pat-auth`), and `zerobus.h` declares
  them only when `ZEROBUS_PAT_AUTH` is defined. Default builds and the released
  libraries do not include them.
- `zerobus_get_token` returns the table-scoped OAuth token the SDK uses for its
  streams, with its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token.
- Added external-IdP token federation, for example with Microsoft Entra ID.
  `zerobus_sdk_create_stream_with_federated_token` and
  `zerobus_sdk_create_arrow_stream_with_federated_token` take an
  `IdpTokenSupplierCallback` that fills a `CIdpToken` with the current IdP token
  (or an error and whether it is retryable), with both strings allocated by
  `zerobus_alloc_cstring`. The SDK exchanges the token for a
  Zerobus-scoped Databricks token (RFC 8693), caches it, and refreshes it before
  it expires. A null `client_id` selects account-level federation; a non-null
  one selects workload identity federation as that service principal.
  For account-level federation, `cache_identity` partitions the token cache per
  logical identity; workload identity federation caches by `client_id`. Ownership of
  `user_data` and `free_user_data` follows the headers-provider entry points
  ([#1069](https://github.com/databricks/zerobus-sdk/issues/1069)).
  The callback fills an SDK-owned, zeroed `CIdpToken` whose `struct_size` is the
  buffer size: write only fields covered by it and set `struct_size` to the size
  written, at most the supplied size. The minimum is the end of `is_retryable`,
  which must be 0 or 1; a non-zero `reserved0` byte within the returned size
  also fails the call.
- Added persistent (Eos) streams (Beta): `zerobus_sdk_create_persistent_stream`
  and `zerobus_sdk_create_persistent_stream_with_headers_provider` open a stream. A
  non-NULL `resume_stream_id` resumes the stream with that ID. The `zerobus_persistent_stream_*`
  functions ingest (single and batch), flush, wait for an offset, close, free, and read
  the stream ID and resume watermark. Only JSON and compiled protobuf records are
  supported. Avro and unknown record types return a non-retryable error. The
  `stream_paused_max_wait_time_ms` option has no effect on a persistent stream, which
  reconnects at once after a server close signal. A set value is ignored with a warning. The persistent API can change in a minor release.

- Added `zerobus_alloc_retryable_error_message`. A headers provider callback
  stores the returned message in `CHeaders.error_message` to report a
  temporary failure that the SDK retries when recovery is enabled; a message
  from `zerobus_alloc_cstring` still reports a permanent, non-retryable error.
- Added `zerobus_sdk_builder_token_cache_enabled` and
  `zerobus_sdk_builder_token_refresh_buffer_ms` to configure token caching on
  the SDK builder. They apply to the built-in OAuth and federated
  authentication paths, not to personal access tokens, which are sent as-is.
  The refresh buffer defaults to 300000 ms; the actual refresh lead time is
  capped at half the cached token's lifetime.

- Added `zerobus_sdk_builder_producer_id`, which sets a producer id: the name of
  the application or component that writes the data. The SDK sends it as a
  `producer/<id>` token in the `user-agent` header, after the SDK prefix and
  before the application name. `zerobus_sdk_builder_build` fails if the id is
  not valid UTF-8. It trims the id, then fails if it is longer than 128 bytes or
  holds a byte outside ASCII letters, digits and ``!#$%&'*+-.^_`|~/``. It also
  fails if a producer id is set and the application name is not ASCII. A
  `user-agent` from a headers provider must be ASCII: the SDK does not check
  it, and the server drops a non-ASCII `user-agent`. A blank value means no
  producer id, and the last call wins. A null value is a no-op and keeps the
  earlier id.

- Added stream stats snapshots (Beta) for gRPC, Arrow and persistent streams.
  `zerobus_persistent_stream_get_stats` needs the `eos` feature. The minimum
  `CStreamStats.struct_size` is 80 bytes on 64-bit targets, the end of
  `reserved0`. On success, bytes beyond `sizeof(CStreamStats)`, up to
  `struct_size`, are set to zero.
- Added Beta multiplexed gRPC stream create, close, closed-state query, and free
  functions. Create opens multiple sub-streams to one table and routes records
  round-robin. The multiplexed create accepts only
  `CStreamAuthKind_HEADERS_PROVIDER`; OAuth, PAT, and federated kinds fail with
  `ZEROBUS_ERROR_INVALID_ARGUMENT`.
  Mux ack callbacks receive message IDs and can run concurrently across lanes.
  Free closes the callback gate and waits for running ack callbacks. Mux create
  uses the sized stream options, including create retries, payload limit, and
  in-flight request cap; it rejects the persistent-only offset seed.

- Added the Avro record format (Beta) behind the off-by-default `avro` Cargo
  feature (`cargo build -p zerobus-ffi --features avro`); `zerobus.h` declares
  the new functions only when `ZEROBUS_AVRO` is defined. The two
  `zerobus_sdk_create_avro_stream_with_auth*` functions take the writer schema as JSON
  once at creation (a malformed schema fails with a non-retryable error before
  any connection opens; the async create reports it through its callback). The
  four `zerobus_stream_ingest_avro_record*` / `zerobus_stream_ingest_avro_records*`
  functions ingest pre-encoded Avro binary datums — single and batch, with
  synchronous and async variants; the FFI holds no encoder, so a wrapper that
  offers a record-object API encodes datums in
  its own language. Ephemeral streams only: persistent streams still reject
  Avro, and passing `record_type = 4` to the generic create functions fails
  with a message that names the dedicated create function. The header change
  is additive and byte-identical with or without the feature. Building with
  the feature requires Rust 1.89 or newer for apache-avro. Query
  `ZEROBUS_FEATURE_AVRO` via `zerobus_ffi_features` to detect availability.

### Bug Fixes

- The released `libzerobus_ffi.a` static archives (Linux glibc and musl, macOS, and
  MinGW Windows) no longer carry LLVM bitcode sections (`.llvmbc`, `.llvmcmd`, or
  `__LLVM,__bitcode` and `__LLVM,__cmdline` on macOS). Go 1.27.4 refuses to link an
  archive with them (`disallowed LTO section ".llvmbc"`). The MSVC `zerobus_ffi.lib`
  is unchanged
  ([#1108](https://github.com/databricks/zerobus-sdk/issues/1108)).

- Async functions now reject a NULL callback with a non-retryable
  `ZEROBUS_ERROR_INVALID_POINTER` error instead of crashing later on a runtime thread
  ([#1479](https://github.com/databricks/zerobus-sdk/issues/1479)). The
  `zerobus.h` signatures do not change.
- The create functions that take a headers provider or IdP token callback
  (`zerobus_sdk_create_stream_with_headers_provider[_async]`,
  `zerobus_sdk_create_arrow_stream_with_headers_provider`,
  `zerobus_sdk_create_persistent_stream_with_headers_provider`,
  `zerobus_sdk_create_stream_with_federated_token` and
  `zerobus_sdk_create_arrow_stream_with_federated_token`) now reject a NULL callback
  with a non-retryable `ZEROBUS_ERROR_INVALID_POINTER` error, and still call
  `free_user_data`. Before, the create called the NULL callback on an SDK thread
  while it opened the stream, which crashed the process
  ([#1516](https://github.com/databricks/zerobus-sdk/issues/1516)). The `zerobus.h`
  signatures do not change.

- `zerobus_stream_flush[_async]`, `zerobus_stream_wait_for_offset[_async]`,
  `zerobus_arrow_stream_flush[_async]`, `zerobus_arrow_stream_wait_for_offset[_async]`,
  `zerobus_persistent_stream_flush` and `zerobus_persistent_stream_wait_for_offset`
  no longer return a retryable timeout error for an offset that the server acknowledged
  just before the timeout, so a retry does not write the record twice.
- `CStreamConfigurationOptions.max_inflight_requests` above 576,460,752,303,423,487 on
  64-bit targets and `CArrowStreamConfigurationOptions.max_inflight_batches` above
  2,305,843,009,213,693,951 on 64-bit targets (both lower on 32-bit targets: 268,435,455
  and 536,870,911) now fail stream creation with `ZEROBUS_ERROR_INVALID_ARGUMENT` (not
  retryable). Before, a `max_inflight_requests` value up to 1,152,921,504,606,846,975 on
  64-bit targets (536,870,911 on 32-bit targets) aborted the process with no `CResult`
  written; a larger one, and any `max_inflight_batches` value above its maximum,
  panicked the core, which the sync creates reported as `ZEROBUS_ERROR_PANIC`. A value
  below the maximum whose memory cannot be reserved also fails stream creation with
  `ZEROBUS_ERROR_INVALID_ARGUMENT`; on Linux, the OS can still kill the process later
  if it overcommits memory. In-flight batches allocate nothing up front.
- The async entry points whose completion callback must run exactly once — the
  stream-create entry points (OAuth, `CStreamAuth`, personal access token,
  headers provider), recreate, ingest (single record and batch, protobuf and
  JSON), `wait_for_offset_async`, `flush_async`, `get_unacked_records_async`,
  and `close_async` — now catch a panic in their background task and report it
  once as a non-retryable `ZEROBUS_ERROR_PANIC` failure, so the completion
  callback always runs exactly once instead of leaving the caller waiting
  forever.
- When a stream creation or recovery attempt times out on a connection that had
  already opened a stream before the attempt started, the next attempt now uses a
  new connection. Previously every retry reused the same connection, so when a
  connection stopped responding without closing, each attempt waited its full
  `recovery_timeout_ms` and stream creation failed after all retries. A connection
  that is still being set up, or that only came up during the attempt, is kept,
  so a slow dial can finish on a later attempt.
- Blocking gRPC stream operations keep the stream alive after taking their
  reference, even if `zerobus_stream_free` releases the caller's handle during
  the call ([#1322](https://github.com/databricks/zerobus-sdk/issues/1322)).
  Keep the handle alive while a blocking call starts and until an async scheduling call returns.
  Before closing, wait for blocking ingests to return and for all async ingest callbacks to
  finish. Close can miss a `*_nowait` write that has yet to enter the queue.
- Behavior change (no API change): `zerobus_stream_flush` and `zerobus_stream_wait_for_offset`
  on a failing stream now return the stream's real error instead of a generic retryable
  `StreamClosedError`, so a terminal cause has `CResult.is_retryable == false`.
- Behavior change (no API change): when a replayed record fails during recovery,
  `zerobus_sdk_recreate_stream[_async]` now returns the replacement stream's real error
  instead of a generic retryable "Stream closed" error, so a terminal cause has
  `CResult.is_retryable == false`.
- Ingest on a closed stream now reports the core's classification: ingest after the
  caller's close is non-retryable, while a stream closed by a transport or terminal
  failure reports the real cause with the retryability of that cause's gRPC status
  (the same error flush and wait-for-offset return). Previously ingest returned a
  synthetic retryable closed-stream error in both cases. Empty batches never reach
  the core — the FFI short-circuits them — so the core's empty-batch closed-stream
  change does not apply. No ABI change.
  Migration: ingest on a failed stream can now report a non-retryable cause such as
  `PermissionDenied`; stop retrying it and recreate the stream instead.
- Treat OAuth token endpoint HTTP 408 and 429 as retryable. Stream creation and
  recovery honor `Retry-After` up to 60 s. Standalone token calls still make one
  attempt.
  Migration: `CResult.is_retryable` is now `true` for this error; update code that
  treated a token 408 or 429 as non-retryable.
- A stream create keeps the SDK alive once it has taken its SDK reference, so a
  `zerobus_sdk_free` during a blocking or pending async create no longer frees
  memory the create uses ([#1127](https://github.com/databricks/zerobus-sdk/issues/1127)).
  Freeing the handle while a create call is starting is still not safe.

- `zerobus_sdk_create_stream_async`,
  `zerobus_sdk_create_stream_with_headers_provider_async` and
  `zerobus_sdk_recreate_stream_async` now write the
  scheduling `CResult` before queuing the work. The callback could previously
  run first, so a caller that released `result` in the callback had it written
  to afterwards.
- The headers provider callback now runs on a blocking thread, not on a worker
  of the shared runtime, so a slow callback no longer stalls other streams. A
  stream still runs one callback at a time: a call that starts while an earlier
  one still runs (for example after a stream creation timeout) waits for it,
  instead of failing with a concurrent-callback error. The SDK cannot interrupt
  a callback, so put a timeout inside it. A call from a failed create can still
  be running when a later create passes the same `user_data`, so calls can
  overlap. Migration: make the callback safe for concurrent calls
  ([#1494](https://github.com/databricks/zerobus-sdk/issues/1494)).
- The library is now built with `rustls-webpki` 0.103.16 and `webpki-roots`
  1.0.11, which stop trusting the compromised eMudhra (emSign) CAs.
- The `CRecordArray` returned by `encoded_records_to_c_array` is now allocated at
  exactly `len` records. It could previously have spare capacity, and
  `zerobus_free_record_array` then passed the wrong size when freeing it.
  Released builds were not affected: the library always uses the platform's
  system allocator, which frees the whole block and ignores the size on every
  supported platform. The fix makes the code meet Rust's allocation contract,
  so it stays correct if a size-aware allocator is ever used.
- `zerobus_stream_ingest_proto_records` and its `_async` and `_nowait` variants now
  accept a NULL pointer for a zero-length record, which Go passes for an empty
  `[]byte`. Before, this was undefined behavior, and a debug build aborted.
- `zerobus_stream_free` now waits for a running ack callback to return, and no
  ack callback runs after free returns. Before, a running callback could keep
  using `ack_user_data` after free returned, so a caller that released it then
  had a use-after-free. A callback that never returns now blocks free. A free
  called from inside the callback does not wait for that callback. A stream
  made by `zerobus_sdk_recreate_stream` (or `_async`) shares the callback, so
  keep `ack_user_data` alive until the last of those streams is freed and every
  recreate has completed. `zerobus_persistent_stream_free` does the same
  ([#1323](https://github.com/databricks/zerobus-sdk/issues/1323)).
  Migration: ack callbacks must return, and must not wait on the thread that
  frees or closes the stream.
- Blocking and async close now retain the stream until close completes (async close: until
  its completion callback returns), so a caller may free its handle during a blocking close
  or once async close is scheduled. Async close writes the scheduling `CResult` before
  queuing the task. Closing no longer requires exclusive access to the native handle, so
  `zerobus_stream_get_stats` may run during close. Overlapping closes report the same flush
  result.
- `zerobus_stream_ingest_proto_record_async`,
  `zerobus_stream_ingest_json_record_async`,
  `zerobus_stream_ingest_proto_records_async`,
  `zerobus_stream_ingest_json_records_async`,
  `zerobus_stream_wait_for_offset_async`, `zerobus_stream_flush_async` and
  `zerobus_stream_get_unacked_records_async` now write the scheduling `CResult`
  before queuing the work, as the creates and close do. The callback could
  previously run first, so a caller that released `result` in its callback had
  it written to afterwards.

### Documentation

- Persistent streams are now in Beta. The API can still change in a minor release.

- Documented that the SDK frees the contents a headers provider callback puts
  in `CHeaders`, and which allocation helpers its array and strings must use.

### Internal Changes

- Arrow IPC ingest (blocking and async) decodes from the caller's bytes with no
  full-batch copy; async validates once. `zerobus.h` doc text only; no ABI change.

- `zerobus_stream_get_unacked_records` and its async variant now report an error
  through `CResult` for a record type the C API cannot represent, since the Rust
  SDK's record enums are now `#[non_exhaustive]`
  ([#909](https://github.com/databricks/zerobus-sdk/issues/909)). No record type
  reaches this path today. No ABI change; `zerobus.h` is unchanged.

### Behavior Changes

- Behavior change (no API change): `zerobus_sdk_recreate_stream`,
  `zerobus_sdk_recreate_arrow_stream`, their `_async` forms and the Arrow
  `_with_copy` forms now allow one recreate per source stream
  ([#1506](https://github.com/databricks/zerobus-sdk/issues/1506)). A second
  recreate of the same source, or one that starts while another runs, fails with a
  non-retryable `ZEROBUS_ERROR_INVALID_STATE` error. Before, each recreate replayed
  the same unacknowledged records again, so they were written twice. A recreate
  whose new stream fails to open or to take the replay leaves the source
  recreatable; a failed replay may already have re-sent records, so a retry can
  write them twice.

  Migration: recreate the stream that the recreate returned instead of the source
  again.

- A stream create with `max_inflight_requests` or `server_lack_of_ack_timeout_ms`
  set to 0 now fails with a non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT` error
  that names the field ([#1514](https://github.com/databricks/zerobus-sdk/issues/1514),
  [#1378](https://github.com/databricks/zerobus-sdk/issues/1378)). Before, with
  `max_inflight_requests` 0 the first ingest waited until the stream closed, and
  a zero timeout failed every attempt. Arrow streams reject a zero
  `server_lack_of_ack_timeout_ms` too. Migration: set both fields to at least 1.

- Sequential async gRPC calls on one stream are admitted in submission order, as the
  Arrow async calls are. This covers `zerobus_stream_ingest_{json,proto}_record_async`,
  `zerobus_stream_ingest_{json,proto}_records_async` and `zerobus_stream_flush_async`.
  Offsets follow the call order, and an async flush covers every earlier async ingest
  that succeeded. Callbacks can run in a different order. The flush's `flush_timeout_ms`
  budget now also covers its wait for that turn, so a flush queued behind a slow earlier
  call can time out sooner. It then fails with the flush timeout, or with the stream's
  own error if the stream has failed. `zerobus_stream_wait_for_offset_async` and
  `zerobus_stream_close_async` take no turn. Synchronous calls and the `*_nowait`
  ingests are unchanged and take no turn.
  Migration: raise `flush_timeout_ms` if an async flush queues behind slow async calls.
  Calls that overlap have no defined order; wait for the callback of each async call
  before a call that must come after it.

- Already scheduled async Arrow operations keep the stream alive after
  `zerobus_arrow_stream_free`. For IPC-only streams they still complete. For C Data
  streams, free aborts them, except a pending
  `zerobus_sdk_recreate_arrow_stream_with_copy_async`: free waits for its copy, and the
  recreate then continues. Free drops unacknowledged batches for both kinds. To
  keep the data, wait for every ingest callback, then call
  `zerobus_arrow_stream_close` or wait for a successful
  `zerobus_arrow_stream_close_async` callback, then free; if close fails, read
  `zerobus_arrow_stream_get_unacked_batches` first. Do not race free with a
  blocking call or with scheduling an operation.

- Arrow stream creation now reports whether the error is retryable, as
  ordinary stream creation does. A temporary failure, such as a retryable
  headers provider error, is retryable. Input errors stay non-retryable.
- Arrow Flight streams now compress IPC payloads with ZSTD by default, and
  passing `options = NULL` to stream creation also uses ZSTD. Set
  `ipc_compression = ZEROBUS_ARROW_COMPRESSION_NONE` to send uncompressed
  payloads. The default-config function writes `ZEROBUS_ARROW_COMPRESSION_ZSTD`
  into the caller's sized options struct.
- `zerobus_stream_close` and `zerobus_stream_close_async` now fail with the stream's
  terminal error when a stream failure closed the stream while records were still
  unacknowledged. They reported success. A repeated close succeeds as before.
  `zerobus_stream_get_unacked_records` and `zerobus_sdk_recreate_stream` still work
  after the failure. No ABI change
  ([#1290](https://github.com/databricks/zerobus-sdk/issues/1290)).
- A headers provider callback result with `count` above 0 and a null `headers`
  array, or with a null key or value, now fails with `InvalidArgument` instead
  of being accepted. Migration: a raw C callback must store an array from
  `zerobus_alloc_header_array` with every key and value set in `out`, or set
  `count` to 0.
- The headers provider `free_user_data` hook can now run after a failed stream
  creation returns, or after the stream is freed, on an internal thread. It runs
  after the last headers callback returns. Before, a failed creation called it
  before returning. With a null `free_user_data`, `user_data` and the callback
  must now stay valid for the life of the process, not only for the life of the
  stream. Migration: set `free_user_data` and release `user_data` in it
  ([#1494](https://github.com/databricks/zerobus-sdk/issues/1494)).

### Breaking Changes

- `CHeaders` now starts with `struct_size`; the headers callback writes to an
  output pointer, and `zerobus_free_headers` takes a pointer. Migration: write
  only fields covered by the supplied size, set `struct_size` to the size
  written, and pass the struct address to `zerobus_free_headers`; expect ABI 5.
  On a `CHeaders` you build yourself (for example `CHeaders tmp = {0}`), set
  `struct_size = sizeof(CHeaders)` before `zerobus_free_headers`; with
  `struct_size` 0 it frees nothing. `CHeader` keeps its layout.

- `CResult` now starts with `struct_size`. Migration: zero-initialize each
  result and set `struct_size = sizeof(CResult)` before each call; expect ABI 5.
  A size below the end of `grpc_code` or above 4096 bytes fails without
  writing. The old `CResult r = {0};` now fails every call with no message;
  use `CResult r = { .struct_size = sizeof(CResult) };`. Mirrors must append
  `int32_t error_code;` and `int32_t grpc_code;` after `is_retryable`; async
  callback results use the new layout.

- `CStreamConfigurationOptions` starts with a new `uintptr_t struct_size` field,
  so a newer header can append fields without breaking an older library. A
  `struct_size` smaller than the end of `ack_user_data` (128 bytes on 64-bit
  targets) or above 4096 bytes, or a larger struct whose bytes past the known
  layout are not zero, fails stream creation with a non-retryable error. A
  struct from an older header (at least the minimum) gets defaults for the
  fields it does not cover. `zerobus_get_default_config` now takes a
  `CStreamConfigurationOptions*`, writes only the first `struct_size` bytes, and
  returns `false` without writing for NULL or a `struct_size` outside the
  accepted range. `max_inflight_requests` is now `uint64_t`. A `bool` field
  holding a byte other than 0 or 1 fails stream creation. An unknown
  `record_type` still fails stream creation; the error now names the value and
  the accepted `ZEROBUS_RECORD_TYPE_PROTO` and `ZEROBUS_RECORD_TYPE_JSON`
  constants. Migration: zero-initialize the struct (`= {0}`), set
  `options.struct_size = sizeof(options)`, and call
  `zerobus_get_default_config(&options)` instead of assigning its return value;
  declare `max_inflight_requests` as `uint64_t` in mirrored structs; pass a
  `ZEROBUS_RECORD_TYPE_*` value.
- `CArrowStreamConfigurationOptions` starts with a new `uintptr_t struct_size`
  field. A `struct_size` smaller than the end of
  `stream_paused_max_wait_time_ms` (88 bytes on 64-bit targets), above 4096
  bytes, or a larger struct whose unknown bytes are not zero, fails stream
  creation with a non-retryable error. A `bool` byte other than 0 or 1 also
  fails stream creation.
  `zerobus_arrow_get_default_config` now takes a
  `CArrowStreamConfigurationOptions*`, writes only the first `struct_size`
  bytes, and returns `false` for NULL or a `struct_size` smaller than that
  minimum or above 4096 bytes.
  `max_inflight_batches` is now `uint64_t`; `ipc_compression` accepts only
  the `ZEROBUS_ARROW_COMPRESSION_*` values. Unknown compression values are rejected
  instead of falling back to uncompressed. The `-1` sentinel for
  `stream_paused_max_wait_time_ms` is replaced by
  `has_stream_paused_max_wait_time_ms` and a `uint64_t` value. Migration:
  zero-initialize the struct (`= {0}`), set
  `options.struct_size = sizeof(options)`, and call
  `zerobus_arrow_get_default_config(&options)`; declare
  `max_inflight_batches` as `uint64_t`; replace the `-1` sentinel with the
  presence flag and value, in that order in mirrored structs; use one of the
  `ZEROBUS_ARROW_COMPRESSION_*` constants; expect ABI version 5.

### Deprecations

### API Changes

- Added `CZerobusMultiplexedStream`, `zerobus_sdk_create_multiplexed_stream`,
  `zerobus_multiplexed_stream_close`, `zerobus_multiplexed_stream_is_closed`,
  and `zerobus_multiplexed_stream_free` (Beta). The header change is additive.
- Added `zerobus_proto_schema_fetch_async`, `ProtoSchemaFetchAsyncCallback`,
  `CSchemaFetchOptions`, and `ZEROBUS_STRUCT_SCHEMA_FETCH_OPTIONS` (13) for
  `zerobus_ffi_struct_size`. The function fetches a Unity Catalog table schema
  with OAuth client credentials and passes an owned `CZerobusProtoSchema` to the
  callback.
- Added `zerobus_sdk_builder_tls_ca_certificate_pem`,
  `zerobus_sdk_builder_tls_ca_certificate_file`,
  `zerobus_sdk_builder_tls_client_identity_pem`,
  `zerobus_sdk_builder_tls_client_identity_files`,
  `zerobus_sdk_builder_tls_domain_name`, and
  `zerobus_sdk_builder_tls_without_native_roots`. They are additive and keep ABI
  version 5.
- Added `zerobus_alloc_binary_header_value` to encode raw bytes as padded
  standard base64 for a `CHeader.value` with a `-bin` key. The SDK frees the
  result with `zerobus_free_headers`, like a value from `zerobus_alloc_cstring`.
- Added `CStreamAuth`, `CStreamAuthKind`, and the
  `CStreamAuthKind_HEADERS_PROVIDER`, `CStreamAuthKind_OAUTH`, and
  `CStreamAuthKind_FEDERATED` constants. The `CStreamAuthKind_PAT` constant is
  available only with the `pat-auth` feature.
- Added `ZEROBUS_STRUCT_STREAM_AUTH` for `zerobus_ffi_struct_size`, and added
  `zerobus_sdk_create_stream_with_auth` and
  `zerobus_sdk_create_stream_with_auth_async` for JSON and protobuf streams.
  The PAT kind requires the `pat-auth` feature and `ZEROBUS_PAT_AUTH`.
- Added `zerobus_sdk_create_arrow_stream_with_auth` for Arrow streams, and
  `zerobus_sdk_create_persistent_stream_with_auth` for persistent streams
  (`eos`, under `ZEROBUS_EOS`). Persistent PAT authentication requires the
  `pat-auth` feature and `ZEROBUS_PAT_AUTH`.

- Added `zerobus_arrow_stream_wait_for_offset_async`,
  `zerobus_arrow_stream_flush_async`, and `zerobus_arrow_stream_close_async`,
  using `BoolAsyncCallback`.
- Added `zerobus_arrow_stream_ingest_batch_async` and
  `zerobus_arrow_stream_ingest_c_data_async`, using `OffsetAsyncCallback`.
- Added `CLogLevel`, `CLogRecord`, `CLogCallback`, `ZEROBUS_STRUCT_LOG_RECORD`
  for `zerobus_ffi_struct_size`, and `zerobus_set_log_callback`. Its optional
  `free_user_data` hook releases owned data after the last delivery or when
  registration fails.
- Added the `stats_callback` and `stats_user_data` fields of
  `CArrowStreamConfigurationOptions`, `CStreamStatCallback`, `CStreamStat`,
  `CStreamStatKind`, and `CReconnectReason` (Beta). Added
  `ZEROBUS_STRUCT_STREAM_STAT` for `zerobus_ffi_struct_size`. The `zerobus.h`
  change is additive. An Arrow options `struct_size` that ends inside a stats pointer
  field fails stream creation with non-retryable
  `ZEROBUS_ERROR_INVALID_ARGUMENT`.
- Add stable `ZEROBUS_ERROR_*` codes and `CResult.error_code` and `grpc_code`.
- Added `zerobus_sdk_builder_token_cache_enabled` and
  `zerobus_sdk_builder_token_refresh_buffer_ms`. The `zerobus.h` change is
  additive.

- Added `zerobus_sdk_recreate_arrow_stream_with_copy` and
  `zerobus_sdk_recreate_arrow_stream_with_copy_async` to replay C Data batches
  through Arrow IPC into SDK-owned buffers. These functions are Beta; their names and
  shapes may change. The `zerobus.h` change is additive.

- Added `zerobus_sdk_recreate_arrow_stream`,
  `zerobus_sdk_recreate_arrow_stream_async`, and
  `CreateArrowStreamAsyncCallback` for closed Arrow stream recovery; the
  `zerobus.h` change is additive.
- Added `zerobus_sdk_create_arrow_stream_with_auth_async`, using
  `CreateArrowStreamAsyncCallback`, and
  `zerobus_arrow_stream_get_unacked_batches_async` with
  `ArrowBatchArrayAsyncCallback`. The `zerobus.h` change is additive.

- Appended `has_create_retries` and `create_retries` to both growable options
  structs. A caller using an older header's `struct_size` continues to work and
  gets the previous retry behavior because uncovered fields use their defaults.
  A caller enabling the new option must use a library that knows those fields;
  an older library rejects non-zero unknown fields instead of reading beyond its
  known layout.
- Added the additive `zerobus_sdk_create_stream_with_pat` and
  `zerobus_sdk_create_stream_with_pat_async` (Private Preview) behind the
  off-by-default `pat-auth` feature; `zerobus.h` gains two prototypes under
  `#if defined(ZEROBUS_PAT_AUTH)` and no existing signature changes.
- Add `zerobus_get_token`, `zerobus_free_token`, and the `CZerobusToken` struct
  (`access_token`, `expires_at_unix_ms`). The `zerobus.h` change is additive.
- Added `CIdpToken`, `IdpTokenSupplierCallback`,
  `zerobus_sdk_create_stream_with_federated_token`, and
  `zerobus_sdk_create_arrow_stream_with_federated_token`. The change to
  `zerobus.h` is additive.
- Added the opaque `CZerobusPersistentStream` type and the persistent stream functions
  listed above, behind the new off-by-default `eos` feature. `zerobus.h` declares them
  under `#if defined(ZEROBUS_EOS)`, and no existing declaration changes.
- Added `zerobus_alloc_retryable_error_message` to mark temporary errors.
- Added version and layout queries: `zerobus_ffi_version` returns the library
  version as a static string; `zerobus_ffi_abi_version` returns the ABI version
  (`ZEROBUS_FFI_ABI_VERSION`, starting at 1, bumped only on a breaking struct
  layout or signature change); `zerobus_ffi_features` returns a bit set with
  `ZEROBUS_FEATURE_PAT_AUTH` and `ZEROBUS_FEATURE_EOS` set for the features
  compiled in (unknown bits are reserved); and `zerobus_ffi_struct_size` returns
  the byte size of the public struct selected by a `ZEROBUS_STRUCT_*` kind, or 0
  for an unknown kind. The `zerobus.h` change is additive.
- Added `ZEROBUS_RECORD_TYPE_PROTO` and `ZEROBUS_RECORD_TYPE_JSON`, the
  accepted values of `CStreamConfigurationOptions.record_type`.
- Added `has_offset_id_seed` and `offset_id_seed` at the end of
  `CStreamConfigurationOptions` (persistent streams, `eos` feature). The flag
  and value set the offset of the first record of a new persistent stream; see
  the Persistent streams section of the README. The `zerobus.h` change is
  additive, and the ABI version is unchanged. A resume or an ephemeral create
  with the flag set fails with `ZEROBUS_ERROR_INVALID_ARGUMENT`.
- Added `ZEROBUS_ARROW_COMPRESSION_NONE`, `ZEROBUS_ARROW_COMPRESSION_LZ4_FRAME`
  and `ZEROBUS_ARROW_COMPRESSION_ZSTD`, the accepted values of
  `CArrowStreamConfigurationOptions.ipc_compression`.
- Added the payload limit to `CStreamConfigurationOptions`: the new
  `has_max_ingest_payload_bytes` flag and `max_ingest_payload_bytes` value, appended
  at the end. The value is the largest total encoded record size per ingest call, in
  bytes, for JSON and proto records. It applies only when the flag is true; zero is
  rejected with a non-retryable error. A larger ingest call fails with a
  non-retryable error before any send; the `_nowait` calls drop such a record
  without reporting it. When the flag is false, the core default of 10,420,224
  bytes applies. A value above the default passes this check, but the server
  rejects a request above 10 MiB.
- Added `ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD` (2), which compresses each whole gRPC
  request message with zstd. It is accepted by `ipc_compression`.
- Added `dictionary_handling` to `CArrowStreamConfigurationOptions` with
  `ZEROBUS_ARROW_DICTIONARY_HYDRATE`, `ZEROBUS_ARROW_DICTIONARY_RESEND`, and
  `ZEROBUS_ARROW_DICTIONARY_DELTA`. The default is Hydrate. Zerobus does not
  support Arrow dictionaries yet; Resend or Delta with dictionary-encoded
  columns fails stream creation with `ZEROBUS_ERROR_INVALID_SCHEMA`. The
  `uint32_t reserved0` field after it must be 0; another value fails stream
  creation with a non-retryable error. The struct ends at `reserved0`, with no
  tail padding.
- Added `zerobus_sdk_builder_producer_id` to `zerobus.h`.

- Added `CStreamStats` (Beta), `ZEROBUS_STRUCT_STREAM_STATS`,
  `zerobus_stream_get_stats`, `zerobus_arrow_stream_get_stats` and
  `zerobus_persistent_stream_get_stats` (`eos`, under `ZEROBUS_EOS`). The minimum
  `struct_size` is 80 bytes on 64-bit targets, the end of `reserved0`. On
  success, bytes beyond `sizeof(CStreamStats)`, up to `struct_size`, are set to
  zero.

- Added `zerobus_sdk_create_avro_stream_with_auth` and
  `zerobus_sdk_create_avro_stream_with_auth_async`, plus
  `zerobus_stream_ingest_avro_record`, `zerobus_stream_ingest_avro_record_async`,
  `zerobus_stream_ingest_avro_records`, and
  `zerobus_stream_ingest_avro_records_async` (Beta) behind the off-by-default
  `avro` feature. `zerobus.h` declares them under `#if defined(ZEROBUS_AVRO)`.
  The additive `ZEROBUS_FEATURE_AVRO` bit reports whether the library exports
  them; the ABI version remains 5.
