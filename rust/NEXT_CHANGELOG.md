# NEXT CHANGELOG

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
  first record of a new persistent stream (in development, `eos` feature).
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

- Corrected the `ZerobusSdkBuilder::application_name` and `HeadersProvider`
  docs: a `user-agent` value returned by a headers provider is sent before the
  SDK value, not ignored.
- Documented the pre-encoded `AvroBytes` datum contract (a bare Avro binary datum written with
  the writer schema — not a container file, single-object, or Confluent-framed) and that union
  branch selection for an untagged scalar is implementation-defined and differs across SDKs, in
  `examples/avro/README.md`.

### Internal Changes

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

### Deprecations

### API Changes

- Added `ZerobusSdkBuilder::producer_id`.
- Added `PersistentStreamBuilder::offset_id_seed` (`eos` feature) and the
  `offset_id_seed` field of `CreatePersistentStreamRequest` in
  `zerobus_service.proto`.
- Added `StreamStats`, `LastStreamError` and `StreamStatsReader`, and `stats()` and
  `stats_reader()` on `ZerobusStream`, `ZerobusArrowStream` and `PersistentStream`.
- Added `ZerobusError::grpc_status()`, and made `GrpcStatus::retry_delay()` public.
