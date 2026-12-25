# NEXT CHANGELOG

## Release v1.11.0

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
  `ZerobusError.Retryable() == false`.

  Callers who relied on the automatic retries for this status now get the error
  at once. Correct the failed condition before reopening the stream or calling
  again.

- Added personal access token (PAT) authentication for JSON and protobuf streams
  (Private Preview). PAT authentication for Zerobus requires server-side enablement,
  so it is opt-in: `CreateStreamWithPersonalAccessToken` is compiled only with the
  `zerobus_pat` build tag (`go build -tags zerobus_pat`). A build without the tag
  behaves exactly as before. Call the method with a Databricks PAT created with the
  `zerobus` API scope. The SDK sends the token as given, never refreshes or logs it,
  and fails stream creation or recovery with a non-retryable error once the token is
  rejected, expired, or revoked. An empty or whitespace-only token is rejected before
  connecting. Not available for Arrow Flight streams. A build with
  the tag links only against FFI archives built with the FFI's `pat-auth` feature;
  the archives bundled with this release include it, and in a source checkout
  `go generate` rebuilds archives that lack it. See `examples/json/pat/`
  (`go run -tags zerobus_pat .`).
- Creating an SDK or calling `NewProtoSchemaFromUCJSON` now checks the native
  library's ABI version once per process and fails with an error naming the
  expected and the actual version when the linked `libzerobus_ffi` is
  incompatible.
- Added `WithProducerID`, which sets a producer id: the name of the application or component that
  writes the data. The SDK sends it as a `producer/<id>` token in the user-agent header, after the
  SDK prefix and before the application name. `NewZerobusSdkWithOptions` trims the id, then
  returns a non-retryable error if it is longer than 128 bytes or holds a byte outside ASCII
  letters, digits and ``!#$%&'*+-.^_`|~/``. It also returns one if a producer id is set and the
  application name is not ASCII. A `user-agent` from a headers provider must be ASCII: the SDK
  does not check it, and the server drops a non-ASCII `user-agent`. A blank id means no
  producer id, and the last `WithProducerID` wins.
- Configure up to n first-open retries independently of reconnect retries for
  gRPC and Arrow streams, and persistent streams (in development). Unset preserves
  existing behavior; zero fails fast. Before this option, the only way to stop
  first-open retries was to disable recovery, which also stops reconnects.
  (`RecoveryRetries = 0` means the default of 4 in Go, so it never limited them.)

### Deprecations

### Bug Fixes

- A slow `HeadersProvider` no longer stalls other streams: the native library now runs
  it on a blocking thread, not on a shared runtime worker. A stream still runs one
  provider call at a time; a call that starts while an earlier one still runs waits for
  it. A `GetHeaders` call can still be running after a failed create returns; state it
  uses must stay valid until it returns. A call from a failed create can still be
  running when a later create calls the same provider, so calls can overlap.
  Migration: make `GetHeaders` safe for concurrent calls
  ([#1494](https://github.com/databricks/zerobus-sdk/issues/1494)).
- `Flush()` and `WaitForOffset()` no longer return a retryable timeout error for an
  offset that the server acknowledged just before the timeout, so a retry does not
  write the record twice.
- Behavior change (no API change): `MaxInflightRequests` above 576,460,752,303,423,487 on
  64-bit targets and `MaxInflightBatches` above 2,305,843,009,213,693,951 on 64-bit targets
  (both lower on 32-bit targets: 268,435,455 and 536,870,911) now make stream creation
  return a non-retryable error. Before, on 64-bit targets a `MaxInflightRequests` value up to
  1,152,921,504,606,846,975 crashed the process; a larger one, and any `MaxInflightBatches`
  value above its maximum, made stream creation return a generic panic error. A value below the
  maximum whose memory cannot be reserved also makes stream creation return a non-retryable
  error; on Linux, the OS can still kill the process later if it overcommits memory.
  In-flight batches allocate nothing up front.
- When a stream creation or recovery attempt times out on a connection that had
  already opened a stream before the attempt started, the next attempt now uses a
  new connection. Previously every retry reused the same connection, so when a
  connection stopped responding without closing, each attempt waited its full
  `RecoveryTimeoutMs` and stream creation failed after all retries. A connection
  that is still being set up, or that only came up during the attempt, is kept,
  so a slow dial can finish on a later attempt.
- Behavior change (no API change): `Flush()` and `WaitForOffset()` on a failing stream now
  return the stream's real error instead of a generic retryable "Stream closed" error, so a
  terminal cause is no longer reported as retryable.
- Ingest on a stream already failed by a terminal error now returns that error's real
  cause with the correct retryability, the same closed-stream error `Flush()` and
  `WaitForOffset()` report, instead of a synthetic retryable "Stream is closed" error.
  Use-after-close is unchanged: `Close()` frees the stream, so ingest on a closed
  stream still returns the wrapper's non-retryable "Stream has been closed" error
  before reaching the core. Empty batches still return -1 with no error.
  Migration: ingest on a failed stream can now return a non-retryable cause such as
  `PermissionDenied`; stop retrying it and recreate the stream instead.

### Documentation

- Clarified the custom `HeadersProvider` docs: the SDK uses the returned headers,
  subject to its metadata validation and encoding, and does not require an
  `authorization` header. On gRPC streams (JSON and Protobuf) the SDK does not add
  `x-databricks-zerobus-table-name`, so a custom provider includes it when the
  endpoint needs it; Arrow Flight streams set that header themselves and ignore
  the provider's value.

### Internal Changes

- Added the cgo binding for the FFI's `zerobus_sdk_create_stream_with_pat`, in a file
  compiled only with the `zerobus_pat` build tag, so untagged builds never reference
  the symbol and still link against an FFI archive built without `pat-auth`. The Go
  release workflow, `go generate`, and `make build-rust` build the FFI with `eos` and
  `pat-auth`, and the release workflow checks the archives for the PAT symbol names,
  alongside the federated symbols. Go CI builds, vets, and tests the SDK with and
  without the tag.
- Blocking native stream calls now hold their own reference to the FFI stream handle ([#1322](https://github.com/databricks/zerobus-sdk/issues/1322)).
- Update the result, headers, and IdP token mirrors for native ABI 5; no API or
  behavior change.
- Update the gRPC options mirror for the payload-limit fields, and the Arrow
  options mirror for dictionary handling and its constants. Add the
  `ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD` define; no API or behavior change.

- Tracks the FFI's growable `CStreamConfigurationOptions` and
  `CArrowStreamConfigurationOptions`: the cgo mirrors set `struct_size` and
  pass their in-flight counts as `uint64_t`. The SDK expects native ABI version
  5. No API or behavior change.
- High-volume per-record, per-batch and per-acknowledgment ingest events, ingest/flush spans
  and token cache hits in the Rust core are now at TRACE instead of DEBUG. To retain these
  diagnostics while keeping the rest of the SDK's logs, set
  `RUST_LOG=databricks_zerobus_ingest_sdk=debug,databricks_zerobus_ingest_sdk::stream=trace,databricks_zerobus_ingest_sdk::token_cache=trace`.

### API Changes

- Added `ZerobusSdk.CreateStreamWithPersonalAccessToken` (Private Preview; compiled
  only with the `zerobus_pat` build tag).
- Added `WithProducerID`.
- Added `StreamConfigurationOptions.OffsetIDSeed` (`*int64`, nil by default) to set the
  offset of the first record of a new persistent stream, from 0 to 2^62. It is honored
  only by `CreatePersistentStream` and `CreatePersistentStreamWithHeadersProvider`
  (in development). A seed above 0 makes `ResumeWatermark()` return the seed minus
  one. Other calls return an error when it is set. The native ABI is unchanged.
- Added `CreateRetries *uint32` to `StreamConfigurationOptions` and
  `ArrowStreamConfigurationOptions`. The FFI fields are appended to growable
  configuration structs; callers built against an older header continue to work
  with the previous retry behavior. To enable `CreateRetries`, link against an
  FFI library that knows the new fields; an older library rejects non-zero
  unknown fields instead of reading beyond its known layout.
