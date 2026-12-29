# Version changelog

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
  gRPC and Arrow streams, and persistent streams (Beta). Unset preserves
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

- Persistent streams are now in Beta. The API can still change in a minor release.

- Built on Rust SDK 3.5.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.5.0.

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
- Update the Arrow options mirror for the native stats callback fields, left
  unset; no API or behavior change.

- Tracks the FFI's growable `CStreamConfigurationOptions` and
  `CArrowStreamConfigurationOptions`: the cgo mirrors set `struct_size` and
  pass their in-flight counts as `uint64_t`. The SDK expects native ABI version
  5. No API or behavior change.

### API Changes

- Added `ZerobusSdk.CreateStreamWithPersonalAccessToken` (Private Preview; compiled
  only with the `zerobus_pat` build tag).
- Added `WithProducerID`.
- Added `StreamConfigurationOptions.OffsetIDSeed` (`*int64`, nil by default) to set the
  offset of the first record of a new persistent stream, from 0 to 2^62. It is honored
  only by `CreatePersistentStream` and `CreatePersistentStreamWithHeadersProvider`
  (Beta). A seed above 0 makes `ResumeWatermark()` return the seed minus
  one. Other calls return an error when it is set. The native ABI is unchanged.
- Added `CreateRetries *uint32` to `StreamConfigurationOptions` and
  `ArrowStreamConfigurationOptions`. The FFI fields are appended to growable
  configuration structs; callers built against an older header continue to work
  with the previous retry behavior. To enable `CreateRetries`, link against an
  FFI library that knows the new fields; an older library rejects non-zero
  unknown fields instead of reading beyond its known layout.

## Release v1.10.0

### New Features and Improvements

- Added `ProtoSchema`, which builds a table's protobuf descriptor from its Unity
  Catalog metadata and encodes JSON records into it, so Protocol Buffer streams
  need no `.proto` file. Build one with `NewProtoSchemaFromUCJSON` from the body of
  `GET /api/2.1/unity-catalog/tables/{full_name}`, set `DescriptorProto()` as
  `TableProperties.DescriptorProto`, and ingest the bytes from `EncodeJSON`. It
  wraps the Rust FFI functions that the C++ `ProtoSchema` uses
  ([#376](https://github.com/databricks/zerobus-sdk/issues/376)).

### Deprecations

### Bug Fixes

- `IngestRecordOffset`, `IngestRecordNowait` and the deprecated `IngestRecord` on
  `ZerobusStream`, and `IngestRecordOffset` on `ZerobusPersistentStream`, now accept a
  zero-length Protocol Buffer record instead of failing with `empty data`. A
  message with every field unset encodes to zero bytes, so a row with every column
  null could be ingested only in a batch.

### Documentation

### Internal Changes

- The FFI SDK handle is now reference-counted, so a pending native create keeps the SDK alive ([#1127](https://github.com/databricks/zerobus-sdk/issues/1127)).

### API Changes

## Release v1.9.0

### New Features and Improvements

- Arrow Flight streams now compress IPC payloads with ZSTD by default.
  `DefaultArrowStreamConfigurationOptions()` sets `IPCCompression` to `IPCCompressionZstd`, and the
  zero value `IPCCompressionDefault` and nil options also mean ZSTD instead of no compression. To
  keep sending uncompressed payloads, set `IPCCompression` to `IPCCompressionNone`.
- Added external-IdP token federation, for example with Microsoft Entra ID, so a
  stream can authenticate with an IdP token instead of a Databricks OAuth client
  secret. Build a `FederatedToken` with `NewFederatedToken` from an
  `IdpTokenSupplier`, optionally with `WithClientID` for workload identity
  federation, and pass it to `CreateStreamWithFederatedToken` or
  `CreateArrowStreamWithFederatedToken`. The SDK exchanges the IdP token for a
  Zerobus-scoped Databricks token (RFC 8693), caches it, and refreshes it before
  it expires ([#1069](https://github.com/databricks/zerobus-sdk/issues/1069)).
- Added persistent (Eos) streams in development. `CreatePersistentStream` opens a
  durable stream, and `ResumePersistentStream` reconnects to it by stream ID. The
  `...WithHeadersProvider` variants take a custom `HeadersProvider`. The returned
  `ZerobusPersistentStream` has `StreamID()` and `ResumeWatermark()`. A resumed stream
  numbers its offsets from the watermark plus one. The API can change in a minor
  release. Only JSON and Protocol Buffer records are supported.

- Behavior change (no API change): stream creation and recovery retries now wait
  `RecoveryBackoffMs` plus random jitter of up to the same amount, instead of a fixed
  `RecoveryBackoffMs` interval. The wait is never shorter than `RecoveryBackoffMs`; with
  the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation that winds down cleanly waits only 0–250 ms.

  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. To keep the total retry
  window close to the previous one, lower `RecoveryRetries`.

### Deprecations

### Bug Fixes

- Treat OAuth token endpoint HTTP 408 and 429 as retryable. Stream creation and
  recovery honor `Retry-After` up to 60 s.
  Migration: `ZerobusError.IsRetryable` is now `true` for this error; update code
  that treated a token 408 or 429 as non-retryable.
- A custom `HeadersProvider`'s `cgo.Handle` now stays an integer on the Go side
  and is converted to the FFI's `user_data` pointer only in C. Holding a handle in
  a pointer-typed Go variable isn't allowed by `runtime/cgo`, and the runtime
  could throw `invalid pointer found on stack` if a goroutine's stack moved while
  it held one.
- `CreateStream`, `CreateStreamWithHeadersProvider`, `CreateArrowStream` and
  `CreateArrowStreamWithHeadersProvider` now keep the `ZerobusSdk` alive until the
  native create returns. If the create was the caller's last use of the SDK, a GC
  during the call could run the SDK's finalizer and free it while the FFI was still
  using it.
- `ZerobusStream` and `ZerobusArrowStream` methods, such as `Flush` and
  `WaitForOffset`, now keep the stream alive until the native call returns. If the
  call was the caller's last use of the stream, a GC while it waited could run the
  stream's finalizer, which closed and freed the stream mid-call.
- `ZerobusStream.IngestRecordsOffset` and `IngestRecordsNowait` now accept an empty
  `[]byte` in a batch of Protocol Buffer records. Go passes a NULL pointer for it,
  and the FFI built a slice from that pointer, which was undefined behavior.
- `RecordAck.Await` now holds its stream rather than the stream's native pointer.
  The stream stays alive while an ack is pending, and `Await` after `Close` returns
  a closed-stream error instead of using the freed stream.
- A custom `HeadersProvider`'s header names, values and error messages are now
  allocated by the FFI library, which frees them. They were allocated with
  `C.CString`, and on Windows the two can use different heaps. A header name or
  value containing a NUL byte now fails the request instead of being cut at the
  NUL, and a NUL byte in an error message is escaped. A panic in `GetHeaders` now
  fails the request instead of crashing the program.
- Behavior change (no API change): `ZerobusStream.Close()` now returns the stream's
  terminal error when a stream failure, such as a dropped connection with
  `Recovery: false`, closed the stream while records were still unacknowledged. It
  returned `nil`, so a caller that relied on `Close()` to flush got no sign that the
  records were lost. `Close()` still frees the stream either way, so call
  `GetUnackedRecords()` before it. `ZerobusArrowStream.Close()` already returned the
  error. If your code calls `Close()` after handling the stream's failure, expect that
  failure from `Close()` once. A deferred `Close()` drops its error, so call `Flush()` and
  check its error before the stream is closed
  ([#1290](https://github.com/databricks/zerobus-sdk/issues/1290)).

### Documentation

- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README, examples, and API docs link to it instead of repeating
  cloud-specific URLs.

### Internal Changes

### API Changes

- Added `IdpTokenSupplier`, `FederatedToken`, `FederatedTokenOption`,
  `NewFederatedToken`, `WithClientID`,
  `ZerobusSdk.CreateStreamWithFederatedToken`, and
  `ZerobusSdk.CreateArrowStreamWithFederatedToken`.
- Added `ZerobusPersistentStream`, `ZerobusSdk.CreatePersistentStream`,
  `ZerobusSdk.ResumePersistentStream`,
  `ZerobusSdk.CreatePersistentStreamWithHeadersProvider`, and
  `ZerobusSdk.ResumePersistentStreamWithHeadersProvider`. The persistent stream type
  is in development.

## Release v1.8.0

### New Features and Improvements

### Deprecations

### Bug Fixes

### Documentation

- Built on Rust SDK 3.0.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v3.0.0.
  Rust 3.0.0 breaking changes (Arrow 60 type mixing, `tonic` types leaving the
  public API, `TlsConfig`, generated gRPC types, and `EncodedBatch` storage)
  do not change the Go public API.

### Internal Changes

- Set `sdkVersion` to `1.8.0` so the wire user-agent matches this tag.

### API Changes

## Release v1.7.0

### New Features and Improvements

- JSON and protobuf streams now use a dedicated gRPC connection by default.
  Pass `WithConnectionPerStream(false)` to `NewZerobusSdkWithOptions` to share
  one HTTP/2 connection across streams.

### Deprecations

### Bug Fixes

### Documentation

- Built on Rust SDK 2.9.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.9.0.

### Internal Changes

### API Changes

## Release v1.6.0

### New Features and Improvements

- Promoted Arrow Flight ingestion to general availability across its APIs,
  documentation, and examples.

### Deprecations

### Bug Fixes

### Documentation

- Built on Rust SDK 2.8.0. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.8.0.

### Internal Changes

### API Changes

## Release v1.5.0

### New Features and Improvements

### Deprecations

### Bug Fixes

### Documentation

- Corrected consumer installation so tagged releases do not require Rust or
  `go generate`. Documented that `make build-go` depends on the Rust FFI build.
- Documented that `GetUnackedRecords()` must run before `Close()`, that
  `RecordAck.Await()` waits for server durability, and that one stream can be
  used from multiple goroutines.
- Added `Flush()` to copyable example snippets.
- Batch examples name the offset returned by `IngestRecordsOffset` `batchOffset`.
  Example and test modules keep the CI toolchain Go versions; the documented
  SDK minimum remains Go 1.21+.
- Built on Rust SDK 2.7.1. Wrapper-facing notes for that core are in
  `rust/CHANGELOG.md` and https://github.com/databricks/zerobus-sdk/releases/tag/rust/v2.7.1.

### Internal Changes

### API Changes

## Release v1.4.0

### Bug Fixes

- Fixed a use-after-free in which a custom `HeadersProvider` could be freed while
  a background worker was still calling into it during connection recovery. The
  provider's `cgo.Handle` ownership is now handed to the FFI, which releases it
  (via a new destroy callback) only after any in-flight `GetHeaders` has
  returned, instead of deleting it on stream close. This removes the per-stream
  handle registry. No public API change.
- The HTTP `user-agent` now identifies this wrapper as
  `zerobus-sdk-go/<version>` instead of using the Rust core's identifier.

## Release v1.3.0

### New Features and Improvements

- Added `NewZerobusSdkWithOptions` and `WithApplicationName`. The application
  name is appended to the HTTP `user-agent` header as
  `zerobus-sdk-go/<version> <application_name>` for server-side attribution.
  The existing two-argument `NewZerobusSdk` signature is unchanged.

### Bug Fixes

- The HTTP `user-agent` now identifies this wrapper as
  `zerobus-sdk-go/<version>` instead of using the Rust core's identifier.

### Documentation

- Documented application-name configuration and updated every Go example to
  demonstrate it.
- Clarified throughput guidance in the README, godoc, and examples: ingest records in a loop without waiting and call `Flush()` once, rather than calling `WaitForOffset()` after every record. Documented that the ack watermark is monotonic, so waiting on the last offset confirms all prior records.

### Internal Changes

- Added Darwin AMD64 and ARM64 static-library artifacts to the Go release build by cross-compiling the FFI with Zig, so release PRs can include the full supported platform matrix without a macOS runner.
- Added a Go SDK version constant used to construct the wrapper-specific
  user-agent identifier.
- Switched SDK construction to the additive C builder API and refreshed all
  five bundled FFI archives so they export the builder symbols. Removed the
  deprecated `zerobus_sdk_set_use_tls` call, which was already a no-op.
- Enabled thin LTO for release FFI builds so the bundled static libraries stay
  below repository file-size limits on every supported platform.
- Added the new ack-callback fields (`ack_on_ack`, `ack_on_error`, `ack_user_data`) to the cgo `CStreamConfigurationOptions` mirror to keep it byte-identical with the C FFI struct. The Go SDK has no ack-callback API yet and leaves these null, so behavior is unchanged.
- The integration-test protobuf bindings (`go/tests/pb`) and the pure-Go SDK bindings (`purego/internal/zerobuspb`) are now generated from the single canonical `rust/sdk/zerobus_service.proto`, instead of local per-module copies. Regenerate with `go/tests/generate_proto.sh` or `go generate ./...` in the purego package. No behavior change — the committed generated code is unchanged.

### API Changes

- Added `SdkOption`, `WithApplicationName`, and
  `NewZerobusSdkWithOptions`.

## Release v1.2.0

### New Features and Improvements

- **`IngestRecordNowait` / `IngestRecordsNowait`**: New fire-and-forget ingestion methods on `ZerobusStream`. Both return immediately after spawning a background task; ingestion errors are silently ignored. `IngestRecordNowait` accepts a single `[]byte` or `string` payload; `IngestRecordsNowait` accepts a batch as `[]interface{}`. Returns immediately after spawning a background task to queue the record; accepts `[]byte` (protobuf) or `string` (JSON). Ingestion errors from the background task are silently ignored.
- **Arrow Flight promoted to Beta**: The Arrow Flight ingestion API (`ZerobusArrowStream`, `CreateArrowStream`, `CreateArrowStreamWithHeadersProvider`, `ArrowStreamConfigurationOptions`) is no longer labelled experimental/unsupported. The API is stabilising but may still change before reaching GA.
- **Arrow Flight — graceful stream close**: When the server signals an impending close, the client pauses sends, drains in-flight acks within a bounded wait, then recovers.
- **`ArrowStreamConfigurationOptions.StreamPausedMaxWaitTimeMs`**: Optional `*uint64` limiting how long to wait (ms) while paused (`nil` = full server duration, `0` = immediate recovery).

### Bug Fixes

- **Reduced GC pressure in batch ingest FFI paths** ([#271](https://github.com/databricks/zerobus-sdk/issues/271)): `streamIngestJSONRecords` was allocating one heap-allocated closure per record per call (defer-in-loop). These closures are not pooled by the Go runtime, causing measurable allocation growth at high ingestion rates. Fixed by replacing N defers with a single closure. `streamIngestProtoRecords` was also allocating the pointer/length arrays on the Go heap and unnecessarily pinning them; both are now allocated in C memory via `C.malloc`.
- **Vendoring support**: `go mod vendor` now preserves the prebuilt FFI archives under `lib/<GOOS>_<GOARCH>/` when downstream consumers vendor this module. Previously, cgo `#cgo LDFLAGS` paths were invisible to the vendor tool's dependency analysis, so vendored builds failed to link.

## Release v1.1.1

Re-release of v1.1.0 with pre-built FFI libraries included. v1.1.0 is retracted due to missing native libraries.

### Major Changes

- **License: Migrated from the Databricks License to the Apache License 2.0**

### New Features and Improvements

**[Experimental] Arrow Flight Ingestion**: Added experimental Arrow Flight support for high-throughput Apache Arrow RecordBatch ingestion

- New `CreateArrowStream` and `CreateArrowStreamWithHeadersProvider` methods on `ZerobusSdk`
- New `ZerobusArrowStream` type with `IngestBatch`, `WaitForOffset`, `Flush`, `Close`, and `GetUnackedBatches` methods
- Configurable IPC compression via `ArrowStreamConfigurationOptions.IpcCompression` (supports `LZ4Frame` and `Zstd`)

## Release v1.1.0 (retracted)

Retracted — broken release. Use v1.1.1 instead.

## Release v1.0.0.

GA release of the Databricks Zerobus Ingest SDK for Go.

### New Features and Improvements
- Added HTTP proxy support via standard environment variables (`grpc_proxy`, `https_proxy`, `http_proxy`), following gRPC core conventions. Proxied connections use HTTP CONNECT tunneling with end-to-end TLS. Supports `no_grpc_proxy` / `no_proxy` for bypass rules.

### Deprecations


### Bug Fixes
**IMPORTANT**: Fixed memory safety issue where Go garbage collector could move data while Rust FFI was reading it, causing crashes          
    - Implemented proper memory pinning using `runtime.Pinner` in all FFI functions that pass Go slices to Rust
    - Updated `streamIngestProtoRecords`, `streamIngestProtoRecord`, `streamIngestJSONRecords`, `sdkCreateStream`, and
  `sdkCreateStreamWithHeadersProvider`
    - Uses `unsafe.SliceData()` for safe pointer conversion (requires Go 1.20+)
    - Pins data before passing to Rust, ensuring pointers remain valid during FFI calls

### Documentation


### Internal Changes


### API Changes


## Release v0.2.1

### Bug Fixes

- **Critical**: Fixed CGO pointer violations in batch ingestion APIs that caused runtime panics with "cgo argument has Go pointer to unpinned Go pointer"
  - Fixed `IngestRecordsOffset()` for both JSON and Protocol Buffer records
  - Fixed by allocating pointer arrays in C memory instead of Go memory
- Added NULL checks for all `malloc` calls to handle out-of-memory scenarios gracefully
  - Added checks in batch ingestion functions
  - Added checks in headers provider callback

### Internal Changes
- Updated all SDK pointer validation to work with wrapper structure

## Release v0.2.0

### New Features and Improvements

- Introduced simplified `IngestRecordOffset()` API that returns offsets directly as `(int64, error)` instead of returning a future-like `RecordAck`. This is now the recommended way to ingest records.
- Batch ingestion API `IngestRecordsOffset()` that accepts multiple records and returns one offset for the entire batch. Optimized for high-throughput scenarios where ingesting multiple records at once improves performance.
- Explicit control over waiting for server acknowledgments with `WaitForOffset()` method. Allows waiting for specific offsets without blocking on all records.
- Enabled retrieval of all records that have not been acknowledged, in case of stream failure, with `GetUnackedRecords()` method.
- Enabled Rust core tracing logs visible from Go applications via `RUST_LOG` environment variable. Provides detailed debugging information from the underlying SDK.
- Updated to `databricks-zerobus-ingest-sdk` v0.4.0 with latest improvements and bug fixes

### Deprecations

- `IngestRecord()` method is deprecated in favor of `IngestRecordOffset()`. The old API remains functional for backwards compatibility but will be removed in a future major version. IDEs will show deprecation warnings with migration guidance.

### Bug Fixes

- Fixed memory leaks caused by ACK tracking futures not being properly cleaned up when streams closed
- Corrected offset values to start from 0 (matching Rust SDK's `OffsetIdGenerator` behavior) instead of 1
- Fixed stream cleanup to properly free all resources without requiring manual ACK task abortion

### Documentation

- Updated READMEs
- Reorganized examples into `json/single`, `json/batch`, `proto/single`, and `proto/batch` directories
- Added batch ingestion examples demonstrating `IngestRecordsOffset()` in both JSON and protobuf examples

### Internal Changes

- Removed `ACK_REGISTRY`, `ACK_COUNTER`, and `STREAM_ACKS` global static state from FFI layer
- Removed async task spawning and future tracking in FFI layer
- Changed internal implementation to call Rust SDK's `ingest_record_offset()` and `ingest_records_offset()` instead of deprecated APIs

### API Changes

- `IngestRecordOffset(payload interface{}) (int64, error)` - Returns offset directly after queuing record for ingestion
- `IngestRecordsOffset(records []interface{}) (int64, error)` - Batch ingestion API that returns one offset for the entire batch
- `WaitForOffset(offset int64) error` - Explicitly wait for server acknowledgment of a specific offset
- `GetUnackedRecords() ([]interface{}, error)` - Retrieve all unacknowledged records that are still in-flight (call only after stream closes/fails)
- `IngestRecord()` now returns immediately with an offset wrapped in `RecordAck`
- `RecordAck.Await()` now blocks and waits for server acknowledgment (calls Rust SDK's `wait_for_offset()`)
- `RecordAck.Offset()` returns the offset immediately without waiting

## Release v0.1.0

Initial release of the Databricks Zerobus Ingest SDK for Go.

### Features

- **Static Linking** - Self-contained binaries with no runtime dependencies
- **Go SDK wrapper** around the high-performance Rust implementation
- **CGO/FFI integration** for seamless Go-to-Rust interoperability
- **JSON ingestion** support for simple data streaming
- **Protocol Buffer ingestion** for type-safe, efficient data encoding
- **OAuth 2.0 authentication** with Unity Catalog integration
- **Automatic retry and recovery** for transient failures
- **Configurable stream options** including inflight limits, timeouts, and recovery behavior
- **Async acknowledgments** for tracking record ingestion

### API

- Added `ZerobusSdk` struct for creating and managing ingestion streams
- Added `ZerobusStream` for bidirectional gRPC streaming
- `IngestRecord()` method that accepts both JSON (string) and Protocol Buffer ([]byte) data
- Added `StreamConfigurationOptions` for fine-tuning stream behavior
- Added `ZerobusError` for detailed error handling with retryability detection
- `Flush()` method to ensure all pending records are acknowledged
- `Close()` method for graceful stream shutdown

### Build System

- Static library compilation for portability
- Platform detection for Linux and macOS
- Automated build scripts for development and release
- No LD_LIBRARY_PATH configuration required

### Documentation

- Comprehensive README with quick start examples
- JSON and Protocol Buffer usage examples
- API reference documentation
- Troubleshooting guide
- Performance optimization tips
