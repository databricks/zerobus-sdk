# Version changelog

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
