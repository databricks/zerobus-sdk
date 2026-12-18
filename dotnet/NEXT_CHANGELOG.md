# NEXT CHANGELOG

## Release v1.0.0

### Breaking Changes

- Version 1.0.0 is the first generally available .NET release. Use the .NET 10 SDK
  for development and examples. The package retains a `net8.0` assembly for
  compatibility. Building the native library from source now requires Rust 1.88
  or newer for Avro and the MSVC toolchain on Windows.
- `Dispose` and `DisposeAsync` release the stream and log close failures. Call
  `Close` or `CloseAsync` explicitly to observe failures and recover records
  before disposal. Once closing starts, new writes fail immediately. Concurrent
  close calls share the result.
- Await create and ingest tasks inside your exception handler. Asynchronous
  validation errors fault the returned task. Calls on a disposed SDK now raise
  `ObjectDisposedException`.
- Skip empty batches on ordinary streams. They now throw `ArgumentException`
  instead of returning offset -1. A single zero-byte protobuf message is valid.
  Validate its contents explicitly if your application requires a nonempty message.
- `MaxInflightRequests` accepts 1 through 2,147,483,647 or `null` for the default.
  Reject null batch elements and embedded NUL characters in text inputs before
  submission. The SDK now rejects these inputs instead of truncating strings.
- JSON and protobuf streams use dedicated gRPC connections by default.
  Set `ConnectionPerStream(false)` on the builder to share a connection.
- Ingestion after close is non-retryable. Failed writes, waits, flushes and replay
  report the original terminal cause. Check `IsRetryable` before retrying.
  Fix permanent errors such as missing permissions first.
- The OAuth endpoint's HTTP 408 and 429 responses are retryable. Stream creation
  and recovery honor `Retry-After` up to 60 seconds. A custom headers provider
  can now request retry by throwing a retryable `ZerobusException`. Use a
  permanent exception to stop recovery.
- Creation and recovery backoff now includes up to one additional backoff
  interval of jitter. The default four retries wait 8–16 seconds in total.
  A lost gRPC stream also waits before its initial reconnect. A clean server
  rotation reconnects immediately for gRPC and after up to 250 ms for Flight.
  Server retry hints can extend the wait. Reduce `RecoveryRetries` to limit
  the retry window.

### New Features and Improvements

- Open Arrow Flight streams with `CreateArrowStream` or `CreateArrowStreamAsync`.
  Supply IPC bytes or use `ArrowExtensions` with Apache Arrow schemas and record
  batches. Supported layouts use the C Data interface. Configure compression,
  dictionary handling, timeouts and in-flight batches. Recreate a failed Arrow
  stream to replay unacknowledged batches.
- Send pre-encoded Avro datums with `CreateAvroStream` and `AvroZerobusStream`
  (Beta). Provide the JSON writer schema at creation or set `TableProperties.AvroSchema`.
- Build dynamic protobuf descriptors using `ProtoSchema.FromUnityCatalogJson`
  or `ProtoSchema.FetchAsync`. Encode JSON rows with `EncodeJson`.
- `StreamAuth` supports OAuth, headers providers, workload and account federation,
  and personal access tokens (Private Preview, server enablement required).
  PAT support excludes Arrow. Configure token caching and refresh on the builder.
  `ZerobusSdk.GetToken` returns a fresh table-scoped `OAuthToken` and expiry
  for other Zerobus protocols.
- Configure mutual TLS, trusted CAs, file-based certificates, server names and
  binary gRPC metadata. The `JsonSingle` example shows federation and private CAs.
- Set `MaxIngestPayloadBytes` to limit the total encoded bytes per gRPC ingest
  call. The native default is 10,420,224 bytes.
- Register `IAckCallback` on an ordinary gRPC stream for ordered acknowledgments
  (Beta). `CallbackMaxWaitTime` controls callback draining. The default is five
  seconds. Exceptions go to Trace and the configured logger.
- Distribute JSON and protobuf across 1–64 substreams with
  `CreateJsonMultiplexedStream` or `CreateProtoMultiplexedStream` (Beta).
  Use message IDs for waits and `IMultiplexedAckCallback` for concurrent
  acknowledgments. Empty multiplexed batches return `null`. A single flush
  timeout covers queueing and acknowledgment.
- Send SDK events to `ILoggerFactory`, collect process-wide `Databricks.Zerobus`
  metrics and inspect `GetStats()` on ordinary and Arrow streams.
- NuGet includes native libraries for macOS Intel and Apple Silicon alongside
  Windows x64 and Linux x64 and arm64 with glibc or musl.

### API Changes

- Use a table name and reusable `StreamAuth` with typed factories. Protobuf
  descriptors accept `ReadOnlyMemory<byte>`. Cast an all-null argument when
  necessary to select the intended overload. `StreamAuth.OAuth` rejects empty
  credentials. Legacy credential overloads keep their prior handling.
- Configure durations with `TimeSpan` in whole milliseconds. Use
  `ZerobusException.ErrorCode` and `GrpcCode` instead of parsing error strings.
- The SDK implements `IAsyncDisposable`. Preferred async APIs take a
  `CancellationToken`. Cancellation after submission stops a managed read or
  wait. Creation, ingestion, recreation and close return their actual outcomes.

### Deprecations

- Scheduled for removal in 2.0.0 are the untyped `ZerobusStream`, its factories,
  credential-specific overloads, `*WithHeadersProvider` and
  `*WithPersonalAccessToken` factories and their async forms. Switch to
  `CreateJsonStream` or `CreateProtoStream` with `StreamAuth.OAuth`,
  `StreamAuth.Headers` or `StreamAuth.PersonalAccessToken`.
- Properties ending in `Ms` will be removed in 2.0.0. Use their `TimeSpan?`
  counterparts, for example `FlushTimeout = TimeSpan.FromMinutes(2)`.

### Bug Fixes

- `IsClosed` reads the native one-byte boolean correctly so disposal no longer
  skips the flush on an open stream.
- Keep SDK and stream handles alive during creation, close and recreation.
  Serialize competing ordinary-stream recreations to avoid replaying the same
  records twice. Drain admitted operations during disposal.
- Source builds now copy the library from the same target directory Cargo
  builds into, including when `CARGO_TARGET_DIR` is set.
- Retain header providers through recovery and any callbacks already running.
  Snapshot mutable headers before allocation. Release partially allocated
  headers, callback handles and TLS builder state on errors. Completion cleanup
  is independent of the caller's task scheduler.
- Use `zerobus-sdk-dotnet/<version>` as the default user agent, including when
  the supplied identifier is blank. Append `ApplicationName` when provided.

### Documentation

- Added migration, recovery, proxy, certificate, platform and package validation
  guidance and examples for all supported formats.

### Internal Changes

- Validate the native ABI before SDK construction and standalone token calls.
  Source-generated UTF-8 bindings support trimming and Native AOT analysis.
  Managed projects with direct package dependencies use locked NuGet restores.
- Build with `pat-auth,avro` and let Cargo detect stale native artifacts.
  `build_native.sh --force` remains a compatibility alias. The release workflow
  verifies all seven native libraries and uploads a package for separate publication.
- Generate integration stubs from the shared service schema. Exercise TLS,
  proxy routing, concurrent lifetimes, native feature combinations and a clean
  NuGet consumer. The conformance harness now uses typed JSON and protobuf streams.
