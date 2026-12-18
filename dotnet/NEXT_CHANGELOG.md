# NEXT CHANGELOG

## Release v1.0.0

### Breaking Changes

- Await async create calls to observe validation errors, which now fault the task.

- Empty batch calls now throw `ArgumentException`. Skip empty arrays before
  ingesting. No offset is assigned when no records are queued.
- `MaxInflightRequests` accepts 1 through 2,147,483,647. Use `null` for the default.

- In 1.0, `Dispose()` and `DisposeAsync()` log close failures and release the stream.
  Call `Close()` or `CloseAsync()` explicitly to handle a failed flush or recover
  records. Concurrent closes share the result, including a failure on a stream
  that already closed with unacknowledged data.
- Async ingest methods now return a faulted task on validation failure. Await the
  call inside the error handler's scope.

### New Features and Improvements

- Set `StreamConfigurationOptions.MaxIngestPayloadBytes` to limit the total
  encoded record bytes per ingest call on JSON, protobuf and Avro streams,
  including multiplexed JSON and protobuf streams. The native default is
  10,420,224 bytes. Oversized calls fail before any records are queued.

- Avro factories accept a table name and JSON writer schema at stream creation.

- Added custom trust roots, mutual TLS, server name overrides and raw binary
  metadata on synchronous and asynchronous headers providers.

- Build protobuf descriptors from Unity Catalog metadata with
  `ProtoSchema.FromUnityCatalogJson` or fetch them with `ProtoSchema.FetchAsync`.
  `EncodeJson` converts rows into protobuf bytes without generated message classes.
- Added multiplexed streams (Beta). `ZerobusSdk.CreateJsonMultiplexedStream(tableName, auth,
  streamCount, options)` and `CreateProtoMultiplexedStream(tableName, descriptorProto, auth,
  streamCount, options)` open a `JsonZerobusMultiplexedStream` or `ProtoZerobusMultiplexedStream`
  of 1 to 64 sub-streams to one table. Ingest calls go round-robin across the sub-streams and
  return a message ID; every method is thread-safe. `MultiplexedStreamOptions` holds the stream
  options and an `IMultiplexedAckCallback`, which receives message IDs from all sub-streams
  concurrently. A synchronous stream create or blocking multiplexed call from an ack callback
  or headers provider fails at once. The proto descriptor is
  `ReadOnlyMemory<byte>`. `Close()` reports close errors; `Dispose()` logs them
  and frees the stream.
- Added async forms of the multiplexed stream methods and creates (Beta):
  `CreateJsonMultiplexedStreamAsync`, `CreateProtoMultiplexedStreamAsync`, the `*Async` methods
  of the multiplexed streams, and `DisposeAsync`. Async calls support best-effort cancellation;
  `Dispose()` and `DisposeAsync()` wait for pending async calls and log close errors.
  Each multiplexed flush uses one `FlushTimeout` for pending async ingests and
  acknowledgments on all sub-streams.

- `ZerobusSdkBuilder.Build` and `ZerobusSdk.GetToken` check the native library's
  ABI version before other native calls. An incompatible library causes a
  non-retryable `ZerobusException` naming the expected and actual version, or
  explaining that the library has no ABI version. Failed checks are retried on
  later calls.
- Added cancellation tokens to the asynchronous stream APIs, `IAsyncDisposable`
  to the SDK, and protobuf factories taking `ReadOnlyMemory<byte>`. A canceled
  wait leaves in-flight native work running. Mutating calls check cancellation
  before dispatch and then return their actual outcome.

- Added `GetStats()` on streams, the `Databricks.Zerobus` metrics meter, and
  `LoggerFactory(ILoggerFactory)` on the SDK builder for process-wide logging.
  The SDK now depends on `Microsoft.Extensions.Logging.Abstractions`.

- Added `ZerobusException.ErrorCode` and the optional numeric `GrpcCode`.

- Added reusable `StreamAuth.PersonalAccessToken` (Private Preview),
  `StreamAuth.Federated`, `StreamAuth.FederatedAsync`, and
  `StreamAuth.HeadersAsync` with `IAsyncHeadersProvider`. Configure the token
  cache using `TokenCacheEnabled` and `TokenRefreshBuffer` on the SDK builder.
  Credentials containing NUL now fail validation before marshalling.


- The NuGet package now includes macOS native libraries (`osx-x64` and
  `osx-arm64`), so macOS is supported without a source build.
- JSON and protobuf streams now use a dedicated gRPC connection by default.
  Call `ZerobusSdk.CreateBuilder().ConnectionPerStream(false)` to share one
  HTTP/2 connection across streams.
- `ZerobusSdk.GetToken` returns the table-scoped OAuth token the SDK uses for its
  streams, with its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token.
- Added personal access token (PAT) authentication (Private Preview). PAT
  authentication for Zerobus requires server-side enablement. Pass a Databricks
  PAT created with the `zerobus` API scope to the new `*WithPersonalAccessToken`
  stream factories. The token is sent as a bearer token and cannot be refreshed,
  so an expired or revoked token fails stream creation or recovery with a non-retryable
  `ZerobusException`. Uses the FFI's new `zerobus_sdk_create_stream_with_pat` and
  `zerobus_sdk_create_stream_with_pat_async` entry points. See the new
  `examples/JsonPat` example.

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
- Added an ack callback for streams (Beta). Set `StreamConfigurationOptions.AckCallback` to an
  `IAckCallback` to receive `OnAck` calls in the background, in offset order, and an `OnError`
  call for each pending record if the stream fails. An exception thrown by a callback is caught
  and logged with `Trace.TraceError`. `StreamConfigurationOptions.CallbackMaxWaitTime` sets how
  long `Close()` and `Dispose()` wait for pending callbacks: `null` keeps the SDK default of
  5,000 ms, and `Timeout.InfiniteTimeSpan` waits without a limit.
  `RecreateStream` keeps the callback; offsets restart on the new stream. After a stream
  failure, callbacks can still run after `Close()` returns, until `Dispose()`, and some
  `OnError` calls may not arrive.

- Added `StreamAuth.OAuth` and `StreamAuth.Headers` and create/async
  overloads that accept a reusable authentication value.

- Added Avro streams (Beta) with `CreateAvroStream` / `CreateAvroStreamAsync`
  using `StreamAuth`. Set `TableProperties.AvroSchema` to the JSON writer schema;
  `AvroZerobusStream` ingests pre-encoded datums. Generic creates reject Avro.
  The native build enables `avro`, raising the source-build toolchain floor to
  Rust 1.88 (breaking for older toolchains); upgrade Rust before building. A
  library without the feature raises a non-retryable `ZerobusException`. See
  `examples/AvroBatch`.
- Added Arrow Flight streams with IPC schema and batch support, cancellation,
  `TimeSpan` options, flush, close, and unacknowledged batch snapshots.

- Added `ArrowExtensions` for Apache Arrow schemas and `RecordBatch` values.
  Supported column layouts use the Arrow C Data interface.

- Added synchronous and asynchronous Arrow stream recreation with replay of
  unacknowledged batches.

### Deprecations

- Use `StreamAuth.PersonalAccessToken(token)` with the typed stream factories. The PAT-specific factories will be removed in 2.0.0.

- The untyped `ZerobusStream` will be removed in 2.0.0. Use
  `CreateJsonStream` or `CreateProtoStream` and the corresponding typed stream.

- Replace timeout and backoff settings ending in `Ms` with their `TimeSpan?`
  equivalents, for example `FlushTimeout = TimeSpan.FromMinutes(2)`. Values
  must be whole milliseconds. The `Ms` properties will be removed in 2.0.0.

- The credential overloads `CreateStream`, `CreateStreamAsync`,
  `CreateJsonStream`, `CreateJsonStreamAsync`, `CreateProtoStream`, and
  `CreateProtoStreamAsync`, and the headers-provider methods
  `CreateStreamWithHeadersProvider`, `CreateStreamWithHeadersProviderAsync`,
  `CreateJsonStreamWithHeadersProvider`, `CreateJsonStreamWithHeadersProviderAsync`,
  `CreateProtoStreamWithHeadersProvider`, and `CreateProtoStreamWithHeadersProviderAsync`
  are deprecated and will be removed in 2.0.0. Use the corresponding create method
  with `StreamAuth.OAuth(clientId, clientSecret)` or `StreamAuth.Headers(provider)`.
  Calls with all-null untyped arguments may need a cast to select an overload.
  The new `StreamAuth.OAuth` rejects empty credentials, while deprecated
  credential overloads retain their previous handling of empty strings.

### Bug Fixes

- Behavior change (no API change): `Flush()` and `WaitForOffset()` on a failing stream now
  throw the stream's real error instead of a generic retryable "Stream closed" error, so a
  terminal cause has `IsRetryable == false`.
- Behavior change (no API change): when a replayed record fails during recovery,
  `RecreateStream()` now throws the replacement stream's real error instead of a generic
  retryable "Stream closed" error, so a terminal cause has `IsRetryable == false`.
- Ingest after `Close()`/`CloseAsync()` on an open stream (before `Dispose()`) now throws
  a non-retryable `ZerobusException` instead of a retryable one. Ingest on a stream already failed by a
  terminal error now throws that error's real cause with the correct `IsRetryable`, the
  same `ZerobusException` `Flush()` and `WaitForOffset()` throw, instead of a synthetic
  retryable "Stream is closed" error. After `Dispose()`, ingest still throws
  `ObjectDisposedException`. Empty batches still return -1.
  Migration: ingest on a failed stream can now throw a non-retryable cause such as
  `PermissionDenied`; stop retrying it and recreate the stream instead.
- Async operations release native callback handles even if scheduling throws
  or a custom task scheduler stops accepting work.
- Report embedded NUL characters in header names and text values as invalid input.
  Raw binary values may contain zero bytes.
- Release the builder's TLS settings even when ABI validation or logger registration fails.

- Reject embedded NUL characters in JSON records, table names, Avro schemas
  and `GetToken` inputs before passing them to the native library. A headers
  provider whose exception cannot be formatted now reports a callback failure.

- Builder string setters reject embedded NUL characters before passing values to the native library.

- Closing rejects new ingestion immediately and waits for all admitted operations.
  Async disposal drains pending work without blocking the calling thread.
- JSON and protobuf batches reject null entries with `ArgumentException` and free
  the completion callback if batch preparation fails.

- Treat OAuth token endpoint HTTP 408 and 429 as retryable. Stream creation and
  recovery honor `Retry-After` up to 60 s. Standalone token calls still make one
  attempt.
  Migration: `ZerobusException.IsRetryable` is now `true` for this error; update
  code that treated a token 408 or 429 as non-retryable.
- The finalizer no longer frees a `ZerobusSdk` while a stream create on it is
  running ([#1127](https://github.com/databricks/zerobus-sdk/issues/1127)).
  `Dispose()` while a task from an async create or recreate is still pending
  no longer frees memory the create uses.
  `Dispose()` must still not run concurrently with other `ZerobusSdk` methods.

- Fixed `IsClosed()` reporting an open stream as closed. `Close()`,
  `CloseAsync()`, `Dispose()` and `DisposeAsync()` then skipped the flush and
  close, so queued records could be dropped. The native `bool` result is now
  marshaled as one byte.
- A custom `IHeadersProvider` can now report a temporary failure. Throw
  `ZerobusException` with `isRetryable: true` from `GetHeaders()` and the SDK
  retries it when `Recovery` is enabled and retry attempts remain
  (`RecoveryRetries`). Other exceptions stay permanent. Migration: a provider
  that already throws `ZerobusException(isRetryable: true)` was failing the
  stream at once; it now retries. Throw a non-retryable `ZerobusException` or
  another exception type to keep the old behavior. When recovery is off or
  retries are spent, `RawMessage` is `Token fetch failed: Headers provider error:
  <msg>` (retryable), not `Invalid argument: Headers provider error: <msg>.`.
  This needs the matching native library; with an older one the error stays
  permanent.
- Fixed a use-after-free in which a custom `IHeadersProvider` could be freed
  while the Rust core was still inside a `GetHeaders()` call into it during
  connection recovery. Provider ownership is now handed to the FFI via the new
  `free_user_data` destroy callback, which releases the provider's `GCHandle`
  only after any in-flight `GetHeaders()` has returned; the stream no longer
  frees the handle on dispose. This applies to both the synchronous
  (`CreateStreamWithHeadersProvider`) and asynchronous
  (`CreateStreamWithHeadersProviderAsync`) creation paths. Tracks the FFI
  signature change to `zerobus_sdk_create_stream_with_headers_provider` and
  `zerobus_sdk_create_stream_with_headers_provider_async`. No public API change.
- Fixed the `user-agent` header: the SDK now sends `zerobus-sdk-dotnet/<version>`
  by default instead of the core's identifier, so server-side usage stats
  attribute traffic to the .NET SDK. An empty or whitespace-only
  `SdkIdentifier(...)` also uses this default. `ApplicationName(...)` is still
  appended after it.
- Fixed a native heap overflow when a custom `IHeadersProvider` returns a
  dictionary that another thread changes while the SDK converts it. The SDK
  now copies the headers once and sizes the native array from that copy. A
  native key is no longer leaked when its value fails to convert.
- `IngestRecord(byte[])`, `IngestRecord(ReadOnlySpan<byte>)` and
  `IngestRecordAsync(byte[])` now accept an empty proto record instead of
  throwing `ZerobusException("empty data")`
  ([#1382](https://github.com/databricks/zerobus-sdk/issues/1382)). An
  all-default protobuf message encodes to zero bytes, so an empty record is
  valid; Go, C++ and the .NET batch ingest already accept it. Migration: code
  that relied on the single-record ingest rejecting an empty payload must
  validate it itself.
- Typed stream creates on a disposed SDK now throw `ObjectDisposedException`.
  Where a native error was previously returned, catch `ObjectDisposedException`
  instead of `ZerobusException`.
- Disposing the SDK during an in-flight stream create or recreate now defers
  releasing its native handle until the operation completes, preventing a
  use-after-free. `Dispose()` does not block.
- Recreating a stream now keeps the source alive until the native call finishes.
  A completed recreation can still return its replacement if source disposal
  races with it; a replacement that cannot be wrapped is freed. Concurrent
  recreations are serialized to avoid replaying the same unacknowledged records
  more than once.

### Documentation

- Documented proxy variables, the .NET 10 recommendation and supported
  platforms. Added an integration test for gRPC proxy selection and bypass.

- Corrected installation and source-build prerequisites, separated JSON and
  protobuf stream examples, and added a runnable generated-message example.
- Documented the asynchronous ingestion model across the README, XML docs, and
  examples: ingest records in a loop, then call `Flush()` once instead of waiting
  for each record. `WaitForOffset()` is now presented as a targeted wait for a
  specific offset.
- Documented that `GetUnackedRecords()` can fail while the stream is still
  active after a flush timeout, and stopped reporting success after ingest
  failures. Pointed CONTRIBUTING at `src/Zerobus/Native/`.
- Documented the GCP workspace URL and Zerobus endpoint formats. The formats for
  AWS, Azure, and GCP now live in one [connection URL
  table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id),
  and this SDK's README and API docs link to it instead of repeating cloud-specific
  URLs.

### Internal Changes

- Migrated native bindings to source-generated `LibraryImport` with UTF-8
  strings and enabled trim and Native AOT analysis. CI publishes and runs a
  .NET 10 Native AOT consumer on Linux x64.

- The examples and package smoke test target .NET 10. The package still includes
  a .NET 8 build for compatibility. CI runs tests on both target frameworks.
- Windows source builds and tests now use the same MSVC target as the NuGet
  package. Install the MSVC C++ build tools and Rust's MSVC target on Windows.
- Building an example or a single .NET 10 target now builds and copies the
  native library even on a fresh checkout.

- Updated the result and headers mirrors for native ABI 5; no API or behavior
  change.
- Updated the gRPC options mirror for the new native payload-limit fields; no API or
  behavior change.
- The gRPC native mirror sets `StructSize`, passes `MaxInflightRequests` as
  `ulong`, and reads defaults through the out-param
  `zerobus_get_default_config`.
- Made the .NET release workflow build-only, consistent with the other SDKs. It now packs the NuGet package and uploads it as an artifact; publishing and the GitHub Release happen downstream.
- Pin the full NuGet restore graph with `packages.lock.json` and fail CI restore when the lock files are stale (`RestoreLockedMode`).
- The bundled native libraries are built with the FFI's `pat-auth` feature, which exports the personal access token entry points.
- `build_native.sh` runs cargo on every build, so the `--force` flag is now a no-op. It is still accepted so existing scripts keep working.

- Native build paths enable `pat-auth,avro`. `build_native.sh` always invokes
  Cargo; `--force` remains accepted but has no effect.

- Added internal Arrow Flight native bindings, including async, C Data, and recreation calls.

### API Changes

- Added static `ZerobusSdk.GetToken(string workspaceUrl, string tableName, string clientId, string clientSecret, string workspaceId)`
  and the `OAuthToken` class (`AccessToken`, `ExpiresAt`). Tracks the new FFI
  functions `zerobus_get_token` and `zerobus_free_token`.
- Added `ZerobusSdk.CreateStreamWithPersonalAccessToken`,
  `CreateJsonStreamWithPersonalAccessToken`, and
  `CreateProtoStreamWithPersonalAccessToken`, each with an `Async` variant
  (Private Preview). They throw `ArgumentNullException` for a `null` token and a
  non-retryable `ZerobusException` for an empty one.
- Added `RecordType.Avro`, `TableProperties.AvroSchema`, `AvroZerobusStream`,
  `ZerobusSdk.CreateAvroStream` / `CreateAvroStreamAsync` with `StreamAuth`, and
  `RecreateStream` / `RecreateStreamAsync` overloads for Avro streams (Beta).
- Added the `IAckCallback` interface, the `StreamConfigurationOptions.AckCallback` and
  `StreamConfigurationOptions.CallbackMaxWaitTime` properties (Beta).
