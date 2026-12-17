# NEXT CHANGELOG

## Release v0.2.0

### New Features and Improvements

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

- Added Avro record format support (Beta). Set the writer schema on
  `TableProperties.AvroSchema` and create the stream with the new
  `CreateAvroStream`, `CreateAvroStreamAsync`, `CreateAvroStreamWithHeadersProvider`,
  or `CreateAvroStreamWithHeadersProviderAsync` factory, which returns an
  `AvroZerobusStream` that ingests pre-encoded Avro binary datums (single
  `byte[]`/`ReadOnlySpan<byte>` and `byte[][]` batch, sync and async). The schema is
  validated before any connection opens, so a malformed schema fails with a
  non-retryable `ZerobusException`. Avro streams are ephemeral only and have no PAT
  variant. The generic `CreateStream*` methods reject `RecordType.Avro` with a
  non-retryable error naming `CreateAvroStream`.
  This needs the native library to be built with the FFI's new `avro` feature: the
  SDK's build, `build_native.sh`, and the release workflow now build it with
  `--features pat-auth,avro`, so building the native library from source needs Rust
  1.88 or newer. With a native library that lacks the feature, the Avro factories
  throw a non-retryable `ZerobusException` naming the required feature. See the new
  `examples/AvroBatch` example.

### Deprecations

### Bug Fixes

- Behavior change (no API change): `Flush()` and `WaitForOffset()` on a failing stream now
  throw the stream's real error instead of a generic retryable "Stream closed" error, so a
  terminal cause has `IsRetryable == false`.
- Behavior change (no API change): when a replayed record fails during recovery,
  `RecreateStream()` now throws the replacement stream's real error instead of a generic
  retryable "Stream closed" error, so a terminal cause has `IsRetryable == false`.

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

### Documentation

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

- Made the .NET release workflow build-only, consistent with the other SDKs. It now packs the NuGet package and uploads it as an artifact; publishing and the GitHub Release happen downstream.
- Pin the full NuGet restore graph with `packages.lock.json` and fail CI restore when the lock files are stale (`RestoreLockedMode`).
- The bundled native libraries are built with the FFI's `pat-auth` feature, which exports the personal access token entry points, and the FFI's `avro` feature, which exports the Avro entry points (Beta).
- `build_native.sh` runs cargo on every build, so the `--force` flag is now a no-op. It is still accepted so existing scripts keep working.

### API Changes

- Added static `ZerobusSdk.GetToken(string workspaceUrl, string tableName, string clientId, string clientSecret, string workspaceId)`
  and the `OAuthToken` class (`AccessToken`, `ExpiresAt`). Tracks the new FFI
  functions `zerobus_get_token` and `zerobus_free_token`.
- Added `ZerobusSdk.CreateStreamWithPersonalAccessToken`,
  `CreateJsonStreamWithPersonalAccessToken`, and
  `CreateProtoStreamWithPersonalAccessToken`, each with an `Async` variant
  (Private Preview). They throw `ArgumentNullException` for a `null` token and a
  non-retryable `ZerobusException` for an empty one.
- Added Avro support (Beta): `RecordType.Avro`, the init-only
  `TableProperties.AvroSchema` property, the `AvroZerobusStream` typed stream
  (pre-encoded Avro binary datums), `ZerobusSdk.CreateAvroStream`,
  `CreateAvroStreamAsync`, `CreateAvroStreamWithHeadersProvider`,
  `CreateAvroStreamWithHeadersProviderAsync`, and the matching
  `RecreateStream(AvroZerobusStream)` / `RecreateStreamAsync(AvroZerobusStream)`
  overloads. Tracks the FFI's `zerobus_sdk_create_avro_stream*` and
  `zerobus_stream_ingest_avro_record*` entry points. There is no PAT Avro factory.
