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
- Added `StreamAuth` (Beta), the authentication value for the stream create functions that take one:
  `StreamAuth.OAuth(clientId, clientSecret)` or `StreamAuth.Headers(provider)`. A value is
  immutable and reusable, and its `ToString()` hides the client secret.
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

### Deprecations

### Bug Fixes

- Treat OAuth token endpoint HTTP 408 and 429 as retryable. Stream creation and
  recovery honor `Retry-After` up to 60 s. Standalone token calls still make one
  attempt.
  Migration: `ZerobusException.IsRetryable` is now `true` for this error; update
  code that treated a token 408 or 429 as non-retryable.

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

### API Changes

- Added static `ZerobusSdk.GetToken(string workspaceUrl, string tableName, string clientId, string clientSecret, string workspaceId)`
  and the `OAuthToken` class (`AccessToken`, `ExpiresAt`). Tracks the new FFI
  functions `zerobus_get_token` and `zerobus_free_token`.
- Added the `IAckCallback` interface, the `StreamConfigurationOptions.AckCallback` and
  `StreamConfigurationOptions.CallbackMaxWaitTime` properties (Beta).
- Added the `StreamAuth` class with `StreamAuth.OAuth` and `StreamAuth.Headers` (Beta).
- Added `ZerobusSdk.CreateJsonMultiplexedStream`, `ZerobusSdk.CreateProtoMultiplexedStream`,
  `MultiplexedStreamOptions`, `TypedZerobusMultiplexedStream`, `JsonZerobusMultiplexedStream`,
  `ProtoZerobusMultiplexedStream` and `IMultiplexedAckCallback` (Beta).
- Added `ZerobusSdk.CreateJsonMultiplexedStreamAsync`, `ZerobusSdk.CreateProtoMultiplexedStreamAsync`
  and the `*Async` methods and `DisposeAsync` of the multiplexed streams (Beta).
