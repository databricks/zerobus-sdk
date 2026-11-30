# NEXT CHANGELOG

## Release v0.2.0

### New Features and Improvements

- JSON and protobuf streams now use a dedicated gRPC connection by default.
  Call `ZerobusSdk.CreateBuilder().ConnectionPerStream(false)` to share one
  HTTP/2 connection across streams.
- Added an ack callback for streams (Beta). Set `StreamConfigurationOptions.AckCallback` to an
  `IAckCallback` to receive `OnAck` calls in the background, in offset order, and an `OnError`
  call for each pending record if the stream fails. An exception thrown by a callback is caught
  and logged with `Trace.TraceError`. `StreamConfigurationOptions.CallbackMaxWaitTimeMs` sets how
  long `Close()` and `Dispose()` wait for pending callbacks: `null` keeps the SDK default of
  5,000 ms, and `StreamConfigurationOptions.CallbackWaitForever` waits without a limit.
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
  concurrently. A blocking stream method called from that callback fails at once.
- Added async forms of the multiplexed stream methods and creates (Beta):
  `CreateJsonMultiplexedStreamAsync`, `CreateProtoMultiplexedStreamAsync`, the `*Async` methods
  of the multiplexed streams, and `DisposeAsync`. `Dispose()` waits for pending async calls.

### Deprecations

### Bug Fixes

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

- Added the `IAckCallback` interface, the `StreamConfigurationOptions.AckCallback` and
  `StreamConfigurationOptions.CallbackMaxWaitTimeMs` properties, and the
  `StreamConfigurationOptions.CallbackWaitForever` constant (Beta).
- Added the `StreamAuth` class with `StreamAuth.OAuth` and `StreamAuth.Headers` (Beta).
- Added `ZerobusSdk.CreateJsonMultiplexedStream`, `ZerobusSdk.CreateProtoMultiplexedStream`,
  `MultiplexedStreamOptions`, `TypedZerobusMultiplexedStream`, `JsonZerobusMultiplexedStream`,
  `ProtoZerobusMultiplexedStream` and `IMultiplexedAckCallback` (Beta).
- Added `ZerobusSdk.CreateJsonMultiplexedStreamAsync`, `ZerobusSdk.CreateProtoMultiplexedStreamAsync`
  and the `*Async` methods and `DisposeAsync` of the multiplexed streams (Beta).
