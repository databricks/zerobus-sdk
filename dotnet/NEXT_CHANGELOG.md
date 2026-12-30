# NEXT CHANGELOG

## Release v0.2.0

### Breaking Changes

- The OAuth token request no longer follows redirects, so the client secret is never
  re-sent to another URL. A redirect now fails with a non-retryable `ZerobusException`
  (`IsRetryable` false) that names the redirect target. For a redirect,
  `ZerobusSdk.GetToken` and `ProtoSchema.FetchAsync` now report
  `ZerobusErrorCode.InvalidUcEndpoint`; before, they reported
  `ZerobusErrorCode.InvalidUcToken` ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).
  Migration: if the workspace URL redirects, check that the target is your workspace
  URL (see ["Connection URLs and Workspace ID"](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
  in the top-level README), then set the workspace URL to its base URL (without
  `/oidc/v1/token`).
- `TableProperties.DescriptorProto` is now `ReadOnlyMemory<byte>?`, not `byte[]?`.
  Migration: a `byte[]` converts when passed to the constructor. Code that reads
  an array must use `DescriptorProto.Value.ToArray()` or use `.Value.Span` without
  a copy. Give collection expressions an explicit array type, for example
  `new byte[] { 1, 2 }`. The constructor, an initializer and a `with` expression
  treat empty memory as a null descriptor.

- On a 32-bit process, stream creation rejects `MaxInflightRequests` above
  4,294,967,295. Before, stream creation failed with a non-retryable
  `ZerobusException`; now `ArgumentOutOfRangeException` is thrown at the call.
  Use a value within that limit.

- Batch ingest returns `long?` (or `Task<long?>`) and returns `null` for an
  empty batch. Migration: replace `== -1` and `< 0` checks with `is null`.
  Those checks still compile, but they are never true now. To pass the result
  to `WaitForOffset`, check it for `null` first and use `.Value`.

- Async methods now throw argument and disposed-state errors at the call.
  Move argument and state error handlers around the method call, including typed
  async creates and recreates. `ZerobusException` is reported through the returned
  task. Await the task inside the error handler for operational failures.
  Sync creates now throw the same types as their async versions. A
  `TableProperties` with a `null` `TableName` throws `ArgumentNullException` in
  `CreateStream(tableProperties, clientId, clientSecret)` and
  `CreateStreamWithHeadersProvider`.
  `CreateJsonStream(tableName, clientId, clientSecret)`,
  `CreateProtoStream(tableName, descriptorProto, clientId, clientSecret)`,
  `CreateJsonStreamWithHeadersProvider` and `CreateProtoStreamWithHeadersProvider`
  throw `ObjectDisposedException` on a disposed SDK. These sync creates threw
  `ZerobusException` before. `CreateJsonStreamAsync(tableName, clientId, clientSecret)`
  and `CreateProtoStreamAsync(tableName, descriptorProto, clientId, clientSecret)`
  throw `ObjectDisposedException` at the call on a disposed SDK. Their task
  faulted with a `ZerobusException` before. A `null` `TableName` also throws
  `ArgumentNullException` at the call in
  `CreateStreamAsync(tableProperties, clientId, clientSecret)` and
  `CreateStreamWithHeadersProviderAsync`, whose task faulted with a
  `ZerobusException` before.
- The JSON and protobuf stream creates, sync and async, including the deprecated
  forms, throw `ArgumentException` at the call for a `TableName` that contains a NUL
  character. Before, the native call read the name only up to the NUL, so the stream
  could write to a different table. This is a behavior change: such a call created a
  stream before and now throws. `ZerobusSdk.GetToken` rejects a NUL character in any
  argument; before, it minted a token for the table name up to the NUL. The deprecated
  OAuth creates reject one in the client ID or client secret, and the personal access
  token creates reject one in the token. The `ZerobusSdkBuilder` setters `Endpoint`,
  `UnityCatalogUrl`, `SdkIdentifier` and `ApplicationName` reject one too, as
  `ProducerId` already did. Before, the native call cut these values at the NUL.
  Migration: pass the intended table name. Before, the stream used the part of the name
  before the NUL. For the other values, remove the NUL.
- A `null` record in a JSON or protobuf batch throws `ArgumentNullException`
  naming its index. Protobuf batches previously threw `NullReferenceException`.
  Migration: catch `ArgumentNullException` for null protobuf records.
- While `CloseAsync` runs, calls other than ingests on the stream wait until the close ends:
  sync calls (`IsClosed()` included) block and async calls complete after it.
  Before, they reached the closing stream at once. Migration: stop calling the
  stream once a close starts, or pass a `CancellationToken` to async calls.
- On a JSON or protobuf stream, `FlushTimeout` now also covers the time
  `FlushAsync` waits for earlier async calls, so a flush queued behind a
  slow earlier call can time out sooner. Migration: raise `FlushTimeout` if an
  async flush queues behind slow async calls.
- On JSON, protobuf and Avro streams, new ingests fail immediately with a
  non-retryable `InvalidState` error while close is in progress. Other operations
  wait for close to finish. Stop writers before closing. Call `Close()` or
  `CloseAsync()` to observe delivery errors.
  `Dispose()` and `DisposeAsync()` log unobserved close failures through the factory
  set by `SetLoggerFactory` (category `Databricks.Zerobus.Stream`), or to stderr when none is set,
  and release the stream without throwing those errors.
- The async methods now declare the `CancellationToken` parameter in their
  signature. Most direct calls keep compiling; method-group conversions and
  calls inside expression trees may not. Migration: recompile, and use a lambda
  such as `() => stream.FlushAsync()` or pass `default` for the token.
- The main package now depends on Apache.Arrow 18.0.0 or later, also for apps
  that use only JSON or protobuf streams. A project that references Apache.Arrow
  directly at a lower version fails restore with NU1605. Migration: raise the
  direct Apache.Arrow reference to 18.0.0 or later.
- The main package now depends on Microsoft.Extensions.Logging.Abstractions 8.0.3
  or later, which brings Microsoft.Extensions.DependencyInjection.Abstractions
  8.0.2 or later. A project that references either package directly at a lower
  version fails restore with NU1605. Migration: raise the direct
  Microsoft.Extensions.Logging.Abstractions reference to 8.0.3 or later and the
  direct Microsoft.Extensions.DependencyInjection.Abstractions reference to 8.0.2
  or later.
- Behavior change (no API change): a gRPC `FailedPrecondition` rejection is now
  non-retryable. Stream creation fails after one attempt and a lost stream is
  not reconnected when the server answers with `FailedPrecondition` ("the system
  is not in a state required for the operation's execution"), for example when
  ingestion is blocked for the workspace. The status stops recovery where the
  SDK classifies it as a stream error; the one unchanged exception is an error
  trailer answering a gRPC rotation's graceful close, still treated as a clean
  end. Reconnecting cannot change that state, so retrying only delayed the same
  failure while records stayed unacknowledged; the rejection now reports
  `ZerobusException.IsRetryable == false`.
  Callers who relied on the automatic retries for this status now get the error
  at once. Migration: correct the failed condition before reopening the stream or
  calling again.
- Behavior change (no API change): JSON and protobuf streams now use a dedicated
  gRPC connection by default, instead of sharing one HTTP/2 connection.
  Migration: call `ZerobusSdk.CreateBuilder().ConnectionPerStream(false)` to share
  one HTTP/2 connection across streams.
- Behavior change (no API change): stream creation and recovery retries now wait
  `RecoveryBackoff` plus random jitter of up to the same amount, instead of a fixed
  `RecoveryBackoff` interval. The wait is never shorter than `RecoveryBackoff`; with
  the default 2 s it is 2–4 s per retry. If the server rejects a stream with
  ResourceExhausted and sends a RetryInfo delay, the retry waits at least that delay,
  plus jitter. Recovery of a gRPC stream after a failure also waits once before its
  first reconnect (2–4 s by default), so streams the server drops together don't
  reconnect together. A gRPC stream that ends cleanly from the server reconnects
  immediately; an Arrow Flight rotation that winds down cleanly waits only 0–250 ms.
  With the defaults, 4 retries now wait 8–16 s in total instead of 8 s. A lost gRPC
  stream waits 10–20 s, since its first reconnect also waits. Migration: to keep the
  total retry window close to the previous one, lower `RecoveryRetries`.
- Behavior change (no API change): `Flush()` and `WaitForOffset()` on a failing stream now
  throw the stream's real error instead of a generic retryable "Stream closed" error, so a
  terminal cause has `IsRetryable == false`.
  Migration: check `IsRetryable` on the thrown error and do not retry a terminal cause.
- Behavior change (no API change): when a replayed record fails during recovery,
  `RecreateStream()` now throws the replacement stream's real error instead of a generic
  retryable "Stream closed" error, so a terminal cause has `IsRetryable == false`.
  Migration: check `IsRetryable` on the thrown error and do not retry a terminal cause.
  A failed recreate may already have re-sent records, so a retry can send them twice.
- Ingest after `Close()`/`CloseAsync()` on an open stream (before `Dispose()`) now throws
  a non-retryable `ZerobusException` instead of a retryable one. Ingest on a stream already failed by a
  terminal error now throws that error's real cause with the correct `IsRetryable`, the
  same `ZerobusException` `Flush()` and `WaitForOffset()` throw, instead of a synthetic
  retryable "Stream is closed" error. After `Dispose()`, ingest still throws
  `ObjectDisposedException`.
  Migration: ingest on a failed stream can now throw a non-retryable cause such as
  `PermissionDenied`; stop retrying it and recreate the stream instead.
- OAuth token endpoint HTTP 408 and 429 are now retryable. Stream creation and
  recovery honor `Retry-After` up to 60 s. Standalone token calls still make one
  attempt.
  Migration: `ZerobusException.IsRetryable` is now `true` for this error; update
  code that treated a token 408 or 429 as non-retryable.
- A custom `IHeadersProvider` can now report a temporary failure. Throw
  `ZerobusException` with `isRetryable: true` from `GetHeaders()` and the SDK
  retries it while attempts remain: on the first open up to `CreateRetries`, or
  `RecoveryRetries` with `Recovery` enabled when it is unset; on a reconnect up to
  `RecoveryRetries` with `Recovery` enabled. Other exceptions stay permanent.
  Migration: a provider that already throws `ZerobusException(isRetryable: true)`
  was failing the stream at once; it now retries. Throw a non-retryable
  `ZerobusException` or another exception type to keep the old behavior. When no
  retry attempts remain, `RawMessage` is `Token fetch failed: Headers provider
  error: <msg>` (retryable), not `Invalid argument: Headers provider error: <msg>.`.
  This needs the matching native library; with an older one the error stays
  permanent.
- A slow `IHeadersProvider` no longer stalls other streams: the native library now runs
  it on a blocking thread, not on a shared runtime worker. A stream still runs one
  provider call at a time; a call that starts while an earlier one still runs waits for
  it. A `GetHeaders` call can still be running after a failed create returns; state it
  uses must stay valid until it returns. A call from a failed create can still be
  running when a later create calls the same provider, so calls can overlap.
  Migration: make `GetHeaders` and `GetHeadersAsync` safe for concurrent calls
  ([#1494](https://github.com/databricks/zerobus-sdk/issues/1494)).
- `IngestRecord(byte[])`, `IngestRecord(ReadOnlySpan<byte>)` and
  `IngestRecordAsync(byte[])` now accept an empty proto record instead of
  throwing `ZerobusException("empty data")`
  ([#1382](https://github.com/databricks/zerobus-sdk/issues/1382)). An
  all-default protobuf message encodes to zero bytes, so an empty record is
  valid. Migration: code
  that relied on the single-record ingest rejecting an empty payload must
  validate it itself.
- A second recreate of a source stream while one is running now fails with a
  non-retryable `ZerobusException` (`InvalidState`) instead of replaying the
  source's unacknowledged records twice.
  Migration: run one recreate per source at a time, and use the stream it returns;
  the source is disposed on success. Try again only if that recreate failed.
  A failed recreate may already have re-sent records, so a retry can send them twice.
- `Close()`, `CloseAsync()`, `Dispose()` and `DisposeAsync()` wait for running async
  native calls before closing. After a canceled flush, close or dispose can take about
  twice `FlushTimeout`, plus close overhead; `Close()` and `Dispose()` block the calling
  thread for that time.
  Migration: allow about twice `FlushTimeout` for close or dispose after a canceled flush.
- Building from source now requires Rust 1.89 or newer (was 1.88), because the
  bundled native build enables the FFI's `avro` feature. NuGet consumers are not
  affected. Migration: update the Rust toolchain before running `make build`.
- On JSON, protobuf and Avro streams, `Close()` and `CloseAsync()` on a stream
  that failed with unacknowledged records now throw `ZerobusException`; before,
  they returned without error. Migration: catch the exception and call
  `GetUnackedRecords()` to recover the records. A later close returns without
  error.

### New Features and Improvements

- Added `ProtoSchema` to build a protobuf descriptor from Unity Catalog table JSON
  and encode JSON records without a generated protobuf class.
- Added `ProtoSchema.FetchAsync` and `SchemaFetchOptions` to fetch a table schema from
  Unity Catalog and build its protobuf descriptor, without a separate table JSON request.

- Beta: added `ZerobusArrowStream.IngestCDataBatch` and `IngestCDataBatchAsync` to ingest
  `RecordBatch` buffers through the Arrow C Data Interface. The batch must use Apache.Arrow's
  default native allocator and is consumed after export starts, including on errors. An empty batch
  or a batch whose schema differs from the stream schema is rejected before export and stays usable.
  Column length, buffer size, layout (offsets, dictionary keys, UTF-8) and non-nullable null
  checks also run before export. Pre-export `ZerobusException` errors set
  `Data[ZerobusArrowStream.CDataBatchUsableKey]` (`"Zerobus.CDataBatchUsable"`) to `true` (Beta);
  errors after export starts do not set it.
  If the SDK cannot read the stream schema, it skips the schema check, and the native ingest
  rejects a mismatch after export, which consumes the batch.
  `RecreateStream` and `RecreateStreamAsync` replay a stream that imported C Data batches,
  even one whose ingest then failed: they first copy every unacknowledged batch into SDK-owned
  buffers, IPC batches included, and a copy failure fails with `InvalidArgument` and sends
  nothing. The copy needs memory for the unacknowledged data and temporary IPC buffers, and
  more when batches share a dictionary.

- Added TLS settings to `ZerobusSdkBuilder`: `TlsCaCertificatePem`,
  `TlsCaCertificateFile`, `TlsClientIdentityPem`, `TlsClientIdentityFiles`,
  `TlsDomainName`, and `TlsWithoutNativeRoots`. They add a private CA, set a
  client identity for mutual TLS, override the checked server name, or stop
  trusting the system CA certificates. The PEM methods take the PEM text as a
  string. The last call between `DisableTls()` and a TLS method wins.

- `IHeadersProvider` can send binary gRPC metadata. Return the bytes in standard
  base64 (padding optional) under a key that ends in lowercase `-bin`, for example
  with `Convert.ToBase64String`. The SDK sends the decoded bytes. A value that is
  not valid base64 fails with a non-retryable `ZerobusException`
  (`InvalidArgument`). A key that ends in `-Bin` or `-BIN` fails the same way.

- Beta: set `StreamConfigurationOptions.AckCallback` (`IAckCallback`) to receive
  acknowledgments and errors for gRPC streams without a wait after each record; still call
  `Flush` once at the end.
  `CallbackMaxWaitTime` bounds close's wait for queued callbacks, except for a callback
  already running. The default is 5 seconds; `Timeout.InfiniteTimeSpan` removes the bound.
  An exception from an `IAckCallback` method goes as an error to the
  `ZerobusSdk.SetLoggerFactory` factory, category `Databricks.Zerobus`, on the SDK thread
  that ran the callback. With no factory set, it goes to `Trace`.

- Every async method except `DisposeAsync`, `CreateAvroStreamAsync`,
  `RecreateStreamAsync(AvroZerobusStream)`, and `IngestRecordAsync`,
  `IngestRecordsAsync` and `GetUnackedRecordsAsync` on `AvroZerobusStream` now
  takes an optional trailing `CancellationToken` parameter: the `ZerobusSdk` stream
  factories (including the deprecated factories) and the non-Avro
  `RecreateStreamAsync` overloads, and on both stream types `IngestRecordAsync`,
  `IngestRecordsAsync`, `WaitForOffsetAsync`, `FlushAsync`, `CloseAsync` and
  `GetUnackedRecordsAsync`. An already-canceled token starts no native work.
  Except for recreate, cancellation after scheduling stops the wait only. A
  canceled ingest may still become durable; do not retry it or it may be written
  twice. A create canceled after scheduling disposes any stream delivered later.
  Recreate honors cancellation only before native scheduling, including while it
  waits for the source to close; after that it returns a stream or an exception.
  Disposal waits for canceled native operations. On JSON, protobuf and Avro
  streams, it logs any unobserved close failure through the factory set by
  `SetLoggerFactory`, or to stderr when none is set. Except for
  `CloseAsync`, passing no token adds
  no extra cancellation task or registration. See the README "Cancellation"
  section.
- `ZerobusException` now exposes `ErrorCode` and `GrpcCode` for the error
  kind and gRPC status. Unknown native error codes map to `Unknown`. `GrpcCode`
  is `null` when the error has no gRPC status. New error codes may be added in any
  release.

- `ZerobusSdkBuilder.Build`, `ZerobusSdk.GetToken` and
  `ZerobusSdk.SetLoggerFactory` check the native library's ABI version before
  other native calls. An incompatible library causes a
  non-retryable `ZerobusException` naming the expected and actual version, or
  explaining that the library has no ABI version. Failed checks are retried on
  later calls.
- Added `StreamAuth`, the authentication value for the stream create
  functions that take one: `StreamAuth.OAuth(clientId, clientSecret)` or
  `StreamAuth.Headers(provider)`. A value is immutable and reusable, and its
  `ToString()` hides the client secret.
- Added `ZerobusSdk.CreateStream`, `CreateJsonStream` and `CreateProtoStream`
  overloads, and their `Async` versions, that take `TableProperties` and a
  `StreamAuth`. JSON rejects a descriptor; protobuf requires a non-empty
  descriptor. A `CreateStream` call that passes `null` for both the client ID
  and the secret now selects the `StreamAuth` overload, so its
  `ArgumentNullException` names `auth`.
- Added `StreamAuth.PersonalAccessToken(token)` (Private Preview) for
  personal access token authentication. The NuGet native library is built with
  the `pat-auth` feature.
- Added `StreamAuth.Federated(idpTokenSupplier)` and
  `StreamAuth.Federated(idpTokenSupplier, clientId)` for federated
  authentication (account federation, and workload identity with a client ID).
  The supplier returns an identity-provider token and must be thread-safe.
  See `examples/JsonFederated`.
- Added `StreamAuth.Federated` overloads for an asynchronous identity-provider token
  supplier. The supplier receives the optional `CancellationToken` passed to
  `Federated`. The SDK starts the task without a synchronization context and blocks a
  native thread until it ends. Errors follow the sync supplier's rules; a null task is
  a non-retryable error.
- Added `ZerobusSdk.SetLoggerFactory(ILoggerFactory?)` to route the Rust core
  logs into your `Microsoft.Extensions.Logging` pipeline. The factory is
  process-wide; pass `null` to go back to stderr and `RUST_LOG`. This adds a
  dependency on Microsoft.Extensions.Logging.Abstractions 8.0.3 or later, which
  brings Microsoft.Extensions.DependencyInjection.Abstractions 8.0.2 or later.
  Apps on older versions move up. A project that references either package
  directly at a lower version must raise it, or restore fails with NU1605; see
  Breaking Changes.
- Configure up to n first-open retries independently of reconnect retries. Unset
  preserves existing behavior; zero fails fast. `RecreateStream` is also a first
  open and uses the stream's saved retry options. Before this option, turning off
  first-open retries meant setting the recovery retry count to 0 (which also
  removes reconnect retries) or disabling recovery (no reconnects). Temporary
  headers-provider errors on the first open use this limit too, even when recovery
  is off.
- Added `ZerobusSdkBuilder.TokenCacheEnabled(bool)` and
  `ZerobusSdkBuilder.TokenRefreshBuffer(TimeSpan)` to control caching of tokens
  minted by the built-in OAuth and federated authentication paths. Caching is
  enabled by default with a 5-minute refresh lead time, capped at half the
  token's lifetime. Personal access token authentication is unaffected.
- `ZerobusSdk.GetToken` returns the table-scoped OAuth token the SDK uses for its
  streams, with its expiry, to authenticate Zerobus' other [API
  protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols)
  (REST, OpenTelemetry, MQTT, Kafka). Every call mints a new token.
- Added personal access token (PAT) authentication (Private Preview). PAT
  authentication for Zerobus requires server-side enablement. Pass a Databricks
  PAT created with the `zerobus` API scope to the new `*WithPersonalAccessToken`
  stream factories, passing `TableProperties` for the target table and descriptor.
  The token is sent as a bearer token and cannot be refreshed,
  so an expired or revoked token fails stream creation or recovery with a non-retryable
  `ZerobusException`. Uses the FFI's new `zerobus_sdk_create_stream_with_pat` and
  `zerobus_sdk_create_stream_with_pat_async` entry points. See the new
  `examples/JsonPat` example.

- Added `ZerobusSdkBuilder.ProducerId(string)`, which sets a producer id: the
  name of the application or component that writes the data. The SDK sends it as
  a `producer/<id>` token in the `User-Agent` header, after the SDK prefix and
  before the application name. `Build()` trims the id, then throws a
  non-retryable `ZerobusException` if it is longer than 128 bytes or holds a
  byte outside ASCII letters, digits and ``!#$%&'*+-.^_`|~/``. `Build()` also
  throws it if a producer id is set and the application name is not ASCII. A
  `User-Agent` from a headers provider must be ASCII: the SDK does not check
  it, and the server drops a non-ASCII `User-Agent`. A blank value means no
  producer id, and the last call wins. A NUL character throws
  `ArgumentException`.

- `ZerobusSdk` implements `IAsyncDisposable`. `DisposeAsync()` releases the native
  handle the same way `Dispose()` does and returns a completed `ValueTask`. Neither
  method waits: an admitted create or recreate keeps the native SDK alive, and the
  handle is released when the last one is done with it. They are safe to call more
  than once. After disposal, SDK calls throw `ObjectDisposedException`. Use
  `await using` to dispose the SDK.
- `IHeadersProvider` has a new `GetHeadersAsync(CancellationToken)` member with a
  default implementation that returns `GetHeaders()`, so existing providers work
  unchanged. Implement it to await I/O when you fetch headers. The callback is
  synchronous, so an SDK blocking-pool thread waits for the returned value either way. The
  SDK passes the token given to `StreamAuth.Headers(provider, cancellationToken)`, or
  `CancellationToken.None` with `StreamAuth.Headers(provider)`. Bound your own wait. A timeout is a
  permanent failure unless you rethrow it as a retryable `ZerobusException`. An exception
  from either method is handled the same way. See `examples/JsonHeadersProvider`.

- Added Arrow Flight streams (Beta). `ZerobusSdk.CreateArrowStream` and
  `CreateArrowStreamAsync` take an `ArrowTableProperties` (table name and Arrow IPC schema
  bytes), a `StreamAuth` and optional `ArrowStreamConfigurationOptions`. The returned
  `ZerobusArrowStream` ingests Arrow IPC batch bytes and has the same lifecycle methods as
  the other streams. `RecreateStream` and `RecreateStreamAsync` replay unacknowledged
  batches from a closed Arrow stream. Flush the replacement to confirm durability. A failed
  recreate may already have re-sent batches, so a retry can send them twice. Personal
  access token auth is not supported for Arrow streams.
- Added Apache.Arrow support for Arrow streams (Beta). `ZerobusArrowStream.IngestBatch` and
  `IngestBatchAsync` take a `RecordBatch`, `GetUnackedBatches` and `GetUnackedBatchesAsync`
  return `RecordBatch` objects, and `new ArrowTableProperties(tableName, schema)` takes an
  Apache.Arrow `Schema`. The IPC byte methods remain. The caller disposes the returned batches.
  This adds a dependency on Apache.Arrow 18.0.0 or later; see Breaking Changes.
- Added `GetStats()` (Beta) on `ZerobusStream`, `JsonZerobusStream`,
  `ProtoZerobusStream` and `ZerobusArrowStream`. It returns a `StreamStats`
  snapshot with records in flight (rows for an Arrow stream), the last
  acknowledged offset, completed reconnects, and the last error the stream
  recorded. It works after `Close()` until the stream is disposed.
- Added stream metrics (Beta) through `System.Diagnostics.Metrics` on the meter
  `ZerobusMetrics.MeterName` (`Databricks.Zerobus`). All stream kinds report the
  `zerobus.client.records.in_flight` and `zerobus.client.stream.reconnects` observable
  gauges and the `zerobus.client.errors` counter (`ZerobusException` errors from ingest,
  flush, wait and close, including the close error from `Dispose()` and
  `DisposeAsync()`). All three have table and stream kind tags; errors also have an
  error type tag. The reconnects gauge is the sum of `StreamStats.Reconnects` over the
  open streams, so it goes down when a stream closes, fails or is recreated. The gauges
  and errors counter also cover streams created before the listener was enabled. Arrow
  Flight streams also report counters for records and bytes sent, batches acknowledged,
  and reconnects, tagged with the table name and, for reconnects, the reason. For a
  reconnect count that only goes up, use the Arrow `zerobus.client.reconnects` counter.
  An Arrow stream reports these counters only if a listener for the meter is enabled
  when the stream is created. See the README "Metrics" section.
- Added Avro streams (Beta) with `CreateAvroStream` / `CreateAvroStreamAsync`
  using `StreamAuth`. Set `TableProperties.AvroSchema` to the JSON writer schema;
  `AvroZerobusStream` ingests pre-encoded datums. Generic creates reject Avro, and
  `TableProperties.AvroSchema` on a JSON, protobuf or untyped create throws
  `ArgumentException`. `CreateAvroStreamAsync`, `RecreateStreamAsync(AvroZerobusStream)`,
  and `IngestRecordAsync`, `IngestRecordsAsync` and `GetUnackedRecordsAsync` on
  `AvroZerobusStream` do not take a `CancellationToken` yet.
  The native build enables `avro` and requires Rust 1.89 or newer. A library
  without the feature raises a non-retryable `ZerobusException`. Avro streams report
  the gauges and errors counter with stream kind `avro`. See
  `examples/AvroBatch`.
- Added optional cancellation tokens to asynchronous `StreamAuth.Federated` and
  `StreamAuth.Headers`; headers pass the token to `IHeadersProvider.GetHeadersAsync`.
  Cancellation stops new supplier calls; requests needing new credentials fail
  non-retryably. A still-valid cached federated token can serve creates and recoveries
  until it expires, or longer while another value with the same workload identity
  client ID refreshes it. With `TokenCacheEnabled(false)`, creates and recoveries
  that start after a federated supplier is canceled fail.

### Deprecations

- The millisecond stream options are deprecated and will be removed in 2.0.0. They
  now read and set the new `TimeSpan?` properties and raise compiler warning
  `ZEROBUS0002`. Replace a millisecond value `x` as follows:

  | Old property | New assignment |
  | --- | --- |
  | `RecoveryTimeoutMs` | `RecoveryTimeout = TimeSpan.FromMilliseconds(x)` |
  | `RecoveryBackoffMs` | `RecoveryBackoff = TimeSpan.FromMilliseconds(x)` |
  | `ServerLackOfAckTimeoutMs` | `ServerLackOfAckTimeout = TimeSpan.FromMilliseconds(x)` |
  | `FlushTimeoutMs` | `FlushTimeout = TimeSpan.FromMilliseconds(x)` |
  | `StreamPausedMaxWaitTimeMs` | `StreamPausedMaxWaitTime = TimeSpan.FromMilliseconds(x)` |

  Keep `null` for the native default. If both forms are set, the last assignment
  wins. `TimeSpan` values are truncated to whole milliseconds; a positive value
  below 1 ms becomes zero. Stream creation rejects negative durations with
  `ArgumentOutOfRangeException`. A millisecond value above 922,337,203,685,477,
  the milliseconds in `TimeSpan.MaxValue`, sets `TimeSpan.MaxValue` and reads
  back as 922,337,203,685,477. To migrate such a value, for example
  `ulong.MaxValue` for no timeout, use `TimeSpan.MaxValue`, because
  `TimeSpan.FromMilliseconds` throws `OverflowException` for it.

- `StreamConfigurationOptions.RecordType` is deprecated and will be removed in
  2.0.0. Typed JSON and protobuf creates set the record type automatically. It
  raises compiler warning `ZEROBUS0001`.

- `ZerobusStream`, `CreateStream[Async]`,
  `CreateStreamWithPersonalAccessToken[Async]`, and
  `RecreateStream[Async](ZerobusStream)` are deprecated.
  Use `JsonZerobusStream` or `ProtoZerobusStream`, the matching typed create,
  and the typed recreate overload. They will be removed in 2.0.0 and raise
  compiler warning `ZEROBUS0001`.
  The untyped `CreateStream[Async]` that takes a `StreamAuth` and
  `CreateStreamWithPersonalAccessToken[Async]` are new in this release and ship
  deprecated. Use `CreateJsonStream[Async]` or `CreateProtoStream[Async]` with the
  same `StreamAuth`, and `CreateJsonStreamWithPersonalAccessToken[Async]` or
  `CreateProtoStreamWithPersonalAccessToken[Async]`.

- Deprecated the OAuth client-credentials and `WithHeadersProvider` create
  functions and their async versions. Use the `StreamAuth` creates instead; the
  old functions will be removed in 2.0.0. Builds that treat warnings as errors must
  migrate or suppress `ZEROBUS0001` for these calls.
  Migration: Keep the same record format and options. For OAuth, use the typed
  JSON or protobuf create and replace
  `clientId, clientSecret` with `StreamAuth.OAuth(clientId, clientSecret)`. Pass
  `new TableProperties(tableName)` for JSON or
  `new TableProperties(tableName, descriptorProto)` for protobuf.
  For headers, use the typed JSON or protobuf create without `WithHeadersProvider`.
  Pass `TableProperties` in the same way and replace `provider` with
  `StreamAuth.Headers(provider)`. Keep the `Async` suffix for async
  calls. For example, with an existing `sdk`, `options`, credentials, and collection
  of JSON `records`:

  ```csharp
  using var stream = sdk.CreateJsonStream(
      new TableProperties("catalog.schema.table"), StreamAuth.OAuth(clientId, clientSecret), options);
  foreach (var record in records)
  {
      stream.IngestRecord(record);
  }
  stream.Flush();
  ```

  `StreamAuth.OAuth` throws `ArgumentException` for an empty client ID or secret. The
  old OAuth creates accept an empty value and fail later in the create with a
  `ZerobusException`.

### Bug Fixes

- Each OAuth token request now times out after 30 seconds with a retryable
  `ZerobusException` (`IsRetryable` true); before, a token endpoint that never
  answered held stream creation or recovery until its own timeout
  ([#1210](https://github.com/databricks/zerobus-sdk/issues/1210)).

- Behavior change (no API change): stream creation now fails with a
  non-retryable `ZerobusException` when `MaxInflightRequests` is 0 or
  `ServerLackOfAckTimeout` is shorter than 1 ms (including `TimeSpan.Zero`), for
  JSON, protobuf and Arrow streams. Before, with `MaxInflightRequests` 0 the
  first ingest waited until the stream closed, and a zero timeout failed every
  attempt. Migration: set `MaxInflightRequests` to at least 1 and
  `ServerLackOfAckTimeout` to at least 1 ms.

- On an open JSON or protobuf stream with no close pending, sequential
  `IngestRecordAsync`, `IngestRecordsAsync` and `FlushAsync` calls now run in call
  order, so offsets follow call order. `FlushAsync` covers every earlier async
  ingest that succeeded, even if its task has not completed. Tasks can complete in
  a different order. Calls that overlap have no defined order. Synchronous calls
  are unchanged and are not ordered with async calls.

- Allow a headers provider to close or dispose the source while synchronous or
  asynchronous recreation opens a replacement (not for Arrow streams, whose recreate
  holds the source). Keep the source until the recreate returns if you may need to retry;
  a retry can write some records twice. Synchronous recreation from a headers provider
  or token supplier reports `BlockingInAckCallback` instead of waiting, and from an
  ack callback instead of failing with `Panic`.

- A `null` record in an async batch no longer leaks a native callback handle.
- An async batch ingest reads each record once, so a record that another thread sets to
  `null` during the call throws `ArgumentNullException` naming its index.
- After native recreation is scheduled, the caller receives the replacement even
  if the source is disposed (not for Arrow streams). Use that replacement to avoid
  replaying records twice.
  Keep the source until the recreate returns if you may need to retry; a retry can write
  some records twice.
- `Flush()`, `FlushAsync()`, `WaitForOffset()` and `WaitForOffsetAsync()` no longer
  throw a retryable timeout `ZerobusException` for an offset that the server
  acknowledged just before the timeout, so a retry does not write the record twice.
- Behavior change (no API change): `StreamConfigurationOptions.MaxInflightRequests`
  above 576,460,752,303,423,487 on a 64-bit process (from 268,435,456 to
  4,294,967,295 on a 32-bit process) now makes stream creation throw a
  non-retryable `ZerobusException`. Before, on a 64-bit process a value up to
  1,152,921,504,606,846,975 crashed the process, and a larger one made the async
  creates never complete and the sync creates throw a generic panic
  `ZerobusException`. A value below the maximum whose memory cannot be
  reserved also makes stream creation throw a non-retryable `ZerobusException`; on
  Linux, the OS can still kill the process later if it overcommits memory.
- When a stream creation or recovery attempt times out on a connection that had
  already opened a stream before the attempt started, the next attempt now uses a
  new connection. Previously every retry reused the same connection, so when a
  connection stopped responding without closing, each attempt waited its full
  `RecoveryTimeout` and stream creation failed after all retries. A connection
  that is still being set up, or that only came up during the attempt, is kept,
  so a slow dial can finish on a later attempt.
- The finalizer no longer frees a `ZerobusSdk` while a stream create on it is
  running ([#1127](https://github.com/databricks/zerobus-sdk/issues/1127)).
  `Dispose()` while an admitted create or recreate is running no longer frees
  memory the operation uses.

- Fixed `IsClosed()` reporting an open stream as closed. `Close()`,
  `CloseAsync()`, `Dispose()` and `DisposeAsync()` then skipped the flush and
  close, so queued records could be dropped. The native `bool` result is now
  marshaled as one byte.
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
- A recreate of a stream that is still open now fails before native recreation
  starts, with a non-retryable `ZerobusException` (`InvalidState`) and the message
  "The stream must be closed before it can be recreated." A concurrent close can no
  longer race the replacement's snapshot of unacknowledged records.
- A retry after a close failure calls the idempotent native close, even if the
  stream already reports closed, so undelivered records can be reported.
- Fixed a stack overflow for JSON or protobuf batches of 2^28 (268,435,456)
  records or more in a 64-bit process by checking record counts without multiplying.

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
- Documented that `IHeadersProvider.GetHeaders()` and `GetHeadersAsync()` hold one
  of the SDK's blocking-pool threads while they run. A provider may close or dispose
  the stream it authenticates while a recreate opens its replacement (not for Arrow
  streams, whose recreate holds the source), but keep it until the recreate returns if
  you may need to retry; a retry can write some records twice. At other times, do not
  call that stream: a close can wait for a running `Flush()` that
  waits for the call to return.
- Documented the SDK builder options, the HTTP proxy environment variables, the error-code
  retry table, and the features that are not supported yet. Corrected the Arrow and gRPC
  close and dispose order, and the test layout, in the README and CONTRIBUTING.

### Internal Changes

- The gRPC async calls free their native callback handle, and the headers provider
  create its provider handle, if the scheduling call throws, and report a missing
  export as the Arrow calls do. The native ABI check already rejects libraries without
  these exports, so no supported setup reaches this path; no API or behavior change.
- `ZerobusStream` moves its close and dispose logic into an internal helper, and
  tests cover a failed native close; no API or behavior change.
- `ZerobusArrowStream` uses the same internal close and dispose helper as
  `ZerobusStream`. The helper also holds the Arrow recreate claim; the gRPC
  stream keeps its own claim. No API or behavior change.
- Updated the result and headers mirrors for native ABI 5; no API or behavior
  change.
- Updated the gRPC options mirror for the new native payload-limit fields; no API or
  behavior change.
- Updated the gRPC options mirror for the new native offset-seed fields; no API or
  behavior change.
- The gRPC native mirror sets `StructSize`, passes `MaxInflightRequests` as
  `ulong`, and reads defaults through the out-param
  `zerobus_get_default_config`.
- Made the .NET release workflow build-only. It now packs the NuGet package and uploads it as an artifact; publishing and the GitHub Release happen downstream.
- Pin the full NuGet restore graph with `packages.lock.json` and fail CI restore when the lock files are stale (`RestoreLockedMode`).
- The bundled native libraries enable `pat-auth` and `avro` for personal access token authentication and Avro ingestion.
- `build_native.sh` runs cargo on every build, so the `--force` flag is now a no-op. It is still accepted so existing scripts keep working.

### API Changes

- Added `ZerobusSdk.CreateArrowStream`, `CreateArrowStreamAsync`, and Arrow overloads of
  `RecreateStream` and `RecreateStreamAsync` (Beta), `ArrowTableProperties`,
  `ArrowStreamConfigurationOptions`, `ArrowIpcCompression`, `ArrowDictionaryHandling` and
  `ZerobusArrowStream`. Its methods are `IngestIpcBatch`, `IngestBatch`, `WaitForOffset`, `Flush`,
  `Close`, `GetUnackedIpcBatches`, `GetUnackedBatches` (each with an `Async` form), `IsClosed`,
  `Dispose` and `DisposeAsync`. `IngestBatch` and `GetUnackedBatches` use the Apache.Arrow
  `RecordBatch` type, and `ArrowTableProperties` has a constructor that takes a `Schema`. Arrow
  streams need zerobus-ffi 2.0.0 or later: the Arrow create, recreate and async exports they call
  are new in it. A missing export gives a non-retryable `ZerobusException` (`InvalidArgument`) naming the
  export and required FFI version.
- Added `ZerobusArrowStream.IngestCDataBatch` and `IngestCDataBatchAsync` (Beta), which ingest an
  Apache.Arrow `RecordBatch` through the Arrow C Data Interface. Like every Arrow stream, they need
  zerobus-ffi 2.0.0 or later: `zerobus_arrow_stream_ingest_c_data_async` is new in it
  (`zerobus_arrow_stream_ingest_c_data` shipped in 1.6.0). A missing export gives a non-retryable
  `ZerobusException` (`InvalidArgument`) naming the export and required FFI version.
- Added `ZerobusArrowStream.CDataBatchUsableKey` (Beta), the `Exception.Data` key that marks a
  C Data ingest error raised before export, when the batch stays usable.
- Added Beta `IAckCallback.OnAck` and `IAckCallback.OnError`, plus
  `StreamConfigurationOptions.AckCallback` and
  `StreamConfigurationOptions.CallbackMaxWaitTime`.
- Added `CancellationToken` parameters to all `ZerobusSdk` async stream factories
  (including deprecated factories, but not `CreateAvroStreamAsync`) and the
  non-Avro `RecreateStreamAsync` overloads, to
  `IngestRecordAsync`, `IngestRecordsAsync` and `GetUnackedRecordsAsync` on
  `ZerobusStream`, `JsonZerobusStream` and `ProtoZerobusStream`, and to
  `WaitForOffsetAsync`, `FlushAsync` and `CloseAsync` on `ZerobusStream` and
  `TypedZerobusStream`.
- Added `ZerobusErrorCode`, `ZerobusException.ErrorCode`, and
  `ZerobusException.GrpcCode` (`int?`).
- Added `StreamAuth`, with `OAuth(clientId, clientSecret)` and
  `Headers(provider)`, and the `ZerobusSdk.CreateStream`, `CreateJsonStream`,
  and `CreateProtoStream` overloads and their `Async` versions that take it. Typed
  creates take `TableProperties`, including the descriptor for protobuf.
- Added `StreamAuth.PersonalAccessToken(token)` (Private Preview),
  `StreamAuth.Federated(idpTokenSupplier)`, and
  `StreamAuth.Federated(idpTokenSupplier, clientId)`. Both `Federated`
  forms take a `Func<string>` or a `Func<CancellationToken, Task<string>>`
  supplier; the async forms accept an optional cancellation token.
- Added `ProtoSchema`, with static `FromUnityCatalogJson(tableJson)`,
  `DescriptorProto`, `EncodeJson(recordJson)`, and `Dispose()`.
- Added static `ProtoSchema.FetchAsync(workspaceUrl, tableName, clientId, clientSecret, options, cancellationToken)`
  and `SchemaFetchOptions` with `Timeout`. Tracks the new FFI function
  `zerobus_proto_schema_fetch_async`, which needs zerobus-ffi 2.0.0 or later. An
  older native library fails the ABI version check first with a non-retryable
  `ZerobusException`. A library that passes it but lacks the export gets a message
  that names the required FFI version.
- Added `GetStats()` (Beta) on `ZerobusStream`, `TypedZerobusStream` and
  `ZerobusArrowStream`, and the `StreamStats` and `LastStreamError` classes.
  Tracks the new FFI functions `zerobus_stream_get_stats` and
  `zerobus_arrow_stream_get_stats`, which need zerobus-ffi 2.0.0 or later. A library
  that lacks the export gets a non-retryable `ZerobusException` that names the
  required FFI version.
- Added the static class `ZerobusMetrics` (Beta) with the constant `MeterName`.
  Stream metrics need zerobus-ffi 2.0.0 or later.
- Added static `ZerobusSdk.SetLoggerFactory(ILoggerFactory? loggerFactory)`.
  Tracks the new FFI function `zerobus_set_log_callback`, which needs
  zerobus-ffi 2.0.0 or later. An older native library fails the ABI version
  check first with a non-retryable `ZerobusException`. A library that passes
  it but lacks the export gets a message that names the required FFI version.
- Added `CreateRetries` to `StreamConfigurationOptions`. The FFI field is
  appended to a growable configuration struct; callers built against an older
  header continue to work with the previous retry behavior. To enable
  `CreateRetries`, use a library that knows the new field; an older FFI library
  rejects non-zero unknown fields instead of reading beyond its known layout.
- Added static `ZerobusSdk.GetToken(string workspaceUrl, string tableName, string clientId, string clientSecret, string workspaceId)`
  and the `OAuthToken` class (`AccessToken`, `ExpiresAt`). Tracks the new FFI
  functions `zerobus_get_token` and `zerobus_free_token`.
- Added `ZerobusSdk.CreateStreamWithPersonalAccessToken`,
  `CreateJsonStreamWithPersonalAccessToken`, and
  `CreateProtoStreamWithPersonalAccessToken`, each with an `Async` variant
  (Private Preview). They throw `ArgumentNullException` for a `null` token and a
  non-retryable `ZerobusException` for an empty one.
- Added `ZerobusSdkBuilder.ProducerId(string)`.
- Added `ZerobusSdkBuilder.TokenCacheEnabled(bool)` and
  `ZerobusSdkBuilder.TokenRefreshBuffer(TimeSpan)`.
- Added `ZerobusSdkBuilder.TlsCaCertificatePem(string)`,
  `TlsCaCertificateFile(string)`, `TlsClientIdentityPem(string, string)`,
  `TlsClientIdentityFiles(string, string)`, `TlsDomainName(string)`, and
  `TlsWithoutNativeRoots()`. They need zerobus-ffi 2.0.0 or later. An older
  native library with a missing or different ABI version fails the ABI check
  first with a non-retryable `ZerobusException`. If the library passes the
  check but lacks a TLS export, the SDK reports the required FFI version from
  `Build()` or, for `TlsDomainName`, from the call.
- Added `StreamConfigurationOptions.RecoveryTimeout`, `RecoveryBackoff`,
  `ServerLackOfAckTimeout`, `FlushTimeout` and `StreamPausedMaxWaitTime`
  (`TimeSpan?`). The `*Ms` properties stay as deprecated aliases.
- `ZerobusSdk` now implements `IAsyncDisposable` and adds `DisposeAsync()`.
  `IHeadersProvider` adds a default `GetHeadersAsync(CancellationToken)` member.
- Added `RecordType.Avro`, `TableProperties.AvroSchema`, `AvroZerobusStream`,
  `ZerobusSdk.CreateAvroStream` / `CreateAvroStreamAsync` with `StreamAuth`, and
  `RecreateStream` / `RecreateStreamAsync` overloads for Avro streams (Beta).
- Added an optional cancellation token to `StreamAuth.Headers`.
