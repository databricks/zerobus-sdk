# Databricks Zerobus Ingest SDK for .NET

Use `Databricks.Zerobus.Ingest.Sdk` to stream records into a Unity Catalog
Delta table. Version 1.0.0 is the first generally available .NET release.
The [examples](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples)
include complete applications for each format.

## Install

Use the .NET 10 SDK for new applications. The package also includes a `net8.0`
assembly for existing applications. Microsoft support for .NET 8 ended on
November 10, 2026.

```sh
dotnet add package Databricks.Zerobus.Ingest.Sdk --version 1.0.0
```

NuGet selects the native library for your process. No separate Rust installation
is needed when using the package.

| Operating system | Supported runtime identifiers |
| --- | --- |
| Linux with glibc | `linux-x64`, `linux-arm64` |
| Linux with musl | `linux-musl-x64`, `linux-musl-arm64` |
| macOS | `osx-x64`, `osx-arm64` |
| Windows | `win-x64` |

Windows arm64 and 32-bit processes are unsupported. Keep the native library
bundled with the package. Loading an incompatible ABI causes a non-retryable
`ZerobusException`. See the [contributor guide](https://github.com/databricks/zerobus-sdk/blob/main/dotnet/CONTRIBUTING.md)
for source builds, Native AOT checks and platform tests.

## Send a batch

Choose an existing table with an `id BIGINT` column. Give a service principal
access to the catalog, schema and table as described in the
[setup guide](https://github.com/databricks/zerobus-sdk#readme). Set the five
environment variables used below. The [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
shows where to find the Zerobus endpoint and workspace URL for your cloud.

```csharp
using Databricks.Zerobus;

static string Required(string name) =>
    Environment.GetEnvironmentVariable(name) ?? throw new InvalidOperationException($"{name} is required");

await using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(Required("ZEROBUS_SERVER_ENDPOINT"))
    .UnityCatalogUrl(Required("DATABRICKS_WORKSPACE_URL"))
    .ApplicationName("sensor-writer")
    .Build();

var table = Required("ZEROBUS_TABLE_NAME");
var auth = StreamAuth.OAuth(Required("DATABRICKS_CLIENT_ID"), Required("DATABRICKS_CLIENT_SECRET"));
await using var stream = await sdk.CreateJsonStreamAsync(new TableProperties(table), auth);

for (var batch = 0; batch < 10; batch++)
{
    string[] rows = [$$"""{"id":{{2 * batch}}}""", $$"""{"id":{{2 * batch + 1}}}"""];
    await stream.IngestRecordsAsync(rows);
}
await stream.FlushAsync();
await stream.CloseAsync();
```

**Ingestion queues data.** `FlushAsync` waits for all previously queued records
to be acknowledged. Flush periodically in an unbounded stream. A batch needs
one native call. A nonempty batch receives one offset. Keep it and use
`WaitForOffsetAsync` only when you need to confirm a particular write. Waiting
after each record costs a network round trip per record.

An admitted create retains the SDK's native handle through the call. Disposing
the SDK prevents new calls and defers native release until admitted creates no
longer need it. A recreation still waiting to schedule can fail if the SDK or
source is disposed first.

Reuse the SDK and authentication value across streams. When several tasks write
to the same stream, await the writes before flushing. Concurrent submissions can
reach the server in a different order from the calls. Use `CloseAsync` to
observe close failures. `await using` releases resources even if an operation
throws. Disposal waits for admitted operations and logs unobserved close
failures without masking the original exception.

## Choose a record format

| Format | Factory | Payload | Runnable example |
| --- | --- | --- | --- |
| JSON | `CreateJsonStream` | A JSON object string per row | [JsonBatch](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonBatch) |
| Protobuf | `CreateProtoStream` | Serialized message bytes | [ProtoSingle](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/ProtoSingle) |
| Dynamic protobuf | `CreateProtoStream` | Protobuf encoded from a JSON object | [ProtoDynamic](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/ProtoDynamic) |
| Arrow Flight | `CreateArrowStream` | Arrow record batches or IPC bytes | [ArrowBatch](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/ArrowBatch) |
| Avro (Beta) | `CreateAvroStream` | Pre-encoded binary datums | [AvroBatch](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/AvroBatch) |

Each factory has an asynchronous counterpart. JSON, protobuf and Avro streams
offer `IngestRecord` and `IngestRecords`, with async variants. A batch call returns a nullable
offset. An empty batch returns `null` and queues no rows. A single zero-byte
protobuf message is valid. The SDK
supports ephemeral streams. Persistent streams and exactly-once delivery
are unavailable in .NET.

### Protobuf schemas

Pass a serialized `DescriptorProto` as `ReadOnlyMemory<byte>` when creating
the stream. To generate the descriptor without compiling a .proto file, use
`ProtoSchema.FromUnityCatalogJson(tableJson)` or fetch the table metadata
once. Fetching needs OAuth credentials with metadata read access. The request
uses a separate read-scoped token.

```csharp
using var schema = await ProtoSchema.FetchAsync(
    Required("DATABRICKS_WORKSPACE_URL"), table,
    Required("DATABRICKS_CLIENT_ID"), Required("DATABRICKS_CLIENT_SECRET"));
await using var proto = await sdk.CreateProtoStreamAsync(new TableProperties(table, schema.DescriptorProto), auth);
for (var id = 0; id < 10; id++)
    await proto.IngestRecordAsync(schema.EncodeJson($$"""{"id":{{id}}}"""));
await proto.FlushAsync();
await proto.CloseAsync();
```

### Arrow Flight

The SDK requires Apache.Arrow 23.0.0. Use the same version for any direct Apache.Arrow package reference.
Supply an Apache.Arrow `Schema` and call `IngestBatch` with a `RecordBatch`.
The adapters use the Arrow C Data interface for supported layouts and IPC for
other layouts or custom memory. Column types must match their declared fields,
including decimal precision and scale, timestamp units, and nested types.
You can dispose a submitted batch once the ingest call completes. Keep its
underlying buffers immutable until acknowledgment.
For raw IPC, create the stream from a schema-only IPC stream and call
`IngestIpcBatch` with a complete IPC stream containing one batch.

`ArrowStreamConfigurationOptions` controls compression, dictionary handling,
in-flight batches, connection timeout and recovery. Defaults include Zstandard
IPC compression, hydrated dictionaries and 1,000 in-flight batches. A flush
runs after earlier submissions, which may be waiting for capacity.

### Avro (Beta)

Set `TableProperties.AvroSchema` to the Avro JSON writer schema and pass the
properties to `CreateAvroStream` at stream creation. The SDK validates the schema
before opening the stream. A NUL in the table name or schema raises `ArgumentException`.
Encode each datum using the same schema. The SDK accepts binary datums without
container headers. Object serialization remains the application's responsibility.

## Authentication

| Method | When to use it |
| --- | --- |
| `StreamAuth.OAuth(clientId, clientSecret)` | Service principal with a client secret |
| `StreamAuth.Federated` or `FederatedAsync` | Exchange a fresh identity provider token. Supply the service principal client ID for workload identity federation or omit it for account-level federation. |
| `StreamAuth.Headers` or `HeadersAsync` | Provide request metadata with `IHeadersProvider` or `IAsyncHeadersProvider` |
| `StreamAuth.PersonalAccessToken(token)` | Private Preview for enabled workspaces. Requires a token scoped to `zerobus`. Unsupported on Arrow Flight. |

The [JsonFederated example](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonFederated) reads a fresh token from
`IDP_TOKEN_FILE` on every exchange. Set `DATABRICKS_CLIENT_ID`
for workload identity federation or leave it unset for account-level federation.
OAuth and federation use the workspace URL. The SDK caches exchanged tokens by table and identity.
A token passed to an async provider factory controls the provider's lifetime,
including future reconnects from streams sharing that authentication value.

`IHeadersProvider.GetHeadersAsync` defaults to `GetHeaders`. Override it to
await I/O. The SDK passes `CancellationToken.None` and a native blocking-pool
thread waits for the result, so bound the provider's work. A timed-out callback
can continue after a failed create and a shared provider may be called concurrently.
Providers must be thread-safe. Do not wait on the stream they authenticate. During
close or recovery the stream may be waiting for the provider to return. A
synchronous `RecreateStream` call from a provider fails with
`BlockingInAckCallback`; schedule asynchronous work and return before waiting.
Throw a retryable `ZerobusException` for temporary failures. Other exceptions stop
the operation. Keep secrets out of error messages.

Return text headers from `GetHeaders` or `GetHeadersAsync`. For lowercase keys
ending in `-bin`, use `GetBinaryHeaders` or `GetBinaryHeadersAsync` with raw
bytes, including zeros. Existing providers may supply standard base64 text in
the text dictionary instead. Supply each key once. Text and keys cannot contain NUL.

A [personal access token](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonPat) cannot be refreshed. If the token
expires, create a stream with the replacement token and replay the outstanding
records manually. Recreating the original stream would reuse its credentials.

For another Zerobus protocol, `ZerobusSdk.GetToken(workspaceUrl, tableName,
clientId, clientSecret, workspaceId)` mints a fresh table-scoped OAuth token
and returns `AccessToken` and `ExpiresAt`. Each invocation makes a single attempt.

## Configure the SDK

`ZerobusSdk.CreateBuilder()` returns a single-use builder. Set options before
calling `Build()`. The builder is consumed even on failure.

| Builder method | Purpose and default |
| --- | --- |
| `Endpoint` | Required Zerobus server endpoint |
| `UnityCatalogUrl` | Workspace URL for OAuth and federation |
| `ProducerId` | Identify the application or component writing data in the user agent |
| `ApplicationName` | Append your application name to the user agent |
| `SdkIdentifier` | Override `zerobus-sdk-dotnet/<version>` when building another SDK |
| `ConnectionPerStream` | Use a dedicated gRPC connection per JSON, protobuf or Avro stream by default. Pass `false` for a shared connection. |
| `TokenCacheEnabled` | Cache exchanged tokens by default |
| `TokenRefreshBuffer` | Defaults to five minutes and is capped at half the token's original lifetime. `TimeSpan.Zero` disables proactive refresh. |
| `TlsCaCertificatePem`, `TlsCaCertificateFile` | Trust additional CAs. Repeat for multiple issuers. |
| `TlsClientIdentityPem`, `TlsClientIdentityFiles` | Set the client certificate chain and matching private key for mutual TLS |
| `TlsDomainName` | Override the gRPC server name used for SNI and certificate verification |
| `WithoutNativeRoots` | Trust only the supplied CAs |
| `DisableTls` | Use plaintext for local tests only. Incompatible with custom TLS settings. |

TLS is on by default and uses the operating system's trust roots. The gRPC
client rechecks certificate files when reconnecting. The JSON example accepts
an optional `ZEROBUS_CA_FILE`. The gRPC settings do not configure the workspace
OAuth endpoint.

### User agent

Every Zerobus request carries `zerobus-sdk-dotnet/<version>` in its `user-agent`
header. To add a producer id and an application identifier for server-side
attribution, call `ProducerId` and `ApplicationName`:

```csharp
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .ProducerId("orders-writer")
    .ApplicationName("my-app/1.0")
    .Build();
```

With the default SDK prefix, the SDK value has the form
`zerobus-sdk-dotnet/<version>[ producer/<id>][ <application name>]`. By convention,
application names use `<product>/<version>`. `SdkIdentifier` replaces the
`zerobus-sdk-dotnet/<version>` part; it is meant for SDKs that wrap this one. An
empty or whitespace-only `SdkIdentifier` keeps the default.

`ProducerId(id)` sets a producer id, the name of the application or component
that writes the data. Unlike `ApplicationName`, which names the client software
and its version (for example `my-app/1.0`), the producer id is a stable name for
the writer, with no version. The SDK sends it as a `producer/<id>` token in the
`User-Agent` header, right after the SDK prefix and before the application name.
`Build()` trims the id, then throws a non-retryable `ZerobusException` if it is
longer than 128 bytes or holds a byte other than an ASCII letter, digit or one
of ``!#$%&'*+-.^_`|~/``. `Build()` also throws it if a producer id is set and
the application name is not ASCII. A `User-Agent` from a headers provider must
be ASCII: the SDK does not check it, and the server drops a non-ASCII
`User-Agent`. If it holds a `producer/` token, the server uses that token, not
the one set with `ProducerId(...)`. A blank value means no producer id, and the
last call wins. A NUL character throws `ArgumentException`. A `User-Agent` value
returned by an `IHeadersProvider` is sent before the SDK value in the same
header.

### HTTP proxies

Set proxy variables before starting the application. The native gRPC client
checks `grpc_proxy`, `https_proxy`, then `http_proxy`. Lowercase takes priority
over uppercase for each variable. Set `no_grpc_proxy` or `no_proxy` to a
comma-separated list of host suffixes, or `*` to bypass the proxy entirely.
See [HTTP proxy support](https://github.com/databricks/zerobus-sdk/blob/main/README.md#http-proxy-support).

### Stream limits and recovery

Use `StreamConfigurationOptions.Default with { ... }` for JSON, protobuf and Avro.
The typed factory sets the record format. Leave nullable options unset for
native defaults. The recovery, backoff, acknowledgment, flush and stream-pause
durations take nonnegative `TimeSpan` values. They are rounded down to whole
milliseconds, so a positive duration shorter than one millisecond becomes zero.

| Option | Default and behavior |
| --- | --- |
| `MaxInflightRequests` | 1,000,000. Values above 4,294,967,295 fail validation on a 32-bit process. A full queue applies backpressure. |
| `MaxIngestPayloadBytes` | 10,420,224 bytes per call, counting UTF-8 JSON or the supplied binary data across the batch. A larger call fails before queueing. Use a positive limit. The server's 10 MiB request limit still applies. |
| `Recovery` | Enabled. Automatically reconnects after transient failures. |
| `RecoveryRetries`, `RecoveryTimeout` | Four reconnect retries, with a 15-second timeout per attempt |
| `CreateRetries` | Unset. First open and explicit recreation use `RecoveryRetries` when recovery is enabled, otherwise no retries. Set zero to fail fast or set a separate retry count. |
| `RecoveryBackoff` | Two seconds plus jitter of up to two seconds. A server-supplied retry delay can extend the wait. |
| `ServerLackOfAckTimeout` | 60 seconds without an acknowledgment |
| `FlushTimeout` | Five minutes |
| `StreamPausedMaxWaitTime` | Honor the server's grace period. Zero requests immediate recovery. |
| `AckCallback`, `CallbackMaxWaitTime` | Callbacks are off by default. When enabled, close waits up to five seconds for callbacks. |

### Acknowledgment callbacks (Beta)

Assign an `IAckCallback` to receive `OnAck` in offset order, once per queued
call including a whole batch. `Flush` can finish before the final callback runs.
`CallbackMaxWaitTime` accepts `Timeout.InfiniteTimeSpan` for unbounded waits and
`TimeSpan.Zero` to skip the wait. A running callback can outlive close. After a
failure some `OnError` notifications may be dropped. Use stream errors and
unacknowledged records to decide what to replay.

Keep callbacks short. Send work to another task if it needs to touch the stream.
Dispose every stream with a callback. A callback that captures a stream can
otherwise keep it alive. Arrow Flight has no acknowledgment callback. See
[JsonAckCallback](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonAckCallback).

### Multiplexed streams (Beta)

Use `CreateJsonMultiplexedStream(table, auth, streamCount, options)` or
`CreateProtoMultiplexedStream(table, descriptor, auth, streamCount, options)`
when a single gRPC stream limits throughput and global ordering is unnecessary.
One to 64 substreams share the in-flight limit. Set the limit at least as high
as the substream count. Each call goes to one substream in round-robin order.

- Treat the returned message ID as opaque. IDs can be negative. An empty batch
  returns `null`. `WaitForMessageId` applies only to the originating stream.
- Put ordinary limits in `MultiplexedStreamOptions.Options`. Supply an
  `IMultiplexedAckCallback` through `MultiplexedStreamOptions.AckCallback`.
  Callbacks from different substreams may run concurrently.
- Keep the input until each ingest task succeeds. Failed submissions are absent
  from `GetUnackedRecords`. Flush waits for submissions accepted before the call
  and their acknowledgments. Calling `GetUnackedRecords` closes an active
  multiplexed stream. Replay the returned records on a new stream.

See [JsonMultiplexed](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonMultiplexed). Multiplexing supports JSON
and protobuf only.

## Handle errors and recover records

Call and await asynchronous methods inside the error handler. Argument and
disposed-state errors are thrown at the call. Operational failures fault the
returned task. Native failures carry `ZerobusException.ErrorCode`,
`IsRetryable` and `RawMessage`. `GrpcCode` is the numeric gRPC status for
`CreateStream` or `StreamClosed` when one is available. Include a default arm
when switching on `ZerobusErrorCode` so new values remain handleable.

Call `Close()` or `CloseAsync()` explicitly to handle a delivery failure or
recover unacknowledged records before disposal. `Dispose()` and `DisposeAsync()`
release resources and log unobserved close failures.

1. **Check the cause.** Allow automatic recovery to handle transient failures.
   For a retryable failure that reaches your application, use bounded retries
   with backoff. For a permanent failure, correct the configuration, permission
   or record before retrying.
2. **Check durability.** A timed-out or canceled wait can leave a write in
   flight. On an active stream, retry the wait or flush before resending data.
   If the stream has failed, stop writers and observe the result of `CloseAsync`.
3. **Choose a single recovery path before disposal.** On a failed or closed
   ordinary stream, `sdk.RecreateStreamAsync(stream)` replays outstanding records
   with the original settings and credentials. A successful recreation consumes
   the source. A concurrent recreation of that source fails with `InvalidState`.
   After native scheduling, disposing the source still lets the caller receive
   the replacement. Offsets restart on the replacement. Alternatively, read
   `GetUnackedRecords` and send the records to a new stream, for example after
   rotating a token. Flush the replacement and dispose both handles.
4. **For Arrow**, `RecreateArrowStreamAsync` replays a snapshot. The source
   remains readable and allows one successful recreation. Use the replacement
   for further recovery. A failed recreation can be retried from the source
   snapshot. A lost acknowledgment or a partial replay can cause previously
   delivered batches to be written again. Recovery copies unacknowledged batches
   when the source imported C Data. After recreation, the source and replacement
   can be disposed in either order. Dispose each `RecordBatch` returned
   by `GetUnackedBatches`. For IPC use
   `GetUnackedIpcBatches`.

An acknowledgment may be lost after a write succeeds. Plan for at-least-once
delivery and deduplicate using an application key if necessary.

For ordinary JSON, protobuf and Avro streams, an already-canceled token starts
no native work. Except for recreation, cancellation after scheduling stops the
managed wait; it does not cancel native work. A canceled ingest may still become
durable, so retrying it can duplicate data. A canceled create disposes a stream
delivered later. Recreation honors cancellation until native scheduling, including
while waiting for a close. After scheduling it returns the replacement or its error.
Await the result.

While an ordinary stream is closing, new ingests fail immediately with a
non-retryable `InvalidState` error. Other operations wait for close to finish.
You can cancel asynchronous waits. Use another `CloseAsync` to join a canceled
close. After a canceled flush, close may flush again, so disposal can take about
twice `FlushTimeout` plus close overhead. See the Arrow and multiplexed method
documentation for their cancellation behavior.

## Logging

The Rust core logs through the native `log`/`tracing` stack. By default it writes
to stderr, filtered by the `RUST_LOG` environment variable. To route those events
into your own `Microsoft.Extensions.Logging` pipeline, call
`ZerobusSdk.SetLoggerFactory`. While a factory is set, native stderr output is
off and `RUST_LOG` has no effect. The SDK brings no logging provider, only
Microsoft.Extensions.Logging.Abstractions and its dependencies. This example
also needs the Microsoft.Extensions.Logging.Console package:

```csharp
using Databricks.Zerobus;
using Microsoft.Extensions.Logging;

using var factory = LoggerFactory.Create(b => b
    .AddConsole()
    .AddFilter("Databricks.Zerobus", LogLevel.Information));

ZerobusSdk.SetLoggerFactory(factory);
try
{
    // Create SDK and streams here. Ingest in a loop, then flush.
}
finally
{
    ZerobusSdk.SetLoggerFactory(null);
}
// The factory is disposed after the callback is cleared.
```

Call it once at startup. The setting is process-wide; the last call wins.

### Categories and levels

| Native target                               | ILogger category                         |
| ------------------------------------------- | ---------------------------------------- |
| `databricks_zerobus_ingest_sdk`             | `Databricks.Zerobus.Core`                |
| `databricks_zerobus_ingest_sdk::<a>::<b>`   | `Databricks.Zerobus.Core.<a>.<b>`        |
| `zerobus_ffi`                               | `Databricks.Zerobus.Native`              |
| `zerobus_ffi::<a>::<b>`                     | `Databricks.Zerobus.Native.<a>.<b>`      |
| any other target                            | `Databricks.Zerobus.Native`              |

Only the two root categories are stable. The suffixes follow native module
paths and can change in any release, so set filters on the root categories.

Native ERROR, WARN, INFO, DEBUG and TRACE map to `LogLevel` Error, Warning,
Information, Debug and Trace.

Debug or Trace on the Zerobus root categories emits a native event per ingest
call and reduces throughput. Use Information or higher in production.

The native minimum level is probed once, at set time, on the two root
categories; the most verbose enabled level wins. If no level is enabled, the
callback still registers at Error. Two consequences:

- Call `ZerobusSdk.SetLoggerFactory` again after a logging configuration change.
- A child category that is more verbose than its root has no effect until the
  root is raised too.

### Rules

- Log calls come from one native thread (`zerobus-ffi-log`) through a bounded
  queue (4096). SDK IO threads never block on logging.
- A slow provider fills the queue. Events then drop, with one warning at most
  once per second. The warning arrives only when Warning is enabled on
  `Databricks.Zerobus.Native`.
- Records are text only. The message holds the event fields as `key=value`.
  There are no scopes and no structured state.
- When `SetLoggerFactory` returns, the old factory gets no more calls and you
  may dispose it. Unset the current factory before you dispose it.
- The call waits for a running log call. Do not call it while you hold a lock
  that your provider takes, or from a thread that your provider waits for.
- After an unset, queued records are dropped. Spans made while a factory was
  set print their later events without span context.
- One `AssemblyLoadContext` per process owns the callback. If two load
  contexts each load this SDK, the last call in either one wins. When a
  collectible load context unloads, the SDK in it unsets the callback if that
  copy set a factory, also when another load context set one later. It unsets
  on its own background thread and `Unload()` waits for it for at most 1
  second. Two things can block the unset longer: a running log call, or a
  `SetLoggerFactory` call on another thread in the unloading copy. Then
  `Unload()` returns first, and the unset can then clear a factory that
  another load context set in the meantime; set that factory again. After the
  load context starts unloading, a non-null factory throws
  `InvalidOperationException`. The unload handler subscribes on the first
  `SetLoggerFactory` call. An unload that started before that call is not
  replayed; call `SetLoggerFactory(null)` yourself in that case. While a
  factory is set, the SDK keeps its load context from being collected, so a
  missed unload leaks the context instead of freeing code that the callback
  still runs.
- Never call `SetLoggerFactory` from a logging provider. It throws
  `InvalidOperationException` there.
- `SetLoggerFactory` throws `ZerobusException` with `IsRetryable = false` when
  the loaded native library has another ABI version or the native set fails.
  An ABI mismatch, an existing global `tracing` subscriber, or a native library
  too old to export `zerobus_set_log_callback` cannot succeed on a later call
  in the same process. Other native set failures, for example a log thread
  that could not start, may succeed on a new call.

To stop routing, pass `null`:

```csharp
ZerobusSdk.SetLoggerFactory(null);
```

Exceptions from acknowledgment callbacks are reported through the process-wide
logger when configured and through `System.Diagnostics.Trace`.

## Stream statistics and metrics

Call `GetStats()` on ordinary and Arrow streams to inspect in-flight records,
the last acknowledged offset, reconnects and the last error. A snapshot leaves
recovery data intact.

On JSON, protobuf and Avro streams, `GetStats()` waits for a pending close.
After close completes, the final snapshot remains available until disposal.

Subscribe to the `Databricks.Zerobus` meter before opening streams. Enabling
collection includes future streams process-wide and excludes already-open
streams. The instruments have no table labels.

| Instrument | Meaning |
| --- | --- |
| `zerobus.records.sent`, `zerobus.bytes.sent` | Accepted records and payload bytes |
| `zerobus.records.acknowledged`, `zerobus.bytes.acknowledged` | Acknowledged records and bytes |
| `zerobus.records.in_flight` | Number of records awaiting acknowledgment |
| `zerobus.reconnects` | Successful automatic reconnects |
| `zerobus.errors` | Updates to the last error, potentially several per failure |

Automatic replay is excluded from the counters. Explicit recreation counts as a
new stream. Byte counts use encoded sizes for gRPC and estimated buffer sizes
for Arrow. Arrow credits records as they are acknowledged and bytes when the
whole batch is acknowledged.

## Build and test from source

From the `dotnet/` directory, use `make build`, `make test` and `make examples`.
When supplying your own native library, enable `avro` for Avro streams and
`pat-auth` for personal access tokens.
The [test layout and prerequisites](https://github.com/databricks/zerobus-sdk/blob/main/dotnet/CONTRIBUTING.md#testing)
cover both .NET targets, the gRPC and Flight mocks, and NuGet validation.

## Upgrade from 0.1

The positional OAuth and `*WithHeadersProvider` overloads of `CreateStream`,
`CreateJsonStream` and `CreateProtoStream`, including their async forms,
remain available in 1.0. They emit `ZEROBUS0001` and are scheduled for removal
in 2.0. Switch to the matching `StreamAuth` overload when recompiling.

| 0.1.0 call | 1.0 call |
| --- | --- |
| `CreateJsonStream(table, clientId, clientSecret)` | `CreateJsonStream(new TableProperties(table), StreamAuth.OAuth(clientId, clientSecret))` |
| `CreateJsonStreamWithHeadersProvider(table, provider)` | `CreateJsonStream(new TableProperties(table), StreamAuth.Headers(provider))` |

Apply the same replacements to `CreateStream` and `CreateProtoStream`. For
protobuf, pass `new TableProperties(table, descriptorProto)`. The untyped
`CreateStream` overload is deprecated too.
`StreamAuth.OAuth` throws `ArgumentNullException` for a null credential and
`ArgumentException` for an empty credential or one containing a NUL character.
If you pass `StreamAuth.OAuth(...)` directly to `Create*Async`, these exceptions
are thrown synchronously, before the stream factory returns a task. Put auth
construction and the awaited create inside the same `try` block to catch both
credential and stream creation errors.

If your application directly references `Microsoft.Extensions.Logging.Abstractions`
or `Microsoft.Extensions.DependencyInjection.Abstractions`, use at least 8.0.3 and
8.0.2 respectively. A lower direct version can cause NuGet downgrade error `NU1605`.

The untyped stream (`ZEROBUS0001`) and millisecond properties (`ZEROBUS0002`) are
deprecated and scheduled for removal in 2.0.0. Use typed stream factories.
For personal access tokens, pass `StreamAuth.PersonalAccessToken(token)`.

Replace properties ending in `Ms` with their `TimeSpan` counterparts, such as
`FlushTimeout = TimeSpan.FromMinutes(2)`. If you used `ulong.MaxValue` for a
timeout, assign `TimeSpan.MaxValue` directly. The old properties clamp values
that exceed this limit, while `TimeSpan.FromMilliseconds` throws on overflow.

Handle close errors explicitly and reject embedded zeros in text inputs.

Batch calls now return `long?` or `Task<long?>`. Recompile applications and
libraries that called the 0.1 batch methods. Replace `== -1` or `< 0` checks
with `is null`. Check the result before using `.Value` with `WaitForOffset`.
For changes to retry timing
and native builds, see the [upcoming release notes](https://github.com/databricks/zerobus-sdk/blob/main/dotnet/NEXT_CHANGELOG.md)
or the [changelog for published versions](https://github.com/databricks/zerobus-sdk/blob/main/dotnet/CHANGELOG.md).
