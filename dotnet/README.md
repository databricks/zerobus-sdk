# Databricks.Zerobus.Ingest.Sdk — .NET SDK

High-performance .NET SDK for streaming data ingestion into Databricks Delta tables using the Zerobus service. Built on the same Rust core as the Go SDK, exposed via P/Invoke (C FFI bindings).

## Requirements

- Use .NET 10 for new applications. The package includes a `net8.0` assembly
  for existing applications. Microsoft support for .NET 8 ended on November 10, 2026.
- Building from source: .NET 10 SDK and a Rust toolchain (1.88 or newer; the bundled FFI build includes the `avro` feature)

## Quick Start

In these snippets, `serverEndpoint` is your Zerobus server endpoint and `workspaceUrl` is your
workspace URL. See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the format on each cloud.

```csharp
using Databricks.Zerobus;

// 1. Create SDK instance.
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();

// 2. Configure stream options.
var options = StreamConfigurationOptions.Default with
{
    MaxInflightRequests = 50_000,
};

// 3. Create stream.
using var stream = sdk.CreateJsonStream(
    "catalog.schema.table",
    StreamAuth.OAuth(clientId, clientSecret),
    options);

// 4. Ingest records, then call Flush() once.
for (int id = 1; id <= 100; id++)
{
    stream.IngestRecord($$"""{"id": {{id}}, "message": "Hello"}""");
}
stream.Flush();
```

An empty batch throws `ArgumentException`. Skip it before calling `IngestRecords`
or `IngestRecordsAsync` when a producer can return an empty array.

### Acknowledgments and throughput

The .NET SDK does not expose the native `_nowait` operations because they
discard ingestion errors. Use the offset-returning methods to observe
submission failures and flush at a batch boundary to confirm delivery.

Ingestion is asynchronous. `IngestRecord()` and `IngestRecords()` return as soon as the
record or batch is queued; the SDK sends it and tracks its acknowledgment in the background.
Call `Flush()` to wait until everything queued so far is acknowledged—once after a bounded
run, or periodically for a long-running stream. Each ingest also returns an offset.
`WaitForOffset(offset)` waits for that offset and every earlier one to be acknowledged.
Use it for targeted waits, but avoid waiting after every record: doing so limits throughput
to one record per round-trip.

### Errors and durations

Use `ZerobusException.ErrorCode` to distinguish error categories, `GrpcCode` for
the optional numeric gRPC status, and `IsRetryable` to decide whether a retry
can succeed. Handle unknown categories without parsing messages. Settings such
as `FlushTimeout` now accept `TimeSpan?`. Specify non-negative whole milliseconds
or pass `null` for the native default.

### Ack callback (Beta)

To track acknowledgments without waiting, set `AckCallback` in the options to an
`IAckCallback`. The SDK calls `OnAck` once per ingest call that queued records, in offset
order. It calls `OnError` only when the stream fails: once for each pending record or batch,
with the error text. The stream is then closed, so send `GetUnackedRecords()` on a new stream.

Callbacks run on the SDK's background threads. One stream's callbacks run one at a time; a
callback shared by several streams can run concurrently. Keep them short and thread-safe, and
move longer work to your own task: a slow or blocking callback can delay `Flush()`, `Close()`
and other streams. Do not call stream or `ZerobusSdk` methods (such as `CreateStream` or
`RecreateStream`) from a callback; do recovery on your own task. A stream method called from
a callback while `Close()` runs stalls `Close()` until its callback wait ends. An exception
thrown by a callback is caught and logged with `Trace.TraceError`.

`Flush()` can return before the last `OnAck` has run. When `Close()` returns, all callbacks
have run, unless its wait for them took longer than `CallbackMaxWaitTime` (default 5 s;
`Timeout.InfiniteTimeSpan`: no limit). `Dispose()` does the same, so read the state the
callbacks update after it:

```csharp
var tracker = new AckTracker();   // implements IAckCallback
var options = StreamConfigurationOptions.Default with { AckCallback = tracker };
using (var stream = sdk.CreateJsonStream(tableName, StreamAuth.OAuth(clientId, clientSecret), options))
{
    foreach (var record in records)
    {
        stream.IngestRecord(record);
    }
    stream.Flush();
}
// Dispose at the end of the using block waited for pending callbacks.
Console.WriteLine($"last acknowledged offset: {tracker.LastAckedOffset}");
```

Call `Dispose()` on every stream that has a callback: the SDK holds the callback strongly, so a
callback that references its stream keeps it alive, and its finalizer never runs. After `Dispose()`
returns, a callback that was about to start may still start, but no other callback runs. After the
stream fails, `Close()` can return before pending callbacks run: they may still run until
`Dispose()`, and `Dispose()` drops the rest. So some `OnError` calls may not arrive; use the error
from `Flush()` and `GetUnackedRecords()` as the source of truth for which records failed. See
[`examples/JsonAckCallback/`](examples/JsonAckCallback/).

### Multiplexed streams (Beta)

A multiplexed stream opens several sub-streams to one table behind one handle, to raise
throughput when a single stream is the bottleneck. Create one with
`CreateJsonMultiplexedStream` or `CreateProtoMultiplexedStream`, with a `StreamAuth` and a
stream count from 1 to 64. The same authentication options apply as for ordinary JSON and protobuf streams.

```csharp
var counter = new AckCounter();   // implements IMultiplexedAckCallback
using var stream = sdk.CreateJsonMultiplexedStream(
    "catalog.schema.table",
    StreamAuth.OAuth(clientId, clientSecret),
    streamCount: 4,
    new MultiplexedStreamOptions { AckCallback = counter });
foreach (var batch in batches)
{
    stream.IngestRecords(batch);   // each batch goes to one sub-stream
}
stream.Flush();
stream.Close();
```

- Each ingest call goes to the next sub-stream, round-robin, and returns a message ID (`long`).
  Records from sync calls keep their order within a sub-stream, not across them. IDs can be
  negative; compare them for equality only. `IngestRecords` returns `null` for an empty batch.
  Prefer one `Flush()` over `WaitForMessageId()` per record.
- `MultiplexedStreamOptions.Options` applies to every sub-stream. `MaxInflightRequests` is a
  budget for the whole stream: each sub-stream gets `MaxInflightRequests / streamCount`, so it
  must be at least the stream count.
- Each `Flush()` or `FlushAsync()` uses one `FlushTimeout` to queue earlier async ingests and
  wait for acknowledgments on all sub-streams. If a sub-stream fails during that wait, the
  flush reports its error. A later flush or close gets a fresh timeout and can report a failure
  that arrived afterward.
- The ack callback is an `IMultiplexedAckCallback`, set on `MultiplexedStreamOptions.AckCallback`:
  it receives message IDs, and sub-streams call it concurrently on the SDK's shared runtime
  threads. An ordinary `StreamConfigurationOptions.AckCallback` is rejected with an
  `ArgumentException`. When `Close()` or `Dispose()` returns, all ack callbacks have run, unless
  the wait for them took longer than `CallbackMaxWaitTime` (default 5 s;
  `Timeout.InfiniteTimeSpan`: no limit); after the wait, queued callbacks are dropped and a
  running one can outlive the close. Call `Dispose()` on every multiplexed stream that has a
  callback: the SDK holds the callback strongly, so a callback that references its stream keeps
  it alive, and its finalizer never runs.
- A blocking multiplexed method or `Dispose()` called from a multiplexed ack callback throws a
  non-retryable `ZerobusException` at once, without closing the stream; a repeated `Dispose()`
  does nothing. A synchronous stream create or blocking multiplexed call from an ack callback
  or headers provider fails with a non-retryable error from the FFI unless the managed ack
  callback guard rejects it first. Do not call other blocking `ZerobusSdk` or stream methods
  from a callback.
- With `StreamAuth.Headers`, one provider serves every sub-stream and is called one at a time.
  With many sub-streams a slow `GetHeaders` makes late sub-streams time out and fails the create,
  so keep it fast (for example, return a cached token).
- Every method is thread-safe. A call made while or after `Dispose()` runs fails with
  `ObjectDisposedException`; async methods fault their task. `IsClosed()` is true then and does not
  throw. `Close()` keeps the native stream, so `GetUnackedRecords()` works after it, also after a
  failed close. `Dispose()` closes and frees the stream and logs close errors with
  `Trace.TraceError` and any configured logger. Use `Close()` to observe a close error. A repeated `Dispose()` waits for the
  first one. `DisposeAsync()` also logs close errors and frees the stream.
- Every method also has an async form (`IsClosedAsync`, `IngestRecordAsync`,
  `IngestRecordsAsync`, `WaitForMessageIdAsync`, `FlushAsync`, `CloseAsync`,
  `GetUnackedRecordsAsync`, `DisposeAsync`), and the creates have `CreateJsonMultiplexedStreamAsync`
  and `CreateProtoMultiplexedStreamAsync`. Invalid arguments fault the returned task. All async
  methods except `DisposeAsync()` take an optional `CancellationToken` as the last argument. An
  already-canceled token prevents the native call. Once submitted, create, ingest and close report
  their actual outcome. For other methods, later cancellation stops waiting while the native
  operation finishes.
  `ZerobusSdk.DisposeAsync()` waits for pending creates. Stream `Dispose()` and `DisposeAsync()`
  wait for pending async calls; with a pending `FlushAsync` they can wait about twice the flush
  timeout (that flush, then the close's own). From an SDK callback, use async stream create and
  multiplexed methods without waiting on their tasks. Do not call `Dispose()` or `DisposeAsync()`
  there; the managed guard rejects them from a multiplexed ack callback unless already disposed.
  The task of an async call can still complete after `Close()` returns.
- Async ingests have no back-pressure, so limit how many are outstanding; one that waits for
  capacity longer than 30 seconds fails. They can be queued in a different order than the
  calls, an ack can arrive before the task completes, and a failed async ingest is not returned
  by `GetUnackedRecords()`, so keep each record until its task succeeds. The record is copied
  before the call returns.
- If a sub-stream fails, the stream stops accepting records once a call observes the failure
  (`IsClosed()`). `GetUnackedRecords()` closes the stream if it is still open and returns what
  was not acknowledged; send it on a new stream, plus any batch whose ingest call failed. Every
  call returns the same records, so send them once.

See [`examples/JsonMultiplexed/`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonMultiplexed).

## Observability

Call `stream.GetStats()` to read the local state of a JSON, protobuf, Avro, or
Arrow stream. The call returns immediately and leaves errors and queued records
intact. `LastAcknowledgedOffset` is null until the first full batch is acknowledged.
`LastError` is a `ZerobusException` retained across successful reconnects. Check
`LastErrorTimestamp` and `LastErrorRetryDelay` for its UTC time and any retry
delay the server suggested. A snapshot can span concurrent updates.

```csharp
var stats = stream.GetStats();
Console.WriteLine($"{stats.RecordsInFlight} records pending, {stats.Reconnects} reconnects");
if (stats.LastError is { } error)
    Console.WriteLine($"{stats.LastErrorTimestamp:u} {error.ErrorCode}");
```

### Application logging

Pass your application's `Microsoft.Extensions.Logging.ILoggerFactory` to the builder.
The SDK uses the `Databricks.Zerobus` category and preserves the Rust target in
the structured `Target` field.

```csharp
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .LoggerFactory(loggerFactory)
    .Build();
```

The native logger is process-wide. It also receives logs from SDK instances
created without a factory. Use the same factory for all active registrations.
Registering a different one throws `InvalidOperationException`. The first
registration sets the minimum native log level from the factory's filter.
Keep the factory alive until all registered SDKs are disposed. The SDK leaves
factory disposal to you and restores stderr after the last registration ends.

A background reader delivers events. A slow provider can cause events to be
dropped when the 1,024-entry queue fills. Disposal does not wait for the logger.
Avoid writing logs back into the same ingestion stream.

### Metrics

Subscribe to the `Databricks.Zerobus` meter with a `System.Diagnostics.Metrics`
listener or OpenTelemetry before creating streams. Once enabled for a stream,
collection stays active for subsequent streams in the process. Already-open
streams are excluded. All instruments are process-wide and have no table labels.

| Instrument | Meaning |
| --- | --- |
| `zerobus.records.sent` | Records accepted for sending |
| `zerobus.bytes.sent` | Payload bytes accepted for sending |
| `zerobus.records.acknowledged` | Acknowledged records |
| `zerobus.bytes.acknowledged` | Acknowledged payload bytes |
| `zerobus.records.in_flight` | Gauge of records awaiting acknowledgement |
| `zerobus.reconnects` | Successful automatic reconnects |
| `zerobus.errors` | Updates to streams' last errors, which can include multiple reports of one failure |

Counters exclude automatic replays. Explicit stream recreation counts as a new
stream. Byte counts use encoded record sizes for gRPC and estimated buffer sizes
for Arrow. A partial Arrow acknowledgement credits individual records. Bytes
are credited when the full batch is acknowledged.

## Authentication

Create one reusable `StreamAuth` with `StreamAuth.OAuth(clientId, clientSecret)`
or `StreamAuth.Headers(provider)` and pass it to a JSON, protobuf, Avro, or
untyped create method. OAuth uses the SDK's workspace URL. A headers provider can be
called on SDK threads and must be thread-safe. For example:

```csharp
var auth = StreamAuth.Headers(new MyHeadersProvider());
using var stream = sdk.CreateJsonStream("catalog.schema.table", auth);
foreach (var record in records)
    stream.IngestRecord(record);
stream.Flush();
```

Use `StreamAuth.HeadersAsync(provider)` for an `IAsyncHeadersProvider`.
Header and token suppliers may run concurrently across streams. Bound their
latency and avoid calling the stream from a callback. Throw a retryable
`ZerobusException` for transient failures. Keep credentials out of exceptions.

### Federated authentication

To exchange an identity provider token for a Databricks token, configure the
workspace URL on the builder. In [JsonSingle](examples/JsonSingle/Program.cs),
set `DATABRICKS_OIDC_TOKEN_FILEPATH` to a file your provider refreshes.
Pass the service principal ID for workload identity federation or omit the ID
for account-level federation.

```csharp
var auth = StreamAuth.FederatedAsync(
    async ct => (await File.ReadAllTextAsync(tokenFile, ct)).Trim(), clientId);
await using var stream = await sdk.CreateJsonStreamAsync(tableName, auth);
foreach (var record in records)
    await stream.IngestRecordAsync(record);
await stream.FlushAsync();
```

Use `StreamAuth.Federated` for a synchronous token supplier. The optional
cancellation token passed to `FederatedAsync` or `HeadersAsync` applies for
the authentication value's lifetime, including refreshes on every stream
using it. Use a separate authentication value for each account identity.
Workload identity federation caches by client ID.

The SDK caches exchanged OAuth and federation tokens by table and identity.
`TokenCacheEnabled(false)` disables caching. `TokenRefreshBuffer(TimeSpan)`
sets the refresh window before expiration. It defaults to five minutes.
Use a non-negative whole number of milliseconds.

`StreamAuth.PersonalAccessToken(token)` requires the native `pat-auth` feature,
server-side enablement and a token with the `zerobus` scope (Private Preview).
Arrow Flight does not support personal access tokens.

The separate credential and `WithHeadersProvider` overloads are deprecated and
will be removed in 2.0.0. Use the corresponding method with a `StreamAuth` value.
Each create method also has an `Async` variant.

### Cancellation and ownership

Use the typed `StreamAuth` factories and pass `cancellationToken` to asynchronous
methods. Creates, ingests, recreation and close check cancellation before they
start. Once submitted, these operations return their actual result so the
caller knows which records were queued and who owns each stream. Canceling a
flush, offset wait, or diagnostic read stops the managed wait. The native work
continues. A canceled wait does not imply that records need to be resent.

Await each async call to observe errors, including validation failures. Use
`await using` to dispose streams and the SDK. SDK disposal waits for active
creates and leaves existing streams usable.

## TLS and binary metadata

TLS uses the operating system's trusted roots by default. Add a private CA
with `TlsCaCertificateFile(path)` or `TlsCaCertificatePem(pem)`.
For mutual TLS, use `TlsClientIdentityFiles(chainPath, keyPath)` or
`TlsClientIdentityPem(chain, key)`. The core rechecks files on reconnect.
Use `TlsDomainName(name)` for a server name override and `WithoutNativeRoots()`
to trust only explicit CAs. These gRPC settings are incompatible with `DisableTls()`.
The [JSON example](examples/JsonSingle) accepts an optional `ZEROBUS_CA_FILE`.

Use `GetBinaryHeaders()` or `GetBinaryHeadersAsync` to return raw bytes under
lowercase keys ending in `-bin`. Existing providers can still return standard
base64 text from `GetHeaders()` for these keys. Supply each key only once.
Header names and text values cannot contain NUL characters. Raw binary
values can contain zero bytes.

## Arrow Flight ingestion

Arrow Flight streams accept Apache Arrow `RecordBatch` values. The schema
must match the target table and each batch. The default is Zstandard IPC
compression. Batch ingestion queues work. Call
`Flush()` after a loop to wait for acknowledgments. The `Async` variants use the
native async interface.

```csharp
using Apache.Arrow;
using Apache.Arrow.Types;
using Databricks.Zerobus;

var schema = new Schema.Builder()
    .Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false)).Build();
using var stream = sdk.CreateArrowStream(
    "catalog.schema.table", schema, auth);
for (int i = 0; i < 10; i++)
{
    using var batch = new RecordBatch(schema, [new Int64Array.Builder().Append(i).Build()], 1);
    stream.IngestBatch(batch);
}
stream.Flush();
```

`Close()` flushes and closes the stream but leaves it available for
`GetUnackedBatches()` on a failed or closed stream. Dispose every returned
`RecordBatch` and dispose the stream when finished. Disposal logs close errors.
Call `Close()` explicitly to observe them.

The `ArrowExtensions` methods accept Apache.Arrow 23.0.0 schemas and batches.
`IngestBatch` transfers Arrow-owned column buffers through the C Data interface
for supported layouts. It falls back to IPC for custom memory or unsupported
layouts. You can dispose a submitted batch immediately. Keep the underlying
buffers immutable until acknowledgment. If you already have IPC bytes, pass
a schema-only stream to `CreateArrowStream`, use `IngestIpcBatch` with one
complete batch per stream, and read snapshots with `GetUnackedIpcBatches`.

Use `ArrowStreamConfigurationOptions` to configure compression, recovery,
in-flight limits and timeouts. Durations are nonnegative `TimeSpan` values
in whole milliseconds. Cancellation stops a read or wait. Create, recreate,
ingest and close honor cancellation before submission and then report the
native result. See [ArrowBatch](examples/ArrowBatch) for a runnable example.

### Recovering an Arrow stream

After a stream fails and closes, `RecreateArrowStream` opens a replacement and
replays its unacknowledged batches. It does not consume the old stream. Dispose
the old stream after recreating it, then flush the replacement. If an ingest
fails before the loop finishes, handle that batch and any remaining input
separately. Replay covers only batches the stream accepted.

```csharp
foreach (var batch in batches)
    stream.IngestBatch(batch);

try
{
    stream.Flush();
}
catch (ZerobusException) when (stream.IsClosed())
{
    using var replacement = sdk.RecreateArrowStream(stream);
    stream.Dispose();
    replacement.Flush();
}
```

Recreation shares retained buffers with the old stream until each sharing
stream releases them. For native C Data owners, release callbacks are guaranteed
to have run only after the last sharing stream is freed, regardless of disposal
order. `RecreateArrowStreamAsync` provides the same behavior asynchronously.

## Installation

### NuGet

```bash
dotnet add package Databricks.Zerobus.Ingest.Sdk
```

### From Source

```bash
cd dotnet
dotnet build
```

The build automatically invokes `build_native.sh` to compile the Rust FFI shared library and place it in the correct `runtimes/<RID>/native/` directory. You need `cargo` on your `PATH` (or in `~/.cargo/bin/`).

To skip the automatic native build (e.g. when the library is pre-built):

```bash
dotnet build -p:SkipNativeBuild=true
```

To use PAT authentication with a pre-built library, build it with the FFI's
`pat-auth` feature; see [Native Library Setup](#native-library-setup).

## API Reference

### `ZerobusSdk`

The main entry point. Manages the connection to Zerobus and Unity Catalog.

```csharp
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();
```

`ConnectionPerStream` applies to JSON/protobuf streams.

HTTP/2 multiplexes logical streams over one TCP connection. On high-throughput
workloads over the public internet, packet loss and TCP retransmissions can
cause head-of-line blocking across every stream on that connection, reducing
aggregate throughput. Dedicated connections isolate that loss. For many
smaller, low-throughput streams, call `ConnectionPerStream(false)`; shared
multiplexing is recommended there to reduce connection overhead.

String settings reject embedded NUL characters with an `ArgumentException`.

#### HTTP proxies

Set proxy variables before starting the application. For gRPC connections the
native SDK uses the first nonempty value in the order `grpc_proxy`,
`https_proxy`, `http_proxy`. For each name, it checks lowercase before
uppercase (for example, `grpc_proxy` before `GRPC_PROXY`). A proxy can have
an `http://` or `https://` URL. The SDK uses HTTP CONNECT and negotiates
TLS with the Zerobus endpoint inside the tunnel.

To bypass the proxy, set `no_grpc_proxy` or `no_proxy` in that order, with
the same case rules. Use a comma-separated list of hostnames (including
subdomains) or `*` for all hosts.

```bash
export grpc_proxy=http://proxy.example.com:8080
export no_grpc_proxy=localhost,127.0.0.1,.internal.example.com
```

#### User agent

Every Zerobus request carries `zerobus-sdk-dotnet/<version>` in its `user-agent`
header. To append an application identifier for server-side attribution, call
`ApplicationName`:

```csharp
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .ApplicationName("my-app/1.0")
    .Build();
```

The wire value starts with `zerobus-sdk-dotnet/<version> my-app/1.0`. By convention,
application names use `<product>/<version>`. `SdkIdentifier` replaces the
`zerobus-sdk-dotnet/<version>` part; it is meant for SDKs that wrap this one. An
empty or whitespace-only `SdkIdentifier` keeps the default.

#### `CreateJsonStream`

Creates a JSON-only stream with the selected authentication.

```csharp
using var stream = sdk.CreateJsonStream(
    "catalog.schema.table",
    StreamAuth.OAuth(clientId, clientSecret),
    options);  // optional, defaults if null
```

#### `CreateProtoStream`

Creates a protobuf-only stream with a `byte[]` or `ReadOnlyMemory<byte>` descriptor.

```csharp
using var stream = sdk.CreateProtoStream(
    "catalog.schema.table",
    descriptorProto,
    StreamAuth.OAuth(clientId, clientSecret),
    options);  // optional, defaults if null
```

#### Protobuf from Unity Catalog

Use [`ProtoSchema`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/ProtoDynamic)
to ingest JSON objects as protobuf without generating C# classes. Fetch the
schema once when opening a stream. The example assumes an `id BIGINT` column.

```csharp
using var schema = await ProtoSchema.FetchAsync(workspaceUrl, tableName, clientId, clientSecret);
await using var stream = await sdk.CreateProtoStreamAsync(
    tableName, schema.DescriptorProto, StreamAuth.OAuth(clientId, clientSecret));

for (int id = 1; id <= 5; id++)
    stream.IngestRecord(schema.EncodeJson($$"""{"id":{{id}}}"""));
await stream.FlushAsync();
await stream.CloseAsync();
```

`FetchAsync` requests a separate OAuth token for reading the table metadata.
The service principal needs `USE CATALOG`, `USE SCHEMA` and `SELECT` in addition
to ingestion permissions. Each of the two HTTP requests has a 30-second
timeout and runs once. Cancellation stops waiting and discards any late result.
If you already have the Unity Catalog Get Table JSON response, use
`ProtoSchema.FromUnityCatalogJson(tableJson)` to build the schema offline.

`EncodeJson` ignores unknown properties and rejects missing required scalar or
struct fields. An omitted array or map encodes as empty. Use integer days since
the Unix epoch for dates and microseconds for timestamps. Encode binary as
base64, decimals and large integers as strings, and VARIANT as a string
containing JSON. Fetch a fresh schema and open a new stream after a schema change.

#### `CreateStream`

Creates the untyped stream with the selected authentication.
Deprecated in 1.0. Prefer the type-safe factories for new code.
The SDK now validates the `RecordType`/`DescriptorProto` combination before calling Rust.

```csharp
using var stream = sdk.CreateStream(
    new TableProperties("catalog.schema.table"),
    StreamAuth.OAuth(clientId, clientSecret),
    options);  // optional, defaults if null
```

#### Personal access token (Private Preview)

> **Private Preview.** PAT authentication for Zerobus requires server-side enablement.

Pass `StreamAuth.PersonalAccessToken(token)` to authenticate with a Databricks personal access
token (PAT). Create the PAT with the `zerobus` API scope in the workspace that the Zerobus
endpoint belongs to. The SDK sends it as a bearer token when it creates or recovers a
stream. It does not exchange or refresh the token. Once the token expires or is revoked,
creating or recovering a stream fails with a non-retryable `ZerobusException`
(`IsRetryable` is `false`); create a new stream with a new token, and see
[Replaying records after the token is rotated](#replaying-records-after-the-token-is-rotated)
to keep the records the failed stream had not acknowledged. A `null` token throws
`ArgumentNullException`, and an empty token throws a non-retryable `ZerobusException`.

PAT authentication does not use the workspace URL, so `UnityCatalogUrl` can be omitted.
See [`examples/JsonPat`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonPat) for a runnable version.

```csharp
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .Build();

using var stream = sdk.CreateJsonStream("catalog.schema.table", StreamAuth.PersonalAccessToken(token));

for (int id = 1; id <= 100; id++)
{
    stream.IngestRecord($$"""{"id": {{id}}, "message": "Hello"}""");
}
stream.Flush();
```

Each factory also has an `Async` variant.

The separate `*WithPersonalAccessToken` factories are deprecated and will be
removed in 2.0.0. Pass a `StreamAuth` to the corresponding typed factory.

#### Replaying records after the token is rotated

A failed stream keeps the records it has not yet acknowledged. `RecreateStream` reuses the
original token, so to continue with a new PAT, read those records from the failed stream and
replay them on a new stream. Here `failed` is the JSON stream that failed with the old token,
and `tableName` and `options` are the values used to create it.

```csharp
string[] pending = failed.GetUnackedRecords();
using var next = sdk.CreateJsonStream(tableName, StreamAuth.PersonalAccessToken(newToken), options);
foreach (var record in pending)
{
    next.IngestRecord(record);
}
next.Flush();
failed.Dispose();
```

Replay one record at a time. A single `IngestRecords` call is rejected as a whole, and queues
nothing, when the batch is over the stream's payload limit (just under 10 MiB), and a backlog
can be larger than that. Each record already fit within the limit when it was first ingested.

`GetUnackedRecords()` must be called after the failure and before `failed` is disposed. For a
protobuf stream it returns `ReadOnlyMemory<byte>[]`, and `IngestRecord` takes each record's
`Span` as it is. Create the replacement with `CreateProtoStreamWithPersonalAccessToken`, which
also needs the descriptor:

```csharp
ReadOnlyMemory<byte>[] pending = failed.GetUnackedRecords();
using var next = sdk.CreateProtoStream(tableName, descriptorProto, StreamAuth.PersonalAccessToken(newToken), options);
foreach (var record in pending)
{
    next.IngestRecord(record.Span);
}
next.Flush();
failed.Dispose();
```

Records that reached the server before the failure can be written twice by the replay.

#### Avro streams (Beta)

**Beta:** Avro uses pre-encoded binary datums and supports ephemeral streams only.
Set the Avro writer schema as JSON on `TableProperties.AvroSchema`, then pass
OAuth or headers-provider authentication through `StreamAuth`:

```csharp
var schemaJson = """{"type":"record","name":"event","fields":[{"name":"id","type":"long"}]}""";
var properties = new TableProperties("catalog.schema.table") { AvroSchema = schemaJson };
using var stream = sdk.CreateAvroStream(properties, StreamAuth.OAuth(clientId, clientSecret));
byte[][] datums = [[0x02], [0x04]]; // IDs 1 and 2, encoded as Avro longs.
foreach (byte[] datum in datums)
    stream.IngestRecord(datum);
stream.Flush();
```

Encode each datum against the writer schema yourself; the SDK has no encoder and
sends malformed datums to the server. For a runnable batch example, see
[`examples/AvroBatch`](examples/AvroBatch). The schema is validated before any
connection opens. `IngestRecord`, `IngestRecords`, `GetUnackedRecords`, and
`CreateAvroStream` each have async variants; `RecreateStream` retains the schema.
Passing `RecordType.Avro` to a generic create fails with a non-retryable error
naming the Avro factory. The native library must include the `avro` feature; the
SDK build and NuGet package enable it by default.

#### `RecreateStream`

Recreates a stream for recovery after the original stream has failed or closed.

Important: `RecreateStream(stream)` transfers ownership from `stream` to the returned
stream. The input `stream` is disposed during recreation and must not be used afterward.
A later `Dispose()` on the original wrapper (for example at the end of a `using` scope)
is a no-op.

With an ack callback, the new stream uses the same callback. Its offsets restart, so
replayed records are acked again with new offsets. Pending `OnError` calls of the old
stream may be lost or arrive late, mixed with the new stream's acks.

#### `GetToken`

Static. Mints a table-scoped OAuth token and its expiry. See
[OAuth tokens for other clients](#oauth-tokens-for-other-clients).

### `JsonZerobusStream` and `ProtoZerobusStream`

Typed stream wrappers expose only the matching ingest overloads while preserving the
same lifecycle APIs (`Flush`, `WaitForOffset`, `Close`, `Dispose`, `GetUnackedRecords`).

#### `JsonZerobusStream.IngestRecord`

```csharp
for (int id = 1; id <= 100; id++)
{
    stream.IngestRecord($$"""{"id": {{id}}, "field": "value"}""");
}
stream.Flush();
```

#### `ProtoZerobusStream.IngestRecord`

```csharp
for (int id = 1; id <= 100; id++)
{
    byte[] protoBytes = myMessage.ToByteArray();
    stream.IngestRecord(protoBytes);
}
stream.Flush();
```

### `AvroZerobusStream` (Beta)

Accepts pre-encoded Avro binary datums only; see
[Avro streams (Beta)](#avro-streams-beta) for how to create one.

```csharp
for (int id = 1; id <= 100; id++)
{
    byte[] datum = EncodeSensorSample(id, "Hello");  // your Avro encoding
    stream.IngestRecord(datum);
}
stream.Flush();
```

### `ZerobusStream`

Deprecated in 1.0. Migrate to `JsonZerobusStream` or `ProtoZerobusStream` before 2.0.

#### `IngestRecord`

Ingests a single record and returns its assigned offset. The record is queued for background
sending and acknowledgment. With this untyped API, JSON streams must set
`RecordType.Json` and use the string overloads; protobuf streams must provide
`DescriptorProto` and use the byte-oriented overloads.

```csharp
var jsonOptions = options with { RecordType = RecordType.Json };
using var jsonStream = sdk.CreateStream(
    new TableProperties("catalog.schema.json_table"),
    StreamAuth.OAuth(clientId, clientSecret),
    jsonOptions);

for (int id = 1; id <= 100_000; id++)
{
    jsonStream.IngestRecord($$"""{"id": {{id}}, "field": "value"}""");

    // Flush periodically to bound memory on long-running streams.
    if (id % 10_000 == 0)
        jsonStream.Flush();
}
jsonStream.Flush();
```

The protobuf stream works the same way, using the byte-oriented overloads:

```csharp
var protoOptions = options with { RecordType = RecordType.Proto };
using var protoStream = sdk.CreateStream(
    new TableProperties("catalog.schema.proto_table", descriptorProto),
    StreamAuth.OAuth(clientId, clientSecret),
    protoOptions);

for (int id = 1; id <= 100; id++)
{
    protoStream.IngestRecord(myMessage.ToByteArray());
}
protoStream.Flush();
```

#### `IngestRecords`

Ingests multiple records as one batch and returns its assigned offset. The batch succeeds
or fails as a unit. Prefer this API in hot paths to amortize the per-call P/Invoke overhead.

```csharp
string[] records = [
    """{"device": "sensor-001", "temp": 20}""",
    """{"device": "sensor-002", "temp": 21}""",
];

stream.IngestRecords(records);
stream.Flush();
```

#### `WaitForOffset` (sync)

Waits for the server to acknowledge all records through the specified offset.
Acknowledgments are ordered, so waiting for the last offset also confirms every earlier
record. Use this for targeted waits; for a bulk run, `Flush()` is simpler. Avoid waiting
after every record, which limits throughput to one record per round-trip.

```csharp
long offset = stream.IngestRecord("""{"type": "control"}""");
stream.WaitForOffset(offset);
```

#### `Flush` (sync)

Waits for all records queued before the call to be acknowledged. Records queued while the
flush is in progress are not included.

```csharp
stream.Flush();
```

#### `GetUnackedRecords`

Retrieves unacknowledged records after stream failure (call after close/failure only). A flush timeout can leave the stream active, in which case `GetUnackedRecords()` throws until the stream closes.

```csharp
try
{
    stream.Flush();
}
catch (ZerobusException)
{
    // A flush timeout can leave the stream active. GetUnackedRecords
    // requires a closed or failed stream.
    try
    {
        var unacked = stream.GetUnackedRecords();
        Console.WriteLine($"Failed to acknowledge {unacked.Length} records");
    }
    catch (ZerobusException retrieval)
    {
        Console.WriteLine($"Could not inspect unacked records (stream may still be active): {retrieval.Message}");
    }
}
```

#### `Close` / `Dispose` / `DisposeAsync`

`Close()` gracefully closes the stream (flushes first) but keeps the stream
readable for recovery (`GetUnackedRecords`, `RecreateStream`).
If you call `RecreateStream(stream)`, the original stream object is disposed and
no longer usable.
Closing stops new ingests immediately. Operations already in progress finish before
the native close begins. Concurrent callers of `Close()` and `CloseAsync()` share
the result, including a flush error if the stream failed with records pending.

In 1.0, `Dispose()` and `DisposeAsync()` log close failures and free native
resources. They preserve exceptions from inside a `using` block. If your application
needs to detect failure or recover records, call `Close()` or `CloseAsync()`
explicitly before leaving the block.
`using` calls `Dispose()` automatically.

```csharp
stream.Close();
// or let `using` / `await using` handle cleanup
```

### `IHeadersProvider`

Interface for custom authentication.

```csharp
public class CustomHeadersProvider : IHeadersProvider
{
    public IDictionary<string, string> GetHeaders()
    {
        return new Dictionary<string, string>
        {
            ["authorization"] = "Bearer " + GetToken(),
            ["x-databricks-zerobus-table-name"] = "catalog.schema.table",
        };
    }
}
```

An exception from `GetHeaders()` is permanent by default and fails the stream.
To report a temporary failure, throw `ZerobusException` with
`isRetryable: true`. The SDK retries it when `Recovery` is enabled and retry
attempts remain (`RecoveryRetries`). When recovery is off or retries are spent,
`RawMessage` is `Token fetch failed: Headers provider error: <msg>`
(retryable), not `Invalid argument: Headers provider error: <msg>.`.

### `IAckCallback`

Receives acknowledgments in the background (Beta). See [Ack callback](#ack-callback-beta).

```csharp
public interface IAckCallback
{
    void OnAck(long offset);
    void OnError(long offset, string errorMessage);
}
```

### `StreamConfigurationOptions`

Use C# record `with` expressions to customise:

```csharp
var options = StreamConfigurationOptions.Default with
{
    MaxInflightRequests = 50_000,
    RecoveryRetries = 10,
};
```

| Property                    | Default   | Description                  |
| --------------------------- | --------- | ---------------------------- |
| `MaxInflightRequests`       | 1,000,000 | Pending requests, from 1 to 2,147,483,647 |
| `Recovery`                  | `true`    | Auto-recovery on failures    |
| `RecoveryTimeout`         | 15 s    | Timeout per recovery attempt |
| `RecoveryBackoff`         | 2 s     | Base delay between retry attempts, plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s |
| `RecoveryRetries`           | 4         | Max recovery attempts        |
| `ServerLackOfAckTimeout`  | 60 s    | Server ack timeout           |
| `FlushTimeout`            | 5 min   | Flush timeout (5 min)        |
| `RecordType`                | `Proto`   | Proto / Json / Avro / Unspecified |
| `StreamPausedMaxWaitTime` | `null`    | Graceful close wait time     |
| `AckCallback`               | `null`    | Ack/error callback (Beta); see [Ack callback](#ack-callback-beta) |
| `CallbackMaxWaitTime`       | `null`    | Close wait for pending callbacks (`null` = 5,000 ms, `Timeout.InfiniteTimeSpan` = no limit) (Beta) |

Typed factories set `RecordType` automatically. You only need to set it manually when using
the untyped `CreateStream`, `CreateStreamWithHeadersProvider`, or
`CreateStreamWithPersonalAccessToken` APIs.

### Error Handling

Errors throw `ZerobusException` with an `IsRetryable` property:

```csharp
try
{
    long offset = stream.IngestRecord(data);
}
catch (ZerobusException ex) when (ex.IsRetryable)
{
    // Transient error. The SDK recovers while Recovery is enabled and has
    // retries left; once they run out (or Recovery is off), every ingest
    // returns the same cause. Call sdk.RecreateStream(stream), which re-queues
    // the unacknowledged records, and retry this record on the new stream.
    Console.WriteLine($"Retryable error: {ex.RawMessage}");
}
catch (ZerobusException ex)
{
    // Fatal error — manual intervention needed.
    Console.WriteLine($"Fatal error: {ex.RawMessage}");
}
```

## OAuth tokens for other clients

`ZerobusSdk.GetToken` mints the same table-scoped OAuth token the SDK uses for its
streams and returns an `OAuthToken` with `AccessToken` and `ExpiresAt` (`null` if the
server reported no lifetime). Use it to authenticate clients of Zerobus' other
[API protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols), such
as REST, OpenTelemetry, MQTT, or Kafka. It doesn't cache: every call mints a new token, so
call it from the client's refresh hook. It blocks for at most 30 seconds and throws
`ZerobusException` on failure.

For example, a [Confluent.Kafka](https://www.nuget.org/packages/Confluent.Kafka) producer
writing to Zerobus' [Kafka-compatible endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-kafka)
can authenticate with SASL/OAUTHBEARER:

```csharp
// config sets SecurityProtocol.SaslSsl and SaslMechanism.OAuthBearer.
using var producer = new ProducerBuilder<Null, string>(config)
    .SetOAuthBearerTokenRefreshHandler((client, _) =>
    {
        try
        {
            var token = ZerobusSdk.GetToken(workspaceUrl, tableName, clientId, clientSecret, workspaceId);
            client.OAuthBearerSetToken(token.AccessToken, token.ExpiresAt!.Value.ToUnixTimeMilliseconds(), clientId);
        }
        catch (Exception ex)
        {
            client.OAuthBearerSetTokenFailure(ex.Message);
        }
    })
    .Build();
```

See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the workspace URL and workspace ID, and the Zerobus Kafka documentation linked above for the
rest of the producer setup.

## Best Practices

1. Reuse one `ZerobusSdk` instance across multiple streams.
2. Use `using` / `await using`, or call `Close()` explicitly, so pending records are flushed.
3. Follow the [acknowledgment and throughput](#acknowledgments-and-throughput) guidance.
4. Prefer `IngestRecords()` in high-throughput paths to reduce P/Invoke overhead.
5. Tune `MaxInflightRequests` for your memory and throughput requirements.
6. Keep recovery enabled in production.
7. Log and alert on non-retryable errors.

## Native Library Setup

The native `zerobus_ffi` shared library is built automatically when you run `dotnet build`. The MSBuild target invokes `build_native.sh`, which:

1. Detects your OS and architecture
2. Runs `cargo build --release --features pat-auth,avro` in the `zerobus-ffi` crate
3. Copies the shared library (`.dylib` / `.so` / `.dll`) to `src/Zerobus/runtimes/<RID>/native/`
4. Uses Cargo's incremental build to avoid recompiling unchanged dependencies

The FFI's `pat-auth` feature exports the personal access token entry points that the
`*WithPersonalAccessToken` methods call. The SDK's build and its NuGet package always
include it. If you supply your own `libzerobus_ffi` (for example with
`-p:SkipNativeBuild=true`), build it with
`cargo build -p zerobus-ffi --release --features pat-auth,avro`; otherwise the PAT methods
throw a non-retryable `ZerobusException` that names the required feature. OAuth and
custom-headers stream factories do not require `pat-auth`.

### Trimming and Native AOT

The SDK uses source-generated UTF-8 interop and supports trimming. CI publishes
and runs a .NET 10 Native AOT consumer on Linux x64. Deploy the native
`zerobus_ffi` shared library with the executable, as emitted by `dotnet publish`.

### Manual Build

You can also run the script directly:

```bash
cd dotnet
./build_native.sh           # Build for current platform
./build_native.sh --force   # Compatibility alias for a normal build
```

### Runtime Directories

The native library is placed in the standard .NET runtime identifier layout:

| Platform               | RID                 | Path                                                | NuGet 1.0.0 payload |
| ---------------------- | ------------------- | --------------------------------------------------- | --------------------------- |
| Linux x64 (glibc)      | `linux-x64`         | `runtimes/linux-x64/native/libzerobus_ffi.so`       | Included                    |
| Linux arm64 (glibc)    | `linux-arm64`       | `runtimes/linux-arm64/native/libzerobus_ffi.so`     | Included                    |
| Linux x64 (musl/Alpine) | `linux-musl-x64`    | `runtimes/linux-musl-x64/native/libzerobus_ffi.so`  | Included                    |
| Linux arm64 (musl)      | `linux-musl-arm64`  | `runtimes/linux-musl-arm64/native/libzerobus_ffi.so` | Included                    |
| Windows x64            | `win-x64`           | `runtimes/win-x64/native/zerobus_ffi.dll`           | Included                    |
| macOS x64              | `osx-x64`           | `runtimes/osx-x64/native/libzerobus_ffi.dylib`      | Included                    |
| macOS arm64            | `osx-arm64`         | `runtimes/osx-arm64/native/libzerobus_ffi.dylib`    | Included                    |

Windows ARM64 (`win-arm64`) is unsupported. The Windows package targets
x64 and uses the MSVC toolchain.

## Testing

### Unit Tests

Unit tests load the native library and run without a live service.

```bash
dotnet test tests/Zerobus.Tests
```

### Integration Tests

The test project generates gRPC server stubs from the shared
[`rust/sdk/zerobus_service.proto`](../rust/sdk/zerobus_service.proto) schema.

Integration tests spin up a mock gRPC server (per test) and exercise the full SDK through the native FFI layer. They require the Rust toolchain to build the native library:

```bash
dotnet test tests/Zerobus.IntegrationTests
```

The integration tests cover:

| Test                                                | Scenario                                   |
| --------------------------------------------------- | ------------------------------------------ |
| `SuccessfulStreamCreation`                          | Stream creation succeeds                   |
| `TimeoutedStreamCreation`                           | Timeout when server responds slowly        |
| `NonRetriableErrorDuringStreamCreation`             | Non-retriable error (e.g. Unauthenticated) |
| `RetriableErrorWithoutRecoveryDuringStreamCreation` | Retriable error with recovery disabled     |
| `GracefulClose`                                     | Ingest record then close gracefully        |
| `IdempotentClose`                                   | Multiple `Close()` calls succeed           |
| `IngestAfterClose`                                  | Ingest after close throws                  |
| `IngestSingleRecord`                                | Single record ingest and ack               |
| `IngestMultipleRecords`                             | Multiple sequential records with ack       |
| `IngestBatchRecords`                                | Batch ingest of 5 records                  |
| `IngestRecordsAfterClose`                           | Batch ingest after close throws            |

The suite also covers the Avro format (Beta): single/batch sync and async ingest,
bad-schema rejection, wrong-format rejection, unacked-record recovery, and stream
recreation, plus missing-feature checks for native libraries built without
`avro`.

Each test gets its own mock gRPC server on a unique port, so all tests run in parallel.

### Running All Tests

```bash
dotnet test
```

## Project Structure

```
dotnet/
├── Zerobus.slnx                              # Solution file
├── Directory.Build.props                      # Shared build settings
├── Directory.Packages.props                   # Central NuGet version pins
├── build_native.sh                            # Rust FFI build script
├── README.md
├── src/
│   └── Zerobus/                               # Main SDK library
│       ├── Zerobus.csproj
│       ├── ZerobusSdk.cs                      # SDK entry point (IDisposable)
│       ├── ZerobusStream.cs                   # Stream for record ingestion (IDisposable)
│       ├── AvroZerobusStream.cs               # Typed Avro stream wrapper (Beta)
│       ├── ZerobusException.cs                # Error type with IsRetryable
│       ├── IHeadersProvider.cs                # Custom auth interface
│       ├── StreamAuth.cs                      # Stream authentication values
│       ├── RecordType.cs                      # Proto / Json / Avro / Unspecified enum
│       ├── StreamConfigurationOptions.cs      # Config record with defaults
│       ├── TableProperties.cs                 # Table name, descriptor, or Avro schema
│       ├── Properties/
│       │   └── AssemblyInfo.cs
│       └── Native/                            # P/Invoke layer (internal)
│           ├── NativeBindings.cs              # Source-generated LibraryImport bindings
│           ├── NativeInterop.cs               # Safe wrappers + marshalling
│           ├── NativeStreamAuth.cs            # Authentication marshaling and ownership
│           └── HeadersProviderBridge.cs       # Managed→native callback bridge
├── tests/
│   ├── Zerobus.Tests/                         # Unit tests (NUnit)
│   └── Zerobus.IntegrationTests/              # Integration tests (NUnit + gRPC mock)
│       ├── Zerobus.IntegrationTests.csproj
│       ├── AvroIntegrationTests.cs            # Avro and StreamAuth coverage
│       ├── MissingAvroFeatureIntegrationTests.cs # Missing native feature coverage
│       ├── StreamAuthIntegrationTests.cs      # Stream authentication coverage
│       ├── MockZerobusServer.cs               # Mock gRPC server
│       └── TestHelpers.cs                     # Fixtures, response builders, interceptor
└── examples/
    ├── JsonSingle/                            # Single JSON record ingestion
    ├── JsonBatch/                             # Batch JSON record ingestion
    ├── ProtoDynamic/                          # Protobuf from Unity Catalog metadata
    ├── ProtoSingle/                           # Single protobuf record ingestion
    ├── JsonAckCallback/                       # Ack callback (Beta)
    ├── JsonMultiplexed/                       # Multiplexed ingestion (Beta)
    ├── JsonPat/                               # JSON ingestion with a personal access token
    └── AvroBatch/                             # Batch Avro datum ingestion
```

## Architecture

```
.NET SDK (Databricks.Zerobus.Ingest.Sdk)
    ↓ P/Invoke
Rust FFI (zerobus-ffi / libzerobus_ffi)
    ↓
Rust Core (databricks-zerobus-ingest-sdk)
    ↓ gRPC
Zerobus Service
```
