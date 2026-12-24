# Databricks.Zerobus.Ingest.Sdk — .NET SDK

High-performance .NET SDK for streaming data ingestion into Databricks Delta tables using the Zerobus service. Built on a native core, exposed via P/Invoke (C FFI bindings).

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
    new TableProperties("catalog.schema.table"),
    StreamAuth.OAuth(clientId, clientSecret),
    options);

// 4. Ingest records, then call Flush() once.
for (int id = 1; id <= 100; id++)
{
    stream.IngestRecord($$"""{"id": {{id}}, "message": "Hello"}""");
}
stream.Flush();
```

### Acknowledgments and throughput

The .NET SDK does not expose the native `_nowait` operations because they
discard ingestion errors. Use the offset-returning methods to observe
submission failures and flush at a batch boundary to confirm delivery.

Ingestion is asynchronous. `IngestRecord()` and `IngestRecords()` return as soon as the
record or batch is queued; the SDK sends it and tracks its acknowledgment in the background.
Call `Flush()` to wait until everything queued so far is acknowledged—once after a bounded
run, or periodically for a long-running stream. Each ingest also returns an offset (an empty
batch returns `null`).
`WaitForOffset(offset)` waits for that offset and every earlier one to be acknowledged.
Use it for targeted waits, but avoid waiting after every record: doing so limits throughput
to one record per round-trip.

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
using (var stream = sdk.CreateJsonStream(new TableProperties(tableName), StreamAuth.OAuth(clientId, clientSecret), options))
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
  `ObjectDisposedException` at the call. `IsClosed()` is true then and does not
  throw. `Close()` keeps the native stream, so `GetUnackedRecords()` works after it, also after a
  failed close. `Dispose()` closes and frees the stream and logs close errors with
  `Trace.TraceError` and any configured logger. Use `Close()` to observe a close error. A repeated `Dispose()` waits for the
  first one. `DisposeAsync()` also logs close errors and frees the stream.
- Every method also has an async form (`IsClosedAsync`, `IngestRecordAsync`,
  `IngestRecordsAsync`, `WaitForMessageIdAsync`, `FlushAsync`, `CloseAsync`,
  `GetUnackedRecordsAsync`, `DisposeAsync`), and the creates have `CreateJsonMultiplexedStreamAsync`
  and `CreateProtoMultiplexedStreamAsync`. Invalid arguments throw at the call. Operational failures fault the returned task. All async
  methods except `DisposeAsync()` take an optional `CancellationToken` as the last argument. An
  already-canceled token prevents the native call. Once submitted, create, ingest and close report
  their actual outcome. For other methods, later cancellation stops waiting while the native
  operation finishes.
  `ZerobusSdk.DisposeAsync()` waits for pending creates. Stream `Dispose()` and `DisposeAsync()`
  wait for pending async calls, including `FlushAsync`, before starting their own close. From an SDK callback, use async stream create and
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

## Authentication

Pass a reusable `StreamAuth` to the JSON, protobuf, Avro, or untyped create methods.
For OAuth client credentials, configure the workspace URL and use
`StreamAuth.OAuth(clientId, clientSecret)`. For custom headers, use a thread-safe
provider that the SDK can call on its own threads:

```csharp
var auth = StreamAuth.Headers(new MyHeadersProvider());
using var stream = sdk.CreateJsonStream(new TableProperties("catalog.schema.table"), auth);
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
workspace URL on the builder. In [JsonFederated](examples/JsonFederated/Program.cs),
set `IDP_TOKEN_FILE` to a file your provider refreshes.
Set `DATABRICKS_CLIENT_ID` to the service principal ID for workload identity
federation, or leave it unset for account-level federation.

```csharp
var tokenFile = Environment.GetEnvironmentVariable("IDP_TOKEN_FILE");
if (string.IsNullOrWhiteSpace(tokenFile))
    throw new InvalidOperationException("IDP_TOKEN_FILE is required for federation");
var clientId = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_ID");
var auth = StreamAuth.FederatedAsync(
    async ct => (await File.ReadAllTextAsync(tokenFile, ct)).Trim(), clientId);
await using var stream = await sdk.CreateJsonStreamAsync(new TableProperties(tableName), auth);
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
sets the maximum refresh window before expiration. It defaults to five minutes.
For short-lived tokens, the window is capped at half the token's original lifetime.
Use a non-negative whole number of milliseconds.

`StreamAuth.PersonalAccessToken(token)` requires the native `pat-auth` feature,
server-side enablement and a token with the `zerobus` scope (Private Preview).
Arrow Flight does not support personal access tokens.

The positional OAuth and `WithHeadersProvider` overloads remain available in 1.0.
They emit `ZEROBUS0001` and are scheduled for removal in 2.0. Use the
corresponding overload that takes a `StreamAuth` value.
Each create method also has an `Async` variant.

## TLS and binary metadata

TLS uses the operating system's trusted roots by default. Add a private CA
with `TlsCaCertificateFile(path)` or `TlsCaCertificatePem(pem)`.
For mutual TLS, use `TlsClientIdentityFiles(chainPath, keyPath)` or
`TlsClientIdentityPem(chain, key)`. The core rechecks files on reconnect.
Use `TlsDomainName(name)` for a server name override and `WithoutNativeRoots()`
to trust only explicit CAs. These gRPC settings are incompatible with `DisableTls()`.
The [JSON example](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonSingle) accepts an optional `ZEROBUS_CA_FILE`.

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

The SDK depends on Apache.Arrow 23.0.0. Applications that reference Apache.Arrow
directly should use the same version. `ArrowExtensions` accepts its schemas and batches.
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
separately. Replay covers only batches the stream accepted. Use the replacement for further
recovery. A concurrent recreation or another recreation of the source after success
raises a `ZerobusException`. A failed recreation can be retried from the source
snapshot. If batches reached the server before an acknowledgment was lost or a
replay failed, retrying can write those rows again.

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

When the source imported C Data, recreation copies its unacknowledged batches.
The replacement retains no foreign buffers from the source, so you can dispose
the streams in either order. `RecreateArrowStreamAsync` behaves the same way.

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

A pre-built library needs the FFI's `pat-auth` feature for PAT authentication
and its `avro` feature for Avro streams. See [Native Library Setup](#native-library-setup).

## Migrating from 0.1

`TableProperties.DescriptorProto` is now `ReadOnlyMemory<byte>?`. A `byte[]`
converts when passed to the constructor. Code that reads an array must use
`DescriptorProto.Value.ToArray()`, or use `DescriptorProto.Value.Span` without a copy.
Collection expressions such as `[1, 2]` need an explicit array type, such as
`new byte[] { 1, 2 }`. The constructor, an initializer and a `with` expression
treat a null or empty value as a null descriptor.

`ZerobusStream` and the untyped create and recreate overloads are deprecated and
will be removed in 2.0.0. Use `JsonZerobusStream` or `ProtoZerobusStream`, their
matching create methods, and the typed `RecreateStream` overloads. Pass
`TableProperties` to typed creates. A protobuf table needs a non-empty descriptor;
a JSON table must not have one. The deprecated members raise compiler warning
`ZEROBUS0001`.

For the other breaking changes and their migration steps, see Breaking Changes
under Release v0.2.0 in the [.NET changelog](https://github.com/databricks/zerobus-sdk/blob/main/dotnet/CHANGELOG.md#release-v020).

## API Reference

### `ZerobusSdk`

The main entry point. Manages the connection to Zerobus and Unity Catalog.

```csharp
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();
```

Dispose the SDK when you are done with it. `await using` calls `DisposeAsync()`, which
releases the native handle like `Dispose()`. An admitted create can complete after
disposal. A recreation waiting for the source to close fails if the SDK is disposed before
native scheduling. Once scheduled, either recreation can finish after disposal. Streams created before
disposal keep working. A new stream, or `RecreateStream`, after disposal throws
`ObjectDisposedException`.

```csharp
await using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();
```

Each JSON, protobuf, or Avro stream uses a dedicated gRPC connection by default.

HTTP/2 multiplexes logical streams over one TCP connection. On high-throughput
workloads over the public internet, packet loss and TCP retransmissions can
cause head-of-line blocking across every stream on that connection, reducing
aggregate throughput. Dedicated connections isolate that loss. For many
smaller, low-throughput streams, call `ConnectionPerStream(false)`; shared
multiplexing is recommended there to reduce connection overhead.

The `CreateJsonStream`, `CreateProtoStream` and `CreateStream` overloads that
take `clientId` and `clientSecret` directly, and their `Async` versions, are
deprecated and will be removed in 2.0.0. Use `CreateJsonStream` or
`CreateProtoStream` with `TableProperties` and
`StreamAuth.OAuth(clientId, clientSecret)`, as shown below.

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

#### `CreateJsonStream`

Creates a JSON-only stream that authenticates with a [`StreamAuth`](#streamauth).

```csharp
using var stream = sdk.CreateJsonStream(
    new TableProperties("catalog.schema.table"),
    StreamAuth.OAuth(clientId, clientSecret),
    options);  // optional, defaults if null
```

#### `CreateProtoStream`

Creates a protobuf-only stream that authenticates with a [`StreamAuth`](#streamauth).

```csharp
using var stream = sdk.CreateProtoStream(
    new TableProperties("catalog.schema.table", descriptorProto),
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
    new TableProperties(tableName, schema.DescriptorProto), StreamAuth.OAuth(clientId, clientSecret));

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

The untyped `CreateStream` and `CreateStreamAsync` are deprecated and will be removed
in 2.0.0. Use `CreateJsonStream` or `CreateProtoStream` instead.

#### `CreateJsonStreamWithHeadersProvider`

`CreateJsonStreamWithHeadersProvider` and `CreateJsonStreamWithHeadersProviderAsync` are
deprecated and will be removed in 2.0.0. Use `CreateJsonStream` or `CreateJsonStreamAsync`
with `StreamAuth.Headers(provider)`.

Replacement, using the [custom headers provider](#iheadersprovider) and a collection of JSON `records`:

```csharp
using var stream = sdk.CreateJsonStream(
    new TableProperties("catalog.schema.table"),
    StreamAuth.Headers(new CustomHeadersProvider()),
    options);  // optional
foreach (var record in records)
{
    stream.IngestRecord(record);
}
stream.Flush();
```

#### `CreateProtoStreamWithHeadersProvider`

`CreateProtoStreamWithHeadersProvider` and `CreateProtoStreamWithHeadersProviderAsync` are
deprecated and will be removed in 2.0.0. Use `CreateProtoStream` or `CreateProtoStreamAsync`
with `StreamAuth.Headers(provider)`.

Replacement, using a collection of protobuf byte arrays as `records`:

```csharp
using var stream = sdk.CreateProtoStream(
    new TableProperties("catalog.schema.table", descriptorProto),
    StreamAuth.Headers(new CustomHeadersProvider()),
    options);  // optional
foreach (var record in records)
{
    stream.IngestRecord(record);
}
stream.Flush();
```

#### `CreateStreamWithHeadersProvider`

`CreateStreamWithHeadersProvider` and `CreateStreamWithHeadersProviderAsync` are
deprecated and will be removed in 2.0.0. Use the typed `CreateJsonStream` or
`CreateProtoStream` with `StreamAuth.Headers(provider)`.

Replacement, using a collection of JSON `records`:

```csharp
using var stream = sdk.CreateJsonStream(
    new TableProperties("catalog.schema.table"),
    StreamAuth.Headers(new CustomHeadersProvider()));
foreach (var record in records)
{
    stream.IngestRecord(record);
}
stream.Flush();
```

#### Personal access token (Private Preview)

> **Private Preview.** PAT authentication for Zerobus requires server-side enablement.

The `*WithPersonalAccessToken` factories authenticate with a Databricks personal access
token (PAT). Create the PAT with the `zerobus` API scope in the workspace that the Zerobus
endpoint belongs to. The SDK sends it as a bearer token when it creates or recovers a
stream. It does not exchange or refresh the token. Once the token expires or is revoked,
creating or recovering a stream fails with a non-retryable `ZerobusException`
(`IsRetryable` is `false`); create a new stream with a new token, and see
[Replaying records after the token is rotated](#replaying-records-after-the-token-is-rotated)
to keep the records the failed stream had not acknowledged. For these factories, a `null`
token throws `ArgumentNullException`, and an empty token throws a non-retryable
`ZerobusException`.

Use `StreamAuth.PersonalAccessToken(token)` with the `StreamAuth` create overloads. It throws
`ArgumentNullException` for a `null` token and `ArgumentException` for an empty, white-space-only
or NUL-containing one, when the value is built.

PAT authentication does not use the workspace URL, so `UnityCatalogUrl` can be omitted.
See [`examples/JsonPat`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonPat) for a runnable version.

```csharp
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .Build();

using var stream = sdk.CreateJsonStreamWithPersonalAccessToken(new TableProperties("catalog.schema.table"), token);

for (int id = 1; id <= 100; id++)
{
    stream.IngestRecord($$"""{"id": {{id}}, "message": "Hello"}""");
}
stream.Flush();
```

Each factory also has an `Async` variant.

#### `CreateJsonStreamWithPersonalAccessToken`

Creates a JSON-only stream with personal access token authentication (Private Preview),
as shown in the example above.

#### `CreateProtoStreamWithPersonalAccessToken`

Creates a protobuf-only stream with personal access token authentication (Private Preview).

```csharp
using var stream = sdk.CreateProtoStreamWithPersonalAccessToken(
    new TableProperties("catalog.schema.table", descriptorProto),
    token,
    options);  // optional
```

#### `CreateStreamWithPersonalAccessToken`

The untyped PAT factories are deprecated and will be removed in 2.0.0. Use the
JSON or protobuf PAT factory instead.

#### Replaying records after the token is rotated

A failed stream keeps the records it has not yet acknowledged. `RecreateStream` reuses the
original token, so to continue with a new PAT, read those records from the failed stream and
replay them on a new stream. Here `failed` is the JSON stream that failed with the old token,
and `tableName` and `options` are the values used to create it.

```csharp
string[] pending = failed.GetUnackedRecords();
using var next = sdk.CreateJsonStreamWithPersonalAccessToken(new TableProperties(tableName), newToken, options);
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
using var next = sdk.CreateProtoStreamWithPersonalAccessToken(new TableProperties(tableName, descriptorProto), newToken, options);
foreach (var record in pending)
{
    next.IngestRecord(record.Span);
}
next.Flush();
failed.Dispose();
```

Records that reached the server before the failure can be written twice by the replay.

#### Creates with `StreamAuth`

`CreateJsonStream` and `CreateProtoStream`, and their `Async` versions, take a
`TableProperties` and a [`StreamAuth`](#streamauth). The same value can be reused across creates.

```csharp
var auth = StreamAuth.OAuth(
    Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_ID")!,
    Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_SECRET")!);

using var stream = sdk.CreateJsonStream(
    new TableProperties(Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")!),
    auth,
    options);  // optional

foreach (var json in records)
{
    stream.IngestRecord(json);
}
stream.Flush();
```

Personal access token authentication (Private Preview):

```csharp
using System;
using Databricks.Zerobus;

var endpoint = Environment.GetEnvironmentVariable("ZEROBUS_SERVER_ENDPOINT")
    ?? throw new InvalidOperationException("ZEROBUS_SERVER_ENDPOINT not set");
var table = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")
    ?? throw new InvalidOperationException("ZEROBUS_TABLE_NAME not set");
var token = Environment.GetEnvironmentVariable("DATABRICKS_TOKEN")
    ?? throw new InvalidOperationException("DATABRICKS_TOKEN not set");
using var sdk = ZerobusSdk.CreateBuilder().Endpoint(endpoint).Build();
using var stream = sdk.CreateJsonStream(new TableProperties(table), StreamAuth.PersonalAccessToken(token));

// Change the JSON to match your table schema.
for (int i = 0; i < 5; i++)
    stream.IngestRecord("{\"device_name\":\"sensor-001\",\"temp\":20,\"humidity\":60}");
stream.Flush();
```

Federated authentication (unset `DATABRICKS_CLIENT_ID` for account federation):

```csharp
using System;
using System.IO;
using Databricks.Zerobus;

var endpoint = Environment.GetEnvironmentVariable("ZEROBUS_SERVER_ENDPOINT")
    ?? throw new InvalidOperationException("ZEROBUS_SERVER_ENDPOINT not set");
var workspace = Environment.GetEnvironmentVariable("DATABRICKS_WORKSPACE_URL")
    ?? throw new InvalidOperationException("DATABRICKS_WORKSPACE_URL not set");
var table = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")
    ?? throw new InvalidOperationException("ZEROBUS_TABLE_NAME not set");
var tokenFile = Environment.GetEnvironmentVariable("IDP_TOKEN_FILE")
    ?? throw new InvalidOperationException("IDP_TOKEN_FILE not set");
var clientId = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_ID");
string SupplyToken() => File.ReadAllText(tokenFile).Trim();
var auth = string.IsNullOrEmpty(clientId)
    ? StreamAuth.Federated(SupplyToken)
    : StreamAuth.Federated(SupplyToken, clientId);
using var sdk = ZerobusSdk.CreateBuilder().Endpoint(endpoint).UnityCatalogUrl(workspace).Build();
using var stream = sdk.CreateJsonStream(new TableProperties(table), auth);

// Change the JSON to match your table schema.
for (int i = 0; i < 5; i++)
    stream.IngestRecord("{\"device_name\":\"sensor-001\",\"temp\":20,\"humidity\":60}");
stream.Flush();
```

See [`examples/JsonFederated`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonFederated).
Find the endpoint and workspace URL formats in the
[Connection URLs table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id).

Use `StreamAuth.FederatedAsync` when the identity provider supplies tokens asynchronously,
or `StreamAuth.HeadersAsync` with an `IAsyncHeadersProvider` for custom request headers.
Both accept a cancellation token shared by every stream that reuses that authentication
value. Cancellation is terminal for both adapters. Cancel the token to stop future
credential requests as well as the current request.
On the SDK builder, `TokenCacheEnabled(false)` disables the per-SDK OAuth and federated
token cache. `TokenRefreshBuffer(TimeSpan)` sets the proactive refresh window in whole
milliseconds. The default is five minutes; zero disables proactive refresh.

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
[`examples/AvroBatch`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/AvroBatch). The SDK validates the schema before
opening a connection. A NUL character in the table name or schema throws
`ArgumentException`. `IngestRecord`, `IngestRecords`, `GetUnackedRecords`, and
`CreateAvroStream` each have async variants; `RecreateStream` retains the schema.
Passing `RecordType.Avro` to a generic create fails with a non-retryable error
naming the Avro factory. The native library must include the `avro` feature; the
SDK build and NuGet package enable it by default.

#### `RecreateStream`

Recreates a stream for recovery after the original stream has failed or closed.

Important: `RecreateStream(stream)` transfers ownership from `stream` to the returned
stream. On successful recreation, the input `stream` is disposed and must not be used
again. A later `Dispose()` on that wrapper is a no-op. An async recreate honors
cancellation only before the native recreate is scheduled, including while it waits
for the source to close. After that, await the result and use the returned stream or
handle the exception. If the source is disposed after scheduling, the caller still owns
the replacement. A synchronous recreation called from a native callback fails with
`BlockingInAckCallback`; start asynchronous work and return from the callback before waiting.
While a recreate of a source stream runs, another recreate of the same source fails
with a non-retryable `ZerobusException` (`ErrorCode = InvalidState`).

With an ack callback, the new stream uses the same callback. Its offsets restart, so
replayed records are acked again with new offsets. Pending `OnError` calls of the old
stream may be lost or arrive late, mixed with the new stream's acks.

#### `GetToken`

Static. Mints a table-scoped OAuth token and its expiry. See
[OAuth tokens for other clients](#oauth-tokens-for-other-clients).

#### `SetLoggerFactory`

Static. Routes the Rust core logs to your `Microsoft.Extensions.Logging`
pipeline. Process-wide. See [Logging](#logging).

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

### Stream ingestion and lifecycle

The typed streams are thread-safe. `IngestRecord` queues a record and returns its offset.
Use `Flush` after a loop to wait for queued records.

#### `IngestRecords`

Ingests multiple records as one batch and returns its assigned offset. The batch succeeds
or fails as a unit. An empty batch returns `null` instead of an offset. Prefer this API
in hot paths to amortize the per-call P/Invoke overhead.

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
readable for recovery (`GetUnackedRecords`, `RecreateStream`). Later close calls
return without error once a caller has received the close result. If that close failed
before the native close ran and the stream is still open, a later close tries again.
Callers already waiting for that close still receive its failure. During close, new ingests fail immediately with a non-retryable
`InvalidState` error. Other operations wait for close to finish. On successful recreation with `RecreateStream(stream)`, the
original stream object is disposed and no longer usable.
`Dispose()` frees native resources and should be called when recovery work is done.
`using` calls `Dispose()` automatically.

```csharp
stream.Close();
// or let `using` / `await using` handle cleanup
```

### `IHeadersProvider`

Interface for custom authentication. A `User-Agent` value returned by an `IHeadersProvider` is sent before the SDK value in the same header. A `User-Agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `User-Agent`. If it holds a `producer/` token, the server uses that token, not the one set with `ProducerId(...)`.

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

`GetHeaders()` may be called from an internal SDK thread. One call runs at a
time per stream; the SDK cannot interrupt it, so put a timeout inside it. A call
can still be running after a failed create returns; state it uses must stay
valid until it returns. A call from a failed create can still be running when a
later create calls the same provider, so calls can overlap; make the provider
safe for concurrent calls.

An exception from `GetHeaders()` is permanent by default and fails the stream.
To report a temporary failure, throw `ZerobusException` with
`isRetryable: true`. First-open retries use `CreateRetries` (or `RecoveryRetries`
when unset and recovery is enabled); reconnect retries follow `Recovery` and
`RecoveryRetries`. When retries are spent, `RawMessage` is
`Token fetch failed: Headers provider error: <msg>`
(retryable), not `Invalid argument: Headers provider error: <msg>.`.

To await I/O when you fetch headers, override `GetHeadersAsync`. The SDK calls it
instead of `GetHeaders()`. The SDK waits for the result and blocks an SDK
blocking-pool thread. It currently passes `CancellationToken.None`, so bound your
own wait, for example with a timeout on the `HttpClient`. A timeout is a permanent
failure unless you rethrow it as a retryable `ZerobusException`.
A provider that implements only `GetHeaders()` needs no change.
While either method runs, it holds one of the SDK's blocking-pool threads, not a
native runtime worker, so a slow fetch does not delay other streams. It still delays
later header fetches for the same stream.
See [`examples/JsonHeadersProvider`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonHeadersProvider) for a runnable version.

```csharp
public class AsyncHeadersProvider : IHeadersProvider
{
    private readonly HttpClient _http = new() { Timeout = TimeSpan.FromSeconds(10) };

    // Not called by the SDK when GetHeadersAsync is overridden.
    public IDictionary<string, string> GetHeaders() =>
        GetHeadersAsync().AsTask().GetAwaiter().GetResult();

    public async ValueTask<IDictionary<string, string>> GetHeadersAsync(
        CancellationToken cancellationToken = default)
    {
        string token;
        try
        {
            token = await _http.GetStringAsync("https://token.example.com/token", cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TaskCanceledException ex) when (ex.InnerException is TimeoutException)
        {
            // HttpClient.Timeout elapsed; let the SDK retry.
            throw new ZerobusException($"The token request timed out: {ex.Message}", isRetryable: true);
        }
        return new Dictionary<string, string>
        {
            ["authorization"] = "Bearer " + token,
            ["x-databricks-zerobus-table-name"] = "catalog.schema.table",
        };
    }
}
```

### `StreamAuth`

The authentication value for the stream create functions that take one, with four
variants. `StreamAuth.OAuth` and `StreamAuth.Federated` get their token through the SDK's
workspace URL, so the SDK needs `ZerobusSdkBuilder.UnityCatalogUrl`.

```csharp
var oauth = StreamAuth.OAuth(clientId, clientSecret);
var custom = StreamAuth.Headers(new CustomHeadersProvider());
var pat = StreamAuth.PersonalAccessToken(token);       // Private Preview
var account = StreamAuth.Federated(() => GetIdpToken());
var workload = StreamAuth.Federated(() => GetIdpToken(), clientId);
```

`PersonalAccessToken` is Private Preview: the server must enable it for your workspace.
`Federated` exchanges an identity-provider token for a Databricks token. A federation
policy must already be configured in Databricks. Two modes are supported:

- **Account-level federation** (no client ID): no Databricks service principal. The token's
  subject resolves to an identity synced into Databricks, for example through automatic
  identity management.
- **Workload identity federation** (with `clientId`): authenticate as a Databricks service
  principal that has a federation policy and no secret.

The supplier must be thread-safe. The SDK calls it on native threads and cannot interrupt it. Set a
timeout on the IdP request, and do not wait on SDK calls that need the token being supplied.
A null or empty result, or one with a NUL character, is a non-retryable error. If a refresh
fails, the SDK uses a still-valid cached token when available. Otherwise the error reaches
create or recovery, which may retry it. An exception is retryable unless it is a
`ZerobusException` with `IsRetryable` false.

A headers provider or token supplier must not call the stream it authenticates. A recreate
or close of that stream can wait for the call to return (deadlock).

Reuse one `Federated` value per identity. Tokens are cached per SDK and table. Without a
client ID, account federation caches per value. Workload identity caches per client ID:
values with the same client ID share tokens, so a supplier might not be called.

A value is immutable and can be used for several streams. Then the SDK can call one headers
provider or token supplier from several threads at the same time. `ToString()` never shows
the client secret or the token. The set of variants is fixed: code outside the SDK cannot add new ones.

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
    RecoveryTimeout = TimeSpan.FromSeconds(15),
};
```

| Property | Default | Description |
| --- | --- | --- |
| `MaxInflightRequests` | 1,000,000 | Backpressure control; at most 4,294,967,295 on a 32-bit process |
| `MaxIngestPayloadBytes` | 10,420,224 | Maximum total encoded bytes per ingest call on JSON, protobuf and Avro streams, including multiplexed JSON and protobuf |
| `Recovery` | `true` | Enable reconnects; when `CreateRetries` is null, disabling recovery also disables retries on the first open. Explicit `CreateRetries` still applies when recovery is disabled |
| `RecoveryTimeout` | 15 seconds | Timeout per creation or recovery attempt |
| `RecoveryBackoff` | 2 seconds | Base retry delay plus jitter up to the same amount. A longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s). A token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s. Zero retries immediately unless such a delay applies. |
| `RecoveryRetries` | 4 | Reconnect retries; also first-open retries when `CreateRetries` is null and recovery is enabled |
| `CreateRetries` | `null` | Allows up to this many first-open retries independently of recovery; null uses `RecoveryRetries` when recovery is enabled, otherwise none. `RecreateStream` also uses this setting. Zero fails fast (including auth rejection without refresh); reconnects still use `RecoveryRetries` when enabled |
| `ServerLackOfAckTimeout` | 60 seconds | Server ack timeout |
| `FlushTimeout` | 5 minutes | Flush timeout |
| `RecordType` | `Proto` | Deprecated; used only by untyped creates |
| `StreamPausedMaxWaitTime` | `null` | Graceful close wait time; null uses the full server duration, zero skips the wait |
| `AckCallback`               | `null`    | Ack/error callback (Beta); see [Ack callback](#ack-callback-beta) |
| `CallbackMaxWaitTime`       | `null`    | Close wait for pending callbacks (`null` = 5,000 ms, `Timeout.InfiniteTimeSpan` = no limit) (Beta) |

Duration options use `TimeSpan?`. Null uses the native default. Values must be
non-negative and are truncated to whole milliseconds. A positive value below
one millisecond becomes zero. Zero gives creation, recovery, ack, or flush no
time to wait. An operation that completes without waiting can still succeed.
The `*Ms` properties from v0.1, such as `RecoveryTimeoutMs`, still work as
deprecated aliases until 2.0.0. To migrate, replace `RecoveryTimeoutMs = x`
with `RecoveryTimeout = TimeSpan.FromMilliseconds(x)`, and likewise for the others.
For a value above 922,337,203,685,477, the milliseconds in `TimeSpan.MaxValue`,
such as `ulong.MaxValue` for no timeout, use `TimeSpan.MaxValue`, because
`TimeSpan.FromMilliseconds` throws `OverflowException` for it.

Stream creation throws `ArgumentOutOfRangeException` at the call for a negative
value, and on a 32-bit process for `MaxInflightRequests` above 4,294,967,295.

Typed creates set the record type automatically. `RecordType` is deprecated and
will be removed in 2.0.0. Only deprecated untyped creates use it.

### Error Handling

Operational errors throw `ZerobusException`. Use `IsRetryable` to check whether
an error may succeed on retry, and `ErrorCode` to identify its kind. Always include
a default switch arm: new error codes may be added in any release.

```csharp
try
{
    foreach (var data in records)
    {
        stream.IngestRecord(data);
    }
    stream.Flush();
}
catch (ZerobusException ex)
{
    var kind = ex.ErrorCode switch
    {
        ZerobusErrorCode.StreamClosed => "Stream closed",
        ZerobusErrorCode.InvalidArgument => "Invalid argument",
        _ => "Other or unknown error",
    };
    Console.WriteLine($"{kind}: {ex.RawMessage} (retryable: {ex.IsRetryable})");
}
```

With recovery enabled, the SDK retries transient errors while retries remain.
After retries are exhausted, or when recovery is disabled, a failed stream
continues to return its cause. When `IsRetryable` is `true` and recovery cannot
continue, call `stream.Close()` first, then `sdk.RecreateStream(stream)` to
re-queue unacknowledged records. Then resume at the `IngestRecord` call that
threw: that record was never queued, so `RecreateStream` does not replay it.
After a failed `Flush()`, every record is already queued, so resend none. A
`Flush()` that runs past `FlushTimeout` leaves the stream open, and
`RecreateStream` rejects an open stream with `InvalidState`. `Close()` can also
throw; catch that exception so the recreate still runs. A non-retryable error
needs a fix to the input or the configuration first.

`GrpcCode` is the gRPC status code (0–16), set only for `CreateStream` and
`StreamClosed` errors; it is `null` otherwise. A `GrpcCode` of 0 (OK) means the
server ended the stream without an error status; such an error is retryable.
`InvalidArgument` also reports a native library that does not match this SDK.
Exceptions created by application code with the public constructor have
`ErrorCode = Unknown` and `GrpcCode = null`.
SDK errors without native detail also use `Unknown` and `null`.

Async methods throw argument errors and `ObjectDisposedException` at the call, before
returning a task. A call that waits for a pending close reports `ObjectDisposedException`
through its task if the stream is disposed during that wait. If the source or SDK is
disposed before recreation is scheduled, the call fails with `ObjectDisposedException`.
After scheduling, await the result even if the source is disposed. The caller owns
the returned replacement. Operational failures fault the returned task.

### Cancellation

Every async method except `DisposeAsync` takes an optional `CancellationToken`.
An already-canceled token starts no native work, so it is safe to retry. Except for
recreate, cancellation after scheduling stops the wait only. The native operation
continues. A canceled ingest may still become durable. Do not retry it, or you may
write the record twice. An ingest blocked by the inflight limit may not yet be
queued, so a concurrent flush may not include it. A later wait or flush can confirm
a canceled wait or flush.
After a canceled close, use another `CloseAsync` to join it and observe any failure.
If close fails, a later close reports the failure only if no caller has received it,
and tries again if that close failed before the native close ran and the stream is
still open. Callers already waiting for the same close still receive its failure.

```csharp
foreach (var record in records)
    await stream.IngestRecordAsync(record);
using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
await stream.FlushAsync(cts.Token); // Cancels the wait if flush takes over 30 seconds.
```

`CloseAsync`, `Dispose` and `DisposeAsync` wait for running async native operations.
`CloseAsync` and `DisposeAsync` also block the caller thread until running sync calls return.
Disposal then frees the stream. A canceled flush can still take up to `FlushTimeout`,
and close performs another flush. Together these can take about twice `FlushTimeout`
(about ten minutes with the default timeout), plus close overhead. `DisposeAsync` waits
for async operations and the close without blocking. Disposal logs unobserved close
failures after freeing the stream. Call `Close()` or `CloseAsync()` before disposal
to handle delivery errors explicitly.

A create canceled after scheduling disposes any stream delivered later.
A recreate honors cancellation until native scheduling, including while it waits
for the source to close. After scheduling, it ignores cancellation and returns the
replacement stream or an exception. Await the result to learn the outcome.
Except for `CloseAsync`, passing no token (or `CancellationToken.None`) adds no
extra cancellation task or registration.

## Stream statistics and metrics

Call `stream.GetStats()` to read the local state of a JSON, protobuf, Avro, or
Arrow stream. The call returns immediately and leaves errors and queued records
intact. `LastAcknowledgedOffset` is null until the first full batch is acknowledged.
`LastError` is a `ZerobusException` retained across successful reconnects. Check
`LastErrorTimestamp` and `LastErrorRetryDelay` for its UTC time and any retry
delay the server suggested. A snapshot can span concurrent updates.

For JSON, protobuf, and Avro streams, `GetStats()` waits for an ongoing close
to finish. The final snapshot remains available until you dispose the stream.

```csharp
var stats = stream.GetStats();
Console.WriteLine($"{stats.RecordsInFlight} records pending, {stats.Reconnects} reconnects");
if (stats.LastError is { } error)
    Console.WriteLine($"{stats.LastErrorTimestamp:u} {error.ErrorCode}");
```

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

## Logging

The same `ZerobusSdk.SetLoggerFactory` registration also receives exceptions
from acknowledgment callbacks and stream disposal under the
`Databricks.Zerobus` category. These errors still go to `Trace`. The SDK
forwards them on a worker thread and drops new errors when 1,024 are queued.
Replacing or removing the factory discards pending errors for that registration.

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

The `avro` feature enables Avro streams. The FFI's `pat-auth` feature exports the personal access token entry points that the
`*WithPersonalAccessToken` methods call. The SDK's build and its NuGet package always
include it. If you supply your own `libzerobus_ffi` (for example with
`-p:SkipNativeBuild=true`), build it with
`cargo build -p zerobus-ffi --release --features pat-auth,avro`; otherwise the PAT methods
and creates using `StreamAuth.PersonalAccessToken` throw a non-retryable
`ZerobusException` that names the required feature. OAuth and custom-headers stream
factories do not require `pat-auth`. An Avro factory used with a library built without
`avro` throws a non-retryable `ZerobusException` with `ZerobusErrorCode.InvalidArgument`
naming the missing feature.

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
│       ├── ZerobusException.cs                # Error type with ErrorCode and GrpcCode
│       ├── ZerobusErrorCode.cs                # Stable error kinds
│       ├── IHeadersProvider.cs                # Custom auth interface
│       ├── StreamAuth.cs                      # OAuth / headers / PAT / federated auth
│       ├── RecordType.cs                      # Proto / Json / Avro / Unspecified enum
│       ├── StreamConfigurationOptions.cs      # Config record with defaults
│       ├── TableProperties.cs                 # Table name, descriptor, or Avro schema
│       ├── Properties/
│       │   └── AssemblyInfo.cs
│       └── Native/                            # P/Invoke layer (internal)
│           ├── NativeBindings.cs              # Source-generated LibraryImport bindings
│           ├── NativeInterop.cs               # Safe wrappers + marshalling
│           ├── HeadersProviderBridge.cs       # Managed→native callback bridge
│           ├── IdpTokenBridge.cs              # Managed→native IdP token bridge
│           └── NativeLogBridge.cs             # Native logs → ILoggerFactory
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
    ├── JsonFederated/                         # JSON ingestion with federated auth
    ├── JsonHeadersProvider/                   # JSON ingestion with an async headers provider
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
