# Databricks.Zerobus.Ingest.Sdk — .NET SDK

High-performance .NET SDK for streaming data ingestion into Databricks Delta tables using the Zerobus service. Built on a native core, exposed via P/Invoke (C FFI bindings).

## Requirements

- Consumers: .NET 8 or .NET 10
- Building from source: .NET 10 SDK and a Rust toolchain (1.89 or newer; the bundled FFI build includes the `avro` feature)

## Not supported yet

- Multiplexed streams.
- Persistent streams.
- Personal access tokens for Arrow streams. The SDK rejects them.
- A proxy option in code. Use the environment variables; see [HTTP proxy](#http-proxy).

## Quick Start

The snippets read these environment variables:

- `ZEROBUS_SERVER_ENDPOINT`: the Zerobus endpoint.
- `DATABRICKS_WORKSPACE_URL`: the workspace URL.
- `ZEROBUS_TABLE_NAME`: the table, as `catalog.schema.table`.
- `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`: the OAuth client credentials.

For the endpoint and workspace URL formats on each cloud, see the
[connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id).

```csharp
using System;
using Databricks.Zerobus;

var serverEndpoint = Environment.GetEnvironmentVariable("ZEROBUS_SERVER_ENDPOINT")
    ?? throw new InvalidOperationException("ZEROBUS_SERVER_ENDPOINT not set");
var workspaceUrl = Environment.GetEnvironmentVariable("DATABRICKS_WORKSPACE_URL")
    ?? throw new InvalidOperationException("DATABRICKS_WORKSPACE_URL not set");
var tableName = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")
    ?? throw new InvalidOperationException("ZEROBUS_TABLE_NAME not set");
var clientId = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_ID")
    ?? throw new InvalidOperationException("DATABRICKS_CLIENT_ID not set");
var clientSecret = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_SECRET")
    ?? throw new InvalidOperationException("DATABRICKS_CLIENT_SECRET not set");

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
    new TableProperties(tableName),
    StreamAuth.OAuth(clientId, clientSecret),
    options);

// 4. Ingest records, then call Flush() once.
for (int id = 1; id <= 100; id++)
{
    stream.IngestRecord($$"""{"id": {{id}}, "message": "Hello"}""");
}
stream.Flush();
```

Change the JSON to match your table. Later snippets use `serverEndpoint`, `workspaceUrl`,
`tableName`, `clientId` and `clientSecret` for these values.

### Protobuf from a Unity Catalog table

`ProtoSchema.FetchAsync` gets the table schema from Unity Catalog and builds the
protobuf descriptor. Pass the workspace URL, a table name in the form
`catalog.schema.table`, and the client credentials. See the
[connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the workspace URL format.

```csharp
using var schema = await ProtoSchema.FetchAsync(workspaceUrl, tableName, clientId, clientSecret);
using var stream = sdk.CreateProtoStream(
    new TableProperties(tableName, schema.DescriptorProto),
    StreamAuth.OAuth(clientId, clientSecret));
foreach (var json in records)
{
    stream.IngestRecord(schema.EncodeJson(json));
}
await stream.FlushAsync();
```

The fetch mints a workspace OAuth token with the client credentials. The principal
needs `USE CATALOG` and `USE SCHEMA` on the parents and `SELECT` on the table. The
workspace URL must use `https`. `http` is accepted only for a loopback IP address,
for tests. `SchemaFetchOptions.Timeout` sets the timeout for each HTTP
request. The default is 30 seconds. The fetch sends two requests (token, then
table), so `FetchAsync` can take up to twice the timeout: 60 seconds by
default. The fetch does not use `ZerobusSdkBuilder` settings: it uses the operating
system's certificate store and the `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY`
environment variables. See the `ProtoSchema` API reference for errors and cancellation.

Alternative: if your code already has the table JSON from
`GET /api/2.1/unity-catalog/tables/{table}`, where `{table}` is the full
`catalog.schema.table` name, pass the response body to
`ProtoSchema.FromUnityCatalogJson` instead. The SDK does not make the request in this
case. Use a workspace OAuth token or a personal access token for a principal with the
same privileges. The token the SDK uses for streams and the token from `GetToken` do
not work: they allow only Zerobus writes, and Unity Catalog rejects them. Use the same
table in `TableProperties` and in the JSON request.

```csharp
using var schema = ProtoSchema.FromUnityCatalogJson(tableJson);
```

`EncodeJson` ignores unknown keys, so a misspelled or extra key is dropped without
an error. Dates and timestamps are integers counted from 1970-01-01:

- `DATE`: days since 1970-01-01.
- `TIMESTAMP`: microseconds since 1970-01-01 00:00:00 UTC.
- `TIMESTAMP_NTZ`: wall-clock time in microseconds since 1970-01-01 00:00:00,
  with no timezone offset applied.

`DateOnly.DayNumber` counts from 0001-01-01, so subtract
`new DateOnly(1970, 1, 1).DayNumber`. Decimal values use strings. A variant
value is a string that holds the variant's JSON. Binary uses base64. Arrays are
JSON arrays; maps and structs are JSON objects. Use strings for integers above
2^53. A missing non-nullable scalar or struct column
fails locally, at any depth. An omitted non-nullable array or map encodes as
empty. Encode calls can run concurrently; disposal waits for active calls. In
[`examples/ProtoDynamic`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/ProtoDynamic), set
`ZEROBUS_SERVER_ENDPOINT`, `DATABRICKS_WORKSPACE_URL`, `ZEROBUS_TABLE_NAME`,
`DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`. Change the record to match
your table.

### Acknowledgments and throughput

Ingestion is asynchronous. `IngestRecord()` and `IngestRecords()` return as soon as the
record or batch is queued; the SDK sends it and tracks its acknowledgment in the background.
Call `Flush()` to wait until everything queued so far is acknowledged—once after a bounded
run, or periodically for a long-running stream. Each ingest also returns an offset (an empty
batch returns `null`).
`WaitForOffset(offset)` waits for that offset and every earlier one to be acknowledged.
Use it for targeted waits, but avoid waiting after every record: doing so limits throughput
to one record per round-trip.

### Ack callbacks (Beta)

Beta: this API may change in a minor release before it is stable.

Set `StreamConfigurationOptions.AckCallback` to receive acknowledgments and errors
without waiting. Ingest in a loop, then call `FlushAsync()` once. Do not wait after
every record.

```csharp
var options = StreamConfigurationOptions.Default with { AckCallback = new AckLogger() };
await using var stream = sdk.CreateJsonStream(
    new TableProperties(tableName), StreamAuth.OAuth(clientId, clientSecret), options);
for (var i = 0; i < records.Count; i++)
    _ = stream.IngestRecord(records[i]);
await stream.FlushAsync();

sealed class AckLogger : IAckCallback
{
    public void OnAck(long offset) => Console.WriteLine($"acked {offset}");
    public void OnError(long offset, string message) => Console.WriteLine($"failed {offset}: {message}");
}
```

- Callbacks run on an SDK thread, in offset order per stream, one at a time. Keep them short.
  A slow callback delays later callbacks of that stream. The threads are shared by every
  stream in the process, so a slow callback also delays other streams' sends, acks, `Flush`
  and `Close`. When all threads are busy, it can also stop the `CallbackMaxWaitTime` timer
  from firing. Acks queue behind a slow callback with no bound; `MaxInflightRequests` does
  not limit them, so memory grows while ingest outpaces the callback. Hand slow work to your
  own queue, such as a `Channel<long>`.
- Do not call any SDK method from a callback, on any stream, async methods and `DisposeAsync`
  included: an async call can still wait on the calling thread for that stream's lock. Hand
  that work to another thread, for example with `Task.Run`. Two callbacks that dispose each
  other's streams can deadlock. Do not wait in a callback for anything the closing or
  disposing thread holds. The free of the last native handle that shares the callback waits
  for a callback that is already running; a callback can still run after close returns.
  `RecreateStream` waits for a close that is still running, but after that it does not wait for
  a running callback of the source stream. The recreated stream shares the callback, so the
  source's disposal can return first; the free of the last of the two streams waits.
- An exception thrown by a callback is caught, reported through the configured SDK logger when
  set, or through `System.Diagnostics.Trace` as a fallback, then dropped. Later callbacks still run.
- The SDK keeps the callback alive until the stream is disposed. With `RecreateStream`, it keeps
  the callback alive until the last stream that shares it is disposed. A callback that
  references its stream keeps the stream alive until you dispose it; always dispose the
  stream. One instance that serves more than one stream, as with a reused options object or a
  recreated stream, can be called by those streams at the same time. Make it thread-safe.
- `OnAck` offsets arrive in order within each stream. A recreated stream starts its offsets again
  from 0, and callbacks of the source stream can still run after `RecreateStream` returns, so an
  offset alone does not say which stream it belongs to. Use `Flush` or `WaitForOffset` on the
  replacement to confirm its records. On a stream failure, `OnError` runs for each pending
  ingest submission; one batch is one submission. `RecreateStream` replays those records, so
  an `OnError` does not always mean the records were lost.
- Callbacks for flushed offsets can still be pending when `FlushAsync()` returns. For an open
  stream, close or dispose runs queued callbacks, within `CallbackMaxWaitTime`. The default is
  5 seconds. `Timeout.InfiniteTimeSpan` removes this bound. A callback that is already running
  is not stopped when the bound expires. Queued calls can still start after close returns,
  until the stream is disposed.
- Known limit: a close on a failed (closed) stream does not run queued callbacks, so disposing
  it, with or without an earlier `Close()`, or recreating from it can drop queued `OnAck` and
  `OnError` calls. Disposing after a successful close frees the stream without another close.
  Check the flush or ingest result.

## Installation

### NuGet (when published)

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

#### Builder options

| Method | Default | Description |
| --- | --- | --- |
| `Endpoint(url)` | Required | The Zerobus endpoint. See [Quick Start](#quick-start). |
| `UnityCatalogUrl(url)` | Not set | The workspace URL. Needed for OAuth and federated auth. See [`StreamAuth`](#streamauth). |
| `SdkIdentifier(value)` | `zerobus-sdk-dotnet/<version>` | Replaces the SDK part of the `User-Agent`. A blank value keeps the default. See [User agent](#user-agent). |
| `ApplicationName(name)` | Not set | Adds the application name to the `User-Agent`. See [User agent](#user-agent). |
| `ProducerId(id)` | Not set | Adds a `producer/<id>` token to the `User-Agent`. See [User agent](#user-agent). |
| `ConnectionPerStream(enabled)` | `true` | Gives each JSON, protobuf or Avro stream its own connection. See the text below. |
| `TokenCacheEnabled(enabled)` | `true` | Caches OAuth and federated tokens and reuses them until near expiry. See [Token cache](#token-cache). |
| `TokenRefreshBuffer(buffer)` | 5 minutes | Sets how long before expiry a cached token is refreshed. See [Token cache](#token-cache). |
| `DisableTls()` | TLS on | Turns TLS off for the gRPC connection. See [TLS settings](#tls-settings). |
| `TlsCaCertificatePem`, `TlsCaCertificateFile`, `TlsClientIdentityPem`, `TlsClientIdentityFiles`, `TlsDomainName`, `TlsWithoutNativeRoots` | System CA certificates | Set the CA certificates, client identity, server name and trust roots. See [TLS settings](#tls-settings). |

`ConnectionPerStream` applies to JSON, protobuf, and Avro streams; each uses a dedicated
gRPC connection by default. Arrow Flight streams always use their own connection.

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

#### TLS settings

TLS is on by default and uses the system CA certificates. To trust a private CA,
use mutual TLS, or check the server certificate against another name, call the
`Tls*` builder methods. These settings apply to the Zerobus gRPC channel, not to
the OAuth token request to the workspace URL.

```csharp
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .TlsCaCertificateFile("/etc/zerobus/ca.pem")
    .TlsClientIdentityFiles("/etc/zerobus/client.pem", "/etc/zerobus/client.key")
    .TlsDomainName("zerobus.example.com")
    .Build();
```

- `TlsCaCertificatePem(pem)` and `TlsCaCertificateFile(path)` add CA certificates.
  Call them again to add more.
- `TlsClientIdentityPem(certificate, privateKey)` and
  `TlsClientIdentityFiles(certificatePath, privateKeyPath)` set the client
  identity for mutual TLS. A later call replaces it.
- `TlsDomainName(name)` sets the name the server certificate is checked against:
  a DNS name or an IP address, with no scheme or port. A later call replaces it.
  It checks the value at once: a value such as `https://host:443` throws a
  non-retryable `ZerobusException` (`InvalidArgument`) that names the value.
- `TlsWithoutNativeRoots()` stops trusting the system CA certificates. Add a CA
  certificate when you use it: with no CA, stream creation fails with a
  non-retryable `InvalidArgument` error. No method turns them on again. It does
  not change the OAuth token request to the workspace URL.

The PEM methods take the PEM text as a string. The methods copy their values
before they return. A null value throws `ArgumentNullException`; an empty value
or a NUL character throws `ArgumentException`.

The SDK checks PEM data and files when a stream connects:

- Invalid PEM data fails with a non-retryable `InvalidArgument` error. CA PEM
  data with no certificate is ignored. It fails only when no trusted CA is left.
- A file that is missing, unreadable, not a regular file, or larger than 1 MiB
  fails with a non-retryable `InvalidArgument` error.
- File content the SDK cannot use, such as a certificate that does not match its
  key, fails with a retryable `ChannelCreation` error, because a rotation may be
  in progress. A CA file with no certificate is ignored like PEM data, unless it
  leaves no trusted CA; then it fails with this retryable error. When the settings
  mix files and PEM data and the SDK cannot tell which input it cannot use, the
  error is also retryable.

The SDK reads the files again on each connect, so a changed file is used on the
next connect or reconnect. If the SDK cannot read or use the files when it
reuses a gRPC channel, it keeps that channel and logs a warning. Replace a
client certificate and its key together: write both into a new directory, then
switch a symbolic link to that directory. Use absolute paths, because the SDK
resolves a relative path when it opens the channel.

The last call between `DisableTls()` and a `Tls*` method wins. A `Tls*` method
after `DisableTls()` turns TLS on again with the settings of all earlier `Tls*`
methods. `DisableTls()` after a `Tls*` method selects a plaintext channel.
TLS settings apply to an `https://` endpoint or one with no scheme. An
`http://` endpoint is always plaintext: TLS settings do not protect it, but TLS
settings the SDK cannot read or use still fail stream creation.
With TLS disabled, stream creation works only for an `http://` endpoint. An
endpoint with no scheme becomes `https://` at build, so stream creation fails.
See [`examples/JsonTls`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonTls) for a runnable version.

#### Token cache

Tokens minted by the built-in OAuth and federated authentication paths are
cached per table and reused across stream creations and recoveries until near
expiry. Tokens are shared only across streams of the same `ZerobusSdk`, so reuse
the SDK. This is enabled by default; call `TokenCacheEnabled(false)` to mint a
fresh token for every stream creation and recovery. When the token cache is on,
reuse one `StreamAuth` value per identity; see [`StreamAuth`](#streamauth). Personal access token
authentication and `IHeadersProvider` streams are unaffected.

There is no background refresh. A stream creation or recovery in the last 5
minutes of a cached token's lifetime mints a new token. Call
`TokenRefreshBuffer` with a `TimeSpan` to change this lead time. The real lead
time is capped at half the cached token's lifetime; `TimeSpan.Zero` refreshes
only at expiry.

```csharp
await using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    // Mint a new token 10 minutes before expiry (default 5).
    // TokenCacheEnabled(false) mints one for every create and recovery.
    .TokenRefreshBuffer(TimeSpan.FromMinutes(10))
    .Build();
```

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
token throws `ArgumentNullException`, a token with a NUL character throws `ArgumentException`,
and an empty token throws a non-retryable `ZerobusException`.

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
try { failed.Close(); } catch (ZerobusException) { } // Observes the close failure, so Dispose does not log it.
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
try { failed.Close(); } catch (ZerobusException) { } // Observes the close failure, so Dispose does not log it.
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

`CreateJsonStream`, `CreateProtoStream` and `CreateAvroStream`, and their `Async` versions, take a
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

See [`examples/JsonFederated`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonFederated)
for a runnable version with an async token supplier.
Find the endpoint and workspace URL formats in the
[Connection URLs table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id).

To supply the identity-provider token asynchronously, pass an async supplier to
`StreamAuth.Federated` with a cancellation token; see [`StreamAuth`](#streamauth).
For custom request headers, pass the token to `StreamAuth.Headers(provider, cancellationToken)`.

#### Avro streams (Beta)

**Beta:** Avro uses pre-encoded binary datums and supports ephemeral streams only.
Set the Avro writer schema as JSON on `TableProperties.AvroSchema`, then pass
OAuth, personal access token (Private Preview), federated, or headers-provider authentication
through `StreamAuth`:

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
`CreateAvroStreamAsync`, `RecreateStreamAsync(AvroZerobusStream)`, and `IngestRecordAsync`,
`IngestRecordsAsync` and `GetUnackedRecordsAsync` on `AvroZerobusStream` do not take a
`CancellationToken` yet.
Passing `RecordType.Avro` to a generic create fails with a non-retryable error
naming the Avro factory. The native library must include the `avro` feature; the
SDK build and NuGet package enable it by default.

#### `RecreateStream`

Recreates a stream for recovery after the original stream has failed or closed.

Important: `RecreateStream(stream)` transfers ownership from `stream` to the returned
stream. On successful recreation, the input `stream` is disposed and must not be used
again. A later `Dispose()` on that wrapper is a no-op. An async recreate with a cancellation
token honors it only before the native recreate is scheduled, including while it waits
for the source to close. After that, await the result and use the returned stream or
handle the exception. If the source is disposed after scheduling, the caller still owns the
replacement (Arrow streams differ; see
[Arrow Flight streams (Beta)](#arrow-flight-streams-beta)), but a failed recreate then has no
source to retry from. Keep the source until the
recreate returns if you may need to retry. A failed recreate may already have re-sent some
records, so a retry can write them twice. The source must be closed first: a recreate of an
open stream fails with a non-retryable `ZerobusException` (`ErrorCode = InvalidState`) before
native work starts.
A headers provider or token supplier may start `RecreateStreamAsync` from its
callback or from work it starts, and must return before waiting for it. Synchronous
`RecreateStream` from a headers provider, token supplier or ack callback fails with
`BlockingInAckCallback`. An ack callback must not call any SDK
method; see [Ack callbacks (Beta)](#ack-callbacks-beta).
While a recreate of a source stream runs, another recreate of the same source fails
with a non-retryable `ZerobusException` (`ErrorCode = InvalidState`).

#### `GetToken`

Static. Mints a table-scoped OAuth token and its expiry. See
[OAuth tokens for other clients](#oauth-tokens-for-other-clients).

#### `SetLoggerFactory`

Static. Routes the Rust core logs to your `Microsoft.Extensions.Logging`
pipeline. Process-wide. See [Logging](#logging).

### `JsonZerobusStream` and `ProtoZerobusStream`

Typed stream wrappers expose only the matching ingest overloads while preserving the
same lifecycle APIs (`Flush`, `WaitForOffset`, `Close`, `Dispose`, `GetUnackedRecords`, `GetStats`).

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
record. Use `Flush()` for a bulk run. Use `WaitForOffset` only in a low-volume case, where
one record must be durable before the next step. Waiting after every record limits
throughput to one record per round-trip.

Ingest in a loop, then wait for the last offset:

```csharp
long last = 0;
for (int id = 1; id <= 3; id++)
{
    last = stream.IngestRecord($$"""{"id": {{id}}, "type": "control"}""");
}
stream.WaitForOffset(last);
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

#### `GetStats` (Beta)

Returns a `StreamStats` snapshot of the stream counters: `RecordsInFlight`,
`LastAckedOffset` (`null` before the first acknowledgment), `Reconnects`, and
`LastError` (`null` when there is none). It does not wait for the server and does
not consume data. It works after `Close()` until the stream is disposed. While a
`Close()` is pending, `GetStats` waits until it ends. Each field is read
separately, so a snapshot taken during ingest can mix values from slightly
different moments. `RecordsInFlight` counts records accepted by ingest and not yet
acknowledged. It counts records, not batches, and counting starts when a batch is
admitted, not when it reaches the wire. Do not call `GetStats` from an ack callback.
Close waits for a running callback, so a call from a callback waits for the whole close,
including the full `CallbackMaxWaitTime` (forever with `Timeout.InfiniteTimeSpan`). A
stream made by `RecreateStream` has its own counters, which start again; its
`RecordsInFlight` includes the replayed records.
`ZerobusArrowStream` has the same method; there `RecordsInFlight` counts rows, and a
partially acknowledged batch counts only its unacknowledged rows. This API is Beta and
can change in a minor release.

```csharp
foreach (var record in records)
    stream.IngestRecord(record);
stream.Flush();

var stats = stream.GetStats();
Console.WriteLine($"in flight {stats.RecordsInFlight}, last acked {stats.LastAckedOffset}");
if (stats.LastError is { } error)
    Console.WriteLine($"last error {error.ErrorCode} at {error.Timestamp}: {error.Message}");
```

#### `Close` / `Dispose` / `DisposeAsync`

`Close()` gracefully closes the stream (flushes first) but keeps the stream readable
for recovery and inspection (`GetUnackedRecords`, `GetStats`, `RecreateStream`).
Later close calls return without error once a caller has received the close result.
If that close failed before the native close ran, a later close tries again. Callers
already waiting for that close still receive its failure. During close, new ingests
fail immediately with a non-retryable `InvalidState` error. Other operations wait
for close to finish. On successful recreation with
`RecreateStream(stream)`, the original stream object is disposed and no longer
usable. If the stream failed with unacknowledged records, the first `Close()` throws
`ZerobusException` and `GetUnackedRecords()` still works. Later closes return without error.
`Dispose()` frees native resources and should be called when recovery work is done.
`Dispose()` and `DisposeAsync()` run the native close unless an earlier close succeeded,
then free the stream. They do not throw close failures; they log unobserved failures through
`ZerobusSdk.SetLoggerFactory`, or to stderr when no factory is set.
If `Close()` fails, read the unacknowledged records with `GetUnackedRecords()` before you dispose.
`using` calls `Dispose()` automatically.

```csharp
try {
    stream.Close(); // Throws if a failed stream still has unacknowledged records.
} catch (ZerobusException) {
    var unacked = stream.GetUnackedRecords(); // Re-send or persist them; a re-send can write some records twice.
}
// `using` then frees the stream. Disposal logs a close failure only if no Close() call received it, and never throws it.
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
            // Binary metadata: a "-bin" key with the bytes in base64.
            ["x-context-bin"] = Convert.ToBase64String(new byte[] { 0x00, 0xff }),
        };
    }
}
```

A key that ends in lowercase `-bin` carries binary gRPC metadata. Put the bytes in
standard base64, for example with `Convert.ToBase64String`; padding is optional.
The SDK decodes the value and sends the raw bytes. A value that is not valid
base64 fails with a non-retryable `ZerobusException` (`InvalidArgument`). Write a
`-bin` key in lowercase; a key that ends in `-Bin` or `-BIN` also fails with
`InvalidArgument`.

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
blocking-pool thread. It passes the token given to `StreamAuth.Headers(provider, cancellationToken)`,
or `CancellationToken.None` with `StreamAuth.Headers(provider)`. Bound your own wait as well,
for example with a timeout on the `HttpClient`. A timeout is a permanent
failure unless you rethrow it as a retryable `ZerobusException`. Cancel the token only once the
streams that use this value are closed. After cancellation, a reconnect that needs another header
fetch, even during a final `Flush()` or `Close()`, fails instead of calling the provider again. A
provider that implements only `GetHeaders()` needs no change.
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

// Asynchronous forms, with a cancellation token shared by every stream that reuses the value.
var customAsync = StreamAuth.Headers(new CustomHeadersProvider(), cancellationToken);
var accountAsync = StreamAuth.Federated(ct => GetIdpTokenAsync(ct), cancellationToken);
var workloadAsync = StreamAuth.Federated(ct => GetIdpTokenAsync(ct), clientId, cancellationToken);
```

`PersonalAccessToken` is Private Preview: the server must enable it for your workspace.
`Federated` exchanges an identity-provider token for a Databricks token. A federation
policy must already be configured in Databricks. Two modes are supported:

- **Account-level federation** (no client ID): no Databricks service principal. The token's
  subject resolves to an identity synced into Databricks, for example through automatic
  identity management.
- **Workload identity federation** (with `clientId`): authenticate as a Databricks service
  principal that has a federation policy and no secret.

The supplier must be thread-safe. The SDK calls it on native threads and cannot interrupt it. A call
can still be running after a failed or canceled create returns; state it uses must stay valid until
it returns. Set a timeout on the IdP request, and do not wait on SDK calls that need the token being
supplied. A null or empty result, or one with a NUL character, is a non-retryable error. If a
refresh fails, the SDK uses a still-valid cached token when available. Otherwise the error reaches
create or recovery, which may retry it. An exception is retryable unless it is a `ZerobusException`
with `IsRetryable` false.

The supplier can also be a `Func<CancellationToken, Task<string>>`, as in `accountAsync` above.
A lambda with no parameter, such as `async () => await GetIdpTokenAsync()`, does not match an
overload. The SDK starts the task without a synchronization context, passes the optional token,
and blocks a native thread until it ends. A null task is a non-retryable error; a faulted or
canceled task follows the exception rules above, except when the supplied token is canceled.

The SDK does not interrupt the supplier, so it must observe the token and bound its own waits.
Once the token is canceled, the SDK does not call the supplier again, and later creates and
recoveries needing new credentials fail with a non-retryable error. A recovery on a stream whose
earlier call is still running waits for that call first, so an attempt can time out and be retried
before it fails. If an already-running call throws `OperationCanceledException` after cancellation,
it gets the same error. Other exceptions keep their usual classification. A cached federated
token can still serve creates and recoveries until it expires, or longer with workload identity
while another value with the same client ID refreshes it. With `TokenCacheEnabled(false)`, every
create and recovery that starts after the cancel fails. Cancel only once the streams that use this
value are closed. A reconnect that needs a new token, even during a final `Flush()` or `Close()`,
fails instead of fetching one.

While a recreate opens a replacement for the stream a headers provider or token supplier
authenticates, the provider or supplier may close or dispose that source stream, but keep
it until the recreate returns if you may need to retry; a retry can write some records
twice. Arrow streams are an exception: an Arrow recreate holds the source until the replacement
opens, and the open waits for this call, so do not call an Arrow source stream from here. At other
times, do not call that stream: a close can wait for a running `Flush()`
that is waiting for the call to return.

Reuse one `Federated` value per identity. When the token cache is on (the default), tokens
are cached per SDK and table. Without a client ID, account federation caches per value.
Workload identity caches per client ID: values with the same client ID share tokens, so a
supplier might not be called.

A value is immutable and can be used for several streams. Then the SDK can call one headers
provider or token supplier from several threads at the same time. `ToString()` never shows
the client secret or the token. The set of variants is fixed: code outside the SDK cannot add new ones.

### `ProtoSchema`

Builds a protobuf descriptor from a Unity Catalog table and encodes JSON records
for that table. See [Protobuf from a Unity Catalog table](#protobuf-from-a-unity-catalog-table).

```csharp
public sealed class ProtoSchema : IDisposable
{
    public static Task<ProtoSchema> FetchAsync(
        string workspaceUrl, string tableName, string clientId, string clientSecret,
        SchemaFetchOptions? options = null, CancellationToken cancellationToken = default);
    public static ProtoSchema FromUnityCatalogJson(string tableJson);
    public ReadOnlyMemory<byte> DescriptorProto { get; }
    public byte[] EncodeJson(string recordJson);
    public void Dispose();
}

public sealed record SchemaFetchOptions
{
    public TimeSpan? Timeout { get; init; }   // null: 30 seconds
}
```

- `FetchAsync` runs the token request and the table request on an SDK runtime thread.
  The task returns the schema, or a `ZerobusException` with the native `ErrorCode`
  and `IsRetryable`. Errors: `InvalidTableName` (the name is not `catalog.schema.table`)
  and `InvalidUcEndpoint` are not retryable; `TokenFetch` and `TokenTemporarilyUnavailable`
  are retryable; `InvalidUcToken` is not retryable; `SchemaFetch` is retryable for network
  errors, timeouts, HTTP 408 and 429, and HTTP 5xx except 501. A missing or unreadable
  table, a malformed response or a table with no columns gives a non-retryable `SchemaFetch`.
  A column type the SDK cannot map gives a non-retryable `InvalidArgument`. A panic in the
  native library gives `Panic`. `FetchAsync` makes one attempt. If `IsRetryable` is true,
  call it again.
- `Timeout` applies to each HTTP request. `FetchAsync` sends two requests, so it can
  take up to twice the timeout: 60 seconds by default. It must be greater than zero and at most
  4,294,967,295 milliseconds. A fraction rounds up to the next whole millisecond. Otherwise,
  `FetchAsync` throws `ArgumentOutOfRangeException` at the call.
- `FetchAsync` throws `ArgumentNullException` for a null argument, `ArgumentException` for
  a NUL character or an empty client ID or secret, at the call.
- `FetchAsync` needs zerobus-ffi 2.0.0 or later. An older native library fails the
  ABI version check first with a non-retryable `ZerobusException` at the call. A
  library that passes it but lacks the export gets a non-retryable
  `ZerobusException` (`InvalidArgument`) that names the required FFI version.
- Cancellation ends the task with `OperationCanceledException`. A token that is already
  canceled starts no native work. Cancellation does not stop the HTTP requests. A schema
  that the fetch delivers after cancellation is disposed by the SDK.
- `FromUnityCatalogJson` takes the response body of
  `GET /api/2.1/unity-catalog/tables/{table}`. It throws `ArgumentNullException` for
  null, `ArgumentException` for a NUL character, and a non-retryable `ZerobusException`
  (`InvalidArgument`) for JSON it cannot convert.
- `DescriptorProto` is a copy of the descriptor. It stays valid after `Dispose`. Every
  read returns the same memory. Do not change it. Pass it
  as `new TableProperties(tableName, schema.DescriptorProto)` to `CreateProtoStream`.
- `EncodeJson` returns the protobuf bytes for one record. It throws the same argument
  exceptions, a non-retryable `ZerobusException` (`InvalidArgument`) for a record it
  cannot encode, and `ObjectDisposedException` after `Dispose`. Calls can run on several
  threads at the same time.
- `Dispose` waits for active `EncodeJson` calls, then frees the native schema. A second
  call does nothing.

### `StreamConfigurationOptions`

`new StreamConfigurationOptions()` leaves every nullable property null, so the native defaults
apply. `Recovery` (`true`) and `RecordType` (`Proto`) are not nullable and start with those values.
`StreamConfigurationOptions.Default` sets the values in the table below in managed code, except
`CallbackMaxWaitTime`, which stays null and uses the native 5 seconds.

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
| `MaxInflightRequests` | 1,000,000 | Backpressure control; maximum 576,460,752,303,423,487 on a 64-bit process and 268,435,455 on a 32-bit process (a larger value fails stream creation with a non-retryable `ZerobusException`, and so does a value below the maximum whose memory cannot be reserved; on Linux, the OS can still kill the process later if it overcommits memory); on a 32-bit process a value above 4,294,967,295 throws `ArgumentOutOfRangeException` instead |
| `Recovery` | `true` | Enable reconnects; when `CreateRetries` is null, disabling recovery also disables retries on the first open. Explicit `CreateRetries` still applies when recovery is disabled |
| `RecoveryTimeout` | 15 seconds | Timeout per creation or recovery attempt |
| `RecoveryBackoff` | 2 seconds | Base retry delay plus jitter up to the same amount. A longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s). A token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s. Zero retries immediately unless such a delay applies. |
| `RecoveryRetries` | 4 | Reconnect retries; also first-open retries when `CreateRetries` is null and recovery is enabled |
| `CreateRetries` | `null` | Allows up to this many first-open retries independently of recovery; null uses `RecoveryRetries` when recovery is enabled, otherwise none. `RecreateStream` also uses this setting. Zero fails fast (including auth rejection without refresh); reconnects still use `RecoveryRetries` when enabled |
| `ServerLackOfAckTimeout` | 60 seconds | Server ack timeout |
| `FlushTimeout` | 5 minutes | Flush timeout; for `FlushAsync` it also covers the wait for earlier async calls |
| `RecordType` | `Proto` | Deprecated; used only by untyped creates |
| `StreamPausedMaxWaitTime` | `null` | Graceful close wait time; null uses the full server duration, zero skips the wait |
| `AckCallback` | `null` | Beta. Receives acks and errors; see [Ack callbacks](#ack-callbacks-beta) |
| `CallbackMaxWaitTime` | 5 seconds | Beta. Limit on how long close waits for queued ack callbacks; `Timeout.InfiniteTimeSpan` for no limit |

Duration options use `TimeSpan?`. Null uses the native default. Values must be
non-negative, except `CallbackMaxWaitTime` also accepts `Timeout.InfiniteTimeSpan`
for no limit. Values are truncated to whole milliseconds. A positive value below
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

| `ErrorCode` | Meaning | Retryable |
| --- | --- | --- |
| `ChannelCreation` | The gRPC channel could not be created. | Yes |
| `CreateStream` | Stream creation failed. | Yes, unless `GrpcCode` is `InvalidArgument`, `Unauthenticated`, `PermissionDenied`, `OutOfRange`, `Unimplemented`, `NotFound` or `FailedPrecondition`. |
| `StreamClosed` | The server or transport ended the stream, or a flush or wait timed out. | Same rule as `CreateStream`. |
| `TlsConnection` | The TLS connection failed. | Yes |
| `ConnectionTimeout` | A connection timed out. | Yes |
| `UnexpectedStreamResponse` | The server response was unexpected. | Yes |
| `TokenFetch`, `TokenTemporarilyUnavailable` | The token request failed, or a headers provider or token supplier reported a temporary failure. | Yes |
| `SchemaFetch` | The schema fetch failed. | Depends on the failure. See [`ProtoSchema`](#protoschema). |
| `InvalidZerobusEndpoint`, `InvalidTableName`, `InvalidUcEndpoint`, `InvalidUcToken` | A value is invalid. | No |
| `InvalidArgument` | An argument or setting is invalid, a headers provider or token supplier failed permanently, or the native library does not match this SDK. | No |
| `InvalidSchema` | An Avro writer schema could not be parsed, or an Arrow schema does not match the table or uses an unsupported feature, such as dictionary columns. | No |
| `InvalidState` | The call is not valid in the stream's current state, such as recreating an open stream or ingesting on a gRPC stream during close. | No |
| `BlockingInAckCallback` | A headers provider, token supplier or ack callback called `RecreateStream` synchronously. | No |
| `InvalidPointer` | A native handle is invalid. | No |
| `Panic` | The native library caught a panic. | No |
| `Unknown` | A native kind this SDK version does not know. | Check `IsRetryable`. |

`UnaryIngest` and `ConcurrentHeadersCallback` have their own values,
but the .NET SDK does not raise them today. `IsRetryable` is the final decision for every code;
the table above describes it.

A canceled wait is not a retry signal: the record may still become durable. See
[Cancellation](#cancellation). Other exception types, such as `ArgumentException`,
have no `IsRetryable`. Change the call before you retry it.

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
continues to return its cause until it is closed. On JSON, protobuf and Avro streams,
ingests after `Close()` fail with a non-retryable `InvalidState`. When `IsRetryable` is `true` and recovery cannot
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
through its task if the stream is disposed during that wait. If the source or SDK is disposed before recreation is scheduled,
`RecreateStream` throws `ObjectDisposedException` and `RecreateStreamAsync` reports it
through its task. After scheduling, await the result even if the source is disposed. The
caller owns the returned replacement (Arrow streams differ; see
[Arrow Flight streams (Beta)](#arrow-flight-streams-beta)). Keep the source until the
recreate returns if you may need to retry; a retry can write some records twice.
Operational failures fault the returned task.

### Cancellation

Every async method except `DisposeAsync`, `CreateAvroStreamAsync`, `RecreateStreamAsync(AvroZerobusStream)`,
and `IngestRecordAsync`, `IngestRecordsAsync` and `GetUnackedRecordsAsync` on `AvroZerobusStream`
(which do not take one yet) takes an optional `CancellationToken`.
An already-canceled token starts no native work, so it is safe to retry. Except for
recreate, cancellation after scheduling stops the wait only. The native operation
continues. A canceled ingest may still become durable. Do not retry it, or you may
write the record twice. A `FlushAsync` called after an async ingest returned, even
after its wait was canceled, covers that ingest if the native side accepted it, or
fails when its `FlushTimeout` ends. A rejected ingest, such as an oversized record,
is not queued, and a canceled wait hides its error, so a successful flush does not
show that a canceled ingest was written. A sync `Flush()`, or a call that overlaps
the ingest, may not include it. A later wait or flush can confirm a canceled wait or
flush.
After a canceled close, use another `CloseAsync` to join it and observe any failure.
If close fails, a later close reports the failure only if no caller has received it,
and tries again if that close failed before the native close ran. Callers already
waiting for the same close still receive its failure.

```csharp
foreach (var record in records)
    await stream.IngestRecordAsync(record);
using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
await stream.FlushAsync(cts.Token); // Cancels the wait if flush takes over 30 seconds.
```

`CloseAsync`, `Dispose` and `DisposeAsync` wait for running async native operations.
`CloseAsync` and `DisposeAsync` also block the caller thread until running sync calls return.
When `Dispose` or `DisposeAsync` frees the last native handle that shares the ack callback,
it also blocks the caller thread until a running callback returns, even when close already
returned at `CallbackMaxWaitTime`. A stream made by `RecreateStream` shares the callback, so
the source's disposal can return first; the free of the last of the two streams waits.
Disposal then frees the stream. A canceled flush can still take up to `FlushTimeout`,
and close performs another flush. Together these can take about twice `FlushTimeout`
(about ten minutes with the default timeout), plus close overhead. With an ack callback, close
also waits up to `CallbackMaxWaitTime` (default 5 seconds; no bound for
`Timeout.InfiniteTimeSpan`). `DisposeAsync` waits for async operations and the close without
blocking. Its final free of that last handle still blocks the caller thread until a running
ack callback returns.
On JSON, protobuf and Avro streams, disposal logs unobserved close failures after freeing
the stream, through the factory set by `SetLoggerFactory`, or to stderr when none is set.
Call `Close()` or `CloseAsync()` before disposal to handle delivery errors explicitly.

A create canceled after scheduling disposes any stream delivered later.
A recreate honors cancellation until native scheduling, including while it waits
for the source to close. After scheduling, it ignores cancellation and returns the
replacement stream or an exception. Await the result to learn the outcome.
Except for `CloseAsync`, passing no token (or `CancellationToken.None`) adds no
extra cancellation task or registration.

### Arrow Flight streams (Beta)

`ZerobusSdk.CreateArrowStream` and `CreateArrowStreamAsync` open an Arrow Flight stream.
The SDK takes Apache.Arrow `Schema` and `RecordBatch` objects. The main package depends on
[Apache.Arrow](https://www.nuget.org/packages/Apache.Arrow) with a minimum version of 18.0.0.
The SDK is built and tested with 18.0.0. Newer versions resolve through the range.

```csharp
using Apache.Arrow;
using Apache.Arrow.Types;

var schema = new Schema.Builder()
    .Field(new Field("id", Int64Type.Default, nullable: false))
    .Field(new Field("name", StringType.Default, nullable: true))
    .Build();

using var stream = await sdk.CreateArrowStreamAsync(
    new ArrowTableProperties("catalog.schema.table", schema),
    StreamAuth.OAuth(clientId, clientSecret));

foreach (var batch in batches) // RecordBatch objects that match the schema
{
    stream.IngestBatch(batch); // Queues the batch. Do not wait per batch.
}

await stream.FlushAsync(); // One flush for all queued batches.
```

The SDK writes each `RecordBatch` as an Arrow IPC stream and does not keep a reference to it.
`GetUnackedBatches` returns `RecordBatch` objects. Dispose them when you are done.
If you already have Arrow IPC bytes, use `IngestIpcBatch`, `IngestIpcBatchAsync` and
`GetUnackedIpcBatches`, and build `ArrowTableProperties` from the schema-only IPC bytes.

To recover, close the source first. `Close()` can rethrow the stored failure; catch it so
recreation can run. `RecreateStream` rejects an open source with a non-retryable
`InvalidState` error. It reuses the source's table, options and auth, and replays its
unacknowledged batches. Flush the replacement to confirm durability. Both recreate forms
dispose the source on success.

```csharp
try { stream.Close(); }
catch (ZerobusException) { }
using var replacement = sdk.RecreateStream(stream);
foreach (var batch in newBatches)
    replacement.IngestBatch(batch);
replacement.Flush();
```

Then resume at the `IngestBatch` or `IngestIpcBatch` call that threw: that batch was never
queued, so `RecreateStream` does not replay it. For C Data, a `ZerobusException` from the native
ingest (for example, a closed or failed stream) consumes the batch, which was not queued.
Rebuild it from your source data and send it on the new stream after the replayed batches. See
[Arrow C Data batch ingestion](#arrow-c-data-batch-ingestion-beta). After a failed `Flush()`, every
batch is already queued, so resend none. Batches that reached the server before the failure can be
written twice by the replay. A non-retryable error needs a fix to the input or the
configuration first.

`RecreateStreamAsync` also recreates a closed Arrow stream. A failed recreate may already
have re-sent batches, so a retry can send them twice. Use either recreation or manual
replay with `GetUnackedBatches` or `GetUnackedIpcBatches`, not both. While the source is
claimed, another recreate and other calls on the source, including close, fail with
`InvalidState`. Dispose can wait for a running synchronous recreate. Dispose waits for an
async recreate's native work before freeing the source. If disposal starts before handoff,
recreate fails with `ObjectDisposedException`; replay may already have written batches, so
sending them again can duplicate them. If an async recreate is canceled while it waits for
running sync calls, a retry can report `InvalidState` until those calls and the recreate's
lock wait finish.

- `ZerobusArrowStream` is thread-safe.
- Personal access token auth (`StreamAuth.PersonalAccessToken`) is rejected for Arrow streams.
  Use OAuth, a headers provider or federated auth.
- A flush is sure to include only ingest calls that have returned, or whose `IngestBatchAsync`,
  `IngestIpcBatchAsync` or `IngestCDataBatchAsync` task has completed; a pending task may not be included. Await the
  ingest tasks before you flush.
- `MaxInflightBatches` bounds admitted batches, not pending `IngestBatchAsync`,
  `IngestIpcBatchAsync` or `IngestCDataBatchAsync` calls. Each pending call keeps its decoded batch in memory, so await
  each group of N ingest tasks, then flush. Offsets can be assigned in a different order than
  the calls.
- `Dispose` waits for pending operations, closes the stream, then frees it. If the close fails,
  `Dispose` frees the stream and then throws, unless an earlier close already threw the same
  error, so the unacknowledged batches are no longer readable. Call `Close()` first. If it fails,
  read `GetUnackedBatches` or `GetUnackedIpcBatches`, then dispose. Batches that reached the
  server before the failure can be written twice by the replay.
- `GetStats()` (Beta) works as on the gRPC streams (see [`GetStats`](#getstats-beta)), but
  `RecordsInFlight` counts rows, not batches. A partially acknowledged batch counts only its
  unacknowledged rows.
- After an observed close failure, a later close retries the idempotent native close even if
  the stream already reports closed. Callers waiting for the failed close still receive its failure.
- Unlike JSON, protobuf and Avro streams, an Arrow ingest that starts during a close waits
  for it to finish.

#### Arrow C Data batch ingestion (Beta)

Ingest in a loop, then call `Flush()` once. `IngestCDataBatch` and `IngestCDataBatchAsync` pass a
`RecordBatch` through Apache.Arrow's C Data exporter.

```csharp
for (var i = 0; i < 10; i++)
{
    using var batch = new RecordBatch.Builder() // Builds a batch that matches the stream schema.
        .Append("id", false, col => col.Int64(b => b.AppendRange([1L, 2L])))
        .Append("name", true, col => col.String(b => b.Append("a").Append("b")))
        .Build();
    stream.IngestCDataBatch(batch); // Queues the batch. Do not wait per batch.
}
stream.Flush(); // One flush for all queued batches.
```

Build the batch with Apache.Arrow builders, such as `RecordBatch.Builder` or `Int64Array.Builder`.
They use the default native allocator, which the SDK requires. Every non-empty buffer must have
exclusive ownership from that allocator. Do not use managed buffers (for example `new ArrowBuffer`
over a `byte[]`), do not share a buffer between arrays or batches, and do not slice a buffer into
another array. Before export, the SDK checks that the batch has rows and that its schema equals the
stream schema (names, types, nullability, metadata), then the column types, lengths and every
buffer's ownership and size. Column lengths must equal the batch length. Buffers and child arrays
must cover each array's offset and length, including the last string or list offset. The first
string or list offset must be between 0 and the last offset, and no offset may be less than the
one before it. Each non-null dictionary key must be at least 0 and less than the dictionary length.
String values must be valid UTF-8, and no string offset may point inside a character. A
non-nullable field must have no nulls, except in a struct or fixed-size list child under a null
parent row. These checks make one pass over each offsets, dictionary-key and UTF-8 value buffer,
and over the validity bitmap of each non-nullable field, per batch. C Data currently rejects
unions, list views and binary/string views. Use `IngestBatch` for those types. A batch that fails
a check throws, and it stays usable. A pre-export
`ZerobusException` has `Data[ZerobusArrowStream.CDataBatchUsableKey]`
(`"Zerobus.CDataBatchUsable"`) set to `true` (Beta). Errors after export starts do not have this
key. If the SDK cannot read the stream schema, it skips the schema check; the native ingest then
rejects a mismatch after export, which consumes the batch. The ownership check reads
Apache.Arrow internals tested with 18.x; if a version does not expose them, the call throws
`NotSupportedException` without moving any buffers (or the async task reports it after a close
wait), so use `IngestBatch` instead.

When export starts, the call moves the buffers. The stream owns them until acknowledgment, recovery
finalization, or stream disposal. Do not read or reuse the batch after export starts. You may
dispose it after the call returns. For async ingest, wait until the task completes before disposing it,
including when the task fails or is canceled. Buffer release can run on an SDK thread, not only on the
thread that called ingest.

C Data batches are consumed by the call, so recovery differs from `IngestBatch`:

- A `ZerobusException` from the native ingest (for example, a closed or failed stream) consumes
  the batch, which was not queued. Rebuild it from your source data and send it on the new stream
  after the replayed batches. `GetUnackedIpcBatches()` and replay omit this batch.
- After an `OperationCanceledException`, treat the batch as consumed unless the token was already
  canceled when you called. A cancel before export leaves the batch usable. A canceled async ingest
  may or may not be queued, so resending it can write it twice and skipping it can lose it.
- A batch rejected before export stays usable: an empty batch, a schema that differs from the
  stream schema, a column type, length, ownership, size or layout (offsets, dictionary keys,
  UTF-8, nulls in non-nullable fields) check (all `InvalidArgument`), or a recreate claim
  (`InvalidState`). If the SDK cannot read the stream schema, it skips the schema check, and the
  native ingest rejects a mismatch after export.
- Any error after export starts consumes the batch, including an `InvalidArgument` from the native
  import.

For async ingest, await each task before calling `FlushAsync`. Cancellation after export starts stops
the wait only. A canceled async ingest may or may not be queued, so resending it can write it twice
and skipping it can lose it. The limits of `IngestIpcBatchAsync` apply: each pending call keeps its
imported buffers while it waits for capacity, and `MaxInflightBatches` does not bound pending calls.
Await each group of N ingest tasks, then flush.

`RecreateStream` rejects a stream that imported C Data batches. For recovery, read
`GetUnackedIpcBatches()` from the closed or failed stream before disposing it, then send each
returned byte array to `IngestIpcBatch` on a new stream. Choose one manual replay path. Do not send
both the IPC and `GetUnackedBatches()` results, or records can be duplicated.

Dispose a stream that ingested C Data batches. Freeing it waits for native shutdown with no timeout,
and a stream that is only garbage collected can block the finalizer thread for that wait.

#### Arrow C Data batch ingestion (Beta)

Ingest in a loop, then call `Flush()` once. `IngestCDataBatch` and `IngestCDataBatchAsync` pass a
`RecordBatch` through Apache.Arrow's C Data exporter.

```csharp
for (var i = 0; i < 10; i++)
{
    using var batch = new RecordBatch.Builder() // Builds a batch that matches the stream schema.
        .Append("id", false, col => col.Int64(b => b.AppendRange([1L, 2L])))
        .Append("name", true, col => col.String(b => b.Append("a").Append("b")))
        .Build();
    stream.IngestCDataBatch(batch); // Queues the batch. Do not wait per batch.
}
stream.Flush(); // One flush for all queued batches.
```

Build the batch with Apache.Arrow builders, such as `RecordBatch.Builder` or `Int64Array.Builder`.
They use the default native allocator, which the SDK requires. Every non-empty buffer must have
exclusive ownership from that allocator. Do not use managed buffers (for example `new ArrowBuffer`
over a `byte[]`), do not share a buffer between arrays or batches, and do not slice a buffer into
another array. Before export, the SDK checks that the batch has rows and that its schema equals the
stream schema (names, types, nullability, metadata), then the column types, lengths and every
buffer's ownership and size. Column lengths must equal the batch length. Buffers and child arrays
must cover each array's offset and length, including the last string or list offset. The first
string or list offset must be between 0 and the last offset, and no offset may be less than the
one before it. Each non-null dictionary key must be at least 0 and less than the dictionary length.
String values must be valid UTF-8, and no string offset may point inside a character. A
non-nullable field must have no nulls, except in a struct or fixed-size list child under a null
parent row. These checks make one pass over each offsets, dictionary-key and UTF-8 value buffer,
and over the validity bitmap of each non-nullable field, per batch. C Data currently rejects
unions, list views and binary/string views. Use `IngestBatch` for those types. A batch that fails
a check throws, and it stays usable. A pre-export
`ZerobusException` has `Data[ZerobusArrowStream.CDataBatchUsableKey]`
(`"Zerobus.CDataBatchUsable"`) set to `true` (Beta). Errors after export starts do not have this
key. If the SDK cannot read the stream schema, it skips the schema check; the native ingest then
rejects a mismatch after export, which consumes the batch. The ownership check reads
Apache.Arrow internals tested with 18.x; if a version does not expose them, the call throws
`NotSupportedException` without moving any buffers (or the async task reports it after a close
wait), so use `IngestBatch` instead.

When export starts, the call moves the buffers. The stream owns them until acknowledgment, recovery
finalization, or stream disposal. Do not read or reuse the batch after export starts. You may
dispose it after the call returns. For async ingest, wait until the task completes before disposing it,
including when the task fails or is canceled. Buffer release can run on an SDK thread, not only on the
thread that called ingest.

C Data batches are consumed by the call, so recovery differs from `IngestBatch`:

- A `ZerobusException` from the native ingest (for example, a closed or failed stream) consumes
  the batch, which was not queued. Rebuild it from your source data and send it on the new stream
  after the replayed batches. `GetUnackedIpcBatches()` and replay omit this batch.
- After an `OperationCanceledException`, treat the batch as consumed unless the token was already
  canceled when you called. A cancel before export leaves the batch usable. A canceled async ingest
  may or may not be queued, so resending it can write it twice and skipping it can lose it.
- A batch rejected before export stays usable: an empty batch, a schema that differs from the
  stream schema, a column type, length, ownership, size or layout (offsets, dictionary keys,
  UTF-8, nulls in non-nullable fields) check (all `InvalidArgument`), or a recreate claim
  (`InvalidState`). If the SDK cannot read the stream schema, it skips the schema check, and the
  native ingest rejects a mismatch after export.
- Any error after export starts consumes the batch, including an `InvalidArgument` from the native
  import.

For async ingest, await each task before calling `FlushAsync`. Cancellation after export starts stops
the wait only. A canceled async ingest may or may not be queued, so resending it can write it twice
and skipping it can lose it. The limits of `IngestIpcBatchAsync` apply: each pending call keeps its
imported buffers while it waits for capacity, and `MaxInflightBatches` does not bound pending calls.
Await each group of N ingest tasks, then flush.

`RecreateStream` and `RecreateStreamAsync` also recover a stream that ingested C Data batches. If
the stream imported any C Data batch, even one whose ingest then failed, they first copy every
unacknowledged batch into SDK-owned buffers, IPC batches included. A stream that never imported a
C Data batch is replayed without a copy. The copy needs memory for the unacknowledged data and
temporary IPC buffers, and more when batches share a dictionary. A copy failure fails with
`InvalidArgument`, sends nothing and keeps the source. For manual replay, read
`GetUnackedIpcBatches()` from the closed or failed stream before disposing it, then send each
returned byte array to `IngestIpcBatch` on a new stream. Choose one replay path: recreation, the IPC
results or the `GetUnackedBatches()` results. Using two can duplicate records.
`GetUnackedIpcBatches()` and `GetUnackedBatches()` use the same IPC encoding as the copy, so after a
copy failure they can fail the same way; then rebuild the batches from your source data.

Dispose a stream that ingested C Data batches. Freeing it waits for native shutdown with no timeout,
and a stream that is only garbage collected can block the finalizer thread for that wait.

See [`examples/ArrowBatch`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/ArrowBatch)
for a runnable version.

#### `ArrowStreamConfigurationOptions`

A `null` field keeps the native default. Durations must be non-negative. They are truncated to
whole milliseconds; a positive value below 1 ms becomes zero.

| Property | Default | Description |
| --- | --- | --- |
| `MaxInflightBatches` | 1,000 | Batches sent but not acknowledged; it does not bound pending async calls. Range 1–2,305,843,009,213,693,951 on 64-bit and 1–536,870,911 on 32-bit. Out-of-range values fail creation with a non-retryable `ZerobusException` (`InvalidArgument`) |
| `Recovery` | `true` | Enable reconnects; also enables first-open retries when `CreateRetries` is null |
| `RecoveryTimeout` | 15 seconds | Timeout per creation or recovery attempt |
| `RecoveryBackoff` | 2 seconds | Base retry delay plus jitter up to the same amount, so each wait is 1–2× this value. A longer server or token endpoint delay replaces it |
| `RecoveryRetries` | 4 | Reconnect retries; also first-open retries when `CreateRetries` is null and recovery is enabled |
| `CreateRetries` | `null` | First-open retries independently of recovery; null uses `RecoveryRetries` when recovery is enabled, otherwise none. `RecreateStream` also uses this setting. Zero fails fast |
| `ServerLackOfAckTimeout` | 60 seconds | Server acknowledgment timeout |
| `FlushTimeout` | 5 minutes | Flush timeout |
| `ConnectionTimeout` | 30 seconds | Connection timeout |
| `StreamPausedMaxWaitTime` | `null` | Acknowledgment wait during server rotation; null uses the server grace period, zero skips the wait |
| `IpcCompression` | `Zstd` | Compression for each IPC batch |
| `DictionaryHandling` | `Hydrate` | Expand dictionary columns; `Resend` or `Delta` with dictionary columns fail creation with `InvalidSchema` |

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

| Source / native target                      | ILogger category                         |
| ------------------------------------------- | ---------------------------------------- |
| `databricks_zerobus_ingest_sdk`             | `Databricks.Zerobus.Core`                |
| `databricks_zerobus_ingest_sdk::<a>::<b>`   | `Databricks.Zerobus.Core.<a>.<b>`        |
| `zerobus_ffi`                               | `Databricks.Zerobus.Native`              |
| `zerobus_ffi::<a>::<b>`                     | `Databricks.Zerobus.Native.<a>.<b>`      |
| any other target                            | `Databricks.Zerobus.Native`              |
| managed callback failures                   | `Databricks.Zerobus`                     |
| disposal close failures                     | `Databricks.Zerobus.Stream`              |

The four categories without suffixes are stable. The native suffixes follow module
paths and can change in any release, so set filters on the root categories.
A filter on `Databricks.Zerobus` covers all four.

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

- Native log calls come from one native thread (`zerobus-ffi-log`) through a
  bounded queue (4096). SDK IO threads never block on native logging.
- An exception from an ack callback logs on category `Databricks.Zerobus`. It logs
  inline on the SDK thread that ran the callback, not through that queue, so a slow
  provider delays that thread. `SetLoggerFactory` also waits for these logs when
  they use the old factory. They use the factory set in the load context that
  created the stream. Without a factory they go to `System.Diagnostics.Trace`, on
  the same thread.
- A logging provider or `Trace` listener that handles these ack-callback failure
  logs must not call the SDK, and should hand slow work to another thread, because
  it runs where the callback ran. This applies only to this path: native logs come
  from their own thread.
- A slow provider fills the queue. Events then drop, with one warning at most
  once per second. The warning arrives only when Warning is enabled on
  `Databricks.Zerobus.Native`.
- Native records are text only. The message holds the event fields as `key=value`.
  There are no scopes and no structured state.
- A disposal log call runs inline on the thread that finishes disposal, which after
  `DisposeAsync` can be a pool thread, not on `zerobus-ffi-log`. It is not queued and is
  not subject to the drop limit above. It uses the factory set in the load context that
  created the stream. With no factory set, it writes the full exception to stderr, whatever
  `RUST_LOG` says. `SetLoggerFactory` waits for a disposal log call that is running.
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

## Metrics (Beta)

Beta: this API may change in a minor release before it is stable.

The SDK publishes metrics through `System.Diagnostics.Metrics`, on the meter
`Databricks.Zerobus` (`ZerobusMetrics.MeterName`). The five event counters are reported only
by Arrow Flight streams. The two gauges and the errors counter cover every stream kind.

An Arrow stream reports event counters only if a listener for the meter is enabled when it
is created. Enable the listener before you create the stream. An Arrow stream created before
that sends no event counters, even after a listener is added. An enabled listener adds native
per-batch accounting work to each Arrow stream created while it is enabled. It also adds
per-frame and per-ack work in the native layer; see
[Arrow stream stats](https://github.com/databricks/zerobus-sdk/blob/main/rust/ffi/README.md#arrow-stream-stats-beta)
in the FFI README.
A recreated stream reports event counters only if its source stream did; the listener state at
recreate time has no effect.

An Arrow event counter listener's measurement callback runs inline on an SDK IO thread, while
the stream sends batches and handles acks. Return from it at once, and do not call SDK methods
from it. A slow callback delays acks and `Flush`. Do not hold a lock that the callback needs
while you dispose a stream: the last free waits for running callbacks. Aggregating listeners,
such as the OpenTelemetry SDK, are safe. Error counter callbacks run inline on the thread
reporting the error, after the stream released its locks. They must also return at once and
must not call SDK methods. Do not hold a lock that your `InstrumentPublished` callback needs
while you create a stream: the first create runs that callback, and other creates wait for it.
The callback may create a stream, but must not wait for an async create it starts. An Arrow
stream that the callback creates may report no Arrow event counters. A stream that the callback
creates may count no errors until another stream is created.

On .NET 8, `MeterListener.Dispose` does not disable the instruments that the listener enabled.
Call `DisableMeasurementEvents` on each of them before you dispose the listener.

| Instrument | Type | Unit | Meaning |
| --- | --- | --- | --- |
| `zerobus.client.records.sent` | Counter, `long` | `{record}` | Records in batches handed to the transport. A retry counts the records it resends. |
| `zerobus.client.bytes.sent` | Counter, `long` | `By` | Encoded payload bytes handed to the transport, excluding transport framing and schema. With `ArrowIpcCompression.Lz4Frame` or `Zstd` (the default), the size after IPC compression. |
| `zerobus.client.bytes.uncompressed` | Counter, `long` | `By` | Arrow IPC buffer bytes before compression, excluding metadata and padding. |
| `zerobus.client.batches.acked` | Counter, `long` | `{batch}` | Batches acknowledged by the server. |
| `zerobus.client.reconnects` | Counter, `long` | `{reconnect}` | Stream reconnects. |
| `zerobus.client.records.in_flight` | Observable gauge, `long` | `{record}` | Records accepted but not yet acknowledged; rows for Arrow. |
| `zerobus.client.stream.reconnects` | Observable gauge, `long` | `{reconnect}` | Completed reconnects of the open streams, from `StreamStats.Reconnects`. A current value: it goes down when a stream closes, fails or is recreated. For a count that only goes up, use `zerobus.client.reconnects` (Arrow streams, with the reason). |
| `zerobus.client.errors` | Counter, `long` | `{error}` | `ZerobusException` errors returned by ingest, flush, wait for offset, and close, including the close error from `Dispose()` and `DisposeAsync()`, which Arrow streams throw and other streams log. |

Every instrument has the tag `zerobus.table`, the target table name. `zerobus.client.reconnects`
also has the tag `zerobus.reconnect.reason`: `transient_failure`, `server_rotation`, or
`unknown`. The `unknown` value covers a reconnect with no reason, and a reason that this SDK
version does not know. Each reconnect still counts. The gauges and errors counter also have
`zerobus.stream.kind` (`json`, `proto`, `avro`, or `arrow`). Errors have `error.type`, the
`ZerobusErrorCode` name; a new error code adds a value.

The gauges read the streams only when a listener collects. Each reports one value per table and
stream kind: the sum over the open streams of that kind on that table. A stream that is closing,
closed, failed, being recreated or disposed is not reported; call `GetStats()` on it. A recreated
stream starts again at zero reconnects. Collection never waits for a close or a flush, and does
not keep abandoned streams alive. The gauges and errors counter also cover streams created
before the listener was enabled.

The `records.sent`, `bytes.sent` and `bytes.uncompressed` counters can undercount. A batch
canceled before its final frame, or one whose IPC stats cannot be read, adds nothing to them.
An acknowledged batch can have no send report.

To export the SDK metrics with OpenTelemetry, add the meter to the meter provider. This example
needs the `OpenTelemetry.Exporter.Console` package:

```csharp
using Databricks.Zerobus;
using OpenTelemetry;
using OpenTelemetry.Metrics;

using var meterProvider = Sdk.CreateMeterProviderBuilder()
    .AddMeter(ZerobusMetrics.MeterName)
    .AddConsoleExporter()
    .Build();

// Create the streams after the meter provider is built, so Arrow streams report the event counters.
```

See [`examples/ArrowBatch`](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/ArrowBatch)
for a `MeterListener` that totals the counters of one stream.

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

## HTTP proxy

The native core reads the standard proxy environment variables. The SDK has no proxy option
in code. Set the variables before you create the SDK or its streams, because the core reads
them when it opens a connection.

The rules below apply to the gRPC and Arrow Flight connections. The OAuth token request and
[`ProtoSchema.FetchAsync`](#protobuf-from-a-unity-catalog-table) use a separate HTTP client.
That client checks the uppercase names first (`HTTPS_PROXY`, then `https_proxy`; `NO_PROXY`,
then `no_proxy`), also reads `ALL_PROXY` and `all_proxy`, and uses `http_proxy` only for
`http://` URLs. It does not read `grpc_proxy` or `no_grpc_proxy`. To send both through the
proxy, set `https_proxy` and `no_proxy`, and give `HTTPS_PROXY` and `NO_PROXY` the same values
or unset them.

- **Proxy URL:** the first non-empty value of `grpc_proxy`, `GRPC_PROXY`, `https_proxy`,
  `HTTPS_PROXY`, `http_proxy` or `HTTP_PROXY`.
- **Bypass list:** the first non-empty value of `no_grpc_proxy`, `NO_GRPC_PROXY`, `no_proxy`
  or `NO_PROXY`. It is a comma-separated list of host names. A leading dot is ignored. An entry
  matches the host exactly, or as a parent domain: `example.com` matches `api.example.com`.
  A value of `*` alone bypasses the proxy for every host. Ports and IP ranges are not supported.
- The core does not add `localhost` or `127.0.0.1` to the bypass list. Add them when the endpoint
  is a loopback address.
- The proxy is always an HTTP CONNECT tunnel. The proxy URL can use `http://` or `https://`.
  SOCKS proxies are not supported.

```bash
export https_proxy=http://my-proxy:8080
export no_proxy=localhost,127.0.0.1
```

On Linux and macOS, `Environment.SetEnvironmentVariable` changes only the managed copy of the
environment, so the native core does not see it. Set these variables in the process environment
before the process starts, for example in the shell.

The top-level [HTTP Proxy Support](https://github.com/databricks/zerobus-sdk/blob/main/README.md#http-proxy-support)
section lists the same variables.

## Best Practices

1. Reuse one `ZerobusSdk` instance across multiple streams.
2. On JSON, protobuf and Avro streams, call `Close()` before disposal so pending records
   are flushed and close failures are thrown. `using` / `await using` still frees the
   stream, but it only logs a close failure.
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
`*WithPersonalAccessToken` methods call. The SDK's build and its NuGet package always include both `pat-auth` and `avro`.
If you supply your own `libzerobus_ffi` (for example with
`-p:SkipNativeBuild=true`), build it with
`cargo build -p zerobus-ffi --release --features pat-auth,avro`; otherwise the PAT methods
and creates using `StreamAuth.PersonalAccessToken` throw a non-retryable
`ZerobusException` that names the required feature. OAuth and custom-headers stream
factories do not require `pat-auth`. An Avro factory used with a library built without
`avro` throws a non-retryable `ZerobusException` with `ZerobusErrorCode.InvalidArgument`
naming the missing feature.

### Manual Build

You can also run the script directly:

```bash
cd dotnet
./build_native.sh           # Build for current platform
./build_native.sh --force   # Compatibility alias for a normal build
```

### Runtime Directories

The native library is placed in the standard .NET runtime identifier layout:

| Platform               | RID                 | Path                                                | NuGet package payload today |
| ---------------------- | ------------------- | --------------------------------------------------- | --------------------------- |
| Linux x64 (glibc)      | `linux-x64`         | `runtimes/linux-x64/native/libzerobus_ffi.so`       | Included                    |
| Linux arm64 (glibc)    | `linux-arm64`       | `runtimes/linux-arm64/native/libzerobus_ffi.so`     | Included                    |
| Linux x64 (musl/Alpine) | `linux-musl-x64`    | `runtimes/linux-musl-x64/native/libzerobus_ffi.so`  | Included                    |
| Linux arm64 (musl)      | `linux-musl-arm64`  | `runtimes/linux-musl-arm64/native/libzerobus_ffi.so` | Included                    |
| Windows x64            | `win-x64`           | `runtimes/win-x64/native/zerobus_ffi.dll`           | Included                    |
| macOS x64              | `osx-x64`           | `runtimes/osx-x64/native/libzerobus_ffi.dylib`      | Source build only           |
| macOS arm64            | `osx-arm64`         | `runtimes/osx-arm64/native/libzerobus_ffi.dylib`    | Source build only           |

Published packages currently omit macOS native binaries. Source builds via
`build_native.sh` still produce and place the macOS `.dylib` in the runtime
layout above.

## Testing

### Unit Tests

Unit tests do not start a mock server. Some call the native library directly, for example
`NativeAbiTests`, so build the native library first (see [Native Library Setup](#native-library-setup)).

```bash
dotnet test tests/Zerobus.Tests
```

### Integration Tests

Integration tests exercise the full SDK through the native FFI layer. Most tests start a mock
gRPC server with `MockServerFixture` on a loopback port. The Arrow tests in
`ArrowFlightMockIntegrationTests` start a mock Arrow Flight server with `FlightFixture` and
`MockFlightServer` on a loopback port. A few tests start no server. They require the Rust
toolchain to build the native library:

```bash
dotnet test tests/Zerobus.IntegrationTests
```

Examples of core integration tests:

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

Most integration tests run in parallel. Tests that change process-wide state, such as
`ProxyIntegrationTests` and `NativeLoggingIntegrationTests`, are `[NonParallelizable]`.

### Running All Tests

```bash
dotnet test
```

## Project Structure

```
dotnet/
├── Zerobus.slnx                  # Solution file
├── Directory.Build.props         # Shared build settings
├── Directory.Packages.props      # Central NuGet version pins
├── Makefile                      # build, test, fmt and lint targets
├── build_native.sh               # Rust FFI build script
├── src/Zerobus/                  # SDK library
│   ├── ZerobusSdk.cs             # Entry point
│   ├── ZerobusSdkBuilder.cs      # Builder for ZerobusSdk
│   ├── ZerobusStream.cs          # Deprecated untyped stream
│   ├── TypedZerobusStream.cs     # Base of the typed streams
│   ├── JsonZerobusStream.cs      # JSON stream
│   ├── ProtoZerobusStream.cs     # Protobuf stream
│   ├── ZerobusArrowStream.cs     # Arrow Flight stream (Beta)
│   ├── ZerobusException.cs       # Error type
│   ├── ZerobusErrorCode.cs       # Error kinds
│   ├── StreamAuth.cs             # Authentication values
│   ├── ProtoSchema.cs            # Protobuf descriptor and encoder
│   └── Native/                   # P/Invoke layer (internal)
├── tests/
│   ├── Zerobus.Tests/            # Unit tests (NUnit)
│   └── Zerobus.IntegrationTests/ # Integration tests (NUnit, mock gRPC and Arrow Flight servers)
│       ├── MockZerobusServer.cs  # Mock gRPC service
│       ├── MockFlightServer.cs   # Arrow Flight mock and FlightFixture
│       ├── TestHelpers.cs        # Fixtures and response builders
│       └── Protos/               # Proto definition for gRPC stubs
└── examples/                     # One project per example
```

## Architecture

```
.NET SDK (Databricks.Zerobus.Ingest.Sdk)
    ↓ P/Invoke
Rust FFI (zerobus-ffi / libzerobus_ffi)
    ↓
Rust Core (databricks-zerobus-ingest-sdk)
    ↓ gRPC (JSON, protobuf and Avro streams) or Arrow Flight (Arrow streams)
Zerobus Service
```
