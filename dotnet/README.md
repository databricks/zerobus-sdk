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
await using var stream = await sdk.CreateJsonStreamAsync(table, auth);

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
one native call and receives one offset. Keep the returned offset and use
`WaitForOffsetAsync` only when you need to confirm a particular write. Waiting
after each record costs a network round trip per record.

Reuse the SDK and authentication value across streams. When several tasks write
to the same stream, await the writes before flushing. Concurrent submissions can
reach the server in a different order from the calls. Use `CloseAsync` to
observe close failures. `await using` releases resources even if an operation
throws. Disposal logs close failures so that a cleanup error cannot mask the
application error.

## Choose a record format

| Format | Factory | Payload | Runnable example |
| --- | --- | --- | --- |
| JSON | `CreateJsonStream` | A JSON object string per row | [JsonBatch](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonBatch) |
| Protobuf | `CreateProtoStream` | Serialized message bytes | [ProtoSingle](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/ProtoSingle) |
| Dynamic protobuf | `CreateProtoStream` | Protobuf encoded from a JSON object | [ProtoDynamic](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/ProtoDynamic) |
| Arrow Flight | `CreateArrowStream` | Arrow record batches or IPC bytes | [ArrowBatch](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/ArrowBatch) |
| Avro (Beta) | `CreateAvroStream` | Pre-encoded binary datums | [AvroBatch](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/AvroBatch) |

Each factory has an asynchronous counterpart. JSON, protobuf and Avro streams
offer `IngestRecord` and `IngestRecords`, with async variants. Skip empty
ordinary batches. A single zero-byte protobuf message is valid. The SDK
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
await using var proto = await sdk.CreateProtoStreamAsync(table, schema.DescriptorProto, auth);
for (var id = 0; id < 10; id++)
    await proto.IngestRecordAsync(schema.EncodeJson($$"""{"id":{{id}}}"""));
await proto.FlushAsync();
await proto.CloseAsync();
```

### Arrow Flight

Supply an Apache.Arrow `Schema` and call `IngestBatch` with a `RecordBatch`.
The adapters use the Arrow C Data interface for supported layouts and IPC for
other layouts or custom memory. You can dispose a submitted batch once the
ingest call completes. Keep its underlying buffers immutable until acknowledgment.
For raw IPC, create the stream from a schema-only IPC stream and call
`IngestIpcBatch` with a complete IPC stream containing one batch.

`ArrowStreamConfigurationOptions` controls compression, dictionary handling,
in-flight batches, connection timeout and recovery. Defaults include Zstandard
IPC compression, hydrated dictionaries and 1,000 in-flight batches. A flush
runs after earlier submissions, which may be waiting for capacity.

### Avro (Beta)

Pass the table name and the Avro JSON writer schema to `CreateAvroStream` or set
`TableProperties.AvroSchema` at stream creation. The schema is validated once.
Encode each datum using the same schema. The SDK accepts binary datums without
container headers. Object serialization remains the application's responsibility.

## Authentication

| Method | When to use it |
| --- | --- |
| `StreamAuth.OAuth(clientId, clientSecret)` | Service principal with a client secret |
| `StreamAuth.Federated` or `FederatedAsync` | Exchange a fresh identity provider token. Supply the service principal client ID for workload identity federation or omit it for account-level federation. |
| `StreamAuth.Headers` or `HeadersAsync` | Provide request metadata with `IHeadersProvider` or `IAsyncHeadersProvider` |
| `StreamAuth.PersonalAccessToken(token)` | Private Preview for enabled workspaces. Requires a token scoped to `zerobus`. Unsupported on Arrow Flight. |

The [JSON example](https://github.com/databricks/zerobus-sdk/tree/main/dotnet/examples/JsonSingle) reads a fresh token from
`DATABRICKS_OIDC_TOKEN_FILEPATH` for federation when set. OAuth and federation use
the workspace URL. The SDK caches exchanged tokens by table and identity.
A token passed to an async provider factory controls the provider's lifetime,
including future reconnects from streams sharing that authentication value.

Providers can run on SDK threads during creation and recovery. Keep them
thread-safe and bound their execution time. Never block on a stream, close it,
or dispose it from its own provider. Throw a retryable `ZerobusException` for
temporary failures. Other exceptions stop the operation. Keep secrets out of
error messages.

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
| `ApplicationName` | Append your application name to the user agent |
| `SdkIdentifier` | Override `zerobus-sdk-dotnet/<version>` when building another SDK |
| `ConnectionPerStream` | Use a dedicated gRPC connection per stream by default. Pass `false` for a shared connection. |
| `TokenCacheEnabled` | Cache exchanged tokens by default |
| `TokenRefreshBuffer` | Refresh up to five minutes before expiry. `TimeSpan.Zero` disables proactive refresh. |
| `LoggerFactory` | Send process-wide SDK events to an `ILoggerFactory` you own |
| `TlsCaCertificatePem`, `TlsCaCertificateFile` | Trust additional CAs. Repeat for multiple issuers. |
| `TlsClientIdentityPem`, `TlsClientIdentityFiles` | Set the client certificate chain and matching private key for mutual TLS |
| `TlsDomainName` | Override the gRPC server name used for SNI and certificate verification |
| `WithoutNativeRoots` | Trust only the supplied CAs |
| `DisableTls` | Use plaintext for local tests only. Incompatible with custom TLS settings. |

TLS is on by default and uses the operating system's trust roots. The gRPC
client rechecks certificate files when reconnecting. The JSON example accepts
an optional `ZEROBUS_CA_FILE`. The gRPC settings do not configure the workspace
OAuth endpoint.

### HTTP proxies

Set proxy variables before starting the application. The native gRPC client
checks `grpc_proxy`, `https_proxy`, then `http_proxy`. Lowercase takes priority
over uppercase for each variable. Set `no_grpc_proxy` or `no_proxy` to a
comma-separated list of host suffixes, or `*` to bypass the proxy entirely.
See [HTTP proxy support](https://github.com/databricks/zerobus-sdk/blob/main/README.md#http-proxy-support).

### Stream limits and recovery

Use `StreamConfigurationOptions.Default with { ... }` for JSON, protobuf and Avro.
The typed factory sets the record format. Leave nullable options unset for
native defaults. Durations take nonnegative whole milliseconds unless specified.

| Option | Default and behavior |
| --- | --- |
| `MaxInflightRequests` | 1,000,000. Accepts 1 through 2,147,483,647. A full queue applies backpressure. |
| `MaxIngestPayloadBytes` | 10,420,224 bytes per call, counting UTF-8 JSON or the supplied binary data across the batch. A larger call fails before queueing. Use a positive limit. The server's 10 MiB request limit still applies. |
| `Recovery` | Enabled. Automatically reconnects after transient failures. |
| `RecoveryRetries`, `RecoveryTimeout` | Four retries, with a 15-second timeout per attempt |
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

Await asynchronous methods inside the error handler's scope. Invalid arguments
can fault the task. Native failures carry `ZerobusException.ErrorCode`,
`IsRetryable`, `RawMessage` and an optional numeric `GrpcCode`.
Use the structured fields to decide what to do.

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
   the source. Offsets restart on the replacement. Alternatively, read
   `GetUnackedRecords` and send the records to a new stream, for example after
   rotating a token. Flush the replacement and dispose both handles.
4. **For Arrow**, `RecreateArrowStreamAsync` replays a snapshot. The source
   remains intact, so recreating it twice can duplicate data. Dispose each
   `RecordBatch` returned by `GetUnackedBatches`. For IPC use
   `GetUnackedIpcBatches`.

An acknowledgment may be lost after a write succeeds. Plan for at-least-once
delivery and deduplicate using an application key if necessary.

Cancellation of a read or wait stops the managed wait. It does not retract a
submission or cancel a native write. Create, recreate, ingest and close check
cancellation before submission and report the actual result once submitted.
Close rejects new writes and keeps the handle available for recovery until disposal.

## Logs and metrics

Pass `LoggerFactory(factory)` to route native events to the `Databricks.Zerobus`
category. Without a registration, native logging uses stderr. The sink is
process-wide and includes SDKs without their own registration. Use the same
factory for overlapping registrations. The first registration selects the native
minimum level. A background worker drains a 1,024-entry queue. Slow loggers can
lose events. Keep the factory alive while the SDK is in use. Callback and
cleanup failures also go to `System.Diagnostics.Trace`.

Call `GetStats()` on ordinary and Arrow streams to inspect in-flight records,
the last acknowledged offset, reconnects and the last error. A snapshot leaves
recovery data intact.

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
The [test layout and prerequisites](https://github.com/databricks/zerobus-sdk/blob/main/dotnet/CONTRIBUTING.md#testing)
cover both .NET targets, the gRPC and Flight mocks, and NuGet validation.

## Upgrade from 0.1

Use typed streams and `StreamAuth`. Replace properties ending in `Ms` with
`TimeSpan` values, for example `FlushTimeout = TimeSpan.FromMinutes(2)`.
The untyped stream, millisecond properties and old credential overloads are
deprecated until 2.0.0. Handle close errors explicitly, skip empty ordinary
batches and reject embedded zeros in text inputs. See the
[release notes](https://github.com/databricks/zerobus-sdk/tree/main/dotnet)
for other changes to retry timing and native builds.
