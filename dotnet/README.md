# Databricks.Zerobus.Ingest.Sdk — .NET SDK

High-performance .NET SDK for streaming data ingestion into Databricks Delta tables using the Zerobus service. Built on the same Rust core as the Go SDK, exposed via P/Invoke (C FFI bindings).

## Requirements

- Consumers: .NET 8 or .NET 10
- Building from source: .NET 10 SDK and a Rust toolchain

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
    clientId,
    clientSecret,
    options);

// 4. Ingest records, then call Flush() once.
for (int id = 1; id <= 100; id++)
{
    stream.IngestRecord($$"""{"id": {{id}}, "message": "Hello"}""");
}
stream.Flush();
```

### Acknowledgments and throughput

Ingestion is asynchronous. `IngestRecord()` and `IngestRecords()` return as soon as the
record or batch is queued; the SDK sends it and tracks its acknowledgment in the background.
Call `Flush()` to wait until everything queued so far is acknowledged—once after a bounded
run, or periodically for a long-running stream. Each ingest also returns an offset.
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
using (var stream = sdk.CreateJsonStream(tableName, clientId, clientSecret, options))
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
stream count (1 to 64):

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
  `Trace.TraceError`. Use `Close()` to observe a close error. A repeated `Dispose()` waits for the
  first one. `DisposeAsync()` also logs close errors and frees the stream.
- Every method except `IsClosed()` also has an async form (`IngestRecordAsync`,
  `IngestRecordsAsync`, `WaitForMessageIdAsync`, `FlushAsync`, `CloseAsync`,
  `GetUnackedRecordsAsync`, `DisposeAsync`), and the creates have `CreateJsonMultiplexedStreamAsync`
  and `CreateProtoMultiplexedStreamAsync`. Invalid arguments fault the returned task. All async
  methods except `DisposeAsync()` take an optional `CancellationToken` as the last argument. An
  already-canceled token prevents the native call. Later cancellation cancels the wait, not the
  native operation: an ingest may still queue records, a close may still close the stream, and a
  create may still succeed. If the create succeeds after cancellation, the SDK closes and frees that
  stream. Cancellation completes the task as canceled (`OperationCanceledException`).
  `ZerobusSdk.Dispose()` does not wait for a pending async create. `Dispose()` and `DisposeAsync()`
  wait for pending async calls; with a pending `FlushAsync` they can wait about twice the flush
  timeout (that flush, then the close's own). From an SDK callback, use async stream create and
  multiplexed methods without waiting on their tasks. Do not call `Dispose()` or `DisposeAsync()`
  there; the managed guard rejects them from a multiplexed ack callback unless already disposed.
  The task of an async call can still complete after `Close()` returns.
- Async ingests have no back-pressure, so limit how many are outstanding; one that waits for
  capacity longer than 30 seconds fails. They can be queued in a different order than the
  calls, an ack can arrive before the task completes, and a failed async ingest is not returned
  by `GetUnackedRecords()`, so keep each record until its task succeeds. The record is copied
  before the call returns. After a canceled async ingest the outcome is unknown: after
  `FlushAsync()` succeeds, the record was either acknowledged or its ingest failed. Do not cancel
  an ingest whose record must not be lost.
- If a sub-stream fails, the stream stops accepting records once a call observes the failure
  (`IsClosed()`). `GetUnackedRecords()` closes the stream if it is still open and returns what
  was not acknowledged; send it on a new stream, plus any batch whose ingest call failed. Every
  call returns the same records, so send them once.

See [`examples/JsonMultiplexed/`](examples/JsonMultiplexed/).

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

Creates a JSON-only stream with OAuth 2.0 client credentials authentication.

```csharp
using var stream = sdk.CreateJsonStream(
    "catalog.schema.table",
    clientId,
    clientSecret,
    options);  // optional, defaults if null
```

#### `CreateProtoStream`

Creates a protobuf-only stream with OAuth 2.0 client credentials authentication.

```csharp
using var stream = sdk.CreateProtoStream(
    "catalog.schema.table",
    descriptorProto,
    clientId,
    clientSecret,
    options);  // optional, defaults if null
```

#### `CreateStream`

Creates the legacy untyped stream with OAuth 2.0 client credentials authentication.
Use this only when you intentionally need access to both JSON and protobuf overloads.
The SDK now validates the `RecordType`/`DescriptorProto` combination before calling Rust.

```csharp
using var stream = sdk.CreateStream(
    new TableProperties("catalog.schema.table"),
    clientId,
    clientSecret,
    options);  // optional, defaults if null
```

#### `CreateJsonStreamWithHeadersProvider`

Creates a JSON-only stream with custom authentication headers.

```csharp
using var stream = sdk.CreateJsonStreamWithHeadersProvider(
    "catalog.schema.table",
    new MyHeadersProvider(),
    options);  // optional
```

#### `CreateProtoStreamWithHeadersProvider`

Creates a protobuf-only stream with custom authentication headers.

```csharp
using var stream = sdk.CreateProtoStreamWithHeadersProvider(
    "catalog.schema.table",
    descriptorProto,
    new MyHeadersProvider(),
    options);  // optional
```

#### `CreateStreamWithHeadersProvider`

Creates a stream with custom authentication headers.

```csharp
using var stream = sdk.CreateStreamWithHeadersProvider(
    new TableProperties("catalog.schema.table"),
    new MyHeadersProvider(),
    options);  // optional
```

#### `CreateJsonMultiplexedStream` / `CreateProtoMultiplexedStream` (Beta)

Creates a multiplexed stream of `streamCount` sub-streams (1 to 64). See
[Multiplexed streams](#multiplexed-streams-beta).

```csharp
JsonZerobusMultiplexedStream CreateJsonMultiplexedStream(
    string tableName, StreamAuth auth, int streamCount, MultiplexedStreamOptions? options = null);
ProtoZerobusMultiplexedStream CreateProtoMultiplexedStream(
    string tableName, ReadOnlyMemory<byte> descriptorProto, StreamAuth auth, int streamCount,
    MultiplexedStreamOptions? options = null);
```

`CreateJsonMultiplexedStreamAsync` and `CreateProtoMultiplexedStreamAsync` take the same
arguments plus an optional last `CancellationToken`, and return a `Task`.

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

### `ZerobusStream`

The untyped stream remains available for advanced callers. Thread-safe.

#### `IngestRecord`

Ingests a single record and returns its assigned offset. The record is queued for background
sending and acknowledgment. With this untyped API, JSON streams must set
`RecordType.Json` and use the string overloads; protobuf streams must provide
`DescriptorProto` and use the byte-oriented overloads.

```csharp
var jsonOptions = options with { RecordType = RecordType.Json };
using var jsonStream = sdk.CreateStream(
    new TableProperties("catalog.schema.json_table"),
    clientId,
    clientSecret,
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
    clientId,
    clientSecret,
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
`Dispose()` frees native resources and should be called when recovery work is done.
`using` calls `Dispose()` automatically. With an ack callback, `Close()`, `CloseAsync()` and
`Dispose()` also wait up to `CallbackMaxWaitTime` for pending callbacks.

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

### `JsonZerobusMultiplexedStream` and `ProtoZerobusMultiplexedStream` (Beta)

Both have `IngestRecord[Async]` (→ `long`), `IngestRecords[Async]` (→ `long?`),
`GetUnackedRecords[Async]`, `WaitForMessageId[Async]`, `Flush[Async]`, `Close[Async]`,
`IsClosed()`, `Dispose()` and `DisposeAsync()`. `MultiplexedStreamOptions`
holds `Options` (a `StreamConfigurationOptions`) and `AckCallback`. See
[Multiplexed streams](#multiplexed-streams-beta).

```csharp
public interface IMultiplexedAckCallback
{
    void OnAck(long messageId);
    void OnError(long messageId, string errorMessage);
}
```

### `StreamAuth`

The authentication value for the stream create functions that take one (Beta), with two
variants. `StreamAuth.OAuth` mints its token from the SDK's workspace URL, so the SDK needs
`ZerobusSdkBuilder.UnityCatalogUrl`.

```csharp
var oauth = StreamAuth.OAuth(clientId, clientSecret);
var custom = StreamAuth.Headers(new CustomHeadersProvider());
```

A value is immutable and can be used for several streams. `ToString()` never shows the client
secret. The set of variants is fixed: code outside the SDK cannot add new ones.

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
| `MaxInflightRequests`       | 1,000,000 | Backpressure control         |
| `Recovery`                  | `true`    | Auto-recovery on failures    |
| `RecoveryTimeoutMs`         | 15,000    | Timeout per recovery attempt |
| `RecoveryBackoffMs`         | 2,000     | Base delay between retry attempts (ms); plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s |
| `RecoveryRetries`           | 4         | Max recovery attempts        |
| `ServerLackOfAckTimeoutMs`  | 60,000    | Server ack timeout           |
| `FlushTimeoutMs`            | 300,000   | Flush timeout (5 min)        |
| `RecordType`                | `Proto`   | Proto / Json / Unspecified   |
| `StreamPausedMaxWaitTimeMs` | `null`    | Graceful close wait time     |
| `AckCallback`               | `null`    | Ack/error callback (Beta); see [Ack callback](#ack-callback-beta) |
| `CallbackMaxWaitTime`       | `null`    | Close wait for pending callbacks (`null` = 5,000 ms, `Timeout.InfiniteTimeSpan` = no limit) (Beta) |

Typed factories set `RecordType` automatically. You only need to set it manually when using
the untyped `CreateStream` or `CreateStreamWithHeadersProvider` APIs.

### Error Handling

Errors throw `ZerobusException` with an `IsRetryable` property:

```csharp
try
{
    long offset = stream.IngestRecord(data);
}
catch (ZerobusException ex) when (ex.IsRetryable)
{
    // Transient error — SDK auto-recovers when Recovery is enabled.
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
2. Runs `cargo build --release` in the `zerobus-ffi` crate
3. Copies the shared library (`.dylib` / `.so` / `.dll`) to `src/Zerobus/runtimes/<RID>/native/`
4. Skips the rebuild if the library is already up to date

### Manual Build

You can also run the script directly:

```bash
cd dotnet
./build_native.sh           # Build for current platform
./build_native.sh --force   # Force rebuild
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

Unit tests are isolated and do not require the native library:

```bash
dotnet test tests/Zerobus.Tests
```

### Integration Tests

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
│       ├── ZerobusException.cs                # Error type with IsRetryable
│       ├── IHeadersProvider.cs                # Custom auth interface
│       ├── IAckCallback.cs                    # Ack callback interface (Beta)
│       ├── StreamAuth.cs                      # OAuth / headers-provider auth (Beta)
│       ├── MultiplexedStreamOptions.cs        # Mux options + mux ack callback (Beta)
│       ├── IMultiplexedAckCallback.cs         # Mux ack callback interface (Beta)
│       ├── TypedZerobusMultiplexedStream.cs   # Json/Proto multiplexed streams (Beta)
│       ├── ZerobusMultiplexedStream.cs        # Internal mux core (lifetime lock)
│       ├── RecordType.cs                      # Proto / Json / Unspecified enum
│       ├── StreamConfigurationOptions.cs      # Config record with defaults
│       ├── TableProperties.cs                 # Table name + optional descriptor
│       ├── Properties/
│       │   └── AssemblyInfo.cs
│       └── Native/                            # P/Invoke layer (internal)
│           ├── NativeBindings.cs              # Raw DllImport declarations
│           ├── NativeInterop.cs               # Safe wrappers + marshalling
│           ├── HeadersProviderBridge.cs       # Managed→native callback bridge
│           └── AckCallbackRegistry.cs         # Ack callback registry + trampolines
├── tests/
│   ├── Zerobus.Tests/                         # Unit tests (NUnit)
│   └── Zerobus.IntegrationTests/              # Integration tests (NUnit + gRPC mock)
│       ├── Zerobus.IntegrationTests.csproj
│       ├── IntegrationTestBase.cs             # Shared mock-server setup
│       ├── StreamCreationIntegrationTests.cs  # Stream creation
│       ├── IngestionIntegrationTests.cs       # Ingestion and flush
│       ├── LifecycleRecoveryIntegrationTests.cs # Close, dispose and recovery
│       ├── HeadersProviderIntegrationTests.cs # Custom headers provider
│       ├── AckCallbackIntegrationTests.cs     # Ack callback (Beta)
│       ├── MockZerobusServer.cs               # Mock gRPC server
│       ├── TestHelpers.cs                     # Fixtures, response builders, interceptor
│       └── Protos/
│           └── zerobus_service.proto          # Proto definition for gRPC stubs
└── examples/
    ├── JsonSingle/                            # Single JSON record ingestion
    ├── JsonBatch/                             # Batch JSON record ingestion
    ├── ProtoSingle/                           # Single protobuf record ingestion
    ├── JsonAckCallback/                       # Ack callback (Beta)
    ├── JsonMultiplexed/                       # Multiplexed stream (Beta)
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
