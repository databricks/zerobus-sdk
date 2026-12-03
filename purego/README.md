# Zerobus pure-Go SDK

A native pure-Go Zerobus ingestion SDK.

## Requirements

PureGo requires Go 1.25 or later.

## Quick start

In these snippets, `serverEndpoint` is your Zerobus server endpoint and `workspaceURL` is your
workspace URL. See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the format on each cloud.

```go
import "github.com/databricks/zerobus-sdk/purego/zerobus"

sdk, err := zerobus.New(
    serverEndpoint,
    workspaceURL,
)
if err != nil {
    log.Fatal(err)
}
defer sdk.Close()

stream, err := sdk.CreateStream(ctx, "catalog.schema.table",
    clientID, clientSecret, zerobus.WithJSON())
if err != nil {
    log.Fatal(err)
}
defer stream.Close()
```

## Ingesting data

Ingestion is asynchronous. `IngestRecordOffset` queues records and returns quickly.
Use **loop-then-`Flush()`**; avoid per-record waits in hot paths.

```go
for _, rec := range records {
    if _, err := stream.IngestRecordOffset(rec); err != nil { // queue only
        log.Fatal(err)
    }
}
if err := stream.Flush(); err != nil { // wait once for all pending acks
    log.Fatal(err)
}
```

For continuous streams, flush periodically or use `WithAckCallback`.
Prefer `IngestRecordsOffset` in hot paths.

Use per-record `WaitForOffset` only for low-volume strict confirmation flows.

Use `IngestRecordOffsetContext` / `IngestRecordsOffsetContext` to bound admission wait time.

## Multiple streams and connections

Each stream gets its own gRPC connection by default, so concurrent streams do
not compete for one HTTP/2 connection. To multiplex many smaller, low-throughput
streams over one shared connection, pass `WithConnectionPerStream(false)`:

```go
sdk, err := zerobus.New(serverEndpoint, workspaceURL,
    zerobus.WithConnectionPerStream(false))
```

Pass `WithConnectionPerStream(true)` to select dedicated connections explicitly.
A stream keeps its assigned connection through recovery, so ordering within
that stream is unchanged.

## Authentication

`CreateStream` uses Unity Catalog OAuth client-credentials.
For custom auth, use `HeadersProvider` with `CreateStreamWithProvider`:

```go
stream, err := sdk.CreateStreamWithProvider(ctx, "catalog.schema.table",
    myProvider, zerobus.WithProto(descriptorProto))
```

`NewStaticHeadersProvider` returns fixed headers for tests or external credentials.

By default, stream open is asynchronous: `CreateStream` returns after argument
validation while first-open runs in the background, and terminal open failures
surface on `Flush`/`WaitForOffset`/ack callbacks. Values from the creation
context propagate to the connection and later reconnects, but cancellation and
deadlines are detached because first-open outlives the call.

Pass `WithWaitForReady()` to make `CreateStream` /
`CreateStreamWithProvider` block until first-open succeeds or fails. In this
mode, the creation context directly bounds token resolution, handshake, retry
backoff, and every attempt before success. Cancellation is detached after the
first successful open, so it does not terminate the live stream.

## Record types

- **Protocol Buffers** (default): `WithProto(descriptorProto)`.
- **JSON**: `WithJSON()`.

`IngestJSONOffset` and `IngestJSONRecordsOffset` queue JSON directly on JSON
streams and convert it to protobuf on proto streams.

## Dynamic proto with UC schema fetch

Fetch the table schema explicitly, then create a regular proto stream. The
stream can accept either protobuf bytes or JSON converted at ingest time.

> **Fetch the descriptor once and reuse it.** `FetchProtoDescriptorFromUC`
> performs a Unity Catalog request on every call and the SDK does not cache the
> result. Call it once per table at startup, hold on to the returned bytes, and
> pass them to `WithProto` for every stream you open on that table. Fetch again
> only when the table schema changes. Calling it per stream — or per record —
> puts a UC round-trip on your ingestion path.

UC schema conversion rejects nullable array/map fields and collections that
allow null elements or values because protobuf cannot preserve those
distinctions. JSON ingestion also rejects explicit `null` collection fields.

```go
// Fetch once at startup, then reuse `descriptor` for every stream on this table.
descriptor, err := sdk.FetchProtoDescriptorFromUC(
    ctx,
    "catalog.schema.table",
    clientID,
    clientSecret,
)
if err != nil {
    log.Fatal(err)
}

stream, err := sdk.CreateStream(
    ctx,
    "catalog.schema.table",
    clientID,
    clientSecret,
    zerobus.WithProto(descriptor),
)
if err != nil {
    log.Fatal(err)
}
defer stream.Close()

for _, rec := range records {
    if _, err := stream.IngestJSONOffset([]byte(rec)); err != nil { // queue only
        log.Fatal(err)
    }
}
if err := stream.Flush(); err != nil { // wait once at the end
    log.Fatal(err)
}
```

See `examples/dynamic/single/main.go` for a complete example.

`ColumnsFromDescriptor` reports which columns a descriptor declares, without
parsing the protobuf yourself:

```go
columns, err := zerobus.ColumnsFromDescriptor(descriptor)
if err != nil {
    log.Fatal(err)
}
if _, ok := columns["event_id"]; !ok {
    log.Fatal("table has no event_id column")
}
```

Only top-level fields are columns; the fields of a nested `STRUCT` belong to
that column's value.

To skip JSON conversion while retaining UC schema discovery, build dynamic
protobuf messages from the stream descriptor:

```go
descriptor := stream.MessageDescriptor()
idField := descriptor.Fields().ByName("id")

for _, id := range ids {
    message := dynamicpb.NewMessage(descriptor)
    message.Set(idField, protoreflect.ValueOfInt32(int32(id)))
    record, err := proto.Marshal(message)
    if err != nil {
        log.Fatal(err)
    }
    if _, err := stream.IngestRecordOffset(record); err != nil {
        log.Fatal(err)
    }
}
if err := stream.Flush(); err != nil {
    log.Fatal(err)
}
```

See `examples/dynamic/proto/main.go` for a complete example.

Dynamic JSON follows protobuf JSON value rules:

- `DATE` is days since 1970-01-01.
- `TIMESTAMP` is UTC microseconds since the Unix epoch.
- `TIMESTAMP_NTZ` is local-wall-clock microseconds since 1970-01-01, with no
  timezone.
- `BINARY` is a base64-encoded string.
- `DECIMAL` is a string, such as `"123.45"`.
- `VARIANT` is a string containing JSON text.
- `BIGINT` values above 2^53 should be strings to avoid JSON-number precision
  loss.
- `STRUCT`, `ARRAY`, and `MAP` use JSON objects, arrays, and objects.
- Unknown JSON fields are rejected; conversion fails the ingest call rather
  than dropping them.

## Error handling

Operations return `*Error`. Use `Retryable(err)` to check retryability:

```go
if _, err := stream.IngestRecordOffset(rec); err != nil {
    if zerobus.Retryable(err) {
        // retryable
    } else {
        // non-retryable
    }
}
```

## Recovery

Streams reconnect automatically on recoverable failures (default 4 retries).
Disable with `WithRecovery(zerobus.RecoveryDisabled)`.
After close/failure, use `GetUnackedRecords` / `GetUnackedBatches` to replay.
For proto streams, records queued through `IngestJSON*` are returned as
converted protobuf bytes. Replay them through `IngestRecordOffset` /
`IngestRecordsOffset`, not through the `IngestJSON*` methods.

Recovery and buffering can be tuned with `WithRecoveryRetries`,
`WithRecoveryTimeout`, `WithRecoveryBackoff`, `WithLackOfAckTimeout`,
`WithMaxInflight`, `WithMaxBufferedPayloadBytes`, `WithMaxBatchRecords`, and
`WithStreamPausedMaxWait`.

## Unary ingestion (sparse traffic)

A unary client sends each batch in one `InsertRecords` request and returns once
the batch is durable. It opens no stream, so there is nothing to flush or close.

**Choose by traffic pattern:**

- **Use a stream** when records arrive continuously or at high volume. A stream
  keeps many records in flight, so its throughput does not depend on the round
  trip time. This is the right default.
- **Use a unary client** only for sparse traffic, such as a few batches per
  minute, where keeping a stream open is not worth it. Each call waits for the
  server, so a loop of unary calls sends one batch per round trip.
- Never send one record per unary call in a loop. Collect the records you have
  and send them in one `IngestRecords` call. `IngestRecord` sends one record
  as a batch of one; prefer `IngestRecords`.

```go
client, err := sdk.NewUnaryClient("catalog.schema.orders",
    clientID, clientSecret, zerobus.WithUnaryJSON())
if err != nil {
    log.Fatal(err)
}

// One call for the whole batch; it returns once every record is durable.
if _, err := client.IngestRecords(ctx, batch); err != nil {
    log.Fatal(err)
}
```

Create the client once per table and reuse it. `NewUnaryClient` sends nothing;
the connection opens on the first call. For custom auth, use
`NewUnaryClientWithProvider` with a `HeadersProvider`. `WithUnaryJSON()` is
required: unary calls support only JSON. A `UnaryClient` is safe for concurrent
use, and concurrent calls run in parallel. It has no `Close`: `sdk.Close()`
releases its connection, and later non-empty calls fail with a non-retryable
error.

How a call behaves:

- **All-or-nothing:** one invalid record rejects the whole batch.
- **Validation:** every record must be valid UTF-8 and exactly one JSON
  object. Otherwise the call fails, names the 0-based index of a bad record,
  and sends nothing. Field names and types are checked by the server.
- **Size limit:** `WithUnaryMaxPayloadBytes` (default just under the 10 MiB
  service limit) applies to the whole request body, including the JSON array
  brackets and commas. A larger batch fails before any network I/O.
- **Retries:** a retryable error is retried `WithUnaryRecoveryRetries` times
  (default 4), `WithUnaryRecoveryBackoff` apart (default 2 seconds). A retried
  batch can be written twice if an earlier attempt reached the server
  (at-least-once). With `WithUnaryRecovery(zerobus.RecoveryDisabled)`, nothing
  is retried, so the SDK never writes a batch twice. One authentication
  rejection (`Unauthenticated` or `PermissionDenied`) invalidates the
  credential and uses one retry; a second one is final.
- **Timeout:** `WithUnaryLackOfAckTimeout` (default 60 seconds) bounds each
  attempt, from getting the headers (at most half of it) until the server
  confirms the batch. `ctx` bounds the whole call, including retries and
  backoff.
- **Errors:** a failed call returns `*Error`. Use `Retryable(err)` to check
  whether the last failure was retryable. Validation errors are not retryable.
  A headers provider error that implements `IsRetryable() bool` is retried if
  it returns true. Other provider errors are retried unless they carry a
  terminal gRPC status or wrap a context error; an attempt timeout is retried.
  When `ctx` is done, the error wraps `ctx.Err()` and is not retryable. After
  `SDK.Close`, calls with a non-empty batch fail with a non-retryable error,
  also a call in flight. An error from a call that was sent does not prove
  that nothing was written: resending the batch can write it twice.
- **Result:** a successful call returns a non-nil `*UnaryIngestResult`, and a
  failed call returns `nil`. It has no fields yet: the server returns no data.
- **Empty batch:** succeeds at once and sends nothing.

**Connection:** all unary clients of one SDK share one HTTP/2 connection,
separate from streams and not affected by `WithConnectionPerStream`. While a
call is in flight, the connection sends keepalive pings, so a connection that
dropped silently between calls is detected and the retry reconnects.

**Settings:** `WithUnaryJSON`, `WithUnaryRecovery`, `WithUnaryRecoveryRetries`,
`WithUnaryRecoveryBackoff`, `WithUnaryLackOfAckTimeout`, and
`WithUnaryMaxPayloadBytes`, with the same defaults as streams. A zero
`WithUnaryRecoveryRetries` turns retries off; a negative value uses the
default. A zero or negative value for the other settings uses the default.

See [`examples/json/unary`](examples/json/unary/main.go) for a complete program.

## Package layout

```
purego/
├── zerobus/              PUBLIC API: SDK, Stream, UnaryClient, options, errors
└── internal/
    ├── stream/           generic ingestion core (buffer, watermark, supervisor)
    ├── transport/        gRPC connection, TLS, EphemeralStream handshake, InsertRecords call
    ├── auth/             HeadersProvider, token cache, UC OAuth
    ├── schema/           UC schema -> protobuf descriptor conversion
    ├── ucschema/         UC REST schema fetch client
    ├── dynamicproto/     JSON -> protobuf runtime conversion
    └── zerobuspb/        generated protobuf bindings
```

## Releasing

PureGo is distributed as a Go module through Git tags; there are no binary
artifacts or package-registry uploads. Releases use `purego/v<version>` tags.
Consumers can install a tagged module with:

```bash
go get github.com/databricks/zerobus-sdk/purego@v0.1.0
```

Cutting a release:

- On the version-bump PR, move `NEXT_CHANGELOG.md` into `CHANGELOG.md` under a
  `## Release v<semver>` heading — the release notes are extracted by matching
  that exact heading — and reset `NEXT_CHANGELOG.md` for the next version.
- Merge the bump PR, then tag its merge commit `purego/v<semver>`. The tag must
  be reachable from `main`.
- Releases are driven from a separate secure release environment rather than
  from this repository: a maintainer there dispatches the `zerobus-sdk-purego`
  workflow with the tag, first with `dry-run` enabled as a rehearsal.
- That workflow validates the tag and the `## Release v<semver>` changelog
  heading, invokes `release-purego.yml` here to build, vet, and test the module,
  and scans the `purego/` source. On a real (non-dry) run it then creates the
  GitHub Release with notes taken from `CHANGELOG.md`.
- The Git tag is the version of record. Keep the `version` const in
  `zerobus/sdk.go` (the gRPC user-agent) in sync with it; `release-purego.yml`
  fails when a `purego/v*` tag disagrees.

## Regenerating the protobuf bindings

See `internal/zerobuspb/gen.go`. From this module root:

```
go generate ./...
```
