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
A stream keeps a shared connection through recovery. With a dedicated
connection, an open attempt that times out after its stream RPC started on a
connection that was up at that moment makes the stream dial a new one.
Unacknowledged records are resent in order either way, so ordering within the
stream is unchanged.

## Producer id

To send a producer id, the name of the application or component that writes
the data, pass `WithProducerID`. Unlike `WithApplicationName`, which names the
client software and its version (for example `my-app/1.0`), the producer id is
a stable name for the writer, with no version:

```go
sdk, err := zerobus.New(serverEndpoint, workspaceURL,
    zerobus.WithProducerID("orders-writer"),
    zerobus.WithApplicationName("my-app/1.0"))
```

The SDK sends it in the gRPC user-agent header, right after the SDK prefix.
The SDK's part of the value is
`zerobus-sdk-go-purego/<version> producer/orders-writer my-app/1.0`; grpc-go
adds its own token after it. The id is trimmed; a blank id means no producer id,
and the last `WithProducerID` wins. A trimmed id longer than 128 bytes, or with
a byte other than an ASCII letter, digit or one of ``!#$%&'*+-.^_`|~/``, makes
`New` return a non-retryable error. A `user-agent` value returned by a
`HeadersProvider` is not sent.

## Authentication

`CreateStream` uses Unity Catalog OAuth client-credentials.
For custom auth, use `HeadersProvider` with `CreateStreamWithProvider`. A
`user-agent` value returned by a `HeadersProvider` is not sent:

```go
stream, err := sdk.CreateStreamWithProvider(ctx, "catalog.schema.table",
    myProvider, zerobus.WithProto(descriptorProto))
```

`NewStaticHeadersProvider` returns fixed headers for tests or external credentials.

For every `HeadersProvider`, on streams and unary calls, give the value of a key
that ends in `-bin` (in any case) as standard base64, padded or unpadded, with no
surrounding spaces. The SDK decodes it and sends the bytes. Invalid base64 fails
stream creation or the unary call without retry. On a stream reconnect, it ends
the stream.

When the server rejects credentials, the SDK calls the provider's `Invalidate`.
On the first open, the SDK retries once so a refreshed credential can be sent,
provided the first-open retry budget has a retry left. The built-in PAT provider
is an exception: its credential cannot be refreshed, so it is never retried
after an authentication rejection.

### Personal access token (Private Preview)

> **Private Preview, opt-in.** PAT authentication for Zerobus requires
> server-side enablement. The API in this section is compiled only with the
> `zerobus_pat` build tag; a build without the tag behaves exactly as if PAT
> support did not exist.

To opt in, add the tag to every `go` command that builds your program:

```bash
go build -tags zerobus_pat ./...
go test -tags zerobus_pat ./...
```

`-tags` takes a comma-separated list, so add `zerobus_pat` to any tags your
build already sets. Without the tag, `CreateStreamWithPersonalAccessToken` and
`NewPersonalAccessTokenHeadersProvider` do not exist and a call to either fails
to compile. pkg.go.dev and `go doc` build documentation without custom tags, so
they don't list these two functions; this section and the doc comments in
`zerobus/pat.go` describe them.

Use `CreateStreamWithPersonalAccessToken` to authenticate with a Databricks
personal access token (PAT). Create the PAT with the `zerobus` API scope in the
workspace that the Zerobus endpoint belongs to. The SDK sends it as a bearer
token when it creates or recovers a stream. It does not exchange, cache, or
refresh the token. Once the token expires or is revoked, creating or recovering
a stream fails with a non-retryable error (`Retryable(err)` reports `false`).
The SDK does not retry that failure, not even with the one-shot
credential-refresh retry available to other streams when their first-open budget
permits it, because a PAT cannot be refreshed. Only the SDK's own PAT provider
skips that retry; a provider you implement keeps it, with or without the tag. With
`WithWaitForReady()`, the rejection at creation is returned by
`CreateStreamWithPersonalAccessToken`; otherwise, and during recovery, it
surfaces on `Flush`, `WaitForOffset`, or the ack callbacks.

```go
token := os.Getenv("DATABRICKS_TOKEN")
stream, err := sdk.CreateStreamWithPersonalAccessToken(ctx, "catalog.schema.table",
    token, zerobus.WithJSON(), zerobus.WithWaitForReady())
if err != nil {
    log.Fatal(err)
}
defer stream.Close()
```

An empty or whitespace-only token, or one containing control or non-ASCII
characters, is rejected before the SDK connects. Validation errors never contain
the token, and the SDK never adds it to errors or logs. PAT authentication does
not use the workspace URL, so the `ucEndpoint` passed to `New` may be an empty
string when you create only PAT streams. OAuth streams (`CreateStream`) still
need it, and so does `FetchProtoDescriptorFromUC`, which PAT authentication does
not cover: it still needs OAuth client credentials. This SDK has no Arrow Flight
ingestion, so PAT authentication applies to its proto and JSON streams.

`NewPersonalAccessTokenHeadersProvider` returns the same provider for
`CreateStreamWithProvider` and `NewUnaryClientWithProvider`; formatting it with
`fmt` redacts the token.

See `examples/json/pat/main.go` for a complete example; run it with
`go run -tags zerobus_pat ./json/pat` from `examples/`.

## Stream open

By default, stream open is asynchronous: `CreateStream` returns after argument
validation while first-open runs in the background, and terminal open failures
surface on `Flush`/`WaitForOffset`/ack callbacks. Values from the creation
context propagate to the connection and later reconnects, but cancellation and
deadlines are detached because first-open outlives the call.

Pass `WithWaitForReady()` to make `CreateStream`,
`CreateStreamWithPersonalAccessToken` (`zerobus_pat` build tag), or
`CreateStreamWithProvider` block until first-open succeeds or fails. In this
mode, the creation context directly bounds token resolution, handshake, retry
backoff, and every attempt before success. Cancellation is detached after the
first successful open, so it does not terminate the live stream.

## OAuth tokens for other clients

`GetToken` mints the same table-scoped OAuth token the SDK uses for its streams and
returns an `OAuthToken` with `AccessToken` and `ExpiresAt` (the zero `time.Time` if the
server reported no lifetime). Use it to authenticate clients of Zerobus' other
[API protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols),
such as REST, OpenTelemetry, MQTT, or Kafka. It doesn't cache: every call mints a new
token, so call it from the client's refresh hook.

For example, a [franz-go](https://github.com/twmb/franz-go) Kafka producer writing to
Zerobus' [Kafka-compatible endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-kafka)
can authenticate with SASL/OAUTHBEARER. franz-go asks for a token on every broker
connection, so the callback reuses one until a minute before it expires:

```go
import (
    "context"
    "sync"
    "time"

    "github.com/twmb/franz-go/pkg/sasl/oauth"
)

var (
    mu  sync.Mutex
    tok zerobus.OAuthToken
)

mechanism := oauth.Oauth(func(ctx context.Context) (oauth.Auth, error) {
    mu.Lock()
    defer mu.Unlock()
    if time.Until(tok.ExpiresAt) < time.Minute {
        fresh, err := zerobus.GetToken(ctx, workspaceURL, tableName, clientID, clientSecret, workspaceID)
        if err != nil {
            return oauth.Auth{}, err
        }
        tok = fresh
    }
    return oauth.Auth{Token: tok.AccessToken}, nil
})
// Pass kgo.SASL(mechanism) to kgo.NewClient.
```

See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the workspace URL and workspace ID, and the Zerobus Kafka documentation linked above
for the rest of the producer setup.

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

Use `errors.Is` to check these error values:

- `ErrClosed`: an operation was rejected because the stream or SDK was closed.
  An ingest rejected after terminal stream failure also matches it.
- `ErrPayloadTooLarge`: a stream or unary request exceeds a configured limit.
- `ErrStreamStillActive`: unacknowledged records were requested on an active stream.
- `ErrStreamRecreated`: `RecreateStream` was called again on a stream that was
  already recreated, or is being recreated.
- `ErrOffsetExhausted`: the stream has no logical offsets left.
- `ErrInvalidArgument`: SDK input validation failed, such as a missing table,
  provider or descriptor, or an invalid header. A server `InvalidArgument`
  status does not match this value.

Use `zerobus.Retryable(err)` to check whether an error is retryable. If the
server returned a gRPC status, `status.FromError(err)` and `status.Code(err)`
from `google.golang.org/grpc/status` can read it through the error chain.
Not all errors carry a gRPC status. For a server status, `st.Code()` is the
server code; `st.Message()` is the full SDK error text.

```go
for _, rec := range records {
    if _, err := stream.IngestRecordOffset(rec); err != nil {
        if errors.Is(err, zerobus.ErrPayloadTooLarge) {
            log.Fatalf("record exceeds the stream limit: %v", err)
        }
        log.Fatalf("ingest (retryable=%t): %v", zerobus.Retryable(err), err)
    }
}
if err := stream.Flush(); err != nil {
    if st, ok := status.FromError(err); ok {
        log.Printf("server status: %s", st.Code())
    }
    log.Fatalf("flush (retryable=%t): %v", zerobus.Retryable(err), err)
}
```

When one of the SDK's own timeouts expires, `status.Code(err)` reports
`codes.DeadlineExceeded`:

- A stream open or reconnect attempt runs past `WithRecoveryTimeout` (retryable).
- A unary attempt runs past `WithUnaryLackOfAckTimeout` (retryable).
- A stream gets no acknowledgment within `WithLackOfAckTimeout` (retryable).
- `Flush`, `WaitForOffset` or `Close` waits past `WithFlushTimeout` (not retryable).

When your own context ends first on a stream call, the error keeps your context's
error and is not reported as `codes.DeadlineExceeded`. A unary call also wraps its
last attempt's error, so `status.Code` can report that attempt's code,
`codes.DeadlineExceeded` included; use `errors.Is(err, ctx.Err())` to detect your own
deadline. Use `status.Code`, not
`errors.Is(err, context.DeadlineExceeded)`, to detect these timeouts: the
lack-of-acknowledgment error does not wrap `context.DeadlineExceeded`. When the
server's own status arrives as an open attempt times out, `status.Code` reports
that status instead. Use `Retryable(err)` to check each error.

## Recovery

Streams reconnect automatically on recoverable failures (default 4 retries).
Disable with `WithRecovery(zerobus.RecoveryDisabled)`.
After close/failure, use `GetUnackedRecords` / `GetUnackedBatches` to replay.
For proto streams, records queued through `IngestJSON*` are returned as
converted protobuf bytes. Replay them through `IngestRecordOffset` /
`IngestRecordsOffset`, not through the `IngestJSON*` methods.

`sdk.RecreateStream(ctx, stream)` does this for you: it opens a new stream with
the table, headers provider and options of a closed or failed stream, and
queues its unacknowledged batches in order. Flush the new stream to wait for
them. A record whose ingest returned an error was never queued, so it is not
replayed. If queuing fails, the new stream is stopped and the old stream keeps its
records, so you can try again. A replay is at-least-once: a record that was
not acknowledged may already be durable. An open stream returns
`ErrStreamStillActive`. A stream can be recreated once: a second
`RecreateStream` of it returns `ErrStreamRecreated`, so recreate from the
newest stream. Close the old stream to release its registration and
connection. Drop references to it when its retained records are no longer
needed. The ack callback is shared and offsets restart at 0. The old stream's
last callbacks can still run while the new stream's callbacks start; the order
within one stream is kept. The old stream can call `OnError` for records that
`RecreateStream` then replays.

```go
if err := stream.Close(); err != nil {
    newStream, err := sdk.RecreateStream(ctx, stream)
    if err != nil {
        log.Fatalf("recreate stream: %v", err)
    }
    defer newStream.Close()
    if err := newStream.Flush(); err != nil {
        log.Fatalf("flush replayed records: %v", err)
    }
}
```

The first-open retry limit and reconnect limit can be set separately. By default
both follow the recovery setting: a retryable first-open failure is retried up
to `WithRecoveryRetries` times when recovery is enabled, and is not retried
when it is disabled. `WithCreateRetries` sets the first-open budget explicitly,
independently of recovery. The reconnect retry count still comes from the
recovery settings; the one difference is that when `WithCreateRetries` is set,
failed first-open attempts are not counted against the reconnect budget of a
stream that pauses right after opening (as in the Rust core), while unset keeps
the earlier accounting. Use it, for example, to fail fast on a refused first
open (a connection pool growing under server pressure) while keeping reconnects
for a stream that did open:

```go
stream, err := sdk.CreateStream(ctx, "catalog.schema.table",
    clientID, clientSecret,
    zerobus.WithJSON(),
    zerobus.WithCreateRetries(0), // no first-open retries; reconnects unaffected
    zerobus.WithWaitForReady(),   // return the first-open result from CreateStream
)
```

Each first-open retry waits as `WithRecoveryBackoff` sets: between the base and
twice it (2 to 4 s by default), or between a longer server `RetryInfo` delay and
twice that. Each attempt is bounded by `WithRecoveryTimeout` (15 s by default).
Both apply even with recovery disabled, so
`WithRecovery(zerobus.RecoveryDisabled), WithCreateRetries(1)` waits 2 to 4 s
before its one retry.

Without `WithWaitForReady()`, the first open runs asynchronously and its
failure is not returned by `CreateStream`. Once the stream has failed, it can
surface through `IngestRecordOffset`, `Flush`, or `WaitForOffset`, or through
the ack callback for queued records. A `Flush` with no queued records can
return before the background open completes.

Recovery and buffering can be tuned with `WithCreateRetries`,
`WithRecoveryRetries`, `WithRecoveryTimeout`, `WithRecoveryBackoff`,
`WithLackOfAckTimeout`, `WithMaxInflight`, `WithMaxBufferedPayloadBytes`,
`WithMaxBatchRecords`, and `WithStreamPausedMaxWait`.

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
  and sends nothing. Field names and types are checked by the server. A
  validation failure returns an `*Error` whose cause is a
  `*ValidationError`; use `errors.As` to get the failed check
  (`ValidationKind`) and the index of the bad record.
- **Size limit:** `WithUnaryMaxPayloadBytes` (default just under the 10 MiB
  service limit) applies to the whole request body, including the JSON array
  brackets and commas. A larger batch fails before any network I/O, with a
  `*ValidationError` of kind `ValidationPayloadTooLarge`. `RecordIndex` is the
  0-based index of the first record that takes the body over the limit.
- **Retries:** a retryable error is retried `WithUnaryRecoveryRetries` times
  (default 4). Each wait includes random jitter and is in [base, 2 × base),
  where base is `WithUnaryRecoveryBackoff` (default 2 seconds, so [2 s, 4 s)).
  If a `ResourceExhausted` rejection has a server `RetryInfo` delay, the wait
  is in [floor, 2 × floor), where floor is the larger of the hint and base.
  A retried batch can be written twice if an earlier attempt reached the server
  (at-least-once). With `WithUnaryRecovery(zerobus.RecoveryDisabled)`, nothing
  is retried, so the SDK never writes a batch twice. One authentication
  rejection (`Unauthenticated` or `PermissionDenied`) invalidates the
  credential and uses one retry; a second one is final. The SDK's personal
  access token provider (`zerobus_pat` build tag) gets no such retry, because
  a PAT cannot be refreshed.
- **Timeout:** `WithUnaryLackOfAckTimeout` (default 60 seconds) bounds each
  attempt, from getting the headers (at most half of it) until the server
  confirms the batch. `ctx` bounds the whole call, including retries and
  backoff.
- **Errors:** a failed call returns `*Error`. Use `Retryable(err)` to check
  whether the last failure was retryable. Validation errors are not retryable,
  and the typed `*ValidationError` cause guarantees nothing was sent.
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
    ├── auth/             HeadersProvider, token cache, UC OAuth, PAT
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
go get github.com/databricks/zerobus-sdk/purego@v0.2.0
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
  heading, invokes `release-purego.yml` here to build, vet, and test the module
  and the examples, each with and without the `zerobus_pat` build tag, and
  scans the `purego/` source. On a real (non-dry) run it then creates the
  GitHub Release with notes taken from `CHANGELOG.md`.
- The Git tag is the version of record. Keep the `version` const in
  `zerobus/sdk.go` (the gRPC user-agent) in sync with it; `release-purego.yml`
  fails when a `purego/v*` tag disagrees.

## Regenerating the protobuf bindings

See `internal/zerobuspb/gen.go`. From this module root:

```
go generate ./...
```
