# Zerobus C FFI

C Foreign Function Interface bindings for the Zerobus Rust SDK.

## Building

```bash
# Build both static and dynamic libraries
cargo build -p zerobus-ffi --release

# Output:
# target/release/libzerobus_ffi.a    (static library)
# target/release/libzerobus_ffi.so   (Linux dynamic library)
# target/release/libzerobus_ffi.dylib (macOS dynamic library)
# target/release/zerobus_ffi.dll     (Windows dynamic library)
```

The personal access token entry points and multiplexed `CStreamAuthKind_PAT`
(Private Preview, see [Authentication](#authentication)) are available only
with the `pat-auth` feature. It is off by default and can be added to any
build command on this page:

```bash
cargo build -p zerobus-ffi --release --features pat-auth
```

The persistent stream entry points (in development, see
[Persistent streams](#persistent-streams)) are compiled only with the `eos`
feature. It is off by default. The Go SDK build turns it on:

```bash
cargo build -p zerobus-ffi --release --features eos
```

## Cross-compilation

```bash
# Linux ARM64
rustup target add aarch64-unknown-linux-gnu
cargo build -p zerobus-ffi --release --target aarch64-unknown-linux-gnu

# Linux musl (Alpine), x86_64 and ARM64 — cross-compiled with cargo-zigbuild.
# Built with -C target-feature=-crt-static so the libs link musl dynamically,
# which is correct for dynamically-linked Alpine hosts.
cargo install cargo-zigbuild
rustup target add x86_64-unknown-linux-musl aarch64-unknown-linux-musl
RUSTFLAGS="-C target-feature=-crt-static" \
  cargo zigbuild -p zerobus-ffi --release --target x86_64-unknown-linux-musl
RUSTFLAGS="-C target-feature=-crt-static" \
  cargo zigbuild -p zerobus-ffi --release --target aarch64-unknown-linux-musl

# macOS ARM64 (Apple Silicon)
rustup target add aarch64-apple-darwin
cargo build -p zerobus-ffi --release --target aarch64-apple-darwin

# Windows
rustup target add x86_64-pc-windows-gnu
cargo build -p zerobus-ffi --release --target x86_64-pc-windows-gnu
```

## Usage

### Persistent streams

**In development:** the persistent stream API can change in a minor release.

A persistent (Eos) stream keeps its identity and committed offset on the
server, so you can resume it after a restart. The entry points are exported
only when the library is built with `--features eos`. `zerobus.h` declares
them only when `ZEROBUS_EOS` is defined before it is included. The prebuilt
FFI release libraries do not include them.

| Operation | Entry points |
|-----------|--------------|
| Create or resume | `zerobus_sdk_create_persistent_stream`, `zerobus_sdk_create_persistent_stream_with_headers_provider` |
| Ingest | `zerobus_persistent_stream_ingest_{proto,json}_record`, `zerobus_persistent_stream_ingest_{proto,json}_records` |
| Confirm and close | `zerobus_persistent_stream_flush`, `zerobus_persistent_stream_wait_for_offset`, `zerobus_persistent_stream_close`, `zerobus_persistent_stream_is_closed`, `zerobus_persistent_stream_free` |
| Identity | `zerobus_persistent_stream_id`, `zerobus_persistent_stream_resume_watermark` |

Pass NULL as `resume_stream_id` to create a stream, or a saved stream ID to
resume it. A resumed stream numbers its offsets from the resume watermark plus
one. Only JSON and compiled protobuf records are supported.

### Authentication

JSON and protobuf streams authenticate in one of three ways, each with a
synchronous and an asynchronous entry point:

| Authentication | Entry points |
|----------------|--------------|
| OAuth (service principal client ID and secret) | `zerobus_sdk_create_stream`, `zerobus_sdk_create_stream_async` |
| Custom headers provider callback | `zerobus_sdk_create_stream_with_headers_provider`, `zerobus_sdk_create_stream_with_headers_provider_async` |
| Personal access token (Private Preview, `pat-auth` feature) | `zerobus_sdk_create_stream_with_pat`, `zerobus_sdk_create_stream_with_pat_async`; for multiplexed streams, `CStreamAuthKind_PAT` in `CStreamAuth` |

A headers provider callback reports a temporary failure when it stores the
message from `zerobus_alloc_retryable_error_message` in `CHeaders.error_message`;
the SDK retries it when recovery is enabled. A message from
`zerobus_alloc_cstring` still reports a permanent, non-retryable error.

**Private Preview:** PAT authentication for Zerobus requires server-side
enablement and is opt-in at build time. The two entry points are exported only
when the library is built with `--features pat-auth`, and `zerobus.h` declares
them only when `ZEROBUS_PAT_AUTH` is defined before it is included; the
prebuilt release libraries do not include them. Create the PAT with the
`zerobus` API scope in the workspace the Zerobus endpoint belongs to. It is
sent as a bearer token and cannot be refreshed, so once it expires or is
revoked, creating or recovering the stream fails with a non-retryable
authentication error (`is_retryable == false`). That failure is immediate: the
one-shot credential-refresh retry that OAuth streams get at creation is
skipped, because a PAT cannot be refreshed. The workspace URL is not used for
PAT streams; `zerobus_sdk_builder_unity_catalog_url` can be omitted (or NULL
passed as `zerobus_sdk_new`'s `unity_catalog_url`). PATs are not available for
Arrow Flight streams yet: use `zerobus_sdk_create_arrow_stream` (OAuth) or
`zerobus_sdk_create_arrow_stream_with_headers_provider` for those.

### Go (CGO with static library)

```go
/*
#cgo LDFLAGS: -L${SRCDIR}/lib -lzerobus_ffi -ldl -lpthread -lm
#include "zerobus.h"
*/
import "C"
```

### C# (P/Invoke with dynamic library)

```csharp
[DllImport("zerobus_ffi", CallingConvention = CallingConvention.Cdecl)]
private static extern IntPtr zerobus_sdk_new(string endpoint, string ucUrl, ref CResult result);
```

### C++

```cpp
#include "zerobus.h"

// Link with -lzerobus_ffi
```

### SDK connection ownership

Each JSON/protobuf stream uses a dedicated gRPC connection by default. To
restore shared HTTP/2 multiplexing, configure the builder before consuming it:

```c
CZerobusSdkBuilder *builder = zerobus_sdk_builder_new();
zerobus_sdk_builder_connection_per_stream(builder, false);
```

Arrow Flight streams already use dedicated connections and are unaffected.

HTTP/2 multiplexes logical streams over one TCP connection. On high-throughput
workloads over the public internet, packet loss and TCP retransmissions can
cause head-of-line blocking across every stream on that connection, reducing
aggregate throughput. Dedicated connections isolate that loss. For many
smaller, low-throughput streams, shared multiplexing is recommended to reduce
connection overhead.

### Async stream creation callback

For callers that do not want to block a thread in the synchronous stream
creation functions, use `zerobus_sdk_create_stream_async`,
`zerobus_sdk_create_stream_with_headers_provider_async`, or
`zerobus_sdk_create_stream_with_pat_async` (`pat-auth` feature). Each
validates the request, writes `result`, and queues the work on the Rust
runtime, which invokes a one-shot `CreateStreamAsyncCallback` with either the
created `CZerobusStream*` or a null stream plus a failure `CResult`. The
callback runs on a runtime thread and can run before the scheduling call
returns; `result` is already written by then. A sync create (ordinary,
recreate, Arrow, or persistent) called from an ack, headers, or async
completion callback fails at once with a fixed non-retryable error; use an async create
where one exists, or another thread.

The callback receives a `const CResult*` that is valid only for the duration of
the call, so copy `error_message` if you need to keep it. All string,
descriptor, and config inputs are copied before the async create call returns,
but the `CZerobusSdk*` itself must remain valid until the callback fires.

### Multiplexed streams (Beta)

When one stream is the throughput bottleneck and global ordering is not
required, a multiplexed stream opens several sub-streams to the same table and
routes records round-robin across them. Ordering is preserved only within each
sub-stream. Ingest calls return an opaque message ID instead of an offset:

```c
CResult r = {0};
CStreamConfigurationOptions opts = zerobus_get_default_config();
/* max_inflight_requests is split evenly across the sub-streams and must be
   at least stream_count, or create fails. */
CStreamAuth auth;
memset(&auth, 0, sizeof auth);
auth.struct_size = sizeof(CStreamAuth);
auth.kind = CStreamAuthKind_OAUTH;
auth.client_id = client_id;
auth.client_secret = client_secret;
CZerobusMultiplexedStream *mux = zerobus_sdk_create_multiplexed_stream(
    sdk, "catalog.schema.table", descriptor, descriptor_len, &auth,
    /* stream_count */ 4, &opts,
    /* ack_on_ack, ack_on_error, ack_user_data, free_ack_user_data */
    NULL, NULL, NULL, NULL, &r);
if (mux == NULL) {
    zerobus_free_error_message(r.error_message);
    return;
}

size_t i = 0;
while (i < n) {
    /* Returns once queued; do not wait for each record. */
    r = (CResult){0};
    zerobus_multiplexed_stream_ingest_proto_record(mux, rec[i], rec_len[i], &r);
    if (r.success) { i++; continue; }
    /* rec[i] was not queued. */
    bool retryable = r.is_retryable;
    zerobus_free_error_message(r.error_message);
    if (zerobus_multiplexed_stream_is_closed(mux)) break;
    if (!retryable) { reject_record(i++); continue; }  /* the record is invalid */
    backoff();  /* retryable while the mux is open: try rec[i] again */
}

r = (CResult){0};
bool ok = zerobus_multiplexed_stream_flush(mux, &r);  /* wait once for every ack */
if (!ok) zerobus_free_error_message(r.error_message);
r = (CResult){0};
ok = zerobus_multiplexed_stream_close(mux, &r) && ok;
if (!ok) zerobus_free_error_message(r.error_message);
if (!ok || i < n) {
    r = (CResult){0};
    CRecordArray unacked = zerobus_multiplexed_stream_get_unacked_records(mux, &r);
    /* Re-send unacked.records, then rec[i..n), on a new stream. Each
       record's data has data_len bytes and no NUL: copy a JSON record
       (is_json) into a NUL-terminated buffer before a JSON ingest. */
    zerobus_free_record_array(unacked);
    zerobus_free_error_message(r.error_message);
}
zerobus_multiplexed_stream_free(mux);
```

- Message IDs are not ordered and may be negative. Check `r.success` rather
  than the sign of the return value, and pass IDs only to
  `zerobus_multiplexed_stream_wait_for_message_id` on the same stream. An
  empty batch returns -2 with `r.success` set; -2 is not a message ID. On a
  closed mux, or from inside an ack, headers, or async completion callback, it
  fails with -1.
- A NULL record pointer or array is valid only with a length or count of 0.
- A failed ingest call queued nothing, and its records will not come back from
  `zerobus_multiplexed_stream_get_unacked_records`. Retry it only when
  `r.is_retryable` is set and the mux is still open. A non-retryable error on
  an open mux means the record itself is invalid, or that the call was made
  from inside an ack, headers, or async completion callback; once the mux is
  closed, re-send it on a new stream.
- A batch call sends the whole batch to one sub-stream. To use every
  sub-stream, send at least `stream_count` batches.
- For JSON, pass options with `record_type = 2` and a NULL descriptor. NULL
  options select protobuf.
- Every `zerobus_multiplexed_stream_*` call except `_free` may run
  concurrently on one handle. `_free` must not overlap any other call.
- Ack callbacks are create parameters (`ack_on_ack`, `ack_on_error`,
  `ack_user_data`, `free_ack_user_data`); the `ack_on_*` fields of
  `CStreamConfigurationOptions` must stay NULL, and its `ack_user_data` is
  ignored. They receive opaque message IDs (not ordered, may be negative), and
  callbacks from different sub-streams may run concurrently, so `ack_user_data`
  must be thread-safe. The FFI owns `ack_user_data` and calls
  `free_ack_user_data` once, from any thread, after the last callback. That can
  be after the create returns, even a failed one, and after
  `zerobus_multiplexed_stream_free` returns. With a NULL `free_ack_user_data`,
  keep `ack_user_data` valid for the rest of the process. A blocking
  `zerobus_multiplexed_stream_*` call (ingest, wait, flush, close,
  `get_unacked_records`) made from inside an ack, headers, or async completion
  callback (including async-create completion) fails at once with a fixed
  non-retryable error. Synchronous stream creates fail with the same error.
  Use an `_async` call where one exists, or another thread. An ack callback
  must not call `zerobus_multiplexed_stream_free` or a blocking
  `zerobus_stream_*` call. Free callbacks, IdP token callbacks, and Arrow C
  Data release callbacks are not covered by this check. A free or Arrow C Data
  release callback on a runtime thread can still cause a caught runtime panic.
  Callbacks must not block on a thread that is inside a blocking call.
- `CStreamAuth` selects the authentication. Zero it with `memset` (padding
  too), set `struct_size` to `sizeof(CStreamAuth)` and `kind`, then the fields
  that kind uses. Later versions only append fields and kinds, so a program
  built against an older `zerobus.h` keeps working. Once `auth` is non-NULL,
  its `struct_size` is accepted and its unknown fields are zero, the FFI owns
  `user_data`, whatever the kind, and calls `free_user_data` once. With a NULL
  `auth`, a rejected `struct_size` or a non-zero unknown field, the FFI does
  not take `user_data`; it still owns `ack_user_data`. Such an auth error is
  reported before any other error, so the error tells whether the FFI took
  `user_data`.
- For a custom headers provider, set `kind` to
  `CStreamAuthKind_HEADERS_PROVIDER` and `headers_callback`, `user_data` and
  `free_user_data`. One headers callback serves every sub-stream. The FFI
  serializes calls into it, so a slow callback delays every sub-stream's open;
  keep it fast. It must not call `zerobus_multiplexed_stream_*` functions.
- For PAT authentication (Private Preview, `pat-auth` feature), set `kind` to
  `CStreamAuthKind_PAT` and `token` to a non-empty personal access token. Set
  `headers_callback`, `client_id`, and `client_secret` to NULL. The token is
  copied before `user_data` is released; the caller owns the token. A workspace
  URL is not needed. Define `ZEROBUS_PAT_AUTH` before including `zerobus.h`.
  The release libraries are built without `pat-auth`, so with them the PAT
  kind compiles and links, but every create with it fails with the
  non-retryable "requires the pat-auth feature" error. See
  [Authentication](#authentication) for PAT requirements.
- If a sub-stream fails, the mux stops accepting records once a call observes
  the failure. Recover anything unacknowledged with
  `zerobus_multiplexed_stream_get_unacked_records`, and send them, plus any
  record whose ingest call failed, on a new stream. Every call returns the
  same records, so re-send them once, from one caller.
- Every call except `is_closed` and `free` has an `_async` variant that returns
  at once and reports through a completion callback on a runtime thread
  (`zerobus_sdk_create_multiplexed_stream_async`,
  `zerobus_multiplexed_stream_ingest_proto_record_async`, ...). A callback can
  run before its call returns. Its `result` is valid only during the call: do
  not free its `error_message` (the FFI frees it), and copy it to keep it. A
  completion callback may call the `_async` functions, `is_closed` and `free`,
  but no blocking call. Call `free` from a completion callback only after the
  `_async` call that started it has returned.
- Flush and close wait for every `_async` ingest accepted before them to be
  queued, but not for its completion callback; a failed `_async` ingest is not
  in `get_unacked_records`, so keep each record until its callback reports
  success. `_async` ingests have no back-pressure, so limit how many are
  outstanding: one that waits for capacity longer than 30 seconds fails in
  its callback. They can be queued in a different order than called. The
  multiplexed stream has no `_nowait` ingest; use the `_async` calls instead.
- Arrow Flight multiplexing is not yet exposed through the C FFI.

### Dynamic protobuf from a Unity Catalog schema (pure C)

Build a protobuf descriptor and encode records straight from Unity Catalog
table metadata — no pre-generated `.proto` file and no second Rust crate:

```c
CResult r = {0};

/* init: fetch GET /api/2.1/unity-catalog/tables/{name} and pass its JSON body */
CZerobusProtoSchema *schema = zerobus_proto_schema_from_uc_json(uc_table_json, &r);
if (schema == NULL) {
    zerobus_free_error_message(r.error_message);
    return;
}

uintptr_t dlen = 0;
const uint8_t *desc = zerobus_proto_schema_descriptor_bytes(schema, &dlen);
if (desc == NULL) {
    zerobus_proto_schema_free(schema);
    return;
}

r = (CResult){0};
CZerobusStream *stream = zerobus_sdk_create_stream(
    sdk, table_name, desc, dlen, client_id, client_secret, &opts, &r);
if (stream == NULL) {
    zerobus_free_error_message(r.error_message);
    zerobus_proto_schema_free(schema);
    return;
}

uint8_t *buf = NULL;
uintptr_t len = 0;
r = (CResult){0};
if (!zerobus_proto_schema_encode_json(schema, record_json, &buf, &len, &r)) {
    zerobus_free_error_message(r.error_message);
    zerobus_stream_free(stream);
    zerobus_proto_schema_free(schema);
    return;
}

const uint8_t *records[] = { buf };
const uintptr_t record_lens[] = { len };
r = (CResult){0};
if (zerobus_stream_ingest_proto_records(stream, records, record_lens, 1, &r) < 0) {
    zerobus_free_error_message(r.error_message);
    zerobus_free_proto_bytes(buf, len);
    zerobus_stream_free(stream);
    zerobus_proto_schema_free(schema);
    return;
}
zerobus_free_proto_bytes(buf, len);

int failed = 0;
r = (CResult){0};
if (!zerobus_stream_flush(stream, &r)) {
    zerobus_free_error_message(r.error_message);
    failed = 1;
}
r = (CResult){0};
if (!zerobus_stream_close(stream, &r)) {
    zerobus_free_error_message(r.error_message);
    failed = 1;
}
zerobus_stream_free(stream);
zerobus_sdk_free(sdk);
zerobus_proto_schema_free(schema);
if (failed) {
    return;
}
```

Encoding contract: record object keys are matched to column names; unknown keys
are ignored (upstream records often carry extra non-column metadata). Records are
encoded through protobuf's JSON mapping, so a few column types need their JSON
value shaped accordingly:

| Unity Catalog type            | Proto type      | JSON value to supply                                             |
|-------------------------------|-----------------|------------------------------------------------------------------|
| `STRING`                      | `string`        | string                                                           |
| `INT`/`INTEGER`, `SHORT`/`SMALLINT` | `int32`   | number                                                           |
| `LONG`/`BIGINT`               | `int64`         | number **or string** — use a **string** above 2^53 (see below)   |
| `FLOAT`, `DOUBLE`             | `float`/`double`| number                                                           |
| `BOOLEAN`                     | `bool`          | boolean                                                          |
| `BINARY`                      | `bytes`         | **base64-encoded string** (not a JSON array of byte values)      |
| `DATE`                        | `int32`         | integer — days since the Unix epoch (not an ISO-8601 string)     |
| `TIMESTAMP`                   | `int64`         | integer — microseconds since the Unix epoch (not an ISO-8601 string) |
| `VARIANT`                     | `string`        | **JSON-encoded string** — a string whose contents are the variant's JSON (objects, arrays, or primitives) |
| `ARRAY<T>`                    | `repeated T`    | JSON array of `T` values                                         |
| `MAP<K,V>`                    | `map<K,V>`      | JSON object (`K` must be an integral, bool, or string type)      |
| `STRUCT<...>`                 | nested `message`| JSON object                                                      |

This table mirrors the supported set in the [Zerobus type-support
reference](https://docs.databricks.com/aws/en/ingestion/zerobus-limits#type-support).
Beyond that reference, the encoder additionally accepts `BYTE`/`TINYINT` (→
`int32`), `TIMESTAMP_NTZ` (→ `int64` micros, same wire shape as `TIMESTAMP`),
and `DECIMAL` (→ `string`, e.g. `"123.45"`, to preserve precision/scale).
Complex columns (`ARRAY`/`MAP`/`STRUCT`) require the column's `type_json` from
the Unity Catalog REST response to be present in the input.

Two precision pitfalls worth calling out:

- **64-bit integers above 2^53** (large `BIGINT` values, and `TIMESTAMP` micros
  past year 2255) lose precision when emitted as a JSON number by most encoders.
  Pass them as JSON **strings** (the canonical protobuf-JSON form for 64-bit
  ints), which round-trip exactly.
- **`DATE`/`TIMESTAMP*` unit mismatches** are silent: writing milliseconds where
  microseconds are expected shifts every row by 10³.

Non-nullable scalar and struct columns become proto2 `required` fields; a record
missing one is rejected rather than encoded. Presence is checked recursively, so
a required field missing inside a `STRUCT`, inside an `ARRAY<STRUCT>` element, or
inside a `MAP` value is also rejected (the error names the full path, e.g.
`addr.zip`, `items[2].id`, `props[home].zip`). Non-nullable `ARRAY`/`MAP` columns
map to `repeated`, which has no presence, so an omitted one encodes as empty
rather than being rejected.

A handle may be shared by concurrent readers: worker threads may call
`zerobus_proto_schema_encode_json` and `zerobus_proto_schema_descriptor_bytes`
on the same handle concurrently. `zerobus_proto_schema_free` must be called
exactly once, after all in-flight calls on the handle have returned — it must
not race any other use of the handle.

## API Reference

See `zerobus.h` for the complete C API documentation.
