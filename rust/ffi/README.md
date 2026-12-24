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

The Avro entry points (Beta, see [Avro streams](#avro-streams)) are compiled
only with the `avro` feature, which is off by default. To build with Avro,
use Rust 1.88 or newer:

```bash
cargo build -p zerobus-ffi --release --features avro
```


## Logging and threads

`zerobus_set_log_callback` registers a process-wide log callback and minimum
level. With a callback, `min_level` accepts `ERROR` through `TRACE`; a clear
(NULL callback) ignores it. Events at that level and more severe reach the
callback; for example, WARN receives WARN and ERROR. It replaces stderr output
while set; pass NULL to restore stderr output controlled by `RUST_LOG`. Fatal
Arrow abort messages also go to stderr while a callback is set.
Clearing discards queued events; they are not written to stderr. Spans are not
recorded while a callback is set, so after NULL, logs inside those spans print
without span context, and `RUST_LOG` span filters do not match them. Only
targets `databricks_zerobus_ingest_sdk` and `zerobus_ffi`, and their `::`
descendants, reach the callback. `RUST_LOG` does not filter callback events.
The callback runs on the `zerobus-ffi-log` thread. The queue holds 4096
events; when full, new events are dropped. The count is reported as one WARN
record delivered at every `min_level`, at most once per second.

```c
static void on_log(const CLogRecord *record, void *user_data) {
    FILE *out = user_data;
    /* target and message are valid only during this call. */
    fprintf(out, "[%d] %s: %s\n", record->level, record->target, record->message);
}

CResult result = { .struct_size = sizeof(CResult) };
if (!zerobus_set_log_callback(on_log, CLogLevel_INFO, stderr, NULL, &result)) {
    fprintf(stderr, "Log callback failed: %s\n", result.error_message ? result.error_message : "unknown error");
    zerobus_free_error_message(result.error_message);
}

/* Later: restore stderr output. The level is ignored. Without a hook, the
   caller may release user_data after this call returns. */
result = (CResult){ .struct_size = sizeof(CResult) };
if (!zerobus_set_log_callback(NULL, 0, NULL, NULL, &result)) {
    fprintf(stderr, "Log callback clear failed: %s\n", result.error_message ? result.error_message : "unknown error");
    zerobus_free_error_message(result.error_message);
}
```

The callback may call any SDK function, including `zerobus_set_log_callback`.
Events emitted on the callback thread are dropped: they reach neither the
callback nor stderr. The callback must not unwind or let an exception escape.
Record strings are valid only during the call. Queued events go to the callback
current at delivery.

Rules for `user_data` and the `free_user_data` hook:

- Without a hook, the caller owns the data. After a successful set or clear
  from another thread, the caller may free the old data. From the callback,
  keep the old data valid until that callback returns.
- With a hook, the FFI owns the data. The hook runs once, after the
  registration is replaced or cleared and the last delivery that uses it ends.
  For a set from the callback, that is after the callback returns.
- A failed call leaves the old registration unchanged and runs the hook for the
  passed `user_data` before it returns.
- A clear removes the registration and also runs the hook for the `user_data`
  passed to it before it returns.
- Passing a `user_data` and hook that are still registered shares the data in a
  set, clear or failed call: the hook runs once, after the last use ends. A call
  from the callback also shares data that its own delivery still holds.
- The FFI shares data only for the same pointer and hook. Do not pass data
  whose hook may still run with another hook or without a hook.
- The hook runs on the replacing or clearing thread, on the forwarder thread
  when a delivery holds the data last, or on the caller's thread for a failure.
  It must not unwind or let an exception escape.

A successful call from another thread waits for a running callback or a hook
on the forwarder thread; do not hold a lock that either takes while you call
this function. Registration fails with `ZEROBUS_ERROR_INVALID_ARGUMENT` for an
invalid level with a callback, and with `ZEROBUS_ERROR_INVALID_STATE` when a
foreign global tracing subscriber is installed or the forwarder thread cannot
start; both are non-retryable. If the host owns the `log` logger, registration
still succeeds, but those logs stay with the host, and the SDK does not change
the `log` maximum level.

## Version checks

A caller can verify the library it linked against before using it:

| Entry point | Returns |
|-------------|---------|
| `zerobus_ffi_version()` | The library version as a static string; never free it. |
| `zerobus_ffi_abi_version()` | The ABI version (`ZEROBUS_FFI_ABI_VERSION`), bumped only on a breaking struct layout or signature change. |
| `zerobus_ffi_features()` | A bit set of the compiled-in features: `ZEROBUS_FEATURE_PAT_AUTH`, `ZEROBUS_FEATURE_EOS`, `ZEROBUS_FEATURE_AVRO`. Unknown bits are reserved; ignore them. |
| `zerobus_ffi_struct_size(kind)` | The byte size of the public struct selected by a `ZEROBUS_STRUCT_*` kind, or 0 for an unknown kind — use it to check mirror types against the library's layout. |

Check for equality only for fixed-layout structs. For a struct with
`struct_size`, a different library size is also compatible. A library size
larger than the caller's `sizeof` always works. A smaller one works as long as
the caller's fields that the library does not know stay zero;
`zerobus_get_default_config` leaves them zero.

## Stream options

`CStreamConfigurationOptions` starts with `struct_size`. Zero-initialize the
struct, set `struct_size`, fill the struct with the defaults, then change the
fields you need:

```c
CStreamConfigurationOptions options = {0};
options.struct_size = sizeof(options);
if (!zerobus_get_default_config(&options)) {
    /* struct_size is outside the range this library accepts */
}
options.record_type = ZEROBUS_RECORD_TYPE_JSON;
```

`record_type` accepts `ZEROBUS_RECORD_TYPE_PROTO` and
`ZEROBUS_RECORD_TYPE_JSON`; other values fail stream creation with a
non-retryable error. Passing NULL options uses the defaults. A `struct_size`
smaller than the end of `ack_user_data` (128 bytes on 64-bit targets) or above
4096 bytes is rejected. A larger struct whose extra bytes are not zero is also
rejected. These errors are non-retryable, and `zerobus_get_default_config`
returns false for a `struct_size` outside the accepted range. A struct from an
older header (at least the minimum) gets defaults for the fields it does not
cover. A `bool` field that holds a byte other than 0 or 1 fails stream creation
with a non-retryable error.

`max_ingest_payload_bytes` applies only when `has_max_ingest_payload_bytes` is
true. It is the largest total encoded record size, in bytes, per ingest call
for JSON, protobuf and pre-encoded Avro records. Zero is rejected with a non-retryable error. A
larger ingest call fails with a non-retryable error before any send; the
`_nowait` calls drop such a record without reporting it. When the flag is
false, the core default of 10,420,224 bytes applies. A value above the default
passes this check, but the server rejects a request above 10 MiB.

Zero-initialize `CArrowStreamConfigurationOptions`, set `struct_size`, then use
`zerobus_arrow_get_default_config` to fill its defaults. The struct follows the
same size and `bool` rules; its minimum `struct_size` is the end of
`stream_paused_max_wait_time_ms` (88 bytes on 64-bit targets), and an older
header (at least the minimum) gets defaults for the fields it does not cover.
Its `stream_paused_max_wait_time_ms` value is present only when
`has_stream_paused_max_wait_time_ms` is true. `ipc_compression` accepts
`ZEROBUS_ARROW_COMPRESSION_NONE`, `ZEROBUS_ARROW_COMPRESSION_LZ4_FRAME`,
`ZEROBUS_ARROW_COMPRESSION_ZSTD`, and `ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD`;
other values fail stream creation with a non-retryable error. `reserved0` must
be 0; another value fails stream creation with a non-retryable error.
Set `stats_exporter_id` to a registration from `zerobus_arrow_stats_register`
for Arrow statistics callbacks. Zero or an omitted field disables callbacks.
A `struct_size` that covers only part of the field fails stream creation.
`dictionary_handling` accepts `ZEROBUS_ARROW_DICTIONARY_HYDRATE` (the default),
`ZEROBUS_ARROW_DICTIONARY_RESEND`, and `ZEROBUS_ARROW_DICTIONARY_DELTA`. Zerobus
does not support Arrow dictionaries yet; Resend or Delta with dictionary-encoded
columns fails stream creation with `ZEROBUS_ERROR_INVALID_SCHEMA`. Passing NULL
options uses the defaults. `CRecord`, `CRecordArray`, and `CArrowBatchArray`
have fixed layouts and no `struct_size`.

`zerobus_sdk_recreate_arrow_stream` and `zerobus_sdk_recreate_arrow_stream_async`
re-send the unacknowledged batches of a closed Arrow stream. The synchronous call
rejects an open source with non-retryable `ZEROBUS_ERROR_INVALID_STATE`, then rejects
a source that imported C Data with non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`.
The async call rejects C Data already imported at scheduling first, without a callback;
otherwise an open source fails in the callback. Do not race a synchronous call with
source ingestion or free. For an async call, do not ingest into the source until the
callback runs, and do not race scheduling with free. After the async call returns, the
caller may free the source at any time, including in the callback; the pending recreate
keeps its own reference. The caller must still free the source.
The new stream uses the source's table, options, and auth callback with its `user_data`;
`free_user_data` runs after the last of these streams is freed. Success means the re-sent
batches are queued, not necessarily durable; flush the new stream to confirm durability.
After success, recover from the new stream; recreating from the same source again re-sends
its batches. A failed recreation can have re-sent batches already; a retry can send them
twice. The callback runs on an SDK runtime thread. Blocking FFI calls, such as flush,
close, wait, or synchronous recreate, fail with `ZEROBUS_ERROR_PANIC` on this thread; hand
that work to another thread.

For streams that imported C Data, use
`zerobus_sdk_recreate_arrow_stream_with_copy` or
`zerobus_sdk_recreate_arrow_stream_with_copy_async`. These functions copy
unacknowledged buffers during recovery so the replacement can outlive the
source and its foreign buffers. They also work on IPC-only streams without
copying the batches. Only one call to these two functions can succeed per
source. Do not mix them with the original IPC-only recreation functions on
the same source. The original functions can independently resend the same
batches. A failed attempt leaves the snapshot available for retry. Flush the
replacement before assuming delivery. A retry may duplicate rows that the
server already accepted.

Arrow stream operations also have callback-based asynchronous forms:
`zerobus_sdk_create_arrow_stream_with_auth_async`,
`zerobus_arrow_stream_get_unacked_batches_async`,
`zerobus_arrow_stream_ingest_batch_async`, `zerobus_arrow_stream_ingest_c_data_async`,
`zerobus_arrow_stream_wait_for_offset_async`, `zerobus_arrow_stream_flush_async`, and
`zerobus_arrow_stream_close_async`. A successfully scheduled operation invokes its
callback once. An invalid result size or stream, a NULL callback, or a scheduling panic
returns false without a callback; an invalid result size is not written. The IPC ingest
also returns false for null, empty or malformed IPC, a schema mismatch, or an empty batch.
The C Data ingest returns false for invalid C Data; its schema mismatch and empty batch
arrive in the callback, like later errors. IPC is decoded, and C Data is imported, before
return, so the caller can then release the IPC bytes. Sequential submissions receive offsets
in call order; callbacks may run in a different order. A callback offset means the batch is
queued, not durable. Callbacks run on SDK runtime threads; hand blocking FFI work, such as
flush, close or wait, to another thread. Arrow free is permitted from a completion callback
under its documented restrictions.

`max_inflight_batches` bounds admitted batches, not scheduled calls. Each async ingest
decodes IPC bytes or imports C Data before the capacity wait and retains the decoded batch or
imported data until admission. Bound your scheduling window: for example, wait for
callbacks and flush every N batches before scheduling more.

Free does not flush, and it drops unacknowledged batches. To keep the data, wait until
every ingest callback has run, then call `zerobus_arrow_stream_close` or wait for a
successful `zerobus_arrow_stream_close_async` callback, then free. If close fails, read
`zerobus_arrow_stream_get_unacked_batches` before free, not from inside a callback.
Flush and close cover earlier successful ingests across both synchronous and
asynchronous calls, even if their callbacks have yet to run. Finish pending waits
and flushes before closing. A close can interrupt them.

For an IPC-only stream, pending operations still run after free, and the stream
runs with them, headers-provider and token callbacks included, until the last one
completes. Without a `free_user_data` hook, nothing tells the caller when
`user_data` is safe to free. To free it, pass a `free_user_data` hook: it runs only
after the last headers-provider or token callback has returned. For a C Data stream,
free lets scheduled snapshots and with-copy recreations capture unacknowledged
batches before discarding them. Other pending operations can fail on abort. An ingest
that already queued its batch still reports its offset. A headers-provider or token
callback can still be running when free returns; `free_user_data` runs after it returns.
Do not call any function on a handle concurrently with free. Already-scheduled work and
its completion callbacks may continue. The header describes the C Data shutdown requirements.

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
| Create or resume | `zerobus_sdk_create_persistent_stream`, `zerobus_sdk_create_persistent_stream_with_headers_provider`, `zerobus_sdk_create_persistent_stream_with_auth` |
| Ingest | `zerobus_persistent_stream_ingest_{proto,json}_record`, `zerobus_persistent_stream_ingest_{proto,json}_records` |
| Confirm and close | `zerobus_persistent_stream_flush`, `zerobus_persistent_stream_wait_for_offset`, `zerobus_persistent_stream_close`, `zerobus_persistent_stream_is_closed`, `zerobus_persistent_stream_free` |
| Identity | `zerobus_persistent_stream_id`, `zerobus_persistent_stream_resume_watermark` |

Pass NULL as `resume_stream_id` to create a stream, or a saved stream ID to
resume it. A resumed stream numbers its offsets from the resume watermark plus
one. Only JSON and compiled protobuf records are supported. Empty batches
return `-2` and still require a valid stream and non-null array pointers.

`offset_id_seed` sets the offset of the first record of a new stream. Offsets advance per ingest call, not per record: a batch from `zerobus_persistent_stream_ingest_*_records` takes one offset for all its records. To replay by your source's numbers, send one record per `zerobus_persistent_stream_ingest_*_record` call, or keep your own map from batch offsets to source positions. When
`has_offset_id_seed` is false, the first record gets offset 0. When it is true,
`offset_id_seed` must be from 0 to 2^62, or the create fails with a non-retryable
`ZEROBUS_ERROR_INVALID_ARGUMENT`. A seed above 0 makes the resume watermark
`offset_id_seed - 1`. A resume with `has_offset_id_seed` set, and an ephemeral
stream create with it set, also fail with a non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`.
A server without seed support ignores a seed above 0, and the stream then fails
on its first record.

### Choosing an auth mode

Use `zerobus_sdk_create_stream_with_auth` or its `_async` variant for JSON and
protobuf streams. For Avro, use `zerobus_sdk_create_avro_stream_with_auth`
or its `_async` variant. It accepts the same kinds, including PAT only when
`pat-auth` is enabled. Zero-initialize `CStreamAuth`, set `struct_size` to
`sizeof(CStreamAuth)`, and select one kind. The minimum accepted size is the end
of `cache_identity` (80 bytes on 64-bit targets). This minimum does not change
when fields are appended.

| Kind | Fields used | Fields rejected |
|------|-------------|-----------------|
| `CStreamAuthKind_HEADERS_PROVIDER` | `headers_callback`, `user_data`, `free_user_data` | None; other fields are ignored. |
| `CStreamAuthKind_OAUTH` | `client_id`, `client_secret` | None; other fields are ignored. |
| `CStreamAuthKind_PAT` (Private Preview, `pat-auth`) | `token` | `headers_callback`, `client_id`, `client_secret`, `idp_token_callback`, `cache_identity` |
| `CStreamAuthKind_FEDERATED` | `idp_token_callback`, `cache_identity`, optional `client_id`, `user_data`, `free_user_data` | `headers_callback`, `client_secret`, `token` |

`zerobus_sdk_create_arrow_stream_with_auth` accepts headers provider, OAuth,
and federated auth. PAT is not supported for Arrow streams. With `eos`,
`zerobus_sdk_create_persistent_stream_with_auth` accepts headers provider,
OAuth, and PAT (with `pat-auth`), but not federated auth.

For OAuth, pass a schema-only Arrow IPC stream and batches encoded as Arrow IPC
streams with one record batch each. The schema must match the target table.
This function reads the connection and credential environment variables, ingests
all supplied batches, then flushes and closes the stream:

```c
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include "zerobus.h"

int ingest_arrow_batches(const uint8_t *schema_ipc, uintptr_t schema_len,
                         const uint8_t *const *batches,
                         const uintptr_t *batch_lens, uintptr_t batch_count) {
    const char *endpoint = getenv("ZEROBUS_SERVER_ENDPOINT");
    const char *workspace_url = getenv("DATABRICKS_WORKSPACE_URL");
    const char *table_name = getenv("ZEROBUS_TABLE_NAME");
    const char *client_id = getenv("DATABRICKS_CLIENT_ID");
    const char *client_secret = getenv("DATABRICKS_CLIENT_SECRET");
    if (!endpoint || !workspace_url || !table_name || !client_id || !client_secret) {
        fprintf(stderr, "Set the Zerobus connection and credential environment variables.\n");
        return 1;
    }

    CResult r = { .struct_size = sizeof(CResult) };
    CZerobusSdkBuilder *builder = zerobus_sdk_builder_new();
    zerobus_sdk_builder_endpoint(builder, endpoint);
    zerobus_sdk_builder_unity_catalog_url(builder, workspace_url);
    CZerobusSdk *sdk = zerobus_sdk_builder_build(builder, &r);
    if (!sdk) {
        fprintf(stderr, "SDK creation failed: %s\n", r.error_message ? r.error_message : "unknown error");
        zerobus_free_error_message(r.error_message);
        return 1;
    }

    CStreamAuth auth = {0};
    auth.struct_size = sizeof(auth);
    auth.kind = CStreamAuthKind_OAUTH;
    auth.client_id = client_id;
    auth.client_secret = client_secret;
    r = (CResult){ .struct_size = sizeof(CResult) };
    CArrowStream *stream = zerobus_sdk_create_arrow_stream_with_auth(
        sdk, table_name, schema_ipc, schema_len, &auth, NULL, &r);
    if (!stream) {
        fprintf(stderr, "Stream creation failed: %s\n", r.error_message ? r.error_message : "unknown error");
        zerobus_free_error_message(r.error_message);
        zerobus_sdk_free(sdk);
        return 1;
    }

    int failed = 0;
    for (uintptr_t i = 0; i < batch_count; i++) {
        r = (CResult){ .struct_size = sizeof(CResult) };
        if (zerobus_arrow_stream_ingest_batch(stream, batches[i], batch_lens[i], &r) < 0) {
            fprintf(stderr, "Ingest failed: %s\n", r.error_message ? r.error_message : "unknown error");
            zerobus_free_error_message(r.error_message);
            failed = 1;
            break;
        }
    }
    r = (CResult){ .struct_size = sizeof(CResult) };
    if (!zerobus_arrow_stream_flush(stream, &r)) {
        fprintf(stderr, "Flush failed: %s\n", r.error_message ? r.error_message : "unknown error");
        zerobus_free_error_message(r.error_message);
        failed = 1;
    }
    r = (CResult){ .struct_size = sizeof(CResult) };
    if (!zerobus_arrow_stream_close(stream, &r)) {
        fprintf(stderr, "Close failed: %s\n", r.error_message ? r.error_message : "unknown error");
        zerobus_free_error_message(r.error_message);
        failed = 1;
    }
    zerobus_arrow_stream_free(stream);
    zerobus_sdk_free(sdk);
    return failed;
}
```

A null federated `client_id` selects account federation. `cache_identity` is a
stable, non-empty id for one logical federated identity. For account-level
federation, streams on the same SDK that write the same table with the same id
share one exchanged token, and two ids never share one. Workload identity
federation caches by `client_id` instead.
Never derive it from a pointer, which can be reused. Any kind may supply
`user_data` and `free_user_data`. If `free_user_data` is set and its struct
size is at least the minimum and at most 4096, the FFI calls it exactly once,
even when a tail or field check rejects the struct. It runs at once if no
callback owns `user_data`, and otherwise after the last callback returns, which
can be after a failed create returns. A null struct, or one with a size below
the minimum or above 4096, leaves `user_data` with the caller. A null
`free_user_data` gives no signal that the last callback has returned:
`user_data` and the callback must then stay valid for the life of the process.
See `CStreamAuth` in the header for sizes, callback lifetime, and threading
rules.
The existing per-auth create functions remain available.

### Avro streams

**Beta:** the Avro record format is opt-in at build time and supports
ephemeral streams only. The entry points are exported only when the library
is built with `--features avro` (which requires Rust 1.88). `zerobus.h`
declares them only when `ZEROBUS_AVRO` is defined before it is included. The
prebuilt FFI release libraries do not include them.

| Operation | Entry points |
|-----------|--------------|
| Create | `zerobus_sdk_create_avro_stream_with_auth`, `zerobus_sdk_create_avro_stream_with_auth_async` |
| Ingest | `zerobus_stream_ingest_avro_record`, `zerobus_stream_ingest_avro_records` (each with an `_async` variant) |

The writer schema is passed as an Avro schema JSON string once at creation and
validated before any connection opens; a malformed schema fails with a
non-retryable error. `zerobus_sdk_recreate_stream` carries the schema over.
Records are pre-encoded Avro binary datums (no container files, no framing):
the FFI holds no encoder, so encode each datum in your own language against
the writer schema and pass the bytes. `zerobus_stream_get_unacked_records`
returns Avro datums as `CRecord`s with `is_json = false`, like proto bytes.
Passing `record_type = 4` to the generic create functions fails with a message
that names the dedicated create function, and ingesting a datum into a stream
of another record format fails without sending anything. Persistent streams
reject Avro. Check `zerobus_ffi_features() & ZEROBUS_FEATURE_AVRO` before using
these entry points. For asynchronous creates, keep the SDK alive until the
callback. Do not free a stream during a blocking call.

### Authentication

JSON and protobuf streams have per-auth create entry points. Federated auth
has only a synchronous one; for async federated auth, use
`zerobus_sdk_create_stream_with_auth_async` with `CStreamAuthKind_FEDERATED`:

| Authentication | Entry points |
|----------------|--------------|
| OAuth (service principal client ID and secret) | `zerobus_sdk_create_stream`, `zerobus_sdk_create_stream_async` |
| Custom headers provider callback | `zerobus_sdk_create_stream_with_headers_provider`, `zerobus_sdk_create_stream_with_headers_provider_async` |
| Personal access token (Private Preview, `pat-auth` feature) | `zerobus_sdk_create_stream_with_pat`, `zerobus_sdk_create_stream_with_pat_async` |
| Federated token | `zerobus_sdk_create_stream_with_federated_token` |

A headers provider runs synchronously on an SDK thread. While it runs, the
multithreaded runtime can schedule unrelated streams on other workers.
Bound the time spent fetching credentials and avoid reentering the stream
from the callback. A blocked callback can outlive the stream.

A headers provider callback receives a pointer to a zeroed `CHeaders` whose
`struct_size` is the available buffer size. Write only complete fields within
that size. Set `struct_size` to the size written, at most the supplied size;
leaving it unchanged means the full buffer was written. The minimum is the end
of `error_message`; an invalid returned size fails the call with a non-retryable
error. The SDK frees what the callback stores in `out`; use
`zerobus_free_headers(&headers)` only for a struct the callback builds and
discards itself, and set its `struct_size = sizeof(CHeaders)` first: with
`struct_size` 0, `zerobus_free_headers` frees nothing. `CHeader` has a frozen
layout: a new field requires a new struct and new functions. Values of keys
ending in `-bin` must be standard base64 text, padded or unpadded; the SDK
decodes it. Raw binary is not supported.

This callback returns an empty header set. A real provider can allocate an array
and its strings with `zerobus_alloc_header_array` and `zerobus_alloc_cstring`.

```c
#include <stddef.h>
#include "zerobus.h"

static void empty_headers(void *user_data, CHeaders *out) {
    (void)user_data;
    if (out == NULL) return;
    uintptr_t capacity = out->struct_size;
    uintptr_t written = offsetof(CHeaders, error_message) + sizeof(out->error_message);
    if (capacity < written) return;
    out->headers = NULL;
    out->count = 0;
    out->error_message = NULL;
    out->struct_size = written;
}
```

A headers provider callback reports a temporary failure when it stores the
message from `zerobus_alloc_retryable_error_message` in `CHeaders.error_message`.
First-open retries use `create_retries` (or `recovery_retries` when unset and
recovery is enabled); reconnect retries follow recovery and `recovery_retries`.
A message from `zerobus_alloc_cstring` still reports a permanent, non-retryable error.

The SDK runs a headers provider callback on a blocking thread, so a slow
callback does not block a runtime worker. It holds one blocking-pool thread
until it returns. A stream runs one callback at a time: a call that starts
while an earlier one still runs waits for it. The SDK cannot interrupt a
callback, so one that does not return blocks later header fetches for that
stream and delays `free_user_data`; put a timeout inside the callback.

External IdP federation uses `zerobus_sdk_create_stream_with_federated_token`
(or the Arrow equivalent), or `CStreamAuthKind_FEDERATED` with
`zerobus_sdk_create_stream_with_auth`, its `_async` variant, or
`zerobus_sdk_create_arrow_stream_with_auth`. Its token callback fills a zeroed
`CIdpToken` output
buffer. The SDK sets `struct_size` to the buffer size. Write only complete
fields that fit, and set `struct_size` to the size written, at most the supplied
size; leaving it unchanged means the full buffer was written. The minimum is the
end of `is_retryable`, which must be 0 or 1. Leave `reserved0` zero: a non-zero
byte within the returned size fails the call. An invalid returned size fails
with a non-retryable error; cleanup uses only complete fields covered by the
returned size, capped at the supplied size.
Allocate `token` and `error_message` with `zerobus_alloc_cstring`; the SDK
takes ownership and frees them.

**Private Preview:** PAT authentication for Zerobus requires server-side
enablement and is opt-in at build time. The two entry points are exported only
when the library is built with `--features pat-auth`, and `zerobus.h` declares
them only when `ZEROBUS_PAT_AUTH` is defined before it is included; the
prebuilt release libraries do not include them. The `CStreamAuthKind_PAT`
constant is also declared only under `ZEROBUS_PAT_AUTH`. A library without
`pat-auth` rejects kind 3 with `ZEROBUS_ERROR_INVALID_ARGUMENT`; check
`zerobus_ffi_features()` for `ZEROBUS_FEATURE_PAT_AUTH` before using it. Create
the PAT with the
`zerobus` API scope in the workspace the Zerobus endpoint belongs to. It is
sent as a bearer token and cannot be refreshed, so once it expires or is
revoked, creating or recovering the stream fails with a non-retryable
authentication error (`is_retryable == false`). That failure is immediate: the
one-shot credential-refresh retry available to OAuth streams when first-open
retries are enabled is skipped, because a PAT cannot be refreshed. The workspace
URL is not used for PAT streams; `zerobus_sdk_builder_unity_catalog_url` can be omitted (or NULL
passed as `zerobus_sdk_new`'s `unity_catalog_url`). PATs are not available for
Arrow Flight streams yet: use `zerobus_sdk_create_arrow_stream` (OAuth),
`zerobus_sdk_create_arrow_stream_with_headers_provider`, or
`zerobus_sdk_create_arrow_stream_with_auth` with another kind for those.

Token caching applies to the built-in OAuth and federated authentication paths
only; a PAT is sent as-is and is never cached. Configure it on the SDK builder
before `zerobus_sdk_builder_build`:
`zerobus_sdk_builder_token_cache_enabled` turns the per-table token cache on
(default) or off, and `zerobus_sdk_builder_token_refresh_buffer_ms` sets the
refresh buffer: a cached token is re-minted on the next stream creation once it
is within this buffer of its expiry (default 300000 ms). The actual lead time is
capped at half the cached token's lifetime.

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

### Stream retry configuration

`CStreamConfigurationOptions` and `CArrowStreamConfigurationOptions` both
use these retry fields:

| Field | Default | Meaning |
|-------|---------|---------|
| `recovery_retries` | 4 | Reconnect retries; also first-open retries when `has_create_retries` is false and recovery is enabled |
| `has_create_retries`, `create_retries` | false, 0 | When present, `create_retries` allows up to this many first-open retries independently of recovery. When absent, use `recovery_retries` with recovery on, otherwise none. Zero fails fast (including auth rejection without refresh); reconnects still use `recovery_retries` when enabled |

For gRPC streams, `zerobus_sdk_recreate_stream` is also a first open and uses the
stream's saved retry options. For persistent streams, the limit applies to both
create and resume. A retried create is not idempotent: the request carries no
client-supplied ID, so a lost response can leave an orphaned stream. Set
`has_create_retries = true` and `create_retries = 0` to keep create to one
attempt; a resume retry reuses its stream ID and is safe.

The `has_create_retries` and `create_retries` fields are appended to the
configuration structs. A caller built against an older header continues to work
with the previous retry behavior: the library reads only the bytes covered by
`struct_size` and uses defaults for fields the caller does not provide. To enable
`create_retries`, use a library that knows the new fields; an older library
rejects non-zero unknown fields rather than reading beyond its known layout. Keep
hand-mirrored structs in step with the generated header when enabling the option.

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

### JSON, protobuf and Avro stream handle lifetime

Pass a valid stream and non-null array pointers even for an empty batch.
An empty batch returns offset `-2` without enqueueing a record.

In a protobuf batch, `records[i]` may be NULL only if `record_lens[i]` is zero.
A NULL entry with a nonzero length rejects the entire batch with
`ZEROBUS_ERROR_INVALID_POINTER` before any record is queued. This also applies
to persistent streams and the `_nowait` and `_async` entry points. On rejection,
`_async` returns false without invoking the completion callback.

Keep the stream handle valid while an operation starts. Once a blocking ingest,
wait, flush, close, unacked-record read, or recreate call has taken its stream reference,
`zerobus_stream_free` drops only the caller's reference. The call can finish.

You may free the handle once an async call, including `zerobus_stream_close_async`,
returns. The task retains any stream reference it needs through callback
completion. Keep the completion callback and its data alive until it returns.
Freeing the handle can suppress pending acknowledgment callbacks.

Authentication `user_data` has a separate lifetime. Neither freeing the handle
nor receiving the close result means it is safe to release this data. A
reconnect during the flush can call the headers provider or IdP token callback,
and a slow callback can outlast the supervisor shutdown timeout. For owned
data, supply `free_user_data` so the SDK releases it when it drops the last
reference to the provider or token supplier. Without this hook, keep the data
valid until you can independently guarantee that no authentication callback
is running or can start.

Before closing, stop submitting writes and wait for blocking ingests to return
and async ingest callbacks to report their results. Close flushes only writes
already queued when the flush starts. A successful close cannot guarantee
delivery of `_nowait` writes because they may still be waiting to enqueue.
Closes submitted during teardown share the flush result. A close submitted after
teardown succeeds even if the earlier completion callback is still running.

When closing an open stream, close attempts to drain acknowledgment callbacks
after supervisor shutdown. It waits up to `callback_max_wait_time_ms`, or
indefinitely when `has_callback_max_wait_time_ms` is false. On timeout it
aborts the callback task without joining it and returns the flush result.
A close on an already-terminal stream skips the callback drain even with an
unlimited wait. A synchronous callback can therefore outlive close on timeout
or terminal failure.

Once every pending recreate completes and the last handle sharing the callback
is freed, no new acknowledgment callback can start, even if an async close still
holds the stream. Keep `ack_user_data` alive until then. The final release waits
for callbacks on other threads. If the final release happens inside an
acknowledgment callback for any of the shared handles, keep `ack_user_data`
alive until that callback returns. An acknowledgment callback may schedule
async close. Return from the callback before waiting for close to complete,
regardless of the drain timeout. The FFI's Tokio runtime uses one worker
thread per available CPU by default. With only one available CPU, blocking
that thread in the callback can prevent the async close task from running
even if you set a finite drain timeout.

Wait for close to return or its callback to run before reading unacknowledged
records or recreating the stream. Acknowledgments can still arrive during close.

The stream handle lifetime rules above apply only to `CZerobusStream`.
These rules do not apply to Arrow or persistent stream handles. For Arrow, call
close only after every other call on the handle has returned, including async
callbacks. Do not close while a nowait operation may still be using the stream.

### Producer id

To send a producer id, the name of the application or component that writes the
data, set it on the builder. Unlike `zerobus_sdk_builder_application_name`,
which names the client software and its version (for example `my-app/1.0`),
the producer id is a stable name for the writer, with no version:

```c
CZerobusSdkBuilder *builder = zerobus_sdk_builder_new();
zerobus_sdk_builder_producer_id(builder, "orders-writer");
```

The SDK sends it as a `producer/<id>` token in the `user-agent` header, right
after the SDK prefix and before any application name.
`zerobus_sdk_builder_build` fails if the id is not valid UTF-8. It trims the id,
then fails if it is longer than 128 bytes or holds a byte other than an ASCII
letter, digit or one of ``!#$%&'*+-.^_`|~/``. It also fails if a producer id is
set and the application name is not ASCII. A `user-agent` from a headers
provider must be ASCII: the SDK does not check it, and the server drops a
non-ASCII `user-agent`. If it holds a `producer/` token, the server uses that
token, not the one set with `zerobus_sdk_builder_producer_id`. A blank value
means no producer id, and the last call wins. A null `value` is a no-op and
keeps the earlier id. A `user-agent` value returned by a
`HeadersProviderCallback` is sent before the SDK value in the same header.

### Results

Initialize `CResult` to zero and set `struct_size = sizeof(CResult)` before each
call. A `struct_size` below the end of `grpc_code` or above 4096 bytes fails
without writing. `error_code` uses `ZEROBUS_ERROR_*` in `zerobus.h`; treat
unknown values as `ZEROBUS_ERROR_UNKNOWN`. The concurrent-headers code is reserved.
`ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` reports a blocking multiplexed
call or synchronous create from an ack, headers or completion callback. `grpc_code` is -1 when no gRPC status is
available. Free `error_message` with `zerobus_free_error_message` in a result
you pass in. In a callback's `CResult`, copy it instead; don't free it.
An async call with a NULL callback returns false at once with a non-retryable
`ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.

### Async stream creation callback

For callers that do not want to block a thread in the synchronous stream
creation functions, use `zerobus_sdk_create_stream_async`,
`zerobus_sdk_create_stream_with_headers_provider_async`,
`zerobus_sdk_create_stream_with_pat_async` (`pat-auth` feature), or
`zerobus_sdk_create_stream_with_auth_async`. Each
validates the request, writes `result`, and queues the work on the Rust
runtime, which invokes a one-shot `CreateStreamAsyncCallback` with either the
created `CZerobusStream*` or a null stream plus a failure `CResult`. The
callback runs on a runtime thread and can run before the scheduling call
returns; `result` is already written by then. A sync create (ordinary,
recreate, Arrow, or persistent) called from an ack, headers, or async
completion callback fails at once with a fixed non-retryable error; use an async create
where one exists, or another thread.

The callback receives a `const CResult*` that is valid only for the duration of
the call; its `struct_size` is the end of the last field the library writes.
Read a field only if `struct_size` covers the field's end, and copy
`error_message` if needed. All string, descriptor, and config inputs are copied
before the async create call returns. The SDK handle must be valid during each
create call; do not free it while a call is starting. Free does not cancel
pending creates, which may still return a stream. Keep `callback_user_data` valid
until the completion callback. `CStreamAuth.user_data` follows the ownership
rule above: the FFI calls `free_user_data` after the last auth callback, or at
once when no callback owns the data. A null `free_user_data` gives no signal
that the last callback has returned, so `user_data` and the callback must stay
valid for the life of the process.

### Multiplexed streams (Beta)

When one stream is the throughput bottleneck and global ordering is not
required, a multiplexed stream opens several sub-streams to the same table and
routes records round-robin across them. Ordering is preserved only within each
sub-stream. Ingest calls return an opaque message ID instead of an offset:

```c
CResult r = { .struct_size = sizeof(CResult) };
CStreamConfigurationOptions opts = { .struct_size = sizeof(CStreamConfigurationOptions) };
if (!zerobus_get_default_config(&opts)) return;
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
    r = (CResult){ .struct_size = sizeof(CResult) };
    zerobus_multiplexed_stream_ingest_proto_record(mux, rec[i], rec_len[i], &r);
    if (r.success) { i++; continue; }
    /* rec[i] was not queued. */
    bool retryable = r.is_retryable;
    zerobus_free_error_message(r.error_message);
    if (zerobus_multiplexed_stream_is_closed(mux)) break;
    if (!retryable) { reject_record(i++); continue; }  /* the record is invalid */
    backoff();  /* retryable while the mux is open: try rec[i] again */
}

r = (CResult){ .struct_size = sizeof(CResult) };
bool ok = zerobus_multiplexed_stream_flush(mux, &r);  /* wait once for every ack */
if (!ok) zerobus_free_error_message(r.error_message);
r = (CResult){ .struct_size = sizeof(CResult) };
ok = zerobus_multiplexed_stream_close(mux, &r) && ok;
if (!ok) zerobus_free_error_message(r.error_message);
if (!ok || i < n) {
    r = (CResult){ .struct_size = sizeof(CResult) };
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
- Each flush uses one `flush_timeout_ms` to queue earlier async ingests and
  wait for acknowledgments on all sub-streams. A terminal failure observed
  during that wait takes precedence over a timeout. A later flush or close
  gets its own timeout and can report a failure that arrived afterward.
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
  built against an older `zerobus.h` keeps working. If `auth` is non-NULL,
  its size is between the end of `cache_identity` and 4096 bytes inclusive,
  and `free_user_data` is set, the FFI takes ownership of `user_data`.
  It calls the hook exactly once, even if validation rejects an unknown
  field. A NULL or out-of-range auth struct leaves `user_data` with the
  caller. The FFI still owns `ack_user_data` in these cases.
- For a custom headers provider, set `kind` to
  `CStreamAuthKind_HEADERS_PROVIDER` and `headers_callback`, `user_data` and
  `free_user_data`. One headers callback serves every sub-stream. The FFI
  serializes calls into it, so a slow callback delays every sub-stream's open;
  keep it fast. It must not call `zerobus_multiplexed_stream_*` functions.
- For federated authentication, use `CStreamAuthKind_FEDERATED` with the same
  token supplier and cache identity as for ordinary streams.
- For PAT authentication (Private Preview, `pat-auth` feature), set `kind` to
  `CStreamAuthKind_PAT` and `token` to a non-empty personal access token. Set
  `headers_callback`, `client_id`, `client_secret`, `idp_token_callback` and
  `cache_identity` to NULL. The token is
  copied before `user_data` is released; the caller owns the token. A workspace
  URL is not needed. Define `ZEROBUS_PAT_AUTH` before including `zerobus.h`.
  The release libraries are built without `pat-auth`, so with them the PAT
  kind compiles and links, but every create with it fails with the
  non-retryable unsupported authentication error. See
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

To fetch a schema directly, call `zerobus_proto_schema_fetch_async` with the
workspace URL, table name and OAuth client credentials. The service principal
needs `USE CATALOG`, `USE SCHEMA` and `SELECT`. The SDK requests a separate
read token and fetches the table metadata. Each request has a 30-second timeout.
The completion callback owns the returned schema and must eventually release
it with `zerobus_proto_schema_free`. The callback borrows its result and
error message until it returns.

Build a protobuf descriptor and encode records straight from Unity Catalog
table metadata — no pre-generated `.proto` file and no second Rust crate:

```c
CResult r = { .struct_size = sizeof(CResult) };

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

r = (CResult){ .struct_size = sizeof(CResult) };
CZerobusStream *stream = zerobus_sdk_create_stream(
    sdk, table_name, desc, dlen, client_id, client_secret, &opts, &r);
if (stream == NULL) {
    zerobus_free_error_message(r.error_message);
    zerobus_proto_schema_free(schema);
    return;
}

uint8_t *buf = NULL;
uintptr_t len = 0;
r = (CResult){ .struct_size = sizeof(CResult) };
if (!zerobus_proto_schema_encode_json(schema, record_json, &buf, &len, &r)) {
    zerobus_free_error_message(r.error_message);
    zerobus_stream_free(stream);
    zerobus_proto_schema_free(schema);
    return;
}

const uint8_t *records[] = { buf };
const uintptr_t record_lens[] = { len };
r = (CResult){ .struct_size = sizeof(CResult) };
if (zerobus_stream_ingest_proto_records(stream, records, record_lens, 1, &r) < 0) {
    zerobus_free_error_message(r.error_message);
    zerobus_free_proto_bytes(buf, len);
    zerobus_stream_free(stream);
    zerobus_proto_schema_free(schema);
    return;
}
zerobus_free_proto_bytes(buf, len);

int failed = 0;
r = (CResult){ .struct_size = sizeof(CResult) };
if (!zerobus_stream_flush(stream, &r)) {
    zerobus_free_error_message(r.error_message);
    failed = 1;
}
r = (CResult){ .struct_size = sizeof(CResult) };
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

## TLS and binary metadata

Use `zerobus_sdk_builder_tls_ca_certificate_pem` or
`zerobus_sdk_builder_tls_ca_certificate_file` to trust additional issuers.
For mutual TLS, use `zerobus_sdk_builder_tls_client_identity_pem` or
`zerobus_sdk_builder_tls_client_identity_files` with the chain and private key.
Use `zerobus_sdk_builder_tls_domain_name` for a server name override and
`zerobus_sdk_builder_tls_without_native_roots` to trust only explicit issuers.
The core rechecks file changes before connecting. Check the boolean return
and `CResult` for each call. Combining these options with disabled TLS fails at build.

For a lowercase metadata key ending in `-bin`, assign the result of
`zerobus_alloc_binary_header_value(bytes, length)` to `CHeader.value`. The
helper accepts embedded zeros and converts the bytes to the standard base64
text expected by the existing header ABI. If you have already encoded the data,
use `zerobus_alloc_cstring` instead. Both values use the usual header cleanup.

## Stream statistics

After ingesting and flushing, inspect a gRPC stream with this snippet.

```c
CStreamStats stats = {0};
stats.struct_size = sizeof(stats);
if (zerobus_stream_stats(stream, &stats)) {
    printf("Records in flight: %" PRIu64 "\n", stats.records_in_flight);
    zerobus_free_error_message(stats.last_error_message);
}
```

Include `<stdio.h>`, `<inttypes.h>` and `zerobus.h`. For Flight or persistent
streams use `zerobus_arrow_stream_stats` or `zerobus_persistent_stream_stats`.
Snapshots never consume records. The last error survives successful recovery.
The in-flight count is in rows and the acknowledged offset identifies a
complete batch. An offset of -1 means no complete batch has been acknowledged.

To receive individual Arrow transmissions, acknowledgments and reconnects
(Beta), call `zerobus_arrow_stats_register`, set `stats_exporter_id` on the
Arrow options, and call `zerobus_arrow_stats_unregister` after starting the
creates. Each stream retains the callback through recreation. Use a separate
registration per stream to distinguish their offsets. A sent event includes
the attempt number and the bytes and rows in the transmitted portion.

Arrow stats registration takes ownership of the context on entry, including on
failure. Supply a destructor to release it after the final in-flight use. Arrow
callbacks can run concurrently on I/O workers. Update atomics or enqueue without
blocking. These callbacks must not unwind or call the SDK.

To poll aggregate metrics, call `zerobus_enable_stream_metrics()` before
creating streams. This enables collection for subsequent streams for the
lifetime of the native library. Read a `ZEROBUS_METRIC_*` value with
`zerobus_stream_metric` on the collection thread. Counters measure logical
rows and payload bytes accepted and acknowledged, successful automatic
reconnects, and last-error updates. Automatic replay does not inflate the
totals. Manual recreation opens a new stream and counts its replay as new
input. Flight byte counts estimate Arrow buffer memory, including shared
buffers. They advance on complete batch acknowledgment. The in-flight row
gauge updates on partial acknowledgments too.

## API Reference

See `zerobus.h` for the complete C API documentation.
