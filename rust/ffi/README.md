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

The personal access token entry points (Private Preview, see
[Authentication](#authentication)) are compiled only with the `pat-auth`
feature. It is off by default and can be added to any build command on this
page:

```bash
cargo build -p zerobus-ffi --release --features pat-auth
```

The persistent stream entry points (Beta, see
[Persistent streams](#persistent-streams)) are compiled only with the `eos`
feature. It is off by default. The Go SDK build turns it on:

```bash
cargo build -p zerobus-ffi --release --features eos
```

The Avro entry points (Beta, see [Avro streams](#avro-streams)) are compiled
only with the `avro` feature, which is off by default. To build with Avro,
use Rust 1.89 or newer:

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
for JSON, proto, and Avro records. Zero is rejected with a non-retryable error. A
larger ingest call fails with a non-retryable error before any send; the
`_nowait` calls drop such a record without reporting it. When the flag is
false, the core default of 10,420,224 bytes applies. A value above the default
passes this check, but the server rejects a request above 10 MiB.

`max_inflight_requests` above 576,460,752,303,423,487 on 64-bit targets (268,435,455 on
32-bit targets) fails stream creation with a non-retryable
`ZEROBUS_ERROR_INVALID_ARGUMENT`, and so does a value below the maximum whose memory cannot
be reserved; on Linux, the OS can still kill the process later if it overcommits memory.
`CArrowStreamConfigurationOptions.max_inflight_batches` above 2,305,843,009,213,693,951 on
64-bit targets (536,870,911 on 32-bit targets) fails the same way.

Zero-initialize `CArrowStreamConfigurationOptions`, set `struct_size`, then use
`zerobus_arrow_get_default_config` to fill its defaults. The struct follows the
same size and `bool` rules; its minimum `struct_size` is the end of
`stream_paused_max_wait_time_ms` (88 bytes on 64-bit targets), and an older
header (at least the minimum) gets defaults for the fields it does not cover.
A size that ends inside `stats_callback` or `stats_user_data` fails with
non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`.
Its `stream_paused_max_wait_time_ms` value is present only when
`has_stream_paused_max_wait_time_ms` is true. `ipc_compression` accepts
`ZEROBUS_ARROW_COMPRESSION_NONE`, `ZEROBUS_ARROW_COMPRESSION_LZ4_FRAME`,
`ZEROBUS_ARROW_COMPRESSION_ZSTD`, and `ZEROBUS_ARROW_COMPRESSION_GRPC_ZSTD`;
other values fail stream creation with a non-retryable error. `reserved0` must
be 0; another value fails stream creation with a non-retryable error.
`dictionary_handling` accepts `ZEROBUS_ARROW_DICTIONARY_HYDRATE` (the default),
`ZEROBUS_ARROW_DICTIONARY_RESEND`, and `ZEROBUS_ARROW_DICTIONARY_DELTA`. Zerobus
does not support Arrow dictionaries yet; Resend or Delta with dictionary-encoded
columns fails stream creation with `ZEROBUS_ERROR_INVALID_SCHEMA`. Passing NULL
options uses the defaults. `CRecord`, `CRecordArray`, and `CArrowBatchArray`
have fixed layouts and no `struct_size`.

### Arrow stream stats (Beta)

`CArrowStreamConfigurationOptions.stats_callback` (Beta) receives Arrow Flight
batch and reconnect statistics inline on the stream IO task. Calls can run
concurrently; `stats_user_data` must be thread-safe. Return at once. Do not
block, call SDK functions, or unwind. A slow callback delays acknowledgments,
flush and wait; acknowledgment stats run before the offset is published. The
stat pointer is valid only during the call. NULL disables the callback.

Without a callback, no callback-specific accounting runs. With one, each batch
allocates an atomic counter, and each send locks an encoder slot. Each data
frame parses an IPC header and locks the slot; the first frame per send attempt
also increments the counter. An acknowledgment that completes batches allocates
an offsets vector and dispatches each event. Each callback enters and leaves a
mutex gate. With gRPC compression, extra frame tracking and locking measure
compressed sizes.

Keep `stats_user_data` valid until a failed create reports its error, or until
the last free of the stream and of every stream recreated from it returns and
every scheduled recreate has reported its result. No stats call starts after
that. A pending recreate counts as a stream until it reports its result. The
last of these frees waits for running stats calls, so do not hold a lock the
callback needs while calling free.

A recreated stream uses the same stats callback and user data; its offsets and
attempts start over, events carry no stream id, and recreation emits no
`RECONNECTED` event.

This example takes an SDK, schema, credentials, and IPC batches prepared by the
caller. Keep `counts` alive until the stream and its recreations are freed. On
failure the caller owns `*stream_out`, if non-NULL, and can inspect unacknowledged
batches before freeing it.

```c
#include <stddef.h>
#include <stdatomic.h>
#include <stdio.h>
#include "zerobus.h"

typedef struct {
    _Atomic unsigned sent, acked, reconnected;
} StatsCounts;

static void on_stats(const CStreamStat *stat, void *user_data) {
    StatsCounts *counts = user_data;
    if (stat->struct_size < offsetof(CStreamStat, kind) + sizeof(stat->kind)) return;
    switch (stat->kind) {
    case CStreamStatKind_BATCH_SENT: atomic_fetch_add(&counts->sent, 1); break;
    case CStreamStatKind_BATCH_ACKED: atomic_fetch_add(&counts->acked, 1); break;
    case CStreamStatKind_RECONNECTED: atomic_fetch_add(&counts->reconnected, 1); break;
    default: break;
    }
}

static void print_error(CResult *result) {
    fprintf(stderr, "%s\n", result->error_message ? result->error_message : "SDK error");
    zerobus_free_error_message(result->error_message);
}

/* Each batches[i] holds one IPC stream with a schema and one record batch. */
static bool ingest_with_stats(CZerobusSdk *sdk, const char *table,
                              const uint8_t *schema, size_t schema_len,
                              const char *client_id, const char *client_secret,
                              const uint8_t *const *batches, const size_t *lengths,
                              size_t count, StatsCounts *counts, CArrowStream **stream_out) {
    *stream_out = NULL;
    if (!atomic_is_lock_free(&counts->sent) || !atomic_is_lock_free(&counts->acked) ||
        !atomic_is_lock_free(&counts->reconnected)) return false;
    CArrowStreamConfigurationOptions options = {0};
    options.struct_size = sizeof(options);
    if (!zerobus_arrow_get_default_config(&options)) return false;
    options.stats_callback = on_stats;
    options.stats_user_data = counts;

    CResult result = { .struct_size = sizeof(result) };
    *stream_out = zerobus_sdk_create_arrow_stream(sdk, table, schema, schema_len,
                                                  client_id, client_secret, &options, &result);
    if (!*stream_out) { print_error(&result); return false; }
    for (size_t i = 0; i < count; ++i) {
        result = (CResult){ .struct_size = sizeof(result) };
        if (zerobus_arrow_stream_ingest_batch(*stream_out, batches[i], lengths[i], &result) < 0) {
            print_error(&result);
            return false;
        }
    }
    result = (CResult){ .struct_size = sizeof(result) };
    if (!zerobus_arrow_stream_flush(*stream_out, &result)) { print_error(&result); return false; }
    return true;
}
```

The caller must initialize `counts` to zero and, after success, close and free the
stream. The example requires lock-free counters to keep the callback non-blocking.
Check close errors. On failure, inspect unacknowledged batches before free.

### Arrow stream operations

`zerobus_sdk_recreate_arrow_stream` and `zerobus_sdk_recreate_arrow_stream_async` re-send
the unacknowledged batches of a closed Arrow stream. The synchronous call rejects an open
source with non-retryable `ZEROBUS_ERROR_INVALID_STATE`, then rejects a source that
imported C Data with non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`. The async call
rejects C Data already imported at scheduling first, without a callback; otherwise an open
source fails in the callback. To recreate a C Data source, use the `_with_copy` forms
below. Do not race a synchronous call with source ingestion or free. For an async call, do
not ingest into the source until the callback runs, and do not race scheduling with free.
After the async call returns, the caller may free the source at any time, including in the
callback; the pending recreate keeps its own reference. The caller must still free the
source. The new stream uses the source's table, options, and auth callback with its
`user_data`; `free_user_data` runs after the last of these streams is freed. Success means
the re-sent batches are queued, not necessarily durable; flush the new stream to confirm
durability. After success, recover from the new stream; recreating from the same source
again re-sends its batches. A failed recreation can have re-sent batches already; a retry
can send them twice. To retry after a failure, keep the source until the callback reports
success. The callback runs on an SDK runtime thread. Synchronous stream creates and
recreates, and blocking mux calls, from this callback fail with
`ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK`. Other blocking FFI calls, such as flush,
close, and wait, fail with `ZEROBUS_ERROR_PANIC` on this thread; hand that work to
another thread.

`zerobus_sdk_recreate_arrow_stream_with_copy` and
`zerobus_sdk_recreate_arrow_stream_with_copy_async` are Beta: their names and shapes may
change. They recreate a closed source that imported C Data by copying unacknowledged batches
through Arrow IPC into SDK-owned buffers before replay. The copy needs memory for the
unacknowledged data and temporary IPC buffers, and more when batches share a dictionary:
each copied batch carries its own copy of it. A copy failure returns
`ZEROBUS_ERROR_INVALID_ARGUMENT` and sends nothing. IPC-only sources are replayed without an
extra copy. The async form reports an open source, C Data included, in its callback with
`ZEROBUS_ERROR_INVALID_STATE`. Free of a C Data source waits until a pending async copy
finishes. To retry after a failure, keep the source until the callback reports
success. The ownership, racing, `user_data`, durability and retry rules above apply to the
`_with_copy` forms, including no synchronous call on an SDK runtime thread.

Arrow stream operations also have callback-based asynchronous forms:
`zerobus_arrow_stream_ingest_batch_async`, `zerobus_arrow_stream_ingest_c_data_async`,
`zerobus_arrow_stream_wait_for_offset_async`, `zerobus_arrow_stream_flush_async`,
`zerobus_arrow_stream_close_async`, and `zerobus_arrow_stream_get_unacked_batches_async`.
A successfully scheduled operation invokes its callback once. An invalid result size or
stream, a NULL callback, or a scheduling panic returns false without a callback; an
invalid result size is not written. The IPC ingest
also returns false for null, empty or malformed IPC, a schema mismatch, or an empty batch.
The C Data ingest returns false for invalid C Data; its schema mismatch and empty batch
arrive in the callback, like later errors. IPC is decoded, and C Data is imported, before
return, so the caller can then release the IPC bytes. Sequential async ingest, flush and
close calls on one stream are admitted in submission order: a call is ordered after every
such call on the same stream that returned before it started, on any thread. Concurrent
calls from different threads have no defined relative order. Their callbacks can run in a
different order. A callback offset means the batch is queued, not durable. Callbacks run
on SDK runtime threads; hand blocking FFI work, such as flush, close or wait, to another
thread. Arrow free is permitted from a completion callback under its documented
restrictions.

`zerobus_sdk_create_arrow_stream_with_auth_async` takes the same inputs as
`zerobus_sdk_create_arrow_stream_with_auth`. PAT auth is not supported for Arrow streams
and returns false with non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`. These also return
false without a callback: a NULL, non-UTF-8 or empty table name; missing or unparseable
schema bytes; and an options struct with a bad `struct_size`, nonzero bytes past the fields
this library knows, a bool field that is not 0 or 1, or a nonzero `reserved0`. These fail
in the `CreateArrowStreamAsyncCallback`: a table name that is not a valid header value, a
schema that the create rejects, an unknown `ipc_compression` or `dictionary_handling`, and
option values that the stream builder checks, such as `max_inflight_batches` above its
maximum. On success the caller owns the new stream.
`zerobus_arrow_stream_get_unacked_batches_async` reads the unacknowledged batches of a
closed or failed stream without blocking, so it may be called from a callback. An open
stream fails in the callback with non-retryable `ZEROBUS_ERROR_INVALID_STATE` and an empty
array. Its `ArrowBatchArrayAsyncCallback` owns the array and frees it with
`zerobus_arrow_free_batch_array`. Do not free the stream before that callback runs.

`max_inflight_batches` bounds admitted batches, not scheduled calls. Each async ingest
decodes IPC bytes or imports C Data before the capacity wait and retains the decoded batch or
imported data until admission. Bound your scheduling window: for example, wait for
callbacks and flush every N batches before scheduling more.

Free does not flush, and it drops unacknowledged batches. To keep the data, call
`zerobus_arrow_stream_close` after every ingest callback has run, or wait for a successful
`zerobus_arrow_stream_close_async` callback. A successful async close covers every earlier
async ingest that succeeded. Check each ingest callback: a failed ingest is not kept.
Wait for callbacks of ingests that may still be starting on other threads. Then free the
stream. If close fails, read `zerobus_arrow_stream_get_unacked_batches` before free, not
from inside a callback, or call `zerobus_arrow_stream_get_unacked_batches_async` and free
in its callback.
An async flush or close covers earlier sequentially submitted async ingests that succeed,
even if their callbacks have not run. The wait for earlier calls and the operation share
one `flush_timeout_ms` budget, counted from the call.
`zerobus_arrow_stream_wait_for_offset_async` takes no turn: it waits only for the
acknowledgment, within its own `flush_timeout_ms`, so an acknowledged offset succeeds at
once. If the budget runs out before a flush gets its turn, the flush covers nothing and
reports the flush timeout, or the stream's own error if the stream has failed. If the
budget runs out before a close gets its turn, close publishes anyway, so every earlier
async ingest that has not yet queued its batch (still waiting for its turn or for
capacity) fails with `ZEROBUS_ERROR_INVALID_STATE`. The usual cause is a recovery that is
still running: close interrupts it and reports the error that started it, such as
`ZEROBUS_ERROR_STREAM_CLOSED` after a server ack timeout or
`ZEROBUS_ERROR_CONNECTION_TIMEOUT` after a reconnect timed out, even if the covered
batches are durable. Otherwise close succeeds only if the batches it covers are
acknowledged by the deadline, and else reports the flush timeout
(`ZEROBUS_ERROR_STREAM_CLOSED`). Transport cleanup can add up to 500 ms after the budget
before the callback runs. A wait or flush still running when close starts can fail; use
the close result instead. Synchronous calls are not ordered with async calls. Before a
synchronous flush or close, wait for all earlier ingest callbacks.

For an IPC-only stream, pending operations still run after free, and the stream
runs with them, headers-provider and token callbacks included, until the last
one completes. Without a `free_user_data` hook, nothing tells the caller when
`user_data` is safe to free. To free it, pass a `free_user_data` hook: it runs
only after the last headers-provider or token callback has returned. For a C
Data stream, free aborts them: pending operations fail, except an ingest that
already queued its batch, which still reports its offset, and a pending
`zerobus_sdk_recreate_arrow_stream_with_copy_async`: free waits for its copy,
and the recreate then continues. A headers-provider or token callback can still
be running when free returns; `free_user_data` runs after it returns. Do not
call any function on a handle concurrently with free. Already-scheduled work and
its completion callbacks may continue. The header describes the C Data shutdown
requirements.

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

**Beta:** the persistent stream API can change in a minor release.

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
| Stats (Beta) | `zerobus_persistent_stream_get_stats` |

Pass NULL as `resume_stream_id` to create a stream, or a saved stream ID to
resume it. A resumed stream numbers its offsets from the resume watermark plus
one. Only JSON and compiled protobuf records are supported.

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

`zerobus_sdk_create_arrow_stream_with_auth` and
`zerobus_sdk_create_arrow_stream_with_auth_async` accept headers provider, OAuth,
and federated auth. PAT is not supported for Arrow streams. With `eos`,
`zerobus_sdk_create_persistent_stream_with_auth` accepts headers provider,
OAuth, and PAT (with `pat-auth`), but not federated auth.
`zerobus_sdk_create_multiplexed_stream` and its `_async` variant accept headers
provider, OAuth, federated auth, and PAT (with `pat-auth`).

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
is built with `--features avro` (which requires Rust 1.89). `zerobus.h`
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
these entry points. The SDK handle must be valid during the async create call;
the pending create keeps its own reference, and free does not cancel it.
Keep `callback_user_data` valid until the callback runs. Handle lifetime and close
ordering match JSON and protobuf streams, including waiting for async ingest callbacks
before close, and async ingest and flush calls are admitted in submission order; see
[JSON/protobuf stream handle lifetime](#jsonprotobuf-stream-handle-lifetime).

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
decodes it. Use `zerobus_alloc_binary_header_value(data, len)` to encode raw
bytes for `CHeader.value`. The helper returns padded base64, including for bytes
with NUL or non-UTF-8 values. The SDK decodes the value only under a key that
ends in `-bin`; under other keys it is sent as base64 text. A zero length
returns an empty string, even for NULL data. NULL data with a nonzero length,
allocation failure, or length overflow returns NULL. Do not store a NULL value,
which fails the call with a non-retryable error; set `error_message` instead, as
in the example below. The SDK frees the result with `zerobus_free_headers`,
like a value from `zerobus_alloc_cstring`. Raw binary in `CHeader.value` is not
supported.

This callback returns an empty header set. A real provider can allocate an array
with `zerobus_alloc_header_array`, its strings with `zerobus_alloc_cstring`, and
`-bin` values with `zerobus_alloc_binary_header_value`.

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

This callback returns one `-bin` header with raw bytes. On an allocation failure
it reports a temporary error; the SDK frees the partly filled array with it.

```c
#include <stddef.h>
#include <stdint.h>
#include "zerobus.h"

static void binary_headers(void *user_data, CHeaders *out) {
    static const uint8_t trace[] = {0x00, 0xff, 0x0d, 0x0a};
    static const char key[] = "x-trace-bin";
    static const char oom[] = "out of memory";
    (void)user_data;
    if (out == NULL) return;
    uintptr_t written = offsetof(CHeaders, error_message) + sizeof(out->error_message);
    if (out->struct_size < written) return;
    out->struct_size = written;
    CHeader *headers = zerobus_alloc_header_array(1);
    if (headers == NULL) {
        out->error_message = zerobus_alloc_retryable_error_message(
            (const uint8_t *)oom, sizeof(oom) - 1);
        return;
    }
    out->headers = headers;
    out->count = 1;
    headers[0].key = zerobus_alloc_cstring((const uint8_t *)key, sizeof(key) - 1);
    headers[0].value = zerobus_alloc_binary_header_value(trace, sizeof(trace));
    if (headers[0].key == NULL || headers[0].value == NULL) {
        out->error_message = zerobus_alloc_retryable_error_message(
            (const uint8_t *)oom, sizeof(oom) - 1);
    }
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
`zerobus_sdk_create_stream_with_auth`, its `_async` variant,
`zerobus_sdk_create_arrow_stream_with_auth`, its `_async` variant,
`zerobus_sdk_create_multiplexed_stream`, or its `_async` variant. A federation
policy must already be configured in Databricks. The IdP token callback fills a
zeroed `CIdpToken` output buffer. The SDK sets `struct_size` to the buffer size.
Write only complete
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

### TLS settings

TLS is on by default and trusts the system CA certificates. Configure TLS on
the builder before `zerobus_sdk_builder_build`. These settings apply to the
Zerobus channel (gRPC and Arrow Flight). They do not apply to the OAuth token
request to the workspace URL.

- `zerobus_sdk_builder_tls_ca_certificate_pem` and
  `zerobus_sdk_builder_tls_ca_certificate_file` add CA certificates. Call them
  more than once to trust more certificates.
- `zerobus_sdk_builder_tls_client_identity_pem` and
  `zerobus_sdk_builder_tls_client_identity_files` set the client certificate
  chain and private key for mutual TLS. A new identity replaces the earlier one.
- `zerobus_sdk_builder_tls_domain_name` sets the name the server certificate is
  checked against: a DNS name or an IP address, with no scheme or port. Any
  other value, such as `https://host:443`, fails at once.
- `zerobus_sdk_builder_tls_without_native_roots` stops the Zerobus channel from
  trusting the system CA certificates. Add a CA certificate when you use it.
  No call turns the system CA certificates on again.

```c
CResult result = { .struct_size = sizeof(CResult) };
CZerobusSdkBuilder *builder = zerobus_sdk_builder_new();
zerobus_sdk_builder_endpoint(builder, "<zerobus-endpoint>");
zerobus_sdk_builder_unity_catalog_url(builder, "<workspace-url>");
if (!zerobus_sdk_builder_tls_ca_certificate_pem(builder, ca_pem, ca_pem_len, &result) ||
    !zerobus_sdk_builder_tls_without_native_roots(builder, &result)) {
    fprintf(stderr, "TLS setup failed: %s\n", result.error_message);
    zerobus_free_error_message(result.error_message);
    zerobus_sdk_builder_free(builder);
    return;
}
```

Each TLS setter returns `bool` and writes a `CResult`. It copies the bytes and
strings before it returns, so you can free them after the call. A PEM pointer
must point to its length in readable bytes. A setter rejects a null pointer,
empty PEM data, an empty string, a non-UTF-8 file path or name, and an invalid
domain name with a non-retryable error. The builder keeps its earlier settings
if a setter fails.

The SDK checks PEM data and files when a stream connects:

- Invalid PEM data fails with a non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`.
  CA PEM data with no certificate in it is ignored. It fails only when no
  trusted CA is left, that is, when the system CA certificates are off and no
  other CA certificate is usable. System CA certificates off with no CA
  certificate added also fails this way.
- A file that is missing, unreadable, not a regular file, or larger than 1 MiB
  fails with a non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`.
- File content the SDK cannot use, such as a certificate that does not match
  its key, fails with a retryable `ZEROBUS_ERROR_CHANNEL_CREATION`, because a
  rotation may be in progress. A CA file with no certificate is ignored like CA
  PEM data with no certificate; when it leaves no trusted CA, it fails with this
  retryable error. When the settings mix files and PEM data and the SDK cannot
  tell which input it cannot use, the error is also retryable.

The SDK reads the files again on each connect. A changed file is used on the
next connect or reconnect. If the SDK cannot read or use the files when it
reuses a gRPC channel, it keeps that channel and logs a warning. Replace a
client certificate and its key together: write both into a new directory, then
switch a symbolic link to that directory. Use absolute paths, because the SDK
resolves a relative path when it opens the channel.

The last call between `zerobus_sdk_builder_disable_tls` and any TLS setter wins.
A TLS setter after `disable_tls` turns TLS on again and uses the settings of
all earlier TLS setters. `disable_tls` after a TLS setter selects a plaintext
channel.
TLS settings apply to an `https://` endpoint or one with no scheme. An
`http://` endpoint is always plaintext: TLS settings do not protect it, but TLS
settings the SDK cannot read or use still fail stream creation.
With TLS disabled, stream creation works only for an `http://` endpoint. An
endpoint with no scheme becomes `https://` at build, so stream creation fails.

### JSON/protobuf stream handle lifetime

Keep the stream handle valid while an operation starts. Once a blocking ingest,
wait, flush, close, unacked-record read, or recreate call has taken its stream reference,
`zerobus_stream_free` drops only the caller's reference. The call can finish.

You may free the handle once an async call, including `zerobus_stream_close_async`,
returns. The task retains any stream reference it needs through callback
completion. Keep the completion callback and its data alive until it returns.
Freeing the handle can suppress pending acknowledgment callbacks.
After a failed close, reading or replaying unacknowledged records needs the handle,
so keep it until a blocking close returns or the close callback reports.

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
alive until that callback returns. Synchronous stream creates and recreates,
and blocking mux calls, fail with non-retryable
`ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` in an acknowledgment callback. An
acknowledgment callback may schedule async close. Return from the callback before waiting for close to complete,
regardless of the drain timeout. The FFI's Tokio runtime uses one worker
thread per available CPU by default. With only one available CPU, blocking
that thread in the callback can prevent the async close task from running
even if you set a finite drain timeout.

Wait for close to return or its callback to run before reading unacknowledged
records or recreating the stream. Acknowledgments can still arrive during close.
A wait or flush that runs during close can fail even if close later acknowledges
its records; use the close result instead.

These rules do not apply to Arrow or persistent stream handles. For Arrow close,
see [Arrow stream operations](#arrow-stream-operations) above.

Sequential async ingest and flush calls on one gRPC stream are admitted in submission
order, as for Arrow streams above: a call is ordered after every such call on the same
stream that returned before it started, on any thread. Calls that overlap have no defined
order, and callbacks can run in a different order. An async flush covers earlier
async ingests that succeeded, even if their callbacks have not run. Its `flush_timeout_ms`
budget also covers its wait for that turn. If the budget runs out before the flush gets
its turn, the flush covers nothing and fails with the flush timeout, or with the stream's
own error if the stream has failed. `zerobus_stream_wait_for_offset_async` takes no turn.
Close takes no turn either, so wait for the callbacks of earlier async calls before
close. Synchronous calls, including the `*_nowait` ingests, are not ordered with async
calls. An async flush does not cover an async ingest that started after it, and may not
cover a synchronous or `*_nowait` ingest that started after it.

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

### Stream stats (Beta)

`zerobus_stream_get_stats`, `zerobus_arrow_stream_get_stats` and
`zerobus_persistent_stream_get_stats` (persistent streams need `eos`) write a
stream's counters to a `CStreamStats`: records in flight (rows for Arrow
streams), the last acknowledged offset, completed recoveries, and the last error
with its `ZEROBUS_ERROR_*` code, gRPC code, retryable flag, Unix epoch
milliseconds and message. See the Stream Statistics section of `rust/README.md`
for what each counter means.

Initialize the struct to zero and set `struct_size = sizeof(CStreamStats)`
first. The minimum `struct_size` is 80 bytes on 64-bit targets, the end of
`reserved0`. A size below that, or above 4096 bytes, fails with
`ZEROBUS_ERROR_INVALID_ARGUMENT`. On success, bytes beyond
`sizeof(CStreamStats)`, up to `struct_size`, are set to zero.

The getters work after close, until free, and consume nothing. Call them from
any thread, including during close, but not while free runs on the handle. Each
field is read separately, so a snapshot taken during ingest can mix values from
slightly different moments. A recreated stream starts with fresh counters, so
read the old handle's stats before you free it.

The stored error can differ from the code that a failing call returned. For
example, when a server `InvalidArgument` status ends a gRPC stream,
`zerobus_stream_flush` returns `ZEROBUS_ERROR_INVALID_ARGUMENT` with `grpc_code`
-1, but the snapshot holds `ZEROBUS_ERROR_STREAM_CLOSED` with gRPC code 3.
Without an acknowledgment, `has_last_acked_offset` is false and
`last_acked_offset` is 0. Without an error, `has_last_error` is false,
`last_error_grpc_code` is -1, the other error fields are 0, and
`last_error_message` is NULL. Free a non-NULL `last_error_message` with
`zerobus_free_error_message` before reusing the struct. Interior NUL bytes in
it are replaced by U+FFFD.

After ingesting records in a loop and flushing, read a snapshot:

```c
CStreamStats stats = { .struct_size = sizeof(CStreamStats) };
CResult result = { .struct_size = sizeof(CResult) };
if (zerobus_stream_get_stats(stream, &stats, &result)) {
    printf("Records in flight: %llu\n",
           (unsigned long long)stats.records_in_flight);
    zerobus_free_error_message(stats.last_error_message);
} else {
    zerobus_free_error_message(result.error_message);
}
```

### Results

Initialize `CResult` to zero and set `struct_size = sizeof(CResult)` before each
call. A `struct_size` below the end of `grpc_code` or above 4096 bytes fails
without writing. `error_code` uses `ZEROBUS_ERROR_*` in `zerobus.h`; treat
unknown values as `ZEROBUS_ERROR_UNKNOWN`.
`ZEROBUS_ERROR_CONCURRENT_HEADERS_CALLBACK` is reserved.
`ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` means a synchronous stream create or
recreate, or a blocking mux call, ran in a covered callback; the Multiplexed
streams section lists the covered callbacks. `grpc_code` is -1 when no gRPC
status is available. Free `error_message` with `zerobus_free_error_message` in
a result you pass in. In a callback's `CResult`, copy it instead; don't free it.
An async call with a NULL callback returns false at once with a non-retryable
`ZEROBUS_ERROR_INVALID_POINTER` error and schedules no task.

### Async stream creation callback

For callers that do not want to block a thread in the synchronous stream
creation functions, use `zerobus_sdk_create_stream_async`,
`zerobus_sdk_create_stream_with_headers_provider_async`,
`zerobus_sdk_create_stream_with_pat_async` (`pat-auth` feature), or
`zerobus_sdk_create_stream_with_auth_async`, or
`zerobus_sdk_create_avro_stream_with_auth_async` (`avro` feature). Each
validates the request, writes `result`, and queues the work on the Rust
runtime, which invokes a one-shot `CreateStreamAsyncCallback` with either the
created `CZerobusStream*` or a null stream plus a failure `CResult`. The
callback runs on a runtime thread and can run before the scheduling call
returns; `result` is already written by then. Every async call writes `result`
before queuing the work, so a callback that runs first cannot race the write.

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
required, a multiplexed stream routes records round-robin across sub-streams.
Order is kept only within each sub-stream. Ingest returns opaque message IDs
instead of offsets. Ingest in a loop, then flush once:

```c
CResult r = { .struct_size = sizeof(CResult) };
CStreamConfigurationOptions opts = {0};
opts.struct_size = sizeof(opts);
zerobus_get_default_config(&opts);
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

/* records and lengths hold the caller's encoded protobuf records. */
bool ok = true;
size_t queued = 0;
for (; queued < count; ++queued) {
    r = (CResult){ .struct_size = sizeof(CResult) };
    zerobus_multiplexed_stream_ingest_proto_record(
        mux, records[queued], lengths[queued], &r);
    if (!r.success) {
        /* records[queued] and later were not queued; keep them. */
        zerobus_free_error_message(r.error_message);
        ok = false;
        break;
    }
}
r = (CResult){ .struct_size = sizeof(CResult) };
if (!zerobus_multiplexed_stream_flush(mux, &r)) {
    zerobus_free_error_message(r.error_message);
    ok = false;
}
r = (CResult){ .struct_size = sizeof(CResult) };
if (!zerobus_multiplexed_stream_close(mux, &r)) {
    zerobus_free_error_message(r.error_message);
    ok = false;
}
if (!ok) {
    /* Queued records that were not acknowledged; send them again later. */
    r = (CResult){ .struct_size = sizeof(CResult) };
    CRecordArray unacked = zerobus_multiplexed_stream_get_unacked_records(mux, &r);
    if (r.success) {
        resend_later(unacked); /* application code; copies what it keeps */
        zerobus_free_record_array(unacked);
    } else {
        zerobus_free_error_message(r.error_message);
    }
}
zerobus_multiplexed_stream_free(mux);
```

- For JSON, pass options with `record_type = ZEROBUS_RECORD_TYPE_JSON` and a
  NULL descriptor. NULL options select protobuf.
- IDs can be negative. Check `r.success`, not the returned sign. Pass IDs only
  to `zerobus_multiplexed_stream_wait_for_message_id` on the same mux. A
  successful empty batch returns -2, not an ID; a failed ingest returns -1.
- A NULL protobuf data pointer is valid only with length 0. Batch arrays may
  be NULL only for a count of 0; a protobuf element may be NULL only with
  length 0, and a JSON element must not be NULL.
- A batch goes to one sub-stream. Send at least `stream_count` batches to use
  all sub-streams. A failed ingest queues no records; keep them separately. A
  terminal lane error describes the stream, not necessarily that record.
- Async ingests and flushes on one sub-stream take effect in call order; a
  sub-stream at capacity delays later async calls on that sub-stream only. The
  `CZerobusMultiplexedStream` doc in `zerobus.h` gives the full rules, including
  the shared flush budget and calls made during a close. A flush timeout does
  not mean records are lost; recover them with `get_unacked_records`.
- `wait_for_message_id`, `close`, and `get_unacked_records` are not ordered with
  async calls. Close still waits for accepted async ingests, including capacity waits.
  `get_unacked_records` closes the mux and returns a snapshot on every call.
  Re-send the snapshot only once. Some returned records can already be durable
  on the server: acks are cumulative, so a lane that fails before its ack still
  returns them. Re-sending them can write them twice. A returned JSON buffer has
  no NUL terminator; add one before passing it to a JSON ingest.
- All calls except `_free` are thread-safe on one handle. Overlapping ingests
  have no defined order. A flush can also cover later ingests. Call `_free`
  after close and every other call on the handle return. Do not start a call
  while `_free` runs. A free racing any other call is not supported. Ack
  callbacks still pending when their gates close are skipped. An async call
  that returned true keeps the mux alive, and its completion callback can run
  after free.
- Ack callbacks are create parameters (`ack_on_ack`, `ack_on_error`,
  `ack_user_data`, `free_ack_user_data`); the `ack_on_*` fields of
  `CStreamConfigurationOptions` must stay NULL, and its `ack_user_data` is
  ignored. They receive opaque message IDs (not ordered, may be negative), and
  callbacks from different sub-streams may run concurrently, so `ack_user_data`
  must be thread-safe. The FFI owns `ack_user_data` and calls
  `free_ack_user_data` once, from any thread, after the last callback. That can
  be after the create returns, even a failed one, and after
  `zerobus_multiplexed_stream_free` returns. Free closes the callback gates and
  waits for callbacks already running; callbacks that start after their gate
  closes are skipped. With a NULL `free_ack_user_data`, keep `ack_user_data`
  valid for the rest of the process. The free hooks (`free_ack_user_data` and
  the auth `free_user_data`) may run on an FFI runtime thread, including inside
  the create call, so they must only release the data and must not call any
  blocking `zerobus_*` function.
  A free called from a callback returns before that callback ends, but it
  waits for ack callbacks running on other lanes, so that callback must not
  hold anything those callbacks need. Two callbacks that free each other's mux
  can deadlock; hand such a free to a thread no callback waits on. Do not
  block a callback on a thread that waits for callbacks to drain. Free does not
  wait for a headers-provider or IdP token callback: one can still be running
  when free returns, and `free_user_data` runs after it returns.
- `CStreamAuth` selects the authentication. Zero it with `memset` (padding
  too), set `struct_size` to `sizeof(CStreamAuth)` and `kind`, then the fields
  that kind uses. The mux create accepts `CStreamAuthKind_HEADERS_PROVIDER`,
  `CStreamAuthKind_OAUTH`, `CStreamAuthKind_FEDERATED`, and
  `CStreamAuthKind_PAT` when built with `pat-auth`. They use the same fields
  and ownership as `zerobus_sdk_create_stream_with_auth`. See the authentication
  table above for the fields. For a
  non-NULL `auth` with `struct_size` in range, the FFI owns `user_data` when
  `free_user_data` is set. It calls the hook once, even if an unknown field or
  auth kind fails validation. A NULL `auth`, or a size below the minimum or
  above 4096, leaves `user_data` with the caller. The FFI still owns
  `ack_user_data`. Auth errors are reported before other errors, except in a
  covered callback. The ownership rules still apply in a callback.
- The mux rejects `has_offset_id_seed` with
  `ZEROBUS_ERROR_INVALID_ARGUMENT`. The seed only applies to persistent
  streams.
- One auth callback serves every sub-stream. The FFI serializes calls into the
  headers callback; with federated auth, every sub-stream shares one IdP token
  callback and its lock, so its calls are serialized across sub-streams too. A
  slow call counts against every sub-stream's open deadline, and a hung call
  stops token refresh for the whole mux. With many sub-streams, a slow callback
  can make late sub-streams time out and fail the whole create, so keep it
  fast. Auth callbacks must not call blocking `zerobus_multiplexed_stream_*`
  functions, or any function on the mux they authenticate.
- The blocking-call scope covers ack callbacks (mux, ordinary and persistent
  streams), the mux headers provider callback, and every async completion
  callback. It excludes C log callbacks and ordinary, Arrow, and persistent
  headers provider callbacks. IdP, free, and Arrow C Data release callbacks do not set
  the scope; when nested in a covered callback, they remain in that callback's
  scope.
- In a covered callback, synchronous stream creates and recreates, and these
  blocking mux calls, fail with non-retryable
  `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK`:
  `zerobus_multiplexed_stream_ingest_proto_record`,
  `zerobus_multiplexed_stream_ingest_json_record`,
  `zerobus_multiplexed_stream_ingest_proto_records`,
  `zerobus_multiplexed_stream_ingest_json_records`,
  `zerobus_multiplexed_stream_wait_for_message_id`,
  `zerobus_multiplexed_stream_flush`, `zerobus_multiplexed_stream_close`, and
  `zerobus_multiplexed_stream_get_unacked_records`. A rejected ingest did not
  queue its record; send it with an `_async` ingest or from another thread. A
  rejected close or recovery call leaves the mux open. Other blocking FFI calls
  on an SDK runtime thread can still fail with `ZEROBUS_ERROR_PANIC`.
- `zerobus_sdk_create_multiplexed_stream_async` takes the sync create inputs,
  plus a `CreateMultiplexedStreamAsyncCallback` and `callback_user_data`. The
  callback and its user data must remain valid until the callback runs. Auth
  errors take precedence over all other errors. With a NULL auth, or an
  `auth->struct_size` below the minimum or above 4096, the FFI does not take
  `auth->user_data`; otherwise it takes it, also when `callback` is NULL or
  another check fails.
  The call returns false without a callback for auth errors, a NULL callback or
  SDK, a NULL or non-UTF-8 table name, malformed descriptor bytes, an invalid
  options struct, or `options->ack_on_ack` / `options->ack_on_error`. These
  errors are set in `result`. If the call returns true, the callback reports
  later errors. Examples include an empty or invalid table name, an invalid
  `record_type`, a missing Proto descriptor, `has_offset_id_seed`, an invalid
  `stream_count` or inflight budget, and a failed connect. On success, the
  callback receives the new handle. On failure, it receives a NULL handle.
  The callback runs on a runtime thread and can run before the call returns.
  It must not make blocking calls; it may free the handle it gets. Its `result`
  is valid only during the callback: copy `error_message` to keep it, and do
  not free it. The free hooks follow the same rule as for the sync create.

  ```c
  /* Runs once on a runtime thread, possibly before the create returns. */
  static void on_mux_created(CZerobusMultiplexedStream *mux,
                             const CResult *result, void *user_data) {
      struct app *app = user_data;
      if (mux == NULL) {
          app_report_error(app, result->error_message); /* copies; no free */
      } else {
          app_take_mux(app, mux); /* the app now owns mux and frees it */
      }
  }

  CResult r = { .struct_size = sizeof(CResult) };
  /* app must stay valid until on_mux_created runs. */
  if (!zerobus_sdk_create_multiplexed_stream_async(
          sdk, "catalog.schema.table", descriptor, descriptor_len, &auth,
          /* stream_count */ 4, &opts, NULL, NULL, NULL, NULL,
          on_mux_created, app, &r)) {
      /* Rejected at once; on_mux_created does not run. */
      zerobus_free_error_message(r.error_message);
  }
  ```
- Mux ingest, wait, flush, close, and unacknowledged-record recovery also have
  `_async` variants. They reject a NULL callback. On acceptance, the callback
  runs once and may run before the call returns. Keep its `user_data` valid
  until it ends. Do not block the runtime thread in a completion callback. A
  completion callback may call the async mux functions and
  `zerobus_multiplexed_stream_is_closed`. A callback may free the mux only
  after the call that started it returns.
  Because the callback can run first, have the calling thread signal that the
  call returned, or free the mux on the calling thread instead. Async ingests
  copy their input before return and have no back-pressure. Limit outstanding
  calls. Async calls follow the order rules above. Callbacks can run in a
  different order. Keep a record until its ingest callback succeeds. A failed
  ingest is not in the unacknowledged snapshot. An ack may precede its ingest
  callback.
- Flush covers earlier async ingests that succeed, even if their callbacks have
  not run, and may also cover later ingests. Both flush variants wait for a
  close in progress, then report on the closed mux; the budget does not cut
  that wait short. A flush timeout does not mean records are lost; recover them
  with `zerobus_multiplexed_stream_get_unacked_records`. Close and recovery wait
  for earlier accepted async ingests and flushes, but not for their callbacks.
  Before using a recovery snapshot, wait for every pending ingest callback. Drop
  each kept copy on success; re-send it only on failure. Completion callbacks
  may run after close or free. Do not race free with the start of a call.
- One flush is bounded by one `flush_timeout_ms` budget. A separate flush then
  close can spend up to 2 x `flush_timeout_ms` in their flush phases. Close also
  waits for the lock, supervisor shutdown and the ack callback drain. The drain
  has no limit when `has_callback_max_wait_time_ms` is false; otherwise it
  stops after `callback_max_wait_time_ms`. Close also waits for accepted async
  ingests; each capacity wait is at most 30 seconds after the earlier async
  calls on its sub-stream are done, so several queued ingests on one sub-stream
  can extend close by several such waits.
- Arrow Flight multiplexing is not yet exposed through the C FFI.

### Dynamic protobuf from a Unity Catalog schema (pure C)

Use `zerobus_proto_schema_fetch_async` to fetch table metadata with OAuth client
credentials and build a schema. See the [workspace URL format](../../README.md#1-connection-urls-and-workspace-id).
The fetch mints a workspace OAuth token with the client credentials, then reads
the table. The principal needs `USE CATALOG` and `USE SCHEMA` on the parents and
`SELECT` on the table. The workspace URL must use `https`; `http` is accepted only
for a loopback IP address, for tests.

Pass `NULL` options for the defaults, or a zero-initialized `CSchemaFetchOptions`
with `struct_size = sizeof(CSchemaFetchOptions)` (16 bytes on 64-bit). A
`struct_size` below 12 bytes (64-bit) or above 4096 bytes, a non-zero
`reserved0`, or non-zero bytes past the known struct fail the call.
`timeout_ms` applies to each HTTP request; 0 uses the 30-second default. The fetch sends two requests (token,
then table), so the callback can come up to 2 x `timeout_ms` after the call
(60 seconds by default). The fetch cannot be cancelled.

```c
typedef struct {
    CZerobusProtoSchema *schema;
    char error[256];
    /* plus a mutex and condition variable, or another completion signal */
} FetchResult;

static void on_fetch(CZerobusProtoSchema *schema, const CResult *r, void *user_data) {
    FetchResult *out = user_data;
    out->schema = schema;
    if (!r->success)  /* borrowed: copy, do not free */
        snprintf(out->error, sizeof out->error, "%s", r->error_message);
    /* signal the waiting thread; make no blocking FFI calls here */
}

FetchResult fetched = {0};
CSchemaFetchOptions options = { .struct_size = sizeof(CSchemaFetchOptions), .timeout_ms = 10000 };
CResult r = { .struct_size = sizeof(CResult) };
if (!zerobus_proto_schema_fetch_async(workspace_url, table_name, client_id, client_secret,
                                      &options, on_fetch, &fetched, &r)) {
    zerobus_free_error_message(r.error_message);  /* no callback will run */
    return;
}
/* wait for on_fetch, then: */
if (!fetched.schema) {
    /* fetched.error has the reason */
    return;
}
uintptr_t dlen = 0;
const uint8_t *desc = zerobus_proto_schema_descriptor_bytes(fetched.schema, &dlen);
/* ... create the stream with desc and dlen, encode records, then
   zerobus_proto_schema_free(fetched.schema) */
```

A false return means no callback: `ZEROBUS_ERROR_INVALID_POINTER` for a NULL
string or callback, and `ZEROBUS_ERROR_INVALID_ARGUMENT` for a string that is
not UTF-8 or a bad `struct_size`. Free its message with
`zerobus_free_error_message`. Errors found after scheduling reach the callback,
not the return value:

- `ZEROBUS_ERROR_INVALID_TABLE_NAME` unless the name is `catalog.schema.table`,
  and `ZEROBUS_ERROR_INVALID_UC_ENDPOINT` for a malformed or non-`https` URL.
- A failed token request: `ZEROBUS_ERROR_TOKEN_FETCH` or
  `ZEROBUS_ERROR_TOKEN_TEMPORARILY_UNAVAILABLE` (both retryable), or
  a non-retryable `ZEROBUS_ERROR_INVALID_UC_TOKEN`.
- A failed table request: `ZEROBUS_ERROR_SCHEMA_FETCH`, retryable for network
  errors, timeouts, HTTP 408 and 429, and HTTP 5xx except 501. A malformed
  response or a table without columns is a non-retryable
  `ZEROBUS_ERROR_SCHEMA_FETCH`.
- A schema the SDK cannot convert, such as an unsupported column type:
  non-retryable `ZEROBUS_ERROR_INVALID_ARGUMENT`.
- A panic in the SDK: `ZEROBUS_ERROR_PANIC`.

A true return means the callback runs exactly once on an SDK runtime thread,
possibly before the call returns. Keep `user_data` valid until the callback
runs. Synchronous stream creates and recreates, and blocking mux calls, fail
with `ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK` in this callback. Other blocking
FFI calls, such as flush, close, or wait, fail with `ZEROBUS_ERROR_PANIC`; use
an async call or hand that work to another thread. Free a
successful schema with `zerobus_proto_schema_free`. The callback result and its
error message are borrowed; copy the message during the callback and do not
free it.

Alternatively, build a protobuf descriptor and encode records from table
metadata JSON — no pre-generated `.proto` file and no second Rust crate:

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

## API Reference

See `zerobus.h` for the complete C API documentation.
