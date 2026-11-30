# Zerobus C++ SDK

A C++17 SDK for high-throughput ingestion into Databricks Zerobus. It is a thin,
RAII wrapper over the [Zerobus C FFI](https://github.com/databricks/zerobus-sdk/tree/main/rust/ffi) (which wraps the Rust core),
so it shares the same gRPC streaming, OAuth, recovery, and ingestion engine as
every other Zerobus SDK.

- **RAII** — handles free themselves; wrapper objects are move-only.
- **Exceptions** — every failure throws `zerobus::ZerobusException`, which
  carries a message and an `is_retryable()` flag.
- **Proto and JSON** ingestion, single and batched.
- **Dynamic protobuf** — build a descriptor and encode records straight from
  Unity Catalog table metadata, with no `.proto` file or `protoc` required.
- **Arrow Flight** ingestion — streaming of Arrow record batches with ZSTD
  compression by default (LZ4 or none optional).
- **Async ack callback** — register an `AckCallback` to be notified of durable
  acks and terminal errors on a background task, without blocking in
  `wait_for_offset()` / `flush()`.
- **Personal access token auth** *(Private Preview)* — JSON/proto streams,
  opt-in at build time with `-DZEROBUS_PAT_AUTH=ON`; see
  [Personal access token](#personal-access-token-private-preview).

> Status: `0.1.1` — initial development. The API may change before `1.0.0`.

**Prerequisites** (workspace setup, Delta table, service principal): See the
[examples README](examples/README.md#prerequisites).

## Requirements

- A C++17 compiler (GCC, Clang, or MSVC)
- CMake ≥ 3.16
- A Rust toolchain — only when building the FFI library from source (the default
  for a source checkout). A release bundle ships the FFI prebuilt, so consuming
  one needs **no** Rust toolchain.

## Building

The SDK is distributed two ways, and the build differs slightly between them.

### From a release bundle (no Rust toolchain)

A [release](https://github.com/databricks/zerobus-sdk/releases) ships a
per-platform bundle: the C++ source under `cpp/` plus the matching prebuilt Rust
C FFI archive under `lib/`. Point CMake at the prebuilt archive so it does not
try to build the FFI from source (the bundle has no Rust source or `Makefile`):

```bash
cmake -S cpp -B build \
  -DZEROBUS_FFI_LIBRARY="$PWD/lib/libzerobus_ffi.a" \
  -DZEROBUS_FFI_HEADER_DIR="$PWD/lib"
cmake --build build -j
```

The bundle contains the SDK and the runnable [examples](examples/README.md), but
not the test suite (`make`, `ctest`, and the sanitizer runs below apply to a
source checkout only).

### From a source checkout (builds the FFI with Rust)

From `cpp/`:

```bash
make build        # configure + build the SDK, tests, and examples
make test         # build + run the test suite
```

Or drive CMake directly:

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

By default CMake builds the FFI static library from local Rust source
(`cargo build --release` in `rust/ffi`). To link a prebuilt library instead, use
the `-DZEROBUS_FFI_LIBRARY=` / `-DZEROBUS_FFI_HEADER_DIR=` flags shown above.

[Personal access token](#personal-access-token-private-preview) authentication
(Private Preview) is off by default; turn it on with `-DZEROBUS_PAT_AUTH=ON`
(`make build PAT_AUTH=ON`). Builds without the option are unchanged. With it,
CMake builds the FFI from source with its `pat-auth` Cargo feature, into its
own target directory (`rust/target/pat-auth`). A prebuilt library must then be
built with `pat-auth` too: the archive in a C++ release bundle is, but the C FFI
release libraries are not. CMake checks a prebuilt library with `nm` and stops
at configure time, naming the fix, when it lacks
`zerobus_sdk_create_stream_with_pat`. Where it cannot check (for example with
MSVC), linking fails with an undefined reference to that symbol instead.

### Running the tests

> The test suite ships only in a source checkout, not in a release bundle.

`make test` runs the full suite (`ctest`). Every test is a dependency-free
executable with no network access beyond a refused loopback connection — the
suite is hermetic and safe to run anywhere.

```bash
make test                        # full suite
make test PAT_AUTH=ON            # with personal access token auth on (Private Preview)
make test SANITIZE=address       # under AddressSanitizer (use-after-free, double-free)
make test SANITIZE=thread        # under ThreadSanitizer (data races, e.g. shared ProtoSchema)
```

One test, `integration_test`, exercises the live
create-stream → ingest → flush → close path against a real endpoint. It
**skips (passes)** unless all of these environment variables are set, so it
never affects a normal `make test` run:

| Variable | Purpose |
|----------|---------|
| `ZEROBUS_SERVER_ENDPOINT` | Zerobus gRPC endpoint URL |
| `DATABRICKS_WORKSPACE_URL` | Unity Catalog / workspace URL |
| `ZEROBUS_TABLE_NAME` | Fully-qualified target table (`catalog.schema.table`) |
| `DATABRICKS_CLIENT_ID` | OAuth service-principal client id |
| `DATABRICKS_CLIENT_SECRET` | OAuth service-principal client secret |
| `ZEROBUS_TEST_RECORD_JSON` | *(optional)* a JSON record matching the table schema; the default `{id, payload}` record likely won't match your table, so set this for a real run |

## Using the SDK in your project

### With CMake `add_subdirectory` (or `FetchContent`)

```cmake
add_subdirectory(path/to/zerobus-sdk/cpp)
target_link_libraries(your_app PRIVATE zerobus::zerobus)
```

### With an installed package (`find_package`)

After `cmake --install`, the SDK ships a CMake package config so a separate
project can consume it without knowing its internals. The bundled Rust C FFI
archive is installed alongside and wired up automatically:

```cmake
find_package(zerobus REQUIRED)
target_link_libraries(your_app PRIVATE zerobus::zerobus)
```

However you link it, include the umbrella header:

```cpp
#include "zerobus/zerobus.hpp"
```

## Choosing an ingestion format

A record-oriented `Stream` accepts two wire formats (proto and JSON), and there
are three ways to get your data onto one. They differ only in how the record
schema is handled — the streaming, auth, and recovery machinery is identical.
For columnar data, use a separate [Arrow Flight
stream](#arrow-flight-ingestion).

| Path | Format | Schema source | Extra build deps | Best for |
|------|--------|---------------|------------------|----------|
| **JSON** | JSON | none — server maps fields to columns by name | none | getting started, flexible schemas |
| **Dynamic proto** | protobuf | fetched from Unity Catalog at runtime (`ProtoSchema`) | none | production proto without a `.proto` file |
| **Static proto** | protobuf | a checked-in `.proto` compiled by `protoc` | `protoc` + libprotobuf | offline builds, compile-time typing |

**If in doubt, start with JSON or dynamic proto** — neither needs a protobuf
toolchain in your build. Static proto trades that convenience for compile-time
type safety and no runtime schema fetch, at the cost of a hand-maintained
`.proto` that must be kept in sync with the table.

## The cardinal performance rule

Ingestion is asynchronous and pipelined. `ingest_*` returns as soon as the
record is **queued** — sending and acknowledgement happen on background tasks.
The returned offset is a handle you can wait on *later*, not a signal to wait
*now*.

**Never wait for an acknowledgement after every ingest.** Calling
`wait_for_offset()` (or `flush()`) inside the ingest loop forces a full server
round-trip per record and collapses throughput. Instead, loop and flush once at
the end (or periodically for a continuous stream):

```cpp
for (const auto& record : records) {
  stream.ingest_json_record(record);   // queue only — do NOT wait here
}
stream.flush();                        // wait once for all pending acks
```

For continuous/unbounded streams, call `flush()` every N records rather than per
record, or register an [async ack callback](#async-ack-callback) to track
durability without blocking at all. Prefer the batch APIs (`ingest_*_records`)
in hot paths — each FFI crossing has a fixed cost that batching amortizes.

`wait_for_offset()` behaves the same way: acks are monotonic, so waiting on the
*last* offset returned by a run of ingests confirms all prior ones too. Wait on
the last offset, not each one.

## Quickstart

In these snippets, `server_endpoint` is your Zerobus server endpoint and `workspace_url` is your
workspace URL. See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the format on each cloud.

### JSON ingestion

```cpp
#include "zerobus/zerobus.hpp"

zerobus::Sdk sdk = zerobus::Sdk::builder()
                       .endpoint(server_endpoint)
                       .unity_catalog_url(workspace_url)
                       .application_name("my-app")
                       .build();

zerobus::TableProperties table;
table.table_name = "main.analytics.events";   // empty descriptor => JSON stream

zerobus::StreamOptions options;
options.record_type = zerobus::RecordType::Json;

zerobus::Stream stream =
    sdk.create_stream(table, client_id, client_secret, options);

std::vector<std::string> batch = {
    R"({"id": 1, "payload": "hi"})",
    R"({"id": 2, "payload": "there"})",
};
stream.ingest_json_records(batch);   // queue the batch — no per-record wait
stream.flush();                      // wait once for all acks
stream.close();                      // flush + close at a controlled point
```

### Multiplexed streams (Beta)

A multiplexed stream opens several sub-streams to one table behind one handle,
to raise throughput when a single stream is the bottleneck. Call
`create_multiplexed_stream` with the table, the authentication, `stream_count`
(1 to 64 sub-streams) and, optionally, a `MultiplexedStreamOptions`:

```cpp
zerobus::MultiplexedStreamOptions options;
options.options.record_type = zerobus::RecordType::Json;  // like create_stream
options.ack_callback = zerobus::MultiplexedAckCallback::from(
    [](zerobus::MessageId id) noexcept { /* record or batch `id` is durable */ });

zerobus::MultiplexedStream stream = sdk.create_multiplexed_stream(
    zerobus::TableProperties{"main.analytics.events", {}},
    zerobus::OAuthCredentials{client_id, client_secret}, 4, options);
for (const auto& batch : batches) {
  stream.ingest_json_records(batch);   // one batch goes to one sub-stream
}
stream.flush();
stream.close();
```

- The authentication is a `MultiplexedAuth`: `OAuthCredentials` or a
  `std::shared_ptr<HeadersProvider>` (must not be null). One provider serves
  every sub-stream and is called one at a time, and its time counts against
  every sub-stream's `recovery_timeout_ms` open deadline, so keep
  `get_headers()` fast. It must not call `MultiplexedStream` methods.
- Each ingest call goes to the next sub-stream, round-robin, and returns a
  `MessageId`. Records keep their order within a sub-stream, not across them.
  IDs can be negative; compare them for equality only, and use them only with
  the stream that returned them. Prefer one `flush()` over
  `wait_for_message_id()` per record.
- `options.options` applies to every sub-stream. `max_inflight_requests` is a
  budget for the whole stream: each sub-stream gets
  `max_inflight_requests / stream_count`, so it must be at least
  `stream_count`. A `stream_count` outside 1 to 64 or a smaller budget is
  rejected with a non-retryable `ZerobusException` before the stream opens.
- The ack callback is a `MultiplexedAckCallback` in
  `MultiplexedStreamOptions::ack_callback`, not an `AckCallback`: it receives
  message IDs, and sub-streams call it concurrently. An ordinary
  `options.options.ack_callback` is rejected with a non-retryable
  `ZerobusException`. A synchronous stream create or blocking multiplexed call
  from an ack callback or headers provider throws a
  non-retryable `ZerobusException` at once. When `close()` returns, all
  callbacks have run, unless close waited longer than `callback_wait_policy`
  allows (default 5 s). The SDK keeps the callback until every sub-stream has
  released it, which can be after the stream is destroyed.
- All `MultiplexedStream` methods may run concurrently; moving or destroying it
  must not overlap another call.
- If a sub-stream fails, the stream stops accepting records once a call observes
  the failure (`is_closed()`). Send the records that `get_unacked_records()`
  returns on a new stream. Every call returns the same records, so send them
  again once, from one caller.

See [`examples/json/multiplexed.cpp`](examples/json/multiplexed.cpp).

### Protobuf ingestion from a Unity Catalog schema (dynamic)

`ProtoSchema::from_uc_json()` builds both the descriptor and a JSON→proto
encoder from Unity Catalog table metadata — no `.proto` file or `protoc`
required.

```cpp
// uc_json = body of GET /api/2.1/unity-catalog/tables/{full_name}
zerobus::ProtoSchema schema = zerobus::ProtoSchema::from_uc_json(uc_json);

zerobus::TableProperties table;
table.table_name = "main.analytics.events";
table.descriptor_proto = schema.descriptor_bytes();   // => proto stream

zerobus::StreamOptions options;                        // record_type defaults to Proto

zerobus::Stream stream =
    sdk.create_stream(table, client_id, client_secret, options);

std::vector<std::vector<std::uint8_t>> batch;
batch.push_back(schema.encode_json(R"({"id": 1, "payload": "hi"})"));
stream.ingest_proto_records(batch);
stream.flush();
```

### Arrow Flight ingestion

Stream Arrow record batches instead of proto/JSON records. Create the stream
with an Arrow IPC stream that encodes only the schema, then ingest each batch as
a self-contained Arrow IPC stream (schema message + one record batch message).

```cpp
// schema_ipc = an Arrow IPC stream containing just the schema message.
zerobus::ArrowStream stream = sdk.create_arrow_stream(
    "main.analytics.events", schema_ipc, client_id, client_secret);

for (const std::vector<std::uint8_t>& batch_ipc : batches) {
  stream.ingest_batch(batch_ipc);   // queue only — no per-batch wait
}
stream.flush();                     // wait once for all pending acks
stream.close();
```

Arrow IPC payloads are compressed with ZSTD by default. To use LZ4 or send uncompressed payloads, set `ArrowStreamOptions::ipc_compression`.

### Personal access token (Private Preview)

> **Private Preview.** PAT authentication for Zerobus requires server-side
> enablement. It is also off by default at build time: configure the SDK with
> `-DZEROBUS_PAT_AUTH=ON` (`make build PAT_AUTH=ON` from `cpp/`). When you link
> a prebuilt FFI library, it must be built with the FFI's `pat-auth` feature, as
> the C++ release bundle's archive is (see [Building](#building)). Without the
> option the API below still compiles, but `create_stream()` throws a
> non-retryable `ZerobusException` that names the option.

To authenticate a JSON or protobuf stream with a Databricks personal access
token (PAT), pass a `zerobus::PersonalAccessToken` to `create_stream()`. Create
the PAT with the `zerobus` API scope in the workspace that the Zerobus endpoint
belongs to. The SDK sends it as a bearer token when it creates or recovers the
stream. It does not exchange, cache, or refresh the token, so
`unity_catalog_url()` is optional on the builder. Once the token expires or is
revoked, creating or recovering the stream fails with a non-retryable
`ZerobusException`; an empty token is rejected the same way. The SDK never logs
the token or puts it in an error message.

```cpp
// token = a PAT with the `zerobus` API scope, e.g. read from DATABRICKS_TOKEN
// (not the OAuth token from the examples' curl setup).
zerobus::Sdk sdk = zerobus::Sdk::builder().endpoint(server_endpoint).build();

zerobus::StreamOptions options;
options.record_type = zerobus::RecordType::Json;

zerobus::Stream stream =
    sdk.create_stream(table, zerobus::PersonalAccessToken{token}, options);
stream.ingest_json_records(batch);   // queue the batch — no per-record wait
stream.flush();                      // wait once for all acks
stream.close();
```

PATs are not yet available for Arrow Flight streams: `create_arrow_stream()` has
no PAT overload, so use OAuth client credentials or a `HeadersProvider` that
supplies an OAuth token there. For a runnable program, see
[`examples/json/pat.cpp`](examples/json/pat.cpp).

### Custom authentication

A `user-agent` value returned by a `HeadersProvider` is sent before the SDK value in the same header. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `user-agent`. If it holds a `producer/` token, the server uses that token, not the one set with `producer_id(...)`.

```cpp
class MyProvider : public zerobus::HeadersProvider {
 public:
  std::map<std::string, std::string> get_headers() override {
    return {{"authorization", "Bearer " + current_token()},
            {"x-databricks-zerobus-table-name", "main.analytics.events"}};
  }
};

auto provider = std::make_shared<MyProvider>();
zerobus::Stream stream = sdk.create_stream(table, provider, options);
```

`get_headers()` may be called from an internal SDK thread. One call runs at a
time per stream; the SDK cannot interrupt it, so put a timeout inside it. A call
can still be running after `create_stream` throws; state it uses must stay valid
until it returns. A call from a failed create can still be running when a later
create calls the same provider, so calls can overlap; make the provider safe for
concurrent calls.

An exception from `get_headers()` is permanent by default and fails the stream.
To report a temporary failure, throw `ZerobusException` with `is_retryable` set
to true. First-open retries use `create_retries` (or `recovery_retries` when
unset and recovery is enabled); reconnect retries follow recovery and
`recovery_retries`. When retries are spent, the caller gets the retryable error
`Token fetch failed: Headers provider error: <msg>`,
not `Invalid argument: Headers provider error: <msg>.`.

### OAuth tokens for other clients

`zerobus::get_token()` mints the same table-scoped OAuth token the SDK uses for
its streams and returns a `zerobus::OAuthToken` with `access_token` and
`expires_at` (empty if the server reported no lifetime). Use it to authenticate
clients of Zerobus' other
[API protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols),
such as REST, OpenTelemetry, MQTT, or Kafka. It doesn't cache: every call mints
a new token, so call it from the client's refresh hook.

For example, a librdkafka producer writing to Zerobus'
[Kafka-compatible endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-kafka)
(configured with `security.protocol=SASL_SSL` and `sasl.mechanisms=OAUTHBEARER`)
can refresh its token like this:

```cpp
// Members hold the get_token arguments. Register with
// conf->set("oauthbearer_token_refresh_cb", &refresh_cb, errstr).
class ZerobusTokenRefresh : public RdKafka::OAuthBearerTokenRefreshCb {
 public:
  void oauthbearer_token_refresh_cb(RdKafka::Handle* handle, const std::string&) override {
    std::string errstr;
    try {
      auto token = zerobus::get_token(workspace_url, table_name, client_id, client_secret, workspace_id);
      auto lifetime = token.expires_at.value().time_since_epoch();
      auto lifetime_ms = std::chrono::duration_cast<std::chrono::milliseconds>(lifetime).count();
      if (handle->oauthbearer_set_token(token.access_token, lifetime_ms, client_id, {}, errstr) ==
          RdKafka::ERR_NO_ERROR) {
        return;
      }
    } catch (const std::exception& e) {
      errstr = e.what();
    }
    handle->oauthbearer_set_token_failure(errstr);
  }
};
```

See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the workspace URL and workspace ID, and the Zerobus Kafka documentation
linked above for the rest of the producer setup.

### Error handling

```cpp
try {
  stream.ingest_json_record(record);
} catch (const zerobus::ZerobusException& e) {
  // Once the stream has failed, every later ingest throws its stored cause,
  // retryable or not, so this record may not be at fault. get_unacked_records()
  // throws while the stream is active; if it succeeds, re-ingest those records
  // and this one on a new stream instead of retrying or dropping here.
}
```

### Async ack callback

For a continuous stream, an `AckCallback` lets you track durability without
blocking in `wait_for_offset()` / `flush()`. Register it via
`StreamOptions::ack_callback` — either implement the interface or adapt a pair
of lambdas with `AckCallback::from`:

```cpp
zerobus::StreamOptions options;
options.ack_callback = zerobus::AckCallback::from(
    [](std::int64_t offset) noexcept {
      // Durable up to `offset` (acks are monotonic: offset N => all <= N acked).
    },
    [](std::int64_t offset, const std::string& msg) noexcept {
      // The logical submission at `offset` failed terminally.
    });

zerobus::Stream stream =
    sdk.create_stream(table, client_id, client_secret, options);
```

Contract (see [`ack_callback.hpp`](include/zerobus/ack_callback.hpp) for the
canonical version):

- `on_ack` fires once per logical ingest submission in monotonic offset order;
  `on_error` fires per unacked submission on terminal failure (errors also still surface from
  `ingest`/`flush`/`wait_for_offset()`).
- Both methods are **`noexcept`** — an escaping exception crosses the C FFI
  boundary, which is UB, so it calls `std::terminate`. Handle errors inside the
  callback.
- Callbacks run serialized on a background task, possibly on another thread.
  Keep them light, synchronize any shared state, and **do not call back into the
  owning `Stream`** (that is concurrent use of a non-thread-safe object).
- `StreamOptions::callback_wait_policy` controls how long `close()` drains the
  callback task — `CallbackWaitPolicy::use_default()` (finite FFI budget),
  `duration(ms)`, or `forever()`. Only `forever()` makes sure every queued
  callback is delivered; at a finite budget the rest are dropped. With any
  policy, no callback runs after a successful `close()` returns or after the
  `Stream` is destroyed: both wait for a running callback with no time limit.
  So a callback must return, and must not wait for something the closing or
  destroying thread holds.

## API overview

| Type | Purpose |
|------|---------|
| `zerobus::Sdk` / `zerobus::SdkBuilder` | Connection factory; creates streams |
| `zerobus::MultiplexedStream` | Multiplexed stream (Beta); from `Sdk::create_multiplexed_stream` |
| `zerobus::MultiplexedStreamOptions` / `zerobus::MultiplexedAuth` / `zerobus::OAuthCredentials` | Options and authentication of a multiplexed create (Beta) |
| `zerobus::MessageId` / `zerobus::MultiplexedAckCallback` | Multiplexed message IDs and their ack callback (Beta) |
| `zerobus::Stream` | Proto/JSON ingestion stream |
| `zerobus::ArrowStream` | Arrow Flight ingestion stream |
| `zerobus::ProtoSchema` | UC table metadata → descriptor + JSON encoder |
| `zerobus::HeadersProvider` | Custom authentication headers |
| `zerobus::get_token` / `zerobus::OAuthToken` | Table-scoped OAuth token for other clients |
| `zerobus::PersonalAccessToken` | Personal access token for `create_stream()` (Private Preview) |
| `zerobus::AckCallback` | Async ack/error notifications (`AckCallback::from` adapts lambdas) |
| `zerobus::StreamOptions` / `zerobus::ArrowStreamOptions` | Stream configuration |
| `zerobus::ZerobusException` | Thrown on any failure; `is_retryable()` |
| `zerobus::UnackedRecord` | An unacknowledged record recovered from a failed stream |

Key `Stream` methods: `ingest_proto_record`, `ingest_json_record`,
`ingest_proto_records`, `ingest_json_records`, `wait_for_offset`, `flush`,
`get_unacked_records`, `close`.

## Configuration

`SdkBuilder::producer_id(id)` sets a producer id, the name of the application
or component that writes the data. Unlike `application_name()`, which names the
client software and its version (for example `my-app/1.0`), the producer id is
a stable name for the writer, with no version. The SDK sends it as a
`producer/<id>` token in the `user-agent` header, right after the SDK prefix and
before the application name. With the default SDK prefix, the SDK value is
`zerobus-sdk-cpp/<version>[ producer/<id>][ <application_name>]`. `build()`
trims the id, then throws `ZerobusException` if it is longer than 128 bytes or
holds a byte other than an ASCII letter, digit or one of ``!#$%&'*+-.^_`|~/``.
`build()` also throws if a producer id is set and the application name is not
ASCII. A `user-agent` from a headers provider must be ASCII: the SDK does not
check it, and the server drops a non-ASCII `user-agent`. If it holds a
`producer/` token, the server uses that token, not the one set with
`producer_id(...)`. A blank value means no producer id, and the last call wins.
`producer_id()` throws `ZerobusException` on an embedded NUL. A `user-agent`
value returned by a `HeadersProvider` is sent before the SDK value in the same
header.

`SdkBuilder::connection_per_stream(bool)` controls connection ownership for
JSON/protobuf streams. It defaults to `true`, giving every stream a dedicated
gRPC connection; pass `false` to multiplex streams over one shared HTTP/2
connection. Arrow Flight streams are unaffected.

HTTP/2 multiplexes logical streams over one TCP connection. On high-throughput
workloads over the public internet, packet loss and TCP retransmissions can
cause head-of-line blocking across every stream on that connection, reducing
aggregate throughput. Dedicated connections isolate that loss. For many
smaller, low-throughput streams, shared multiplexing is recommended to reduce
connection overhead.

Both option structs are plain aggregates — default-construct one and override
only the fields you care about:

```cpp
zerobus::StreamOptions options;
options.record_type = zerobus::RecordType::Json;
options.max_inflight_requests = 50'000;
options.recovery_retries = 10;
```

The scalar defaults are hand-kept in sync with the Rust core; a build-time test
(`config_defaults_test` / `arrow_config_defaults_test`) fails if they drift from
the FFI defaults.

### `StreamOptions` (proto/JSON streams)

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_inflight_requests` | `std::size_t` | 1,000,000 | Maximum unacknowledged requests in flight. Maximum 576,460,752,303,423,487 on 64-bit targets and lower on 32-bit targets: a larger value fails stream creation with a non-retryable error, and so does a value below the maximum whose memory cannot be reserved; on Linux, the OS can still kill the process later if it overcommits memory |
| `recovery` | `bool` | `true` | Enable reconnects; when `create_retries` is unset, disabling recovery also disables retries on the first open. An explicit `create_retries` still applies when recovery is disabled |
| `recovery_timeout_ms` | `std::uint64_t` | 15,000 | Total time budget for a recovery attempt (ms) |
| `recovery_backoff_ms` | `std::uint64_t` | 2,000 | Base delay between retry attempts (ms); plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s |
| `recovery_retries` | `std::uint32_t` | 4 | Reconnect retries; also first-open retries when `create_retries` is unset and recovery is enabled |
| `create_retries` | `std::optional<std::uint32_t>` | `nullopt` | Allows up to this many first-open retries independently of recovery; unset uses `recovery_retries` when recovery is enabled, otherwise none. Zero fails fast (including auth rejection without refresh); reconnects still use `recovery_retries` when enabled |
| `server_lack_of_ack_timeout_ms` | `std::uint64_t` | 60,000 | How long to wait for a server ack before the stream is considered stalled (ms) |
| `flush_timeout_ms` | `std::uint64_t` | 300,000 | Time budget for `flush()` / `close()` (ms) |
| `record_type` | `RecordType` | `RecordType::Proto` | Wire format; must match the stream's table (`Proto` or `Json`) |
| `stream_paused_max_wait_time_ms` | `std::optional<std::uint64_t>` | `nullopt` | Max wait during a server-initiated pause before recovering (`nullopt` = full server duration, `0` = recover immediately, `>0` = min(this, server duration)) |
| `callback_wait_policy` | `CallbackWaitPolicy` | `use_default()` | How long `close()` drains the async ack-callback task: `use_default()` (finite FFI budget), `duration(ms)`, or `forever()` (deliver every queued callback). See [Async ack callback](#async-ack-callback) |
| `ack_callback` | `std::shared_ptr<AckCallback>` | `nullptr` | Optional async ack/error callback; `nullptr` = none. See [Async ack callback](#async-ack-callback) |

### `ArrowStreamOptions` (Arrow Flight streams)

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_inflight_batches` | `std::size_t` | 1,000 | Maximum unacknowledged batches in flight. Maximum 2,305,843,009,213,693,951 on 64-bit targets and lower on 32-bit targets: a larger value fails stream creation with a non-retryable error |
| `recovery` | `bool` | `true` | Enable reconnects; when `create_retries` is unset, disabling recovery also disables retries on the first open. An explicit `create_retries` still applies when recovery is disabled |
| `recovery_timeout_ms` | `std::uint64_t` | 15,000 | Total time budget for a recovery attempt (ms) |
| `recovery_backoff_ms` | `std::uint64_t` | 2,000 | Base delay between retry attempts (ms); plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s; a server-initiated rotation waits 0.5 to 1.5 times this value |
| `recovery_retries` | `std::uint32_t` | 4 | Reconnect retries; also first-open retries when `create_retries` is unset and recovery is enabled |
| `create_retries` | `std::optional<std::uint32_t>` | `nullopt` | Allows up to this many first-open retries independently of recovery; unset uses `recovery_retries` when recovery is enabled, otherwise none. Zero fails fast (including auth rejection without refresh); reconnects still use `recovery_retries` when enabled |
| `server_lack_of_ack_timeout_ms` | `std::uint64_t` | 60,000 | How long to wait for a server ack before the stream is considered stalled (ms) |
| `flush_timeout_ms` | `std::uint64_t` | 300,000 | Time budget for `flush()` / `close()` (ms) |
| `connection_timeout_ms` | `std::uint64_t` | 30,000 | Connection establishment timeout (ms) |
| `ipc_compression` | `IpcCompression` | `IpcCompression::Zstd` | Arrow IPC compression codec (`Zstd`, `Lz4Frame`, or `NoCompression`) |
| `stream_paused_max_wait_time_ms` | `std::optional<std::uint64_t>` | `nullopt` | Max wait during a server-initiated pause before recovering (same semantics as above) |

## Examples

Runnable examples live under [`examples/`](examples/README.md), covering all
three record formats — JSON and protobuf (dynamic schema from Unity Catalog),
each with a single-record and a batch variant, plus Arrow Flight. The OAuth
examples read their connection settings from the environment
(`ZEROBUS_SERVER_ENDPOINT`, `DATABRICKS_WORKSPACE_URL`, `ZEROBUS_TABLE_NAME`,
`DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`). The personal access token
example (`json_pat`, Private Preview) reads `ZEROBUS_SERVER_ENDPOINT`,
`ZEROBUS_TABLE_NAME` and `DATABRICKS_TOKEN` instead. They build as part of the
top-level CMake build (`ZEROBUS_BUILD_EXAMPLES`, on by default) into
`build/examples/`. See the [examples README](examples/README.md) for setup and
per-format guides.

## A note on credentials

Three different credentials appear in these flows; conflating them causes most
setup confusion:

- **OAuth client id/secret** — a service principal's credentials. The SDK uses
  them to mint short-lived, table-scoped Unity Catalog tokens for the stream. It
  is the only credential the OAuth examples need.
- **A Unity Catalog PAT** — a user token for the Unity Catalog REST API (not the
  `zerobus`-scoped PAT below). The SDK never uses it, and the dynamic-proto
  example does not need one
  either: its raw `curl` fetch of the table metadata is authorized with an OAuth
  access token from the client-credentials exchange (which is what the
  schema-generation tooling does too). A PAT is only an alternative for that
  fetch.
- **A Zerobus personal access token (Private Preview)** — a PAT created with the
  `zerobus` API scope, passed as `PersonalAccessToken` to `create_stream()`; see
  the [Personal access token](#personal-access-token-private-preview) section.

## Generating a `.proto` for the static path

You do not hand-write the `.proto` for a real table — the monorepo ships a
generator that emits it (plus a binary descriptor) from the live Unity Catalog
schema, authenticated with the OAuth client credentials. It lives in the
[source repo](https://github.com/databricks/zerobus-sdk/tree/main/rust/tools/generate_files)
(not in a release bundle); from a checkout, relative to `cpp/`:

```bash
cd ../rust/tools/generate_files
cargo run -- \
  --uc-endpoint "<your-databricks-workspace-url>" \
  --client-id "$DATABRICKS_CLIENT_ID" \
  --client-secret "$DATABRICKS_CLIENT_SECRET" \
  --table "catalog.schema.table" \
  --output-dir ./out \
  --output catalog.schema.table.proto
```

Without `--output`, the generator defaults the filename to the cleaned last
component of the table name (e.g. `./out/table.proto`), which is why the next
paragraph refers to `catalog.schema.table.proto` — pass `--output` to match.

Compile the generated `catalog.schema.table.proto` for C++ with
`protoc --cpp_out=...` and link libprotobuf, then build the descriptor from the
generated message class and pass it as `TableProperties::descriptor_proto`. Keep
the `.proto` in sync with the table — a mismatch places data in the wrong
columns silently.

## Resource management

Wrapper objects are move-only and free themselves (RAII). For streams, **prefer
calling `close()` explicitly** rather than relying on the destructor:

- `close()` flushes pending records and throws on failure; the destructor
  swallows any error.
- Closing flushes synchronously and can block up to the stream's
  `flush_timeout_ms` (default 5 minutes) if the server is unresponsive. Letting
  a `Stream` fall out of scope drags that blocking close into the destructor at
  an unpredictable point, so close at a controlled point in your code.
- If an [ack callback](#async-ack-callback) is registered, `close()` then drains
  its task per `callback_wait_policy`. With any policy, a successful `close()`
  and the destructor wait for a running callback with no time limit;
  `CallbackWaitPolicy::forever()` also waits for every queued callback. A wedged
  callback can block them, also during exception unwinding, which is another
  reason to `close()` explicitly rather than in the destructor.

## Thread safety

A `Stream` or `ArrowStream` is **not** safe for concurrent use — serialize
access externally (the same contract as the Rust core). Every
`MultiplexedStream` method may run concurrently; only moving or destroying it
must not overlap another call. A single `Sdk` may create many streams. See [`CLAUDE.md`](https://github.com/databricks/zerobus-sdk/blob/main/cpp/CLAUDE.md)
for the full memory-ownership and threading contract.

## HTTP proxy support

Like the other SDKs, the C++ SDK honors the standard proxy environment variables
(`grpc_proxy`/`https_proxy`/`http_proxy` and the matching `no_proxy` list) — the
Rust core detects them automatically, so no code change is needed. See the
[top-level README](https://github.com/databricks/zerobus-sdk/blob/main/README.md#http-proxy-support)
for the full precedence rules and behavior.

## Community and Contributing

This is an open source project. We welcome contributions, feedback, and bug
reports.

- **[Contributing Guide](https://github.com/databricks/zerobus-sdk/blob/main/cpp/CONTRIBUTING.md)**: C++-specific development setup and workflow.
- **[General Contributing Guide](https://github.com/databricks/zerobus-sdk/blob/main/CONTRIBUTING.md)**: Pull request process, commit requirements, and policies.
- **[Changelog](CHANGELOG.md)**: See the history of changes in the SDK.
- **[Security Policy](https://github.com/databricks/zerobus-sdk/blob/main/SECURITY.md)**: Read about our security process and how to report vulnerabilities.
- **[Developer Certificate of Origin (DCO)](https://github.com/databricks/zerobus-sdk/blob/main/DCO)**: Understand the agreement for contributions.
- **[Open Source Attributions](NOTICE)**: See a list of the open source libraries we use.

## License

Apache 2.0. See the [LICENSE](LICENSE).
