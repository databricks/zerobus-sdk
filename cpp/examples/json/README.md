# JSON Examples

This directory contains examples demonstrating JSON-based data ingestion into
Databricks Delta tables using the Zerobus C++ SDK.

## Table of Contents

- [Overview](#overview)
- [Single-Record Example](#single-record-example)
  - [Running the Example](#running-the-example)
  - [Code Highlights](#code-highlights)
- [Batch Example](#batch-example)
  - [Running the Example](#running-the-example-1)
  - [Code Highlights](#code-highlights-1)
- [Personal Access Token Example (Private Preview)](#personal-access-token-example-private-preview)
  - [Running the Example](#running-the-example-2)
  - [Code Highlights](#code-highlights-2)
- [Multiplexed Example](#multiplexed-example)
- [Adapting for Your Custom Table](#adapting-for-your-custom-table)

## Overview

JSON examples are recommended for getting started — they're simpler and don't
require any schema handling. The server maps each record's JSON fields onto the
table's columns by name.

**Features:**
- No schema generation required
- Easy to understand and modify
- Great for quick prototyping

**Available examples:**
- **`single.cpp`** — ingest records one at a time using `ingest_json_record()`,
  and recover unacknowledged records after a failure with `get_unacked_records()`
- **`batch.cpp`** — ingest multiple records at once using
  `ingest_json_records()`, with an async ack callback and a custom
  `HeadersProvider` (shown commented out)
- **`pat.cpp`** *(Private Preview)* — ingest records one at a time on a stream
  authenticated with a personal access token; needs the SDK built with
  `-DZEROBUS_PAT_AUTH=ON` to run
- **`multiplexed.cpp`** (Beta) — batches over a multiplexed stream with a
  `MultiplexedAckCallback`, and recovery after a failure

All examples open a JSON stream by setting `StreamOptions::record_type` to
`RecordType::Json` and leaving `TableProperties::descriptor_proto` empty.

## Single-Record Example

### Running the Example

1. Export the connection settings — see [Prerequisites](../README.md#prerequisites)
   for what each one is:
   ```bash
   export ZEROBUS_SERVER_ENDPOINT="<your-zerobus-server-endpoint>"
   export DATABRICKS_WORKSPACE_URL="<your-databricks-workspace-url>"
   export ZEROBUS_TABLE_NAME="catalog.schema.orders"
   export DATABRICKS_CLIENT_ID="<your_databricks_client_id>"
   export DATABRICKS_CLIENT_SECRET="<your_databricks_client_secret>"
   ```

2. Run:
   ```bash
   ./build/examples/json_single
   ```

**Expected output:**
```
Record 1 queued with offset ID: 0
Record 2 queued with offset ID: 1
Record 3 queued with offset ID: 2
All records acknowledged. Stream closed successfully.
```

### Code Highlights

Each `ingest_json_record()` returns as soon as the record is queued; the example
ingests all of them and calls `flush()` ONCE at the end rather than waiting per
record (waiting per record forces a server round-trip each time):

```cpp
std::int64_t offset = stream.ingest_json_record(record1);  // queue only
offset = stream.ingest_json_record(record2);               // queue only
offset = stream.ingest_json_record(record3);               // queue only

stream.flush();   // the single wait point — confirm all queued records at once
```

**Building a JSON stream:**
```cpp
zerobus::TableProperties props;
props.table_name = table_name;         // empty descriptor => JSON stream

zerobus::StreamOptions options;
options.record_type = zerobus::RecordType::Json;

zerobus::Stream stream =
    sdk.create_stream(props, client_id, client_secret, options);
```

**Recovering unacknowledged records.** The SDK recovers transparently from
transient disconnects. If a stream fails *terminally*, `flush()`/`close()`
throws — and a failed `close()` keeps the handle alive so you can drain whatever
was never acknowledged with `get_unacked_records()` and re-ingest it on a fresh
stream. A flush timeout can leave the stream active; retrieval then throws, and
those records cannot be recovered until the stream has actually closed. After a
*successful* `close()` the handle is freed, so that call would throw instead —
recovery belongs on the failure path only.

```cpp
try {
  stream.flush();
  stream.close();
} catch (const zerobus::ZerobusException& e) {
  std::vector<zerobus::UnackedRecord> unacked;
  try {
    unacked = stream.get_unacked_records();
  } catch (const zerobus::ZerobusException& retrieval) {
    // Stream may still be active (for example a flush timeout).
    throw;
  }
  zerobus::Stream retry = open_stream(...);
  for (const auto& record : unacked) {
    retry.ingest_json_record(record.as_string());   // loop — no per-record wait
  }
  retry.flush();                                     // then flush once
  retry.close();
}
```

Each `UnackedRecord` exposes `is_json()`, the raw `data()` bytes, and
`as_string()`. Arrow streams have the mirror API,
`ArrowStream::get_unacked_batches()`.

## Batch Example

### Running the Example

1. Export the connection settings as shown for the single-record example above
   (see [Prerequisites](../README.md#prerequisites)).

2. Run:
   ```bash
   ./build/examples/json_batch
   ```

**Expected output:**
```
Batch of 3 records queued; batch offset ID: 0
Batch acknowledged at offset ID: 0
Stream closed successfully. Callback observed 1 logical submission acknowledgement(s).
```

### Code Highlights

`ingest_json_records()` hands a whole vector of records to the SDK in a single
FFI crossing and returns the single logical offset assigned to the batch.
Waiting on that one offset confirms the whole batch:

```cpp
const std::vector<std::string> batch = { record1, record2, record3 };

const std::int64_t batch_offset = stream.ingest_json_records(batch);
if (batch_offset >= 0) {
  stream.wait_for_offset(batch_offset);   // one wait confirms the batch
}
```

**Batch semantics:**
- **All-or-nothing** — the entire batch succeeds or fails as a unit.
- **Single acknowledgment** — one logical offset for the whole batch.
- **Empty batches** — a no-op; `ingest_json_records()` returns `-1`.

In a hot path you would queue **many** batches and `flush()` once, rather than
waiting after each batch.

**Async ack callback.** Register an `AckCallback` via
`StreamOptions::ack_callback` to observe acknowledgements on a background task
without ever blocking the ingest loop — for progress reporting or reacting to
failures. `AckCallback::from()` adapts two lambdas, so there is no subclass to
write:

```cpp
options.ack_callback = zerobus::AckCallback::from(
    [&acked](std::int64_t offset) noexcept { acked.fetch_add(1); },
    [](std::int64_t offset, const std::string& msg) noexcept { /* on error */ });
options.callback_wait_policy = zerobus::CallbackWaitPolicy::forever();
```

Both handlers are `noexcept` (an escaping exception calls `std::terminate`), run
serialized on another thread (synchronize shared state — the example uses
`std::atomic`), and must not call back into the `Stream`. `forever()` makes
sure `close()` delivers every queued ack before it returns. After `close()`
returns, no callback touches captured state. See
[`ack_callback.hpp`](../../include/zerobus/ack_callback.hpp) for the full
contract.

**Custom authentication.** Instead of OAuth client credentials, implement
`HeadersProvider` and pass it to the `create_stream()` overload that takes one
(shown commented out in `batch.cpp`). `get_headers()` returns the headers your
endpoint needs to authenticate the request, usually an `authorization` bearer
token. With a custom provider the SDK adds neither `authorization` nor
`x-databricks-zerobus-table-name` on these gRPC streams, so return the
table-name header too when the endpoint needs it, as the built-in providers do
for the Databricks endpoint. On Arrow Flight streams (`create_arrow_stream`)
the SDK sets the table-name header itself and ignores the provider's value.
When a provider supplies auth,
`unity_catalog_url()` is optional on the builder. See
[`headers_provider.hpp`](../../include/zerobus/headers_provider.hpp).

## Personal Access Token Example (Private Preview)

PAT authentication for Zerobus requires server-side enablement, and the SDK
must be built with `-DZEROBUS_PAT_AUTH=ON` (`make build PAT_AUTH=ON` from
`cpp/`); see [Personal access
token](../../README.md#personal-access-token-private-preview). `pat.cpp` builds
without the option too, but then stream creation fails with:

```
Zerobus error: personal access token authentication (Private Preview) is not enabled in this build of the Zerobus C++ SDK; configure it with -DZEROBUS_PAT_AUTH=ON (retryable=false)
```

### Running the Example

1. Export `ZEROBUS_SERVER_ENDPOINT` and `ZEROBUS_TABLE_NAME` (see
   [Prerequisites](../README.md#prerequisites)), plus `DATABRICKS_TOKEN`: a
   personal access token created with the `zerobus` API scope in the workspace
   that the Zerobus endpoint belongs to. The client ID and secret and the
   workspace URL are not needed. The user who owns the PAT needs the same Unity
   Catalog grants on the table as the service principal (`USE CATALOG`,
   `USE SCHEMA`, `SELECT`, `MODIFY`).
   ```bash
   export ZEROBUS_SERVER_ENDPOINT="<your-zerobus-server-endpoint>"
   export ZEROBUS_TABLE_NAME="catalog.schema.orders"
   export DATABRICKS_TOKEN="<your-personal-access-token>"
   ```

2. Run:
   ```bash
   ./build/examples/json_pat
   ```

**Expected output:**
```
Record 1 queued with offset ID: 0
Record 2 queued with offset ID: 1
Record 3 queued with offset ID: 2
Record 4 queued with offset ID: 3
Record 5 queued with offset ID: 4
All records acknowledged. Stream closed successfully.
```

### Code Highlights

```cpp
zerobus::Sdk sdk = zerobus::Sdk::builder()
                       .endpoint(server_endpoint)   // no unity_catalog_url()
                       .build();

zerobus::StreamOptions options;
options.record_type = zerobus::RecordType::Json;

zerobus::Stream stream =
    sdk.create_stream(props, zerobus::PersonalAccessToken{token}, options);
for (int id = 1; id <= kNumRecords; ++id) {
  stream.ingest_json_record(make_order_json(id, now));   // queue only
}
stream.flush();   // wait once for all acks
stream.close();
```

The SDK sends the token as a bearer token and does not refresh it: once it
expires or is revoked, creating or recovering the stream fails with a
non-retryable `ZerobusException`. Arrow Flight streams do not support PAT
authentication yet.

## Multiplexed Example

`multiplexed.cpp` (Beta) opens a multiplexed stream with four sub-streams and a
`MultiplexedAckCallback`, ingests eight batches in a loop, then calls `flush()`
once. Export the connection settings as shown for the single-record example
above, then run:

```bash
./build/examples/json_multiplexed
```

**Expected output:**
```
8 batches acknowledged (8 ack callbacks so far). Stream closed.
```

If a call fails, the example counts the records to send again on a new stream:
the records that `get_unacked_records()` returns, plus the batch whose ingest
failed when the error is retryable or the stream is closed. See
[Multiplexed streams](../../README.md#multiplexed-streams-beta) for the API.

## Adapting for Your Custom Table

JSON examples require no schema generation. To use your own table:

1. **Update the record shape.** Change the JSON your records produce (the
   `make_order_json` helper, or the raw JSON literals) to match your table's
   columns and types:
   ```cpp
   std::string record = R"({"your_field_1": "value", "your_field_2": 123})";
   ```
2. **Point the environment at your table**: set `ZEROBUS_TABLE_NAME`,
   `DATABRICKS_WORKSPACE_URL`, and `ZEROBUS_SERVER_ENDPOINT` to your values.

> **Tip.** Delta `TIMESTAMP` columns are int64 microseconds since the Unix epoch
> (UTC) — the examples fill them with `now_micros()`.
