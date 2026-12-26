# Zerobus Python SDK

[![PyPI - Downloads](https://img.shields.io/pypi/dw/databricks-zerobus-ingest-sdk)](https://pypistats.org/packages/databricks-zerobus-ingest-sdk)
[![PyPI - License](https://img.shields.io/pypi/l/databricks-zerobus-ingest-sdk)](https://github.com/databricks/zerobus-sdk/blob/main/LICENSE)
![PyPI](https://img.shields.io/pypi/v/databricks-zerobus-ingest-sdk)

A high-performance Python client for streaming data ingestion into Databricks Delta tables using the Zerobus service.

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Installation](#installation)
- [Quick Start](#quick-start)
  - [JSON (Simplest)](#option-1-json-simplest)
  - [Protocol Buffers](#option-2-protocol-buffers)
  - [Acknowledgments and throughput](#acknowledgments-and-throughput)
- [Unary Client](#unary-client)
- [Persistent Streams](#persistent-streams)
- [Configuration](#configuration)
- [Error Handling](#error-handling)
- [Handling Stream Failures](#handling-stream-failures)
- [Stream Statistics](#stream-statistics)
- [Performance Tips](#performance-tips)
- [API Reference](#api-reference)
- [Debugging](#debugging)
- [Building from Source](#building-from-source)
- [Community and Contributing](#community-and-contributing)
- [License](#license)

## Overview

The Zerobus Python SDK is a thin wrapper around the [Zerobus Rust SDK](../rust/), built using PyO3 bindings. It delivers native performance with a Python-friendly API supporting both synchronous and asynchronous usage.

**What is Zerobus?** See the [project overview](https://github.com/databricks/zerobus-sdk/blob/main/README.md#what-is-zerobus) for details on the Zerobus service.

**Prerequisites** (workspace setup, table creation, service principal): See the [top-level README](https://github.com/databricks/zerobus-sdk/blob/main/README.md#prerequisites).

### Architecture

```
┌─────────────────────────────────────────┐
│         Python Application Code         │
└─────────────────────────────────────────┘
                    │
                    ▼
┌─────────────────────────────────────────┐
│       Python SDK (Thin Wrapper)         │
│    • Sync and async APIs                │
│    • Python types & error handling      │
└─────────────────────────────────────────┘
                    │
                    ▼ (PyO3 bindings)
┌─────────────────────────────────────────┐
│         Rust Core Implementation        │
│    • gRPC communication                 │
│    • OAuth 2.0 authentication           │
│    • Stream management & recovery       │
└─────────────────────────────────────────┘
```

## Features

- **Rust-backed performance** - Native Rust implementation via PyO3 bindings for maximum throughput
- **Sync and Async support** - Both synchronous and asynchronous Python APIs
- **Unary ingestion** - For sparse traffic, send a JSON batch in one request with `create_unary_client()`, without opening a stream. See [Unary Client](#unary-client)
- **Automatic recovery** - Built-in retry and reconnection for transient failures
- **Multiple serialization formats** - JSON, Protocol Buffers, Avro, and Arrow Flight ingestion
- **OAuth 2.0 authentication** - Secure authentication with client credentials, automatically refreshed
- **Acknowledgment callbacks** - Receive notifications when records are acknowledged or encounter errors
- **Flexible configuration** - Fine-tune timeouts, retries, and recovery behavior

## Installation

### From PyPI (Recommended)

```bash
pip install databricks-zerobus-ingest-sdk
```

Pre-built wheels are available for:

- **Linux**: x86_64, aarch64 (manylinux)
- **macOS**: x86_64, arm64
- **Windows**: x86_64

### Python Version

Requires **Python 3.9-3.14**. The SDK is tested on CPython 3.9 through 3.14.

The wheel uses the CPython stable ABI (`abi3`), so one wheel works on every
supported version. The free-threaded builds (like `3.14t`) are not
supported, because the stable ABI does not cover them.

### Dependencies

- `protobuf` >= 4.25.0, < 7.0 (for Protocol Buffer schema handling)
- `requests` >= 2.28.1, < 3 (only for the `generate_proto` utility tool)

All core ingestion functionality (gRPC, OAuth, stream management) is handled by the native Rust implementation.

Arrow Flight ingestion needs `pyarrow`. Install it with the `arrow` extra:

```bash
pip install "databricks-zerobus-ingest-sdk[arrow]"
```

The extra selects the `pyarrow` version for your interpreter, because no single
`pyarrow` release covers Python 3.9 through 3.14. On Python 3.14 the extra
installs `pyarrow` 22.0.0 or later, which is the first release with 3.14 wheels.
On earlier versions it installs `pyarrow` below 22.0.0. Core ingestion (Protobuf
and JSON) does not need `pyarrow` at all.

Avro record format is built in (beta). Encoding **dict** records needs `fastavro`, installed
with the `avro` extra; pre-encoded Avro bytes need no extra:

```bash
pip install "databricks-zerobus-ingest-sdk[avro]"
```

## Quick Start

### Choose Your Serialization Format

1. **Protocol Buffers** (Recommended) - Strongly-typed schemas with compact binary encoding. More efficient over the wire and the best choice for production and high-throughput workloads.
2. **JSON** - Simple, no schema compilation needed. Good for getting started or quick prototyping, but each record carries higher per-record overhead (text serialization plus UTF-8 validation), so it is slower than Protocol Buffers for high-volume ingestion.
3. **Avro** (beta) - Row-oriented binary encoding against a declared writer schema. See the [sync](examples/sync_example_avro.py) or [async](examples/async_example_avro.py) example.
   - If you're sending **dict records**, they're encoded with `fastavro` — install the `avro` extra.
   - If you're sending **pre-encoded Avro bytes**, they pass through unchanged — no extra needed.
4. Arrow Flight - High-throughput columnar ingestion for applications that already produce Arrow data. Install the `arrow` extra and see the [sync](examples/sync_example_arrow.py) or [async](examples/async_example_arrow.py) example.

### Option 1: JSON (Simplest)

The snippets read the connection settings from environment variables. See the
[connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id) for the
`ZEROBUS_SERVER_ENDPOINT` and `DATABRICKS_WORKSPACE_URL` formats on each cloud.

**Synchronous:**

```python
import os

from zerobus.sdk.sync import ZerobusSdk
from zerobus.sdk.shared import TableProperties

server_endpoint = os.environ["ZEROBUS_SERVER_ENDPOINT"]
workspace_url = os.environ["DATABRICKS_WORKSPACE_URL"]
client_id = os.environ["DATABRICKS_CLIENT_ID"]
client_secret = os.environ["DATABRICKS_CLIENT_SECRET"]

sdk = ZerobusSdk(server_endpoint, workspace_url)
table_properties = TableProperties(os.environ["ZEROBUS_TABLE_NAME"])
stream = sdk.create_stream(client_id, client_secret, table_properties)

try:
    for i in range(100):
        offset = stream.ingest_record_offset({
            "device_name": f"sensor-{i % 10}",
            "temp": 20 + (i % 15),
            "humidity": 50 + (i % 40)
        })
    stream.flush()
finally:
    stream.close()
```

**Asynchronous:**

```python
import asyncio
import os

from zerobus.sdk.aio import ZerobusSdk
from zerobus.sdk.shared import TableProperties

async def main():
    server_endpoint = os.environ["ZEROBUS_SERVER_ENDPOINT"]
    workspace_url = os.environ["DATABRICKS_WORKSPACE_URL"]
    client_id = os.environ["DATABRICKS_CLIENT_ID"]
    client_secret = os.environ["DATABRICKS_CLIENT_SECRET"]

    sdk = ZerobusSdk(server_endpoint, workspace_url)
    table_properties = TableProperties(os.environ["ZEROBUS_TABLE_NAME"])
    stream = await sdk.create_stream(client_id, client_secret, table_properties)

    try:
        for i in range(100):
            offset = await stream.ingest_record_offset({
                "device_name": f"sensor-{i % 10}",
                "temp": 20 + (i % 15),
                "humidity": 50 + (i % 40)
            })
        await stream.flush()
    finally:
        await stream.close()

asyncio.run(main())
```

### Acknowledgments and throughput

Ingestion is asynchronous. `ingest_record_offset()` returns as soon as the record is
queued; the SDK sends it and tracks its acknowledgment in the background. To confirm
records are durably committed, call `flush()` — it returns once everything queued so far
is acknowledged. The idiomatic flow is **ingest in a loop, then `flush()`** (once for a
bounded batch, or periodically for a long-running stream); or register an
[`AckCallback`](#ackcallback) to be notified as records commit.

Each ingest also returns the record's offset, and `wait_for_offset(offset)` blocks until
that offset is acknowledged — handy when a specific record must be confirmed before
continuing (acks are ordered, so waiting on the last offset confirms the whole run). Just
avoid calling `wait_for_offset()` after every record in a tight loop, since that limits
throughput to one record per round-trip.

### Option 2: Protocol Buffers

First, define a protobuf schema. Use `proto2` syntax with `optional` fields to match Delta table columns:

```protobuf
// record.proto
syntax = "proto2";
message AirQuality {
    optional string device_name = 1;
    optional int32 temp = 2;
    optional int64 humidity = 3;
}
```

See the [Delta → Protobuf type mappings](https://github.com/databricks/zerobus-sdk/blob/main/README.md#delta--protobuf-type-mappings) in the top-level README.

**Compile the schema** to generate a Python module:

```bash
pip install "grpcio-tools>=1.60.0,<2.0"
python -m grpc_tools.protoc --python_out=. --proto_path=. record.proto
# Generates record_pb2.py
```

**Load the descriptor** from the generated module and pass it to `TableProperties`:

```python
import record_pb2

# The DESCRIPTOR is the compiled schema — pass it so the SDK can validate records
table_properties = TableProperties("main.default.air_quality", record_pb2.AirQuality.DESCRIPTOR)
```

Alternatively, generate the schema automatically from an existing Unity Catalog table:

```bash
python -m zerobus.tools.generate_proto \
    --uc-endpoint "<your-databricks-workspace-url>" \
    --client-id "your-client-id" \
    --client-secret "your-client-secret" \
    --table "main.default.air_quality" \
    --output "record.proto" \
    --proto-msg "AirQuality"

# Then compile the generated file the same way:
python -m grpc_tools.protoc --python_out=. --proto_path=. record.proto
```

**Synchronous:**

```python
from zerobus.sdk.sync import ZerobusSdk
from zerobus.sdk.shared import TableProperties
import record_pb2

sdk = ZerobusSdk(server_endpoint, workspace_url)
table_properties = TableProperties("main.default.air_quality", record_pb2.AirQuality.DESCRIPTOR)
stream = sdk.create_stream(client_id, client_secret, table_properties)

try:
    for i in range(100):
        record = record_pb2.AirQuality(
            device_name=f"sensor-{i % 10}",
            temp=20 + (i % 15),
            humidity=50 + (i % 40)
        )
        stream.ingest_record_offset(record)
    stream.flush()
finally:
    stream.close()
```

**Asynchronous:**

```python
import asyncio
from zerobus.sdk.aio import ZerobusSdk
from zerobus.sdk.shared import TableProperties
import record_pb2

async def main():
    sdk = ZerobusSdk(server_endpoint, workspace_url)
    table_properties = TableProperties("main.default.air_quality", record_pb2.AirQuality.DESCRIPTOR)
    stream = await sdk.create_stream(client_id, client_secret, table_properties)

    try:
        for i in range(100):
            record = record_pb2.AirQuality(
                device_name=f"sensor-{i % 10}",
                temp=20 + (i % 15),
                humidity=50 + (i % 40)
            )
            await stream.ingest_record_offset(record)
        await stream.flush()
    finally:
        await stream.close()

asyncio.run(main())
```

See the [`examples/`](examples/) directory for complete runnable examples.

## Unary Client

For sparse traffic, such as a few batches per minute, a unary client sends a JSON batch in one request without opening a stream. The synchronous and async SDKs both have it.

```python
import os

from zerobus.sdk.shared import OAuthCredentials, UnaryClientOptions
from zerobus.sdk.sync import ZerobusSdk

sdk = ZerobusSdk(os.environ["ZEROBUS_SERVER_ENDPOINT"], os.environ["DATABRICKS_WORKSPACE_URL"])

# Create the client once per table and reuse it. Nothing is sent until the
# first call; there is no flush() and no close().
client = sdk.create_unary_client(
    os.environ["ZEROBUS_TABLE_NAME"],
    OAuthCredentials(os.environ["DATABRICKS_CLIENT_ID"], os.environ["DATABRICKS_CLIENT_SECRET"]),
    UnaryClientOptions(recovery_retries=4),
)

# One call for the whole batch; it returns once all records are durable.
client.ingest_records([{"device_name": "sensor-001", "temp": 22}, '{"device_name": "sensor-002", "temp": 23}'])
```

The async SDK uses the same options and authentication. Await each batch call.

```python
from zerobus.sdk.aio import ZerobusSdk
from zerobus.sdk.shared import OAuthCredentials

async def main(server_endpoint, workspace_url, client_id, client_secret):
    sdk = ZerobusSdk(server_endpoint, workspace_url)
    # Create the client once per table and reuse it.
    client = await sdk.create_unary_client("catalog.schema.table", OAuthCredentials(client_id, client_secret))
    await client.ingest_records([{"device_name": "sensor-001", "temp": 22}])
```

**Semantics:**
- A successful call means the records are durable.
- With recovery on (the default), a retried batch can be written more than once if an earlier attempt reached the server (at-least-once). Set `recovery=False` in `UnaryClientOptions` to disable automatic retries. After an error that follows the send, it is unknown whether the batch was written. Sending it again can write it twice, even with recovery off.
- If an async call is cancelled, for example by `asyncio.wait_for` timing out or `task.cancel()`, it is unknown whether the batch was written. Sending it again can write it twice, even with recovery off. Async record conversion and the request start when the coroutine runs.
- All-or-nothing: one invalid record rejects the whole batch. Each record must be one JSON object, as JSON text (`str`) or a JSON-serializable value. A record that is not one JSON object raises `NonRetriableException`, and the error names its 0-based index. Errors from `json.dumps` pass through: a value that is not JSON-serializable raises `TypeError`, and a circular reference raises `ValueError`. Client-side validation errors, such as a bad record or a payload that is too large, happen before anything is sent. Other errors, including terminal server rejections, do not guarantee that nothing was sent.
- An empty batch returns at once without sending anything. `ingest_records` and `ingest_record` return an empty `UnaryIngestResult`.
- Each call waits for the server, so one record per call is slow. For continuous or high-volume ingestion, use a stream and `flush()`.
- One sync unary client can be shared across threads. Calls release the GIL while sending and can run in parallel; record conversion happens under the GIL. This does not apply to sync streams, which are single-threaded. An async unary client can be shared by many tasks on the event loop that created it. A custom headers provider or token supplier must also be safe for concurrent use.
- All unary clients of one SDK share one connection, which opens on the first call. It is separate from streams.
- Errors are `ZerobusException` (retryable, after retries are used up), `NonRetriableException`, `TypeError` for a value that is not JSON-serializable, and `ValueError` for a circular reference.
- An exception raised by `HeadersProvider.get_headers()` is not retried. The call raises `NonRetriableException`.

`table_name` must be a non-empty string, not whitespace-only; else `create_unary_client` raises `ValueError`. `auth` is required and is one of `OAuthCredentials(client_id, client_secret)`, `PersonalAccessToken` (Private Preview), `FederatedToken`, or a `HeadersProvider` instance. Any other value raises `ValueError`. Both OAuth credential values must be non-empty strings, not whitespace-only; invalid values raise `ValueError`. The SDK does not strip valid values. A headers provider is called before every call attempt, so it can refresh its token.

`UnaryClientOptions` takes `recovery` (default `True`), `recovery_retries` (4), `recovery_backoff_ms` (2000), `server_lack_of_ack_timeout_ms` (60000, per attempt), `max_ingest_payload_bytes` (10 MiB minus 64 KiB, counting the JSON array brackets and commas) and `record_type`. The timeout and the payload limit must be greater than 0, or creating the client raises `ValueError`. The integer options do not accept `True` or `False`. An integer option outside the 64-bit range raises `ValueError` and a `bool` raises `TypeError`, both at once. `record_type` is `RecordType.UNSPECIFIED` (the default) or `RecordType.JSON`, which both mean JSON; `PROTO` and `AVRO` raise `ValueError`.

With the default options, one call can take up to about 316 s before it fails: 5 attempts of up to 60 s each, plus 4 waits of up to 4 s each. This bound assumes `HeadersProvider.get_headers()`, `HeadersProvider.invalidate()` and the IdP supplier return promptly. The attempt timeout cannot interrupt a blocking callback. A server retry hint, or a token endpoint `Retry-After` after HTTP 408 or 429, makes the waits longer. The SDK caps the token hint at 60 s, and each wait adds jitter of up to the hint, so with that hint on every retry one call can take up to about 780 s: 5 attempts of up to 60 s plus 4 waits of up to 120 s. The server's own retry hint is not capped.

See [`examples/sync_example_unary.py`](examples/sync_example_unary.py) and [`examples/async_example_unary.py`](examples/async_example_unary.py) for complete examples.

## Authentication

`create_stream()` supports four authentication methods: `client_id`/`client_secret`
(OAuth), `auth=FederatedToken(...)` (external-IdP federation),
`auth=PersonalAccessToken(...)` (a Databricks personal access token; Private
Preview), and a custom `headers_provider`. `auth` and `client_id`/`client_secret` are
mutually exclusive — passing both raises `ValueError` rather than silently preferring
one. When `auth` is given alongside `headers_provider`, `auth` takes precedence.

A unary client takes one required `auth` argument instead; see [Unary Client](#unary-client).

### OAuth client credentials (default)

```python
stream = sdk.create_stream(
    client_id="your-client-id",
    client_secret="your-client-secret",
    table_properties=table_properties,
)
```

### External-IdP federation (e.g. Entra ID)

Use `auth=FederatedToken(...)` with `create_stream()` or `create_unary_client()` to
authenticate with an external identity provider instead of a Databricks OAuth secret.
You provide a callback that returns the current external IdP token. The SDK exchanges
it for a Zerobus-scoped Databricks token (RFC 8693 token exchange) and caches and
refreshes that token for you. The callback may be synchronous (sync SDK) or
asynchronous (async SDK).

```python
from zerobus import FederatedToken

def get_idp_token():
    # Return the current external IdP (e.g. Entra ID) access token.
    ...

# Account-level federation: no Databricks service principal. The identity is
# synced into Databricks via Automatic Identity Management (SCIM). Build the
# FederatedToken once and reuse it across create_stream calls: the exchanged
# Databricks token is cached per token instance, so reusing one shares that cache
# (a distinct instance is a distinct identity and re-mints its own token).
auth = FederatedToken(idp_token_supplier=get_idp_token)
stream = sdk.create_stream(table_properties=table_properties, auth=auth)
another_stream = sdk.create_stream(table_properties=other_table, auth=auth)

# Workload identity federation: a Databricks service principal with a client_id
# and no secret, with a federation policy attached.
workload_auth = FederatedToken(
    idp_token_supplier=get_idp_token, databricks_client_id="<sp-client-id>"
)
stream = sdk.create_stream(table_properties=table_properties, auth=workload_auth)
```

The callback is invoked only when a fresh token must be minted (a cache miss or
refresh), not on every request, so keep it reasonably fast — ideally returning a
cached IdP token rather than doing a blocking network call on each invocation.

> **Note:** A **synchronous** callback runs inline while it blocks, holding the
> interpreter (GIL), so a slow blocking one stalls the SDK for the whole IdP
> round-trip and cannot be interrupted by `recovery_timeout_ms` (for a unary client,
> `server_lack_of_ack_timeout_ms`). This holds on the
> **async** SDK too: a sync callback is invoked before the await point, so it
> blocks the event loop / a worker just as it blocks the sync SDK. For IdP calls
> that may do real network I/O, use the **async** SDK with an `async def` callback
> (the SDK awaits it without holding the GIL), or keep a sync callback fast by
> returning an already-cached token. A sync unary client needs such a fast callback
> that returns a cached token.

See [`examples/sync_example_federated.py`](examples/sync_example_federated.py) for a complete example.

### Personal access token (Private Preview)

> **Private Preview.** PAT authentication for Zerobus requires server-side
> enablement. It is compiled into the wheel, so no extra is needed.

Use `auth=PersonalAccessToken(...)` to authenticate with a Databricks personal access
token (PAT). Create the PAT with the `zerobus` API scope in the workspace that the
Zerobus endpoint belongs to. The SDK sends it as a bearer token when it creates or
recovers a stream, or ingests a unary batch. It does not exchange, cache, or refresh the
token. Once the token expires or is revoked, creating or recovering a stream, or making
a unary call, fails with `NonRetriableException`.

PAT authentication works with `create_stream()`, `create_unary_client()` and, through
`personal_access_token()`, the persistent stream builder. Arrow Flight streams
(`create_arrow_stream()`) do not support it yet. `ZerobusSdk` still needs the workspace
URL, but PAT authentication does not use it.

```python
import os

from zerobus import PersonalAccessToken

auth = PersonalAccessToken(os.environ["DATABRICKS_TOKEN"])
stream = sdk.create_stream(table_properties=table_properties, auth=auth)
for record in records:
    stream.ingest_record_offset(record)  # queue only; do not wait per record
stream.flush()  # wait once for all pending acknowledgments
stream.close()
```

`PersonalAccessToken` raises `ValueError` for an empty or whitespace-only token, is
immutable, and leaves the token out of its `repr()`. The async SDK takes the same `auth=`
argument. Persistent streams use the builder method `personal_access_token(token)`
instead; it takes the token string or a `PersonalAccessToken`.

See [`examples/sync_example_pat.py`](examples/sync_example_pat.py) for a complete example.

### Custom headers provider

For advanced cases you can supply your own `HeadersProvider` via
`headers_provider=`; see the [`HeadersProvider`](#headersprovider) reference. A `user-agent` value returned by a `HeadersProvider` is sent before the SDK value in the same header. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `user-agent`. If it holds a `producer/` token, the server uses that token, not the one set with `producer_id`.

### OAuth tokens for other clients

`get_token()` mints the same table-scoped OAuth token the SDK uses for its
streams and returns it as an `OAuthToken` with `access_token` and `expires_at`
(a UTC `datetime`, or `None` if the server reported no lifetime). Use it to
authenticate clients of Zerobus' other
[API protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols),
such as REST, OpenTelemetry, MQTT, or Kafka. It doesn't cache: every call mints
a new token, so call it from the client's refresh hook. The async SDK has the
same function as `zerobus.sdk.aio.get_token()`.

For example, a [kafka-python](https://github.com/dpkp/kafka-python) producer
writing to Zerobus' [Kafka-compatible endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-kafka)
can authenticate with SASL/OAUTHBEARER. kafka-python asks for a token on every
broker connection, so the provider reuses one until a minute before it expires:

```python
import threading
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer
from kafka.sasl.oauth import AbstractTokenProvider
from zerobus import get_token


class ZerobusTokenProvider(AbstractTokenProvider):
    def __init__(self):
        super().__init__()
        self._lock = threading.Lock()
        self._token = None

    def token(self):
        with self._lock:
            refresh_at = datetime.now(timezone.utc) + timedelta(minutes=1)
            if self._token is None or self._token.expires_at is None or self._token.expires_at <= refresh_at:
                self._token = get_token(workspace_url, table_name, client_id, client_secret, workspace_id)
            return self._token.access_token


producer = KafkaProducer(
    bootstrap_servers=bootstrap_servers,
    security_protocol="SASL_SSL",
    sasl_mechanism="OAUTHBEARER",
    sasl_oauth_token_provider=ZerobusTokenProvider(),
)
```

Clients that need the token's lifetime, such as confluent-kafka's `oauth_cb`,
can return `(token.access_token, token.expires_at.timestamp())`. See the
[connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the workspace URL and workspace ID, and the Zerobus Kafka documentation
linked above for the rest of the producer setup.

## Persistent Streams

A persistent (Eos) stream records its identity and committed offset on the server. After a
restart, you resume the same stream by its `stream_id`, and delivery into Delta stays
exactly-once.

Persistent streams support JSON and protobuf records. They authenticate with OAuth, a
personal access token (Private Preview), or a custom headers provider. They do not
support Avro or external-IdP federation. The SDK cannot refresh a PAT; once it expires,
call `resume(stream_id)` on a new builder that has a fresh token.

> **Experimental.** The persistent stream API in the Rust core is in development. It can
> change in a minor release.

```python
import os

from zerobus.sdk.sync import ZerobusSdk

sdk = ZerobusSdk(host, unity_catalog_url)
builder = sdk.persistent_stream_builder().table("catalog.schema.events").oauth(client_id, client_secret).json()

# First run: create a stream. The server assigns the stream_id.
# Later runs: resume the stream with the saved stream_id.
saved_id = os.getenv("ZEROBUS_PERSISTENT_STREAM_ID")
if saved_id:
    stream = builder.resume(saved_id)  # use the same table and record format
    print(stream.resume_watermark)  # offset the server had committed, or None if none
else:
    stream = builder.build()
    print(f"Save this stream_id to resume later: {stream.stream_id}")

for record in records:
    stream.ingest_record_offset(record)
stream.flush()
stream.close()  # ends this connection only; the stream stays available to resume
```

Run the program once with no stream ID. Save the printed `stream_id`. After a restart, run it
again with the saved ID. `resume_watermark` is `None` when the server has committed nothing
yet. For a new stream that is the case unless you set `offset_id_seed` (below); a stream created
with `offset_id_seed(seed)` above 0 reports `seed - 1`, and so does a resume before its first
commit.

In the async SDK, `build()` and `resume()` are coroutines, and the stream methods are awaited.

### Starting at a set offset

A new stream numbers its ingest calls from 0. To start at another offset, call
`offset_id_seed(seed)` on the builder before `build()`. The first ingest call gets offset `seed`,
and each later call gets the next offset, so the offsets can match a numbering your source already
has without gaps. A batch from `ingest_records_offset()` takes one offset for all its records.

```python
stream = builder.offset_id_seed(1000).build()
```

`seed` must be from 0 to 2^62. A value outside that range raises `ValueError`. `resume()` rejects
the setting, even when `seed` is 0, because a resumed stream continues after its committed offset,
so call `resume()` on a builder without it.
The server must support seeds: a server without that support ignores a seed above 0, and the
stream then fails on its first record. Like the rest of the persistent stream API, this is in
development.

### Recovering after a failure

Save the `stream_id` as soon as `build()` returns, before you ingest any record. If the
process stops before you save it, you cannot resume the stream.

A retry of `build()` is not idempotent: if the server creates the stream but the response
is lost, the retry creates a second stream, and the first one is never returned. By default
`build()` is retried up to `recovery_retries` times while `recovery` is enabled. A retry of
`resume()` reuses the stream ID and is safe. Call `create_retries(0)` on the builder to keep
`build()` to one attempt. It also makes `resume()` on that builder a single attempt, so call
`resume()` on a builder without it; reconnects of an open stream keep their retries.

A persistent stream has no `get_unacked_records()` and no `recreate_stream()`. If the stream
failed while records were unacknowledged, `close()` raises that failure, so you know to resume
and replay. To recover, follow these steps:

1. Call `resume(stream_id)` with the same table and record format.
2. Read `resume_watermark`. This is the last offset the server committed, or `None` if it
   committed nothing (`seed - 1` for a stream created with a seed above 0).
3. Send again every record that your source holds after that offset. If `resume_watermark` is
   `None`, send again every record.

The SDK does not store your records. Your application must know which of its records
match which offsets, for example by storing its own source position with each batch.

Use one process per `stream_id`. The SDK does not check whether another client has
resumed the same stream.

The builder has these setters: `table`, `oauth`, `headers_provider`,
`personal_access_token`, `json`, `compiled_proto`, `recovery`, `recovery_timeout_ms`,
`recovery_backoff_ms`, `recovery_retries`, `create_retries`, `offset_id_seed`,
`server_lack_of_ack_timeout_ms`, `flush_timeout_ms`, `max_inflight_requests`,
`max_ingest_payload_bytes`, `ack_callback`, and `callback_max_wait_time_ms`. Unset values use the SDK defaults. Of `oauth`,
`headers_provider`, and `personal_access_token`, the last call wins.

`PersistentStream` has `ingest_record_offset()`, `ingest_records_offset()`,
`wait_for_offset()`, `flush()`, and `close()`. It also has the properties `stream_id`,
`resume_watermark`, and `is_closed`. Unlike `ZerobusStream`, it has no `ingest_record()`,
no `*_nowait()` methods, and no `get_unacked_*()` methods.

See `examples/sync_example_persistent.py` and `examples/async_example_persistent.py`. Both examples read the optional `ZEROBUS_PERSISTENT_STREAM_ID` environment variable. The sync example also reads `ZEROBUS_OFFSET_ID_SEED`, and uses it only when it creates a stream.

## Configuration

Configure stream behavior by passing a `StreamConfigurationOptions` object to `create_stream()`:

```python
from zerobus.sdk.shared import AckCallback, StreamConfigurationOptions

class MyCallback(AckCallback):
    def on_ack(self, offset: int):
        print(f"Acknowledged offset: {offset}")

    def on_error(self, offset: int, error_message: str):
        print(f"Error at offset {offset}: {error_message}")

options = StreamConfigurationOptions(
    max_inflight_records=10000,
    recovery=True,
    ack_callback=MyCallback()
)

stream = sdk.create_stream(client_id, client_secret, table_properties, options)
```

### Available Options

The record format is inferred from `TableProperties`: a Protobuf descriptor selects Protobuf,
an `avro_schema` selects Avro, and neither selects JSON. `record_type` defaults to
`RecordType.UNSPECIFIED` (infer from `TableProperties`); a non-`UNSPECIFIED` value does not
select the format but must match the inferred one, otherwise stream creation raises `ValueError`.

| Option                           | Type            | Default            | Description                                                                                                          |
| -------------------------------- | --------------- | ------------------ | -------------------------------------------------------------------------------------------------------------------- |
| `record_type`                    | `RecordType`    | `RecordType.UNSPECIFIED` | Optional; when not `UNSPECIFIED` it must match the format inferred from `TableProperties`                       |
| `max_inflight_records`           | `int`           | `1000000`          | Maximum number of unacknowledged records. On 32-bit targets, a value above 268,435,455 makes stream creation raise a non-retryable error. On any target, so does a value whose memory cannot be reserved. On Linux, the OS can still kill the process later if it overcommits memory |
| `recovery`                       | `bool`          | `True`             | Enable automatic stream recovery (reconnects after an established stream is lost); with `recovery=False` and `create_retries` unset, a refused first open is not retried |
| `recovery_timeout_ms`            | `int`           | `15000`            | Timeout for recovery operations (ms)                                                                                 |
| `recovery_backoff_ms`            | `int`           | `2000`             | Base delay between retry attempts (ms); plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s |
| `recovery_retries`               | `int`           | `4`                | Maximum number of reconnect attempts after an established stream is lost; while `create_retries` is `None`, also bounds first-open retries when `recovery=True` |
| `create_retries`                 | `Optional[int]` | `None`             | Maximum retries for a first open, `0` to `4294967295`. `None` = follow `recovery_retries` (retried when `recovery=True`, not when `False`). An integer `n` retries the first open up to `n` times whether or not `recovery` is enabled; other non-retryable errors are not retried. While the first open has at least one retry, one auth rejection is retried once after the credential is refreshed (not with a personal access token, which can't be refreshed), and that retry uses one of the retries; with `0` an auth rejection is not retried. A non-integer value (including `bool`) raises `TypeError`, an integer outside the range raises `ValueError`. Reconnects still follow `recovery` and `recovery_retries`. |
| `flush_timeout_ms`               | `int`           | `300000`           | Timeout for flush operations (ms)                                                                                    |
| `server_lack_of_ack_timeout_ms`  | `int`           | `60000`            | Server acknowledgment timeout (ms)                                                                                   |
| `stream_paused_max_wait_time_ms` | `Optional[int]` | `None`             | Max wait during graceful stream close. `None` = full server duration, `0` = immediate, `x` = min(x, server_duration) |
| `callback_max_wait_time_ms`      | `Optional[int]` | `5000`             | Max wait for callbacks after `close()`. `None` = wait forever                                                        |
| `ack_callback`                   | `AckCallback`   | `None`             | Callback invoked once per successfully queued ingest submission that later acknowledges or fails                     |

A first open includes `create_stream()`, persistent builder `build()` and `resume()`,
`create_arrow_stream()`, and recreation through `recreate_stream()` or
`recreate_arrow_stream()`. Each uses its corresponding configuration or builder's
`create_retries`. In particular, `resume()` is a first open, not an automatic reconnect.

## Error Handling

The SDK raises two categories of exception. Handle them differently:

- **Retriable** (`ZerobusException`): transient conditions such as network issues or
  temporary server errors. Safe to retry, ideally with backoff. The SDK's built-in
  recovery already handles many of these for you.
- **Non-retriable** (`NonRetriableException`): fatal conditions such as invalid
  credentials or a missing table. Retrying won't help. Fix the underlying problem.

`NonRetriableException` is a subclass of `ZerobusException`, so a bare
`except ZerobusException` still catches both.

```python
from zerobus.sdk.shared import ZerobusException, NonRetriableException

try:
    stream.ingest_record_offset(record)
except NonRetriableException as e:
    # Fatal: do not retry; fix the cause (credentials, table, schema)
    raise
except ZerobusException as e:
    # Transient. The SDK recovers while recovery is enabled and has retries left.
    # Once it stops, every ingest raises this same error and get_unacked_records()
    # succeeds: recreate with sdk.recreate_stream(stream) (see Handling Stream
    # Failures) and retry there.
    ...
```

## Handling Stream Failures

The SDK automatically handles retries for transient errors. Enqueue, flush, and close
failures surface as `ZerobusException` or `NonRetriableException`. `get_unacked_records()`
and `recreate_stream()` succeed only after the stream has already closed, which a terminal
failure does. An enqueue failure leaves the stream active, so those calls fail; raise
the original error and keep the stream. `recreate_stream()` re-queues records that were
already accepted; it does not retry a payload that failed to enqueue.

```python
from zerobus.sdk.shared import ZerobusException

try:
    for i in range(10000):
        stream.ingest_record_offset(record)
    stream.flush()
except ZerobusException as e:
    print(f"Ingestion failed: {e}")
    try:
        unacked = list(stream.get_unacked_records())
    except ZerobusException:
        raise e
    print(f"{len(unacked)} previously queued records were unacknowledged.")
    try:
        new_stream = sdk.recreate_stream(stream)
        try:
            new_stream.flush()
        finally:
            new_stream.close()
    except ZerobusException:
        raise e
else:
    stream.close()
```

Use `get_unacked_batches()` to inspect the original batch grouping after the stream closes:

```python
unacked_batches = list(stream.get_unacked_batches())
print(f"{len(unacked_batches)} batches remain unacknowledged")
```

**Decoding unacked records:**

- **JSON mode**: `json.loads(record_bytes.decode('utf-8'))`
- **Protobuf mode**: `YourMessage.FromString(record_bytes)`

## Stream Statistics

> Beta. `stats()`, `StreamStats` and `LastStreamError` may change in a future release.

Every stream type, sync and async, has a `stats()` method that returns a `StreamStats`
snapshot of the stream's counters. It is a plain method on async streams too, with no
`await`. It doesn't wait on the stream, so you can call it from any thread, while `flush()`
or `close()` runs, and after the stream is closed, when it reports the last values.

```python
for record in records:
    stream.ingest_record_offset(record)
stream.flush()

stats = stream.stats()
print(f"in flight: {stats.records_in_flight}, last acked offset: {stats.last_acked_offset}")
print(f"reconnects: {stats.reconnects}")
if stats.last_error is not None:
    error = stats.last_error
    print(f"last error at {error.timestamp.isoformat()}: {error.message}")
    print(f"retryable: {error.is_retryable}, gRPC code: {error.grpc_code}, server retry delay: {error.retry_delay}")
```

- `records_in_flight` counts records accepted by ingest and not yet acknowledged, counted
  per record, not per batch, and per row for an Arrow stream. Records left unacknowledged
  after a terminal failure or at close stay counted.
- `last_acked_offset` is the offset of the most recently acknowledged batch, or `None`
  before the first acknowledgment. It never decreases.
- `reconnects` counts automatic recoveries that completed. The initial stream creation is
  not counted.
- `last_error` is the most recent error the stream recorded, or `None`. It is kept after a
  successful recovery, and after a terminal failure it holds the terminal cause. Server
  closes the SDK recovers from as routine, such as a graceful rotation while recovery is
  on, are not recorded. A `close()` whose flush runs out of `flush_timeout_ms` is not
  recorded either, since the deadline is the caller's.
- `LastStreamError` has `message` (the exception's text; don't parse it), `is_retryable`,
  `timestamp` (a timezone-aware UTC `datetime`), `grpc_code` (the numeric gRPC status code,
  or `None` when the error keeps no gRPC status, which doesn't prove the error was local)
  and `retry_delay` (a `timedelta` the server sent in a `RetryInfo` detail, or `None`; it is
  the server's hint, not the SDK's wait).

The fields are read separately, so a snapshot taken while records are ingested or
acknowledged can mix values from slightly different moments. Unary clients have no
statistics.

## Performance Tips

The reliable bulk path is `ingest_records_offset()` plus one `flush()`. That call
amortizes the Python-to-Rust crossing and returns an offset after the batch is queued.
For single records, use `ingest_record_offset()` in a loop and `flush()` once. Ingest
calls queue immediately and the SDK acknowledges records in the background, so a single
`flush()` confirms everything queued so far. The ack watermark is monotonic, so if you
want a durability checkpoint mid-stream, waiting on the last offset returned confirms
every prior record. In async code, an [`AckCallback`](#ackcallback) tracks durability
without blocking. Calling `wait_for_offset()` after every record in a tight loop limits
throughput to one record per round-trip, so save it for confirming a specific record.

`ingest_record_nowait()` and `ingest_records_nowait()` spawn detached tasks and discard
enqueue errors. `flush()` can complete before those tasks allocate offsets, so they are
not a safe durability path. Prefer the offset APIs.

| Method                     | Throughput | Use case                                                                                          |
| -------------------------- | ---------- | ------------------------------------------------------------------------------------------------- |
| `ingest_records_offset()`  | Highest    | Recommended bulk path: queue a batch, then `flush()` once                                         |
| `ingest_record_offset()`   | Medium     | Recommended for single records: ingest in a loop, then `flush()` once                             |
| `ingest_record()`          | Low        | Deprecated; prefer offset-based APIs                                                              |
| `ingest_record_nowait()`   | Unsafe     | Detached fire-and-forget; enqueue errors can be lost and are not synchronized with `flush()`      |
| `ingest_records_nowait()`  | Unsafe     | Detached batch fire-and-forget; same durability caveats as `ingest_record_nowait()`               |

Idiomatic flow:

```python
async def ingest_all(stream, records):
    await stream.ingest_records_offset(records)     # queues the batch, no round-trip
    await stream.flush()                            # one wait for everything
```

**Confirming a specific record** (waiting on the last offset confirms all prior records):

```python
async def ingest_and_confirm(stream, records):
    offset = None
    for record in records:
        offset = await stream.ingest_record_offset(record)
    if offset is not None:
        await stream.wait_for_offset(offset)        # confirm the run before continuing
```

## API Reference

### `ZerobusSdk`

Main entry point. Sync: `from zerobus.sdk.sync import ZerobusSdk` / Async: `from zerobus.sdk.aio import ZerobusSdk`

```python
sdk = ZerobusSdk(
    host=server_endpoint,
    unity_catalog_url=workspace_url,
    application_name="my-app/1.0",
    connection_per_stream=True,
    producer_id="orders-writer",
)
```

`application_name` is optional; when set it is appended to the `user-agent` header on gRPC requests to the Zerobus server (not on the OAuth token requests to the login service). It follows the `"<product>/<version>"` convention (e.g. `my-app/1.0`).

`producer_id` is optional; it names the application or component that writes the data. Unlike `application_name`, which names the client software and its version (for example `my-app/1.0`), the producer id is a stable name for the writer, with no version. The SDK sends it as a `producer/<id>` token in the `user-agent` header, right after the SDK prefix and before the application name: `zerobus-sdk-py/<version>[ producer/<id>][ <application_name>]`. Surrounding whitespace is trimmed, and a blank value means no producer id. After trimming the id must be at most 128 bytes of ASCII letters, digits and ``!#$%&'*+-.^_`|~/``; otherwise the constructor raises `NonRetriableException`. The constructor also raises it if a producer id is set and the application name is not ASCII. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `user-agent`. If it holds a `producer/` token, the server uses that token, not the one set with `producer_id`. A `user-agent` value returned by a headers provider is sent before the SDK value in the same header.

`connection_per_stream` gives every JSON/protobuf stream a dedicated gRPC
connection by default. Set it to `False` to share one HTTP/2 connection across
streams. Arrow Flight streams are unaffected.

HTTP/2 multiplexes logical streams over one TCP connection. On high-throughput
workloads over the public internet, packet loss and TCP retransmissions can
cause head-of-line blocking across every stream on that connection, reducing
aggregate throughput. Dedicated connections isolate that loss. For many
smaller, low-throughput streams, set `connection_per_stream=False`; shared
multiplexing is recommended there to reduce connection overhead.

```python
# Sync
stream = sdk.create_stream(client_id, client_secret, table_properties, options=None, headers_provider=None, auth=None)
# Async
async def create_async_stream(sdk):
    return await sdk.create_stream(client_id, client_secret, table_properties, options=None, headers_provider=None, auth=None)
```

```python
# Unary client (sync)
client = sdk.create_unary_client(table_name, auth, options=None)  # -> UnaryClient
client.ingest_records(records)  # -> UnaryIngestResult
client.ingest_record(record)  # -> UnaryIngestResult

# Async: create the client once, then call it per batch
client = await sdk.create_unary_client(table_name, auth, options=None)  # -> UnaryClient
await client.ingest_records(records)  # -> UnaryIngestResult
await client.ingest_record(record)  # -> UnaryIngestResult
```

### `ZerobusStream`

**Single record ingestion:**

| Method                         | Sync                     | Async                | Notes                                                                 |
| ------------------------------ | ------------------------ | -------------------- | --------------------------------------------------------------------- |
| `ingest_record_offset(record)` | `→ int`                  | `await → int`        | Recommended for single records; returns offset after queueing         |
| `ingest_record(record)`        | `→ RecordAcknowledgment` | `await → Awaitable`  | Deprecated since v0.3.0                                               |
| `ingest_record_nowait(record)` | `→ None`                 | `→ None` (not async) | Detached fire-and-forget; enqueue errors are not synchronized with `flush()` |

**Batch ingestion:**

| Method                           | Sync     | Async                | Notes                                                                 |
| -------------------------------- | -------- | -------------------- | --------------------------------------------------------------------- |
| `ingest_records_offset(records)` | `→ int`  | `await → int`        | Recommended bulk path; returns the batch's final offset               |
| `ingest_records_nowait(records)` | `→ None` | `→ None` (not async) | Detached fire-and-forget; same durability caveats as `ingest_record_nowait()` |

**Accepted record types:**

- **JSON mode**: `dict` (SDK serializes) or `str` (pre-serialized JSON)
- **Protobuf mode**: `Message` object (SDK serializes) or `bytes` (pre-serialized)

**Offset tracking** (use to confirm a specific record before continuing; for bulk
durability, ingest in a loop and `flush()` once):

```python
# Sync
offset = stream.ingest_record_offset(record)
# ... do other work ...
stream.wait_for_offset(offset)  # Block until durably written

# Async
async def confirm_async(stream, record):
    offset = await stream.ingest_record_offset(record)
    # ... do other work ...
    await stream.wait_for_offset(offset)  # Block until durably written
```

Acks are ordered, so waiting on the last offset returned confirms all prior records too.

**Stream management:**

```python
# Sync
stream.flush()   # Wait for all pending records to be acknowledged
stream.close()   # Flush and close gracefully (always call in finally)

# Async
async def close_async(stream):
    await stream.flush()
    await stream.close()
```

**Statistics (Beta):** `stream.stats()` returns a `StreamStats` snapshot on sync and
async streams alike, without `await`. See [Stream Statistics](#stream-statistics).

**Unacknowledged records:**

```python
# Sync
records = stream.get_unacked_records()   # Iterator[bytes]
batches = stream.get_unacked_batches()  # Iterator[List[bytes]]

# Async
async def get_unacked_async(stream):
    records = await stream.get_unacked_records()
    batches = await stream.get_unacked_batches()
    return records, batches
```

### `TableProperties`

```python
# JSON mode
TableProperties("catalog.schema.table")

# Protobuf mode
TableProperties("catalog.schema.table", descriptor_proto=MyMessage.DESCRIPTOR)

# Avro mode (beta) — mutually exclusive with descriptor_proto
TableProperties("catalog.schema.table", avro_schema=json_schema)
```

### `StreamConfigurationOptions`

See [Configuration](#configuration) for full parameter list.

### `AckCallback`

```python
from zerobus.sdk.shared import AckCallback

class MyCallback(AckCallback):
    def on_ack(self, offset: int) -> None:
        # Called once for each acknowledged single-record or batch submission
        pass

    def on_error(self, offset: int, error_message: str) -> None:
        # Called once when a single-record or batch submission encounters an error
        pass
```

`close()` waits at most `callback_max_wait_time_ms` (default 5000 ms) for
in-flight callbacks. A callback per queued submission is not guaranteed if that
budget expires.

### `HeadersProvider`

For custom authentication (e.g. custom token providers), implement `HeadersProvider` and pass it to the SDK. A unary client (sync or async) takes it as `auth` in `create_unary_client()` and calls it before every attempt. The same gRPC header rules and `invalidate()` hook apply. JSON, Protobuf, and Avro streams (gRPC) take the provider via `create_stream()`; for those streams and unary calls, the SDK uses the returned headers and adds no `authorization` header of its own, so return the headers your endpoint needs to authenticate the request, usually `authorization`. The SDK also does not add `x-databricks-zerobus-table-name` for these calls, so include it when the endpoint needs it, as the built-in providers do for the Databricks endpoint. Arrow Flight streams take the provider via `create_arrow_stream_with_headers_provider()`; the SDK sets the table-name header itself there and ignores the provider's value. Headers must be valid gRPC metadata; a `-bin` name is decoded from its standard base64 value and sent as binary metadata. A `user-agent` value returned by a `HeadersProvider` is sent before the SDK value in the same header. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `user-agent`. If it holds a `producer/` token, the server uses that token, not the one set with `producer_id`. You may also override the optional `invalidate(self)` hook to drop cached auth state after the server rejects a token; the SDK calls it so a fresh token is fetched on the next `get_headers()`. See [`examples/`](examples/) for implementation details.

### `RecordAcknowledgment` (Sync only, deprecated)

```text
ack.wait_for_ack(timeout_sec=None)  # Block until acknowledged
ack.is_done() -> bool
```

### Exceptions

- `ZerobusException(message, cause=None)` - Base exception; retryable SDK failures are raised as this type
- `NonRetriableException(message, cause=None)` - Subclass for fatal errors (`ZerobusError::is_retryable()` is false)

## Debugging

The SDK uses Rust's `tracing` framework. Control log levels via `RUST_LOG`:

```bash
export RUST_LOG=info           # Default
export RUST_LOG=debug          # Detailed debugging
export RUST_LOG=trace          # Very verbose
export RUST_LOG=zerobus_sdk=debug  # Only SDK components
```

## Building from Source

Building from source requires the Rust toolchain 1.89 or newer (install from [rustup.rs](https://rustup.rs/)). Prebuilt wheels are unaffected.

```bash
git clone https://github.com/databricks/zerobus-sdk.git
cd zerobus-sdk/python
make dev    # Set up venv and install in editable mode
make test   # Run tests
make build  # Build release wheel
```

For development workflows and detailed instructions, see [CONTRIBUTING.md](CONTRIBUTING.md).

## Community and Contributing

We are keen to hear feedback. Please [file issues](https://github.com/databricks/zerobus-sdk/issues).

See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup and contribution guidelines.

## License

This project is licensed under the Apache License 2.0. See [LICENSE](LICENSE) for the full text.
