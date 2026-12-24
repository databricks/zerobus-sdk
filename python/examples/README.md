# Zerobus SDK Examples

This directory contains runnable synchronous and asynchronous examples for Protobuf,
JSON, Avro, and Arrow Flight ingestion with the Zerobus Ingest SDK for Python.

For complete SDK documentation including installation, API reference, and configuration details, see the [main README](../README.md).

## Running the Examples

### 1. Clone or Check Out the Repository

```bash
git clone https://github.com/databricks/zerobus-sdk.git
cd zerobus-sdk/python
```

### 2. Install Dependencies

```bash
pip install -e ".[arrow,avro]"
```

The `avro` extra installs `fastavro`, which the Avro examples use to encode dict records.
The examples use a pre-generated protobuf file (`record_pb2.py`) based on the included `record.proto` schema.

### 3. Configure Credentials

Set the following environment variables. See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the endpoint and workspace URL formats on each cloud:

```bash
export DATABRICKS_CLIENT_ID="your-service-principal-application-id"
export DATABRICKS_CLIENT_SECRET="your-service-principal-secret"
export DATABRICKS_TOKEN="<your-personal-access-token>"  # only for sync_example_pat.py
export ZEROBUS_SERVER_ENDPOINT="<your-zerobus-server-endpoint>"
export DATABRICKS_WORKSPACE_URL="<your-databricks-workspace-url>"
export ZEROBUS_TABLE_NAME="catalog.schema.table"
```

### 4. Run an Example

```bash
# Synchronous examples (blocking I/O)
python examples/sync_example_proto.py     # Protobuf
python examples/sync_example_json.py      # JSON
python examples/sync_example_avro.py      # Avro
python examples/sync_example_arrow.py     # Arrow Flight
python examples/sync_example_persistent.py # Persistent stream (set ZEROBUS_PERSISTENT_STREAM_ID to resume; optional ZEROBUS_OFFSET_ID_SEED on create)
python examples/sync_example_pat.py       # Personal access token auth (set DATABRICKS_TOKEN)
python examples/sync_example_unary.py     # Unary client (JSON batches, no stream)

# Asynchronous examples (non-blocking I/O)
python examples/async_example_unary.py    # Async unary client
python examples/async_example_proto.py    # Protobuf
python examples/async_example_json.py     # JSON
python examples/async_example_avro.py     # Avro
python examples/async_example_arrow.py    # Arrow Flight
python examples/async_example_persistent.py # Persistent stream (set ZEROBUS_PERSISTENT_STREAM_ID to resume)
```

## Examples Overview

All stream examples demonstrate the recommended offset APIs:

1. `ingest_record_offset()` - Single record with offset tracking
2. `ingest_records_offset()` - Batch ingestion with offset tracking (preferred bulk path)

Queue records or batches, then call `flush()` once to confirm durability. The nowait APIs
are not shown because they spawn detached tasks and are not safely synchronized with
`flush()`.

The unary examples send one batch per call and return once it is durable. They use no
offsets and no `flush()`.

### Serialization Formats

The row-oriented examples cover three serialization formats (Protobuf, JSON, Avro). The
Arrow Flight examples use `pyarrow.RecordBatch` data instead.

#### Protocol Buffers
**Files:** `sync_example_proto.py`, `async_example_proto.py`

More efficient over the wire. You can pass either:
- **Message object** (SDK serializes to bytes)
- **Pre-serialized bytes** (client controls serialization)

```python
# Create protobuf record
record = record_pb2.AirQuality(device_name="sensor-1", temp=25, humidity=60)
table_properties = TableProperties(TABLE_NAME, record_pb2.AirQuality.DESCRIPTOR)

# Recommended: ingest_record_offset() then flush() once
offset = stream.ingest_record_offset(record)
stream.flush()

# Preferred bulk path: ingest_records_offset() then flush() once
# batch_offset = stream.ingest_records_offset([record])
# stream.flush()

# Option 2: Pass pre-serialized bytes (client controls serialization)
# offset = stream.ingest_record_offset(record.SerializeToString())
```

#### Persistent stream
**Files:** `sync_example_persistent.py`, `async_example_persistent.py`

Creates a persistent (Eos) stream, or resumes one, and ingests JSON records. On the first
run, leave `ZEROBUS_PERSISTENT_STREAM_ID` unset. The example prints the new `stream_id`. Save
it, then set `ZEROBUS_PERSISTENT_STREAM_ID` to that value on a later run to resume the same
stream. Delivery into Delta stays exactly-once. The sync example also reads the optional
`ZEROBUS_OFFSET_ID_SEED`, the offset of the first record, and uses it only when it creates a
stream.

#### JSON
**Files:** `sync_example_json.py`, `async_example_json.py`

Good for getting started. No protobuf schema required. You can pass either:
- **dict** (SDK serializes to JSON)
- **Pre-serialized JSON string** (client controls serialization)

```python
# Create JSON record
record_dict = {"device_name": "sensor-1", "temp": 25, "humidity": 60}
table_properties = TableProperties(TABLE_NAME)

# Recommended: ingest_record_offset() then flush() once
offset = stream.ingest_record_offset(record_dict)
stream.flush()

# Preferred bulk path: ingest_records_offset() then flush() once
# batch_offset = stream.ingest_records_offset([record_dict])
# stream.flush()

# Option 2: Pass pre-serialized JSON string (client controls serialization)
# offset = stream.ingest_record_offset(json.dumps(record_dict))
```

#### Unary client
**Files:** `sync_example_unary.py`, `async_example_unary.py`

Sends JSON batches without opening a stream, for sparse traffic. One `ingest_records()`
call sends one batch and returns once the records are durable; there is no `flush()`.
A retried batch can be written more than once (at-least-once). For continuous or
high-volume ingestion, use a stream.

```python
client = sdk.create_unary_client(TABLE_NAME, OAuthCredentials(CLIENT_ID, CLIENT_SECRET))
client.ingest_records([{"device_name": "sensor-1", "temp": 25, "humidity": 60}])
```

The async example awaits `create_unary_client()` and each `ingest_records()` call.

#### Avro (beta)
**Files:** `sync_example_avro.py`, `async_example_avro.py`

Row-oriented binary encoding against a declared writer schema. You can pass either:
- **dict** (encoded with `fastavro`; install the `avro` extra)
- **Pre-encoded Avro bytes** (client controls encoding; no extra needed)

```python
import json

table_properties = TableProperties(TABLE_NAME, avro_schema=json.dumps(schema))

# Recommended: ingest_record_offset() then flush() once
offset = stream.ingest_record_offset({"device_name": "sensor-1", "temp": 25})
stream.flush()
```

**Pre-encoded datum contract.** Pre-encoded `bytes` must be a **bare Avro binary datum**
encoded with the writer schema (the Avro binary-encoding spec), positional and complete —
every writer field present. Avro container/object-container files, single-object encoding
(the `C3 01` + fingerprint framing), and Confluent/schema-registry-framed bytes (the
magic-byte + schema-id prefix) are **not** accepted.

```python
import io
import fastavro

schema = {
    "type": "record",
    "name": "AirQuality",
    "fields": [
        {"name": "device_name", "type": "string"},
        {"name": "temp", "type": "int"},
    ],
}
parsed = fastavro.parse_schema(schema)
buf = io.BytesIO()
fastavro.schemaless_writer(buf, parsed, {"device_name": "sensor-1", "temp": 25})
offset = stream.ingest_record_offset(buf.getvalue())  # pre-encoded bare datum
stream.flush()
```

**Union branch selection.** For an untagged scalar in a multi-branch union, the branch written
is implementation-defined and differs across SDKs — e.g. for `["long","int","string"]` the
value `5` goes to `long` in the Python SDK but `int` in the Java, Rust, and TypeScript SDKs. For
a union that maps to a Delta struct the branch sets which member (`member0`, `member1`, …) is
filled, and the choice can change the value: fastavro writes `16777217` on `["float","long"]` to
`float` and stores `16777216.0`. (fastavro does not always take the first branch — it widens a
Python `float` to `double`, and for records picks the one with the most matching fields.) For a
deterministic, exact result, select the branch with a `(branch_name, value)` tuple, e.g.
`("long", 16777217)`.

### Synchronous vs Asynchronous APIs

All record type modes are available in both synchronous and asynchronous variants:

#### Synchronous API (`zerobus.sdk.sync`)
Suitable for:
- Simple scripts and applications
- Code that doesn't use asyncio
- Straightforward blocking I/O patterns

**Key characteristics:**
- Uses standard Python synchronous functions
- Blocking API calls
- Works in any Python environment

#### Asynchronous API (`zerobus.sdk.aio`)
Suitable for:
- Applications already using asyncio
- Async web frameworks (FastAPI, aiohttp, etc.)
- Event-driven architectures
- Integration with other async operations

**Key characteristics:**
- Uses Python's `async`/`await` syntax
- Non-blocking API calls
- Requires an asyncio event loop

## Quick Reference

### API Comparison: Sync vs Async

Both APIs provide the same functionality and performance. The key differences are:

| Aspect | Synchronous (`sync`) | Asynchronous (`aio`) |
|--------|---------------------|----------------------|
| Import | `from zerobus.sdk.sync import ZerobusSdk` | `from zerobus.sdk.aio import ZerobusSdk` |
| Stream creation | `stream = sdk.create_stream(...)` | `stream = await sdk.create_stream(...)` |
| Record ingestion (with offset) | `offset = stream.ingest_record_offset(record)` | `offset = await stream.ingest_record_offset(record)` |
| Batch ingestion (with offset) | `offset = stream.ingest_records_offset(records)` | `offset = await stream.ingest_records_offset(records)` |
| Flush | `stream.flush()` | `await stream.flush()` |
| Close | `stream.close()` | `await stream.close()` |
| Execution context | Standard Python | Requires asyncio event loop |
| Use case | General Python applications | Asyncio-based applications |

**Performance:** Both APIs offer equivalent throughput and durability. Choose based on your application's architecture, not performance needs.

Recommended methods:

- `ingest_records_offset()` - Preferred bulk path: queue a batch, then `flush()` once
- `ingest_record_offset()` - Single records: ingest in a loop, then `flush()` once

Deprecated:

- `ingest_record()` - Use `ingest_record_offset()` instead

The nowait APIs spawn detached tasks and are not safely synchronized with `flush()`.

### Serialization Format Comparison

| Format | Record Input | Configuration |
|--------|-------------|---------------|
| **Protobuf** | `Message` object or `bytes` | `TableProperties(table_name, descriptor_proto=descriptor)` |
| **JSON** | `dict` or `str` (JSON string) | `TableProperties(table_name)` |
| **Avro** (beta) | `dict` or pre-encoded `bytes` | `TableProperties(table_name, avro_schema=json_schema)` |

## Authentication

The examples use OAuth 2.0 authentication with `create_stream()` unless noted below. The SDK automatically handles secure TLS connections.

`sync_example_pat.py` authenticates with a Databricks personal access token instead. Create the token with the
`zerobus` API scope in the workspace that the Zerobus endpoint belongs to, and export it as `DATABRICKS_TOKEN`
(the `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` variables are not needed for that example). PAT
authentication is in Private Preview and requires server-side enablement.

For advanced configurations with custom headers, see the commented examples of `CustomHeadersProvider` in each example file.

## Using Your Own Schema

### For Protobuf Schemas

To use your own protobuf schema:

1. Modify `record.proto` or create a new proto file
2. Generate Python code:
   ```bash
   python -m grpc_tools.protoc --python_out=. --proto_path=. your_schema.proto
   ```
3. Update the example code to import and use your generated protobuf classes

### For JSON Mode

To use your own JSON structure:

1. Define your JSON structure in code:
   ```python
   json_record = json.dumps({"field1": "value1", "field2": 123})
   ```
2. Construct `TableProperties` without a Protobuf descriptor to select JSON
3. Ensure your JSON structure matches the schema of your Databricks table

Note: The SDK sends JSON strings directly without client-side schema validation.

## Additional Resources

- [Main README](../README.md) - Complete SDK documentation
- [API Reference](../README.md#api-reference) - Detailed API documentation
