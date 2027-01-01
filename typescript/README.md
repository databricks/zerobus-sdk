# Databricks Zerobus Ingest SDK for TypeScript

The Databricks Zerobus Ingest SDK for TypeScript provides a high-performance client for ingesting data directly into Databricks Delta tables using the Zerobus streaming protocol. This SDK wraps the high-performance [Rust SDK](https://github.com/databricks/zerobus-sdk/tree/main/rust) using native bindings for optimal performance.

## Table of Contents

- [Features](#features)
- [Requirements](#requirements)
- [Quick Start User Guide](#quick-start-user-guide)
  - [Installation](#installation)
  - [Choose Your Serialization Format](#choose-your-serialization-format)
  - [Option 1: Using JSON (Quick Start)](#option-1-using-json-quick-start)
  - [Option 2: Using Protocol Buffers (Default, Recommended)](#option-2-using-protocol-buffers-default-recommended)
  - [Option 3: Using Avro (Beta)](#option-3-using-avro-beta)
  - [Option 4: Using Arrow Flight](#option-4-using-arrow-flight)
- [Usage Examples](#usage-examples)
- [Authentication](#authentication)
- [Configuration](#configuration)
- [Descriptor Utilities](#descriptor-utilities)
- [Error Handling](#error-handling)
- [API Reference](#api-reference)
- [Best Practices](#best-practices)
- [Platform Support](#platform-support)
- [Architecture](#architecture)
- [Community and Contributing](#community-and-contributing)
- [License](#license)

## Features

- **High-throughput ingestion**: Optimized for high-volume data ingestion with native Rust implementation
- **Automatic recovery**: Built-in retry and recovery mechanisms for transient failures
- **Flexible configuration**: Customizable stream behavior and timeouts
- **Multiple serialization formats**: Support for JSON, Protocol Buffers, Avro *(Beta)*, and Arrow Flight ingestion with ZSTD compression by default (LZ4 or none optional)
- **Type widening**: Accept high-level types (plain objects, protobuf messages) or low-level types (strings, buffers) - automatically handles serialization
- **Batch ingestion**: Ingest multiple records with a single acknowledgment for higher throughput
- **Unary ingestion**: For sparse traffic, send a JSON batch in one request with `createUnaryClient()`, without opening a stream. See [Unary Ingestion](#unary-ingestion)
- **OAuth 2.0 authentication**: Secure authentication with client credentials
- **Personal access token authentication** *(Private Preview)*: Authenticate with a Databricks personal access token via `createStreamWithPersonalAccessToken()` or `createUnaryClient()` with `auth.personalAccessToken` (see [UnaryClientAuth](#unaryclientauth)); requires server-side enablement and is not available for Arrow Flight streams yet. See [Personal access token](#personal-access-token-private-preview)
- **TypeScript support**: Full type definitions for excellent IDE support
- **Cross-platform**: Supports Linux, macOS, and Windows

## Requirements

### Runtime Requirements

- **Node.js**: >= 16
- **Databricks workspace** with Zerobus access enabled

### Source Build Requirements

- **Rust toolchain**: 1.70 or higher (1.89 or higher for the Avro feature, 1.88 or higher for VARIANT) - [Install Rust](https://rustup.rs/)
- **Cargo**: Included with Rust
- Platform C/C++ build tools

You only need these source-build tools when npm cannot use a pre-built native
package for your platform, or when developing the SDK from this repository.

## Quick Start User Guide

### Prerequisites

Before using the SDK, you need a Databricks workspace URL, a Delta table, and a service principal. See the [monorepo prerequisites](https://github.com/databricks/zerobus-sdk/blob/main/README.md#prerequisites) for detailed setup instructions.

### Installation

```bash
npm install @databricks/zerobus-ingest-sdk
```

On supported platforms, npm installs the TypeScript package and the matching
pre-built native binary package automatically.

#### Local Development From Source

Clone and build from source only when modifying this SDK or when your platform
does not have a pre-built native binary:

```bash
git clone https://github.com/databricks/zerobus-sdk.git
cd zerobus-sdk/typescript
npm install
npm run build
```

**Troubleshooting:**

- **Unsupported platform or source build requested**: Install Rust 1.70+,
  Cargo, and your platform C/C++ build tools, clone this repository, and run
  `npm install` followed by `npm run build` from `zerobus-sdk/typescript`
- **"rustc: command not found"**: Restart your terminal after installing Rust
- **Build fails on Windows**: Ensure Visual Studio Build Tools are installed with C++ support
- **Build fails on Linux**: Install build-essential or equivalent package
- **Permission errors**: Don't use `sudo` with npm/cargo commands

### Choose Your Serialization Format

The SDK supports four ingestion formats. Protocol Buffers is the default record format and recommended for production row-oriented workloads:

- **Protocol Buffers (Default)** - Strongly-typed schemas, efficient binary encoding, better performance. This is the default format.
- **JSON** - Simple, no schema compilation needed. Good for getting started quickly or when schema flexibility is needed.
- Arrow Flight - High-performance columnar ingestion for applications that already produce Arrow data. See the [Arrow example](examples/arrow/README.md).
- **Avro** *(Beta)* - Row-oriented encoding against a writer schema. Set `avroSchema` on `TableProperties`; object encoding uses the optional `avsc` dependency. See the [Avro example](examples/avro/README.md).

> **Note:** The record format follows the schema on `TableProperties`: a `descriptorProto` selects Protocol Buffers, an `avroSchema` selects Avro, and neither selects JSON when `recordType` is `RecordType.Json`. If you don't specify `recordType` and give no schema, the SDK uses Protocol Buffers.

### Acknowledgments and throughput

Ingestion is asynchronous. `ingestRecordOffset()` (and `ingestRecordsOffset()`) resolves as soon as the record is queued; the SDK sends it and tracks its acknowledgment in the background. To confirm records are durably committed, call `flush()` — it resolves once everything queued so far is acknowledged. The idiomatic flow is **ingest in a loop, then `flush()`** (once for a bounded batch, or periodically for a long-running stream). Each ingest also returns the record's offset, and `waitForOffset(offset)` resolves when that offset is acknowledged — handy when a specific record must be confirmed before continuing (acks are ordered, so waiting on the last offset confirms the whole run). Just avoid calling `waitForOffset()` after every record in a tight loop, since that limits throughput to one record per round-trip. The examples below follow this pattern.

### Option 1: Using JSON (Quick Start)

JSON mode is the simplest way to get started. You don't need to define or compile protobuf schemas, but you must explicitly specify `RecordType.Json`.

The snippets read the connection settings from environment variables. See the
[connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id) for the
`ZEROBUS_SERVER_ENDPOINT` and `DATABRICKS_WORKSPACE_URL` formats on each cloud.

```typescript
import { ZerobusSdk, RecordType } from '@databricks/zerobus-ingest-sdk';

async function main(): Promise<void> {
// Configuration
const serverEndpoint = process.env.ZEROBUS_SERVER_ENDPOINT!;
const workspaceUrl = process.env.DATABRICKS_WORKSPACE_URL!;

const tableName = process.env.ZEROBUS_TABLE_NAME!;
const clientId = process.env.DATABRICKS_CLIENT_ID!;
const clientSecret = process.env.DATABRICKS_CLIENT_SECRET!;

// Initialize SDK
const sdk = new ZerobusSdk(serverEndpoint, workspaceUrl);

// Configure table properties (no descriptor needed for JSON)
const tableProperties = { tableName };

// Configure stream with JSON record type
const options = {
    recordType: RecordType.Json,  // JSON encoding
    maxInflightRequests: 1000,
    recovery: true
};

// Create stream
const stream = await sdk.createStream(
    tableProperties,
    clientId,
    clientSecret,
    options
);

try {
    // Send all records
    for (let i = 0; i < 100; i++) {
        const record = {
            device_name: `sensor-${i % 10}`,
            temp: 20 + (i % 15),
            humidity: 50 + (i % 40)
        };

        // Queue the record; do not wait for its acknowledgement here
        await stream.ingestRecordOffset(record);
    }

    // Wait for all records to be acknowledged
    await stream.flush();
    console.log('Successfully ingested 100 records!');
} finally {
    await stream.close();
}

}

main().catch((error) => {
  console.error('Fatal error:', error);
  process.exitCode = 1;
});
```

### Option 2: Using Protocol Buffers (Default, Recommended)

Protocol Buffers is the default serialization format and provides efficient binary encoding with schema validation. This is recommended for production use. This section covers the complete setup process.

#### Prerequisites

Before starting, ensure you have:

1. **Protocol Buffer Compiler (`protoc`)** - Required for generating descriptor files
2. **protobufjs** - Required at runtime by your generated Protocol Buffer code
3. **protobufjs-cli** - Required during development to generate JavaScript and type declarations

Install the JavaScript runtime and code-generation tools in your application:

```bash
npm install protobufjs
npm install --save-dev protobufjs-cli
```

#### Step 1: Install Protocol Buffer Compiler

**Linux:**

```bash
# Ubuntu/Debian
sudo apt-get update && sudo apt-get install -y protobuf-compiler

# CentOS/RHEL
sudo yum install -y protobuf-compiler

# Alpine
apk add protobuf
```

**macOS:**

```bash
brew install protobuf
```

**Windows:**

```powershell
# Using Chocolatey
choco install protoc

# Or download from: https://github.com/protocolbuffers/protobuf/releases
```

**Verify Installation:**

```bash
protoc --version
# Should show: libprotoc 3.x.x or higher
```

#### Step 2: Define Your Protocol Buffer Schema

Create `schemas/air_quality.proto` in your application with the following
example schema. Also create an `examples/generated` directory for the generated
JavaScript and type declarations:

```protobuf
syntax = "proto2";

package examples;

// Example message representing air quality sensor data
message AirQuality {
    optional string device_name = 1;
    optional int32 temp = 2;
    optional int64 humidity = 3;
}
```

#### Step 3: Generate TypeScript Code

Generate TypeScript code from your proto schema:

```bash
npx pbjs -t static-module -w commonjs -o examples/generated/air_quality.js schemas/air_quality.proto
npx pbts -o examples/generated/air_quality.d.ts examples/generated/air_quality.js
```

**Output:**
- `examples/generated/air_quality.js` - JavaScript protobuf code
- `examples/generated/air_quality.d.ts` - TypeScript type definitions

#### Step 4: Generate Descriptor File for Databricks

Databricks requires descriptor metadata about your protobuf schema.

**Generate Binary Descriptor:**

```bash
protoc --descriptor_set_out=schemas/air_quality_descriptor.pb \
       --include_imports \
       schemas/air_quality.proto
```

**Important flags:**
- `--descriptor_set_out` - Output path for the binary descriptor
- `--include_imports` - Include all imported proto files (required)

That's it! The SDK will automatically extract the message descriptor from this file.

#### Step 5: Use in Your Code

```typescript
import { ZerobusSdk, RecordType } from '@databricks/zerobus-ingest-sdk';
import * as airQuality from './examples/generated/air_quality';
import { loadDescriptorProto } from '@databricks/zerobus-ingest-sdk/utils/descriptor.js';

async function main(): Promise<void> {
// Configuration
const serverEndpoint = process.env.ZEROBUS_SERVER_ENDPOINT!;
const workspaceUrl = process.env.DATABRICKS_WORKSPACE_URL!;
const tableName = process.env.ZEROBUS_TABLE_NAME!;
const clientId = process.env.DATABRICKS_CLIENT_ID!;
const clientSecret = process.env.DATABRICKS_CLIENT_SECRET!;

// Load and extract the descriptor for your specific message
const descriptorBase64 = loadDescriptorProto({
    descriptorPath: 'schemas/air_quality_descriptor.pb',
    protoFileName: 'air_quality.proto',
    messageName: 'AirQuality'
});

// Initialize SDK
const sdk = new ZerobusSdk(serverEndpoint, workspaceUrl);

// Configure table properties with protobuf descriptor
const tableProperties = {
    tableName,
    descriptorProto: descriptorBase64  // Required for Protocol Buffers
};

// Configure stream with Protocol Buffers record type
const options = {
    recordType: RecordType.Proto,  // Protocol Buffers encoding
    maxInflightRequests: 1000,
    recovery: true
};

// Create stream
const stream = await sdk.createStream(tableProperties, clientId, clientSecret, options);

try {
    const AirQuality = airQuality.examples.AirQuality;

    // Send all records
    for (let i = 0; i < 100; i++) {
        const record = AirQuality.create({
            deviceName: `sensor-${i}`,
            temp: 20 + i,
            humidity: 50 + i
        });

        // Queue the record; do not wait for its acknowledgement here
        await stream.ingestRecordOffset(record);
    }

    // Wait for all records to be acknowledged
    await stream.flush();
    console.log('Successfully ingested 100 records!');
} finally {
    await stream.close();
}

}

main().catch((error) => {
  console.error('Fatal error:', error);
  process.exitCode = 1;
});
```

#### Type Mapping: Delta ↔ Protocol Buffers

When creating your proto schema, use these type mappings:

| Delta Type | Proto2 Type | Notes |
|-----------|-------------|-------|
| STRING, VARCHAR | string | |
| INT, SMALLINT, SHORT | int32 | |
| BIGINT, LONG | int64 | |
| FLOAT | float | |
| DOUBLE | double | |
| BOOLEAN | bool | |
| BINARY | bytes | |
| DATE | int32 | Days since epoch |
| TIMESTAMP | int64 | Microseconds since epoch |
| ARRAY\<type\> | repeated type | Use repeated field |
| MAP\<key, value\> | map\<key, value\> | Use map field |
| STRUCT\<fields\> | message | Define nested message |

**Example: Complex Schema**

```protobuf
syntax = "proto2";

package examples;

message ComplexRecord {
    optional string id = 1;
    optional int64 timestamp = 2;
    repeated string tags = 3;                    // ARRAY<STRING>
    map<string, int32> metrics = 4;              // MAP<STRING, INT>
    optional NestedData nested = 5;              // STRUCT
}

message NestedData {
    optional string field1 = 1;
    optional double field2 = 2;
}
```

#### Using Your Own Schema

1. **Create your proto file:**
   ```bash
   cat > schemas/my_schema.proto << 'EOF'
   syntax = "proto2";

   package my_schema;

   message MyMessage {
       optional string field1 = 1;
       optional int32 field2 = 2;
   }
   EOF
   ```

2. **Generate code and descriptor:**
   ```bash
   npx pbjs -t static-module -w commonjs -o examples/generated/my_schema.js schemas/my_schema.proto
   npx pbts -o examples/generated/my_schema.d.ts examples/generated/my_schema.js
   protoc --descriptor_set_out=schemas/my_schema_descriptor.pb --include_imports schemas/my_schema.proto
   ```

3. **Load descriptor in your code:**
   ```typescript
   import { loadDescriptorProto } from '@databricks/zerobus-ingest-sdk/utils/descriptor.js';
   const descriptorBase64 = loadDescriptorProto({
       descriptorPath: 'schemas/my_schema_descriptor.pb',
       protoFileName: 'my_schema.proto',
       messageName: 'MyMessage'
   });
   ```

#### Troubleshooting Protocol Buffers

**"protoc: command not found"**
- Install `protoc` (see Step 1 above)

**"Cannot find module './generated/air_quality'"**
- Run the `npx pbjs` and `npx pbts` commands from Step 3

**"Descriptor file not found"**
- Generate the descriptor file using the commands in Step 4

**"Invalid descriptor"**
- Ensure you used `--include_imports` flag when generating the descriptor
- Verify the `.pb` file was created: `ls -lh schemas/*.pb`
- Check that `protoFileName` and `messageName` match your proto file
- Make sure you're using `loadDescriptorProto()` from the utils

**Build fails on proto generation**
- Ensure the runtime and CLI are installed: `npm install protobufjs` and
  `npm install --save-dev protobufjs-cli`

#### Quick Reference

After creating `schemas/air_quality.proto` and the `examples/generated`
directory as described above:
```bash
# Install the SDK and protobuf codegen tools
npm install @databricks/zerobus-ingest-sdk protobufjs
npm install --save-dev protobufjs-cli

# Generate protobuf code and descriptor
npx pbjs -t static-module -w commonjs -o examples/generated/air_quality.js schemas/air_quality.proto
npx pbts -o examples/generated/air_quality.d.ts examples/generated/air_quality.js
protoc --descriptor_set_out=schemas/air_quality_descriptor.pb --include_imports schemas/air_quality.proto
```

#### Why Two Steps (TypeScript + Descriptor)?

1. **TypeScript Code Generation** (`npx pbjs` and `npx pbts`):
   - Creates JavaScript/TypeScript code for your application
   - Provides type-safe message creation and encoding
   - Used in your application code

2. **Descriptor File Generation** (`protoc --descriptor_set_out`):
   - Creates metadata about your schema for Databricks
   - Required by Zerobus service for schema validation
   - Uploaded as base64 string when creating a stream

Both are necessary for Protocol Buffers ingestion!

### Option 3: Using Avro (Beta)

Avro ingestion encodes records against a **writer schema** you declare once, on
`TableProperties.avroSchema` (the schema is sent to the server at stream creation and used
to encode records). Object encoding uses the optional [`avsc`](https://www.npmjs.com/package/avsc)
dependency — install it with `npm install avsc`. Pre-encoded Avro bytes (a `Buffer` or
`Uint8Array`) are passed through unchanged and need no dependency; they must be bare Avro
binary datums written with the writer schema — container files, single-object encoding, and
Confluent-framed bytes (e.g. from a schema registry) are not accepted. In a record object,
keys must match schema field names exactly (unknown keys are dropped), and a missing field
takes its schema default if it has one — a field without a default is required.

> **Beta.** The feature is in development. The published (CI-built) release binaries include
> Avro; a from-source build enables it with `npm run build:avro`.

```typescript
import { ZerobusSdk, TableProperties, RecordType } from '@databricks/zerobus-ingest-sdk';

const sdk = new ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL);

// The writer schema lives on TableProperties and selects the Avro record format.
const avroSchema = JSON.stringify({
  type: 'record',
  name: 'Order',
  fields: [
    { name: 'id', type: 'long' },
    { name: 'customer_name', type: 'string' },
  ],
});
const tableProperties: TableProperties = { tableName: 'catalog.schema.orders', avroSchema };

const stream = await sdk.createStream(tableProperties, CLIENT_ID, CLIENT_SECRET);

// Ingest a record object (encoded against the schema), then flush once.
await stream.ingestRecordOffset({ id: 1n, customer_name: 'Alice' }); // queue only — do NOT wait here
await stream.flush();                                                // wait once for all pending acks
await stream.close();
```

`recordType` is optional and defaults to `RecordType.Avro` when `avroSchema` is set; if you
pass it explicitly it must agree with the schema. `avroSchema` is mutually exclusive with
`descriptorProto`.

**Value conventions:** `long` / BIGINT fields take a JavaScript `BigInt` (e.g. `1n`) for the
full 64-bit range; a plain `number` is accepted only when it is a safe integer, and one that
isn't is rejected with an error (not silently truncated) — use a `BigInt`.
`date`, `timestamp-millis` / `-micros`, and `local-timestamp-millis` / `-micros` fields accept
a `Date` (read as UTC); `date` also accepts a `'YYYY-MM-DD'` string and reads a `Date` as its
UTC calendar day. A `Date` or `BigInt` reaches the full range for `timestamp-micros`; a plain
`number` must be a safe integer (below ~2^53 µs, about year 2255) and is rejected past it. A
`Date` carries only millisecond resolution on `timestamp-micros` and `local-timestamp-micros`,
so pass a `BigInt` of microseconds when you need sub-millisecond precision. For `["int","long"]`
a `number` selects `int` and a `BigInt` selects `long`; a same-type union such as
`["float","double"]` takes the wrapped form `{ double: 1.5 }`. See the
[Avro examples](examples/avro/README.md) for the full set of conventions.

### Option 4: Using Arrow Flight

`createArrowStream` accepts a table name and exactly one of these schema inputs:

- `schemaFields`: an array of fields using `ArrowDataType` values for scalar types.
  An unknown `dataType` is rejected.
- `arrowSchema`: an `apache-arrow` `Schema`, including nested types. Install the optional
  peer with `npm install apache-arrow` to use this input.
- `schemaIpc`: a `Buffer` containing a schema-only Arrow IPC stream. No Arrow peer
  is needed to pass already-serialized IPC bytes.

For TypeScript annotations, use `ArrowTableProperties` with `schemaFields`, or
`ArrowSchemaTableProperties` with exactly one of `arrowSchema` and `schemaIpc`.

Use the same schema to construct every batch, and pass its IPC stream bytes to
`ingestBatch`. The SDK requires the batch and stream schemas to be equal, including
names, nullability, and metadata. The wrapper does not change the schema. See the
[runnable nested example](examples/arrow/nested.ts) for struct, list, and map batches.

The [type mappings](../README.md#type-mappings) table lists the canonical Arrow type for
each Delta type. For compatibility with the target table:

- Field order and nullability must match at every level. Apache Arrow JS `Field`
  defaults to non-nullable, so pass `true` explicitly where the table is nullable.
- A missing nullable top-level column is filled with nulls; missing nested fields are
  rejected. Each list's child field must be named `item`.
- Maps must have `keysSorted: false` and a non-nullable entries struct with a
  non-nullable key and the table's value nullability. Map entry and key/value field
  names can differ from the `entries`, `keys` and `values` names in that table.
- The server also accepts `Utf8` for `LargeUtf8` and `Binary` for `LargeBinary` fields,
  including VARIANT children, and converts them. Extra field
  metadata is rejected except `ARROW:extension:name` and `ARROW:extension:metadata`,
  such as the `arrow.parquet.variant` extension marker.

A Delta `VARIANT` has the Arrow shape `Struct<metadata: Binary, value: Binary>` in that
order, with non-nullable children. The enclosing field can be nullable when the table
allows it. `buildVariantColumn` encodes an array of JSON texts into that column in one
native call, and `variantStructType` returns the exact `Struct` type for the schema field:

```typescript
import * as arrow from 'apache-arrow';
import { buildVariantColumn, variantStructType } from '@databricks/zerobus-ingest-sdk';

const device = arrow.vectorFromArray(['s1', 's2', 's3'], new arrow.Utf8());
const schema = new arrow.Schema([
  new arrow.Field('device', new arrow.Utf8(), true),
  // Cast to your apache-arrow types; the SDK's declarations cannot name them for you.
  new arrow.Field('event', variantStructType(arrow) as unknown as arrow.Struct, true),
]);

// Pass your apache-arrow module so the column combines with your own makeData/RecordBatch.
const event = buildVariantColumn(['{"order":{"id":42,"total":4.5}}', null, 'null'], arrow);
const data = arrow.makeData({
  type: new arrow.Struct(schema.fields),
  length: 3,
  children: [device.data[0], event.data[0] as unknown as arrow.Data],
});
```

Each entry is JSON text (as produced by `JSON.stringify`) or null/undefined for a SQL
NULL; a variant null is the JSON text `null` (the JS string `'null'`). Invalid JSON throws an error naming the
row index. Numbers follow parquet-variant: integers take the narrowest of i8/i16/i32/i64
that fits, any fraction or exponent becomes a double — never a decimal, unlike Databricks
SQL `parse_json` — integers outside the signed 64-bit range become doubles, and duplicate
JSON object keys are last-wins.

The call runs synchronously on the JS thread: roughly 2.4 µs per row for small objects
and 49 µs per row for 2.5 KB objects. Both helpers require your apache-arrow module as
`arrowModule`: the column must come from the same module copy as the `makeData` and
`RecordBatch` it goes into. A column from a different copy (an ESM import is separate from
a CommonJS `require`) produces a malformed batch IPC, which the server reports as arrow-rs
"refers to node not found in schema".

These helpers are built with the `variant` Cargo feature. Published binaries and
`npm run build:all` include it; enable it in a source build with `npm run build:variant`.
See the [variant example](examples/arrow/variant.ts).

## Usage Examples

The source repository contains complete, runnable examples in `examples/`.
Clone and build the repository using the [local development](#local-development-from-source)
instructions, then see [examples/README.md](examples/README.md) for details.

### Running Examples

Run these commands from the cloned repository's `typescript` directory:

```bash
# Set environment variables
export ZEROBUS_SERVER_ENDPOINT="<your-zerobus-server-endpoint>"
export DATABRICKS_WORKSPACE_URL="<your-databricks-workspace-url>"
export DATABRICKS_CLIENT_ID="your-client-id"
export DATABRICKS_CLIENT_SECRET="your-client-secret"
export ZEROBUS_TABLE_NAME="main.default.air_quality"

# Run JSON examples
npm run example:json:single
npm run example:json:batch
npm run example:json:unary

# Personal access token example (Private Preview); reads DATABRICKS_TOKEN instead of the client ID and secret
export DATABRICKS_TOKEN="your-personal-access-token"
npm run example:json:pat

# For Protocol Buffers, generate TypeScript code and descriptor
npm run build:proto
protoc --descriptor_set_out=schemas/air_quality_descriptor.pb --include_imports schemas/air_quality.proto

# Run Protocol Buffers examples
npm run example:proto:single
npm run example:proto:batch
```

### Batch Ingestion

For higher throughput, use batch ingestion to send multiple records with a single acknowledgment:

#### Protocol Buffers

```typescript
const records = Array.from({ length: 1000 }, (_, i) =>
  AirQuality.create({ deviceName: `sensor-${i}`, temp: 20 + i, humidity: 50 + i })
);

// Protobuf Type 1: Message objects (high-level) - SDK auto-serializes
const offsetId = await stream.ingestRecordsOffset(records);

// Protobuf Type 2: Buffers (low-level) - pre-serialized bytes
// const buffers = records.map(r => Buffer.from(AirQuality.encode(r).finish()));
// const offsetId = await stream.ingestRecordsOffset(buffers);

if (offsetId !== null) {
  await stream.waitForOffset(offsetId);
  console.log(`Batch acknowledged at offset ${offsetId}`);
}
```

#### JSON

```typescript
const records = Array.from({ length: 1000 }, (_, i) => ({
  device_name: `sensor-${i}`,
  temp: 20 + i,
  humidity: 50 + i
}));

// JSON Type 1: objects (high-level) - SDK auto-stringifies
const offsetId = await stream.ingestRecordsOffset(records);

// JSON Type 2: strings (low-level) - pre-serialized JSON
// const jsonRecords = records.map(r => JSON.stringify(r));
// const offsetId = await stream.ingestRecordsOffset(jsonRecords);

if (offsetId !== null) {
  await stream.waitForOffset(offsetId);
}
```

**Type Widening Support:**
- JSON mode: Accept `object[]` (auto-stringify) or `string[]` (pre-stringified)
- Proto mode: Accept protobuf messages with `.encode()` method (auto-serialize) or `Buffer[]` (pre-serialized)
- Mixed types are supported in the same batch

**Best Practices**:
- Batch size: 100-1,000 records for optimal throughput/latency balance
- Empty batches return `null` (no error, no offset)
- Use `recreateStream()` for recovery - it automatically handles unacknowledged batches

**Examples:**
See `examples/json/batch.ts` and `examples/proto/batch.ts` for batch ingestion examples.

### Unary Ingestion

For sparse traffic, use a unary client to send each batch in one request and resolve
once the batch is durable, without opening a stream. Use a stream for continuous or
high-volume ingestion: a unary call waits for the server, so a loop of unary calls sends
one batch per round trip. Don't send one record per call when you have more; collect the
records you have and send them in one `ingestRecords()` call.

```typescript
import { UnaryClientAuth } from '@databricks/zerobus-ingest-sdk';

const auth: UnaryClientAuth = {
  oauth: { clientId, clientSecret }
};
// Create the client once per table and reuse it. Nothing is sent until the
// first call; there is no flush() and no close().
const client = await sdk.createUnaryClient(tableName, auth);

// One call for the whole batch; it resolves once all records are durable.
await client.ingestRecords([
  { device_name: 'sensor-001', temp: 22, humidity: 65 },
  { device_name: 'sensor-002', temp: 23, humidity: 67 }
]);
```

**Semantics:**
- One request per batch; it resolves when the batch is durable
- All-or-nothing: one invalid record rejects the whole batch
- An empty batch resolves at once without sending anything
- Each record must be one JSON object: a plain object (auto-stringified) or a JSON object
  string; an array or a scalar such as `'42'` rejects the batch, and Buffers and protobuf
  messages are rejected
- Every failure is a rejection, a bad record included; the methods never throw at the
  call site
- With retries on (the default), a retried batch can be written more than once if an
  earlier attempt reached the server (at-least-once); set `recovery: false` to never
  write a batch twice
- All unary clients of one SDK share one connection, which opens on the first call. It
  is separate from streams; `connectionPerStream` does not change it
- No offsets and no client-side buffering; each call is independent
- With the default options, one call can take up to about 316 s before it rejects: 5
  attempts of up to 60 s each, plus 4 waits of up to 4 s each. A server retry hint makes
  the waits longer. Set an outer timeout above that, or lower the options

See `examples/json/unary.ts` for a complete example.

## Authentication

By default, the SDK uses OAuth 2.0 Client Credentials for authentication:

```typescript
import { ZerobusSdk } from '@databricks/zerobus-ingest-sdk';

const sdk = new ZerobusSdk(serverEndpoint, workspaceUrl);

// Create stream with OAuth authentication
const stream = await sdk.createStream(
    tableProperties,
    clientId,
    clientSecret,
    options
);
```

The SDK automatically fetches access tokens and includes these headers:
- `"authorization": "Bearer <oauth_token>"` - Obtained via OAuth 2.0 Client Credentials flow
- `"x-databricks-zerobus-table-name": "<table_name>"` - The fully qualified table name

### Personal access token (Private Preview)

> **Private Preview.** PAT authentication for Zerobus requires server-side
> enablement and the `pat-auth` Cargo feature. Published npm binaries and
> `npm run build:all` include it. A source build can enable it with
> `npm run build -- --features pat-auth`; the default `npm run build` leaves it off
> and both PAT entry points report that the feature is required.

Use `createStreamWithPersonalAccessToken()` to authenticate with a Databricks personal
access token (PAT). Create the PAT with the `zerobus` API scope in the workspace that the
Zerobus endpoint belongs to. The SDK sends it as a bearer token when it creates or recovers
a stream. It does not exchange, cache, or refresh the token. Once the token expires or is
revoked, the SDK does not retry the authentication failure: stream creation rejects, or the
stream fails during recovery.

The method takes the same table properties and options as `createStream()`, so it works
with JSON, Protocol Buffers, and Avro streams, and `recreateStream()` reuses the token.
Arrow Flight streams (`createArrowStream()`) do not support it yet. `ZerobusSdk` still
needs the workspace URL, but PAT authentication does not use it.

```typescript
const stream = await sdk.createStreamWithPersonalAccessToken(
    tableProperties,
    process.env.DATABRICKS_TOKEN!,
    options
);
for (const record of records) {
    await stream.ingestRecordOffset(record); // queue only; do not wait per record
}
await stream.flush(); // wait once for all pending acknowledgments
await stream.close();
```

An empty or whitespace-only token is rejected before the SDK connects, and the SDK does
not trim the token. The token stays in the native layer, never passing through a
JavaScript callback, and the SDK leaves it out of its error messages.

See [`examples/json/pat.ts`](examples/json/pat.ts) for a complete example.

A unary client takes a PAT too: pass `{ personalAccessToken }` as the `auth` of
`createUnaryClient()`. An empty or whitespace-only token is rejected at create. See
[UnaryClientAuth](#unaryclientauth).

#### Rotating a personal access token

The SDK cannot refresh a PAT, and `recreateStream()` reuses the original token. After an
authentication failure, replay a terminally failed JSON stream with a new PAT. Here `failed`
is the failed stream, `tableProperties` and `options` are the values used to create it
(including `recordType: RecordType.Json`), and `newToken` is the replacement PAT. Read the
batches before calling `failed.close()`, which releases the native handle either way and
can reject with the failure that was just handled.

```typescript
const batches = await failed.getUnackedBatches();
const next = await sdk.createStreamWithPersonalAccessToken(tableProperties, newToken, options);
for (const batch of batches) {
    await next.ingestRecordsOffset(batch.map((record) => record.toString('utf8')));
}
await next.flush();
try {
    await failed.close();
} catch (closeError) {
    console.error('Failed stream released:', closeError);
}
```

JSON records are returned as UTF-8 Buffers and must be converted back to strings before
replay. For protobuf and Avro streams, pass each batch of Buffers directly to
`ingestRecordsOffset()` instead. Keep `next` open for further ingestion and close it when
done. Unacknowledged records may already have reached the server, so replay can duplicate
them.

### Custom Authentication

For other authentication methods, supply custom headers:

```typescript
const stream = await sdk.createStream(
  tableProperties,
  '', // client_id (ignored when headers_provider is provided)
  '', // client_secret (ignored when headers_provider is provided)
  options,
  {
    getHeadersCallback: async () => [
      ["authorization", `Bearer ${await loadToken()}`],
      ["x-databricks-zerobus-table-name", tableName]
    ]
  }
);
```

The callback runs once, when the stream is created, and may be async. If it throws or rejects, `createStream()` rejects with `Headers callback failed: <message>`, and the error's `cause` is the thrown value. If it returns anything other than an array of string arrays, `createStream()` rejects too. In each pair, elements after the first two are ignored, and a pair with fewer than two elements is skipped.

`createStream()` waits for the callback with no time limit. A callback that fetches a token over the network needs its own timeout, for example `fetch(url, { signal: AbortSignal.timeout(10_000) })`. See [`examples/json/headers_callback.ts`](examples/json/headers_callback.ts).

**Required headers:**
- `authorization` - Bearer token or other auth header
- `x-databricks-zerobus-table-name` - The fully qualified table name

**Note:** The SDK always sends its own `user-agent` value; a `user-agent` returned by the callback is sent before it in the same header. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `user-agent`. If it holds a `producer/` token, the server uses that token, not the one set with `producerId`.

### OAuth Tokens for Other Clients

`getToken()` mints the same table-scoped OAuth token the SDK uses for its streams and resolves to an `OAuthToken` with `accessToken` and `expiresAt` (a `Date`, or `undefined` if the server reported no lifetime). Use it to authenticate clients of Zerobus' other [API protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols), such as REST, OpenTelemetry, MQTT, or Kafka. It doesn't cache: every call mints a new token, so call it from the client's refresh hook.

For example, a [KafkaJS](https://kafka.js.org/) producer writing to Zerobus' [Kafka-compatible endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-kafka) can authenticate with SASL/OAUTHBEARER. KafkaJS asks for a token on every broker connection, so the provider reuses one until a minute before it expires:

```typescript
import { Kafka } from 'kafkajs';
import { getToken, OAuthToken } from '@databricks/zerobus-ingest-sdk';

let token: OAuthToken | undefined;

async function zerobusToken(): Promise<string> {
  if (!token?.expiresAt || token.expiresAt.getTime() - Date.now() < 60_000) {
    token = await getToken(workspaceUrl, tableName, clientId, clientSecret, workspaceId);
  }
  return token.accessToken;
}

const kafka = new Kafka({
  brokers: [bootstrapServer],
  ssl: true,
  sasl: {
    mechanism: 'oauthbearer',
    oauthBearerProvider: async () => ({ value: await zerobusToken() }),
  },
});
```

See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id) for the workspace URL and workspace ID, and the Zerobus Kafka documentation linked above for the rest of the producer setup.

## Configuration

### Application Name

Pass `applicationName` to the `ZerobusSdk` constructor to name your client and its version,
conventionally `"<product>/<version>"`. The SDK appends it to the `user-agent` of its Zerobus gRPC
requests, so the server can attribute the traffic to your application. The gRPC library adds its
own suffix after the SDK value:

```typescript
const sdk = new ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL, {
    applicationName: 'my-app/1.0',
});
// user-agent: zerobus-sdk-ts/<version> my-app/1.0 <gRPC library suffix>
```

With a `producerId`, the header is `zerobus-sdk-ts/<version> producer/<id> my-app/1.0`. See
[ZerobusSdk](#zerobussdk) for both options.

### Stream Configuration Options

| Option | Default | Description |
|--------|---------|-------------|
| `recordType` | `RecordType.Proto` | Optional serialization format (`Json` / `Proto` / `Avro`); the schema on `TableProperties` selects it |
| `maxInflightRequests` | 1,000,000 | Maximum number of unacknowledged requests. Use an integer from 1 through 4,294,967,295. Zero fails stream creation with a non-retryable error. On 32-bit targets, a value above 268,435,455 fails stream creation with a non-retryable error. On any target, so does a value whose memory cannot be reserved. On Linux, the OS can still kill the process later if it overcommits memory |
| `maxInflightBatches` | 1,000 | Maximum number of unacknowledged Arrow Flight batches. Use an integer from 1 through 4,294,967,295. On 32-bit targets, the maximum is 536,870,911 |
| `recovery` | true | Enable reconnects after a stream is lost. When false and `createRetries` is unset, the first open also makes only one attempt |
| `recoveryTimeoutMs` | 15,000 | Timeout for recovery operations (ms) |
| `recoveryBackoffMs` | 2,000 | Base delay between retry attempts (ms); plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s |
| `recoveryRetries` | 4 | Maximum number of recovery retries after a stream is lost; also caps first-open retries while `createRetries` is unset and `recovery` is on |
| `createRetries` | undefined | Maximum retries of a stream's first open, even when `recovery` is off. For both gRPC and Arrow, it must be an integer from 0 to 4294967295 inclusive; otherwise the create call rejects with an invalid-argument error. `recreateStream` and `recreateArrowStream` open new streams using the original stream's options. Reconnects still follow `recovery` and `recoveryRetries`. With `0`, a retryable first-open error fails immediately, and an auth rejection fails without the one-time credential refresh |
| `flushTimeoutMs` | 300,000 | Timeout for flush operations (ms) |
| `serverLackOfAckTimeoutMs` | 60,000 | Server acknowledgment timeout (ms). Minimum 1: 0 fails stream creation with a non-retryable error |
| `streamPausedMaxWaitTimeMs` | undefined | Max wait time during graceful stream close (ms) |

### Unary Client Options

Options for a client created with [`createUnaryClient()`](#zerobussdk):

| Option | Default | Description |
|--------|---------|-------------|
| `recovery` | true | Retry a failed call automatically; with retries off, a batch is never written twice |
| `recoveryRetries` | 4 | Maximum number of retries per call (integer, 0–4,294,967,295) |
| `recoveryBackoffMs` | 2,000 | Base backoff between retries (ms; integer ≥ 0); each wait is between the floor and 2x the floor (random jitter); the floor is the larger of this value and the server's hint; a server `RetryInfo` delay after a `ResourceExhausted` rejection is not capped, and only a token endpoint's `Retry-After` after a 408 or 429 is capped at 60 s |
| `serverLackOfAckTimeoutMs` | 60,000 | Timeout for each attempt, from getting the headers until the server confirms the batch (ms; integer ≥ 1) |
| `maxIngestPayloadBytes` | 10,420,224 | Maximum request body size per call in bytes (integer ≥ 1); covers the whole JSON array; a larger batch fails before anything is sent; the server accepts at most 10 MiB per request, so a higher value does not allow larger batches |

### Example Configuration

```typescript
import { StreamConfigurationOptions, RecordType } from '@databricks/zerobus-ingest-sdk';

const options: StreamConfigurationOptions = {
    recordType: RecordType.Json,  // JSON encoding
    maxInflightRequests: 10000,
    recovery: true,
    recoveryTimeoutMs: 20000,
    recoveryBackoffMs: 2000,
    recoveryRetries: 4
};

const stream = await sdk.createStream(
    tableProperties,
    clientId,
    clientSecret,
    options
);
```

## Descriptor Utilities

The SDK provides a helper function to extract Protocol Buffer descriptors from FileDescriptorSets.
Use the `.js` subpath shown below for compatibility with CommonJS and native
Node.js ESM imports.

### loadDescriptorProto()

Extracts a specific message descriptor from a FileDescriptorSet:

```typescript
import { loadDescriptorProto } from '@databricks/zerobus-ingest-sdk/utils/descriptor.js';

const descriptorBase64 = loadDescriptorProto({
    descriptorPath: 'schemas/my_schema_descriptor.pb',
    protoFileName: 'my_schema.proto',  // Name of your .proto file
    messageName: 'MyMessage'            // The specific message to use
});
```

**Parameters:**
- `descriptorPath`: Path to the `.pb` file generated by `protoc --descriptor_set_out`
- `protoFileName`: Name of the proto file (e.g., `"air_quality.proto"`)
- `messageName`: Name of the message type to extract (e.g., `"AirQuality"`)

**Why use this utility?**
- Extracts the specific message descriptor you need
- No manual base64 conversion required
- Clear error messages if the file or message isn't found
- Flexible for complex schemas with multiple messages or imports

**Example with multiple messages:**
```typescript
// Your proto file has: Order, OrderItem, Customer
// You want to ingest Orders:
const descriptorBase64 = loadDescriptorProto({
    descriptorPath: 'schemas/orders_descriptor.pb',
    protoFileName: 'orders.proto',
    messageName: 'Order'  // Explicitly choose Order
});
```

## Error Handling

The SDK includes automatic recovery for transient failures (enabled by default with `recovery: true`). `getUnackedBatches()` and `recreateStream()` succeed only after a terminal native-stream failure, which already closes the stream. An enqueue failure leaves the wrapper active, so those calls reject; rethrow the original error. Do not call `stream.close()` before `recreateStream()`, because close releases the native handle.

Thrown errors now carry retryability. A rejected SDK call is a `ZerobusSdkError` (an `Error` with an optional `isRetryable`): `true` for a transient failure, `false` for a terminal one (an authentication or invalid-argument error), and `undefined` for an error the binding raises before the call reaches the core (an argument or payload-shape check). Read it to decide whether recovery is worthwhile: `recreateStream()` can help a transient failure, but a terminal one (`isRetryable: false`) needs a fix, not a retry. A stream that has failed rejects later ingests with that failure's own `isRetryable`, so don't repeat the call on it: recover a transient failure with `recreateStream()`, and fix the cause of a terminal one (`isRetryable: false`) first.

```typescript
let replacement;
try {
    const offset = await stream.ingestRecordOffset(record);
    await stream.flush();
    console.log(`Success: offset ${offset}`);
} catch (error) {
    console.error('Ingestion failed:', error);
    try {
        const unackedBatches = await stream.getUnackedBatches();
        console.log(`Batches to recover: ${unackedBatches.length}`);
        replacement = await sdk.recreateStream(stream);
        await replacement.flush();
    } catch (recoveryError) {
        console.error('Stream was not terminal or recovery failed:', recoveryError);
        throw new AggregateError(
            [error, recoveryError],
            'ingestion and recovery both failed',
        );
    } finally {
        if (replacement) {
            await replacement.close();
        }
    }
} finally {
    try {
        await stream.close();
    } catch (closeError) {
        console.error('Failed stream released:', closeError);
    }
}
```

For a complete, unit-tested recover-and-replay helper that reads `isRetryable`, recovers a
failed stream on a fresh one, and re-sends the records the loop never reached, see
[`examples/json/recovery.ts`](examples/json/recovery.ts).

**Best Practices:**
- **Rely on automatic recovery** (default): The SDK will automatically retry transient failures
- **Use `recreateStream()` for permanent failures**: Automatically recovers all unacknowledged batches
  - In PAT mode, an authentication failure is not recoverable with `recreateStream()`; see [Rotating a personal access token](#rotating-a-personal-access-token)
- **Use `getUnackedRecords()` for inspection only**: Primarily for debugging or understanding failed records
- Always close streams in a `finally` block to ensure proper cleanup
- **Unary clients**: a failed call rejects with a `ZerobusSdkError`, with `isRetryable` as described above. With `recovery` on, a retryable failure has already been retried by then. A later retry of a batch that failed after it was sent (`isRetryable: true`, for example a timeout) can write it twice; a terminal failure (`isRetryable: false`) needs a fix, not a retry

## API Reference

### ZerobusSdk

Main entry point for the SDK.

**Constructor:**

```typescript
new ZerobusSdk(zerobusEndpoint: string, unityCatalogUrl: string, options?: ZerobusSdkOptions)
```

**Parameters:**
- `zerobusEndpoint` (string) - The Zerobus gRPC endpoint. See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id).
- `unityCatalogUrl` (string) - Your Databricks workspace URL, used for Unity Catalog and OAuth
- `options` (ZerobusSdkOptions, optional) - Additional SDK configuration:
  - `applicationName` (string, optional) - Application identifier appended to the HTTP `user-agent` header, conventionally `"<product>/<version>"` (e.g. `"my-app/1.0"`). The SDK value in the header becomes `zerobus-sdk-ts/<version>[ producer/<id>][ <applicationName>]`.
  - `producerId` (string, optional) - Name of the application or component that writes the data. Unlike `applicationName`, which names the client software and its version (for example `my-app/1.0`), the producer id is a stable name for the writer, with no version. The SDK sends it as a `producer/<id>` token in the `user-agent` header, after the SDK prefix and before the application name: `zerobus-sdk-ts/<version>[ producer/<id>][ <applicationName>]`. A blank value means no producer id. After trimming, it must be at most 128 bytes of ASCII letters, digits and ``!#$%&'*+-.^_`|~/``; otherwise the constructor throws. It also throws if a producer id is set and the application name is not ASCII. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `user-agent`. If it holds a `producer/` token, the server uses that token, not the one set with `producerId`. A `user-agent` value returned by a headers provider is sent before the SDK value in the same header.
  - `connectionPerStream` (boolean, optional) - Gives each JSON/protobuf stream
    a dedicated gRPC connection. Defaults to `true`; set `false` to share one
    HTTP/2 connection. Arrow Flight streams are unaffected.

HTTP/2 multiplexes logical streams over one TCP connection. On high-throughput
workloads over the public internet, packet loss and TCP retransmissions can
cause head-of-line blocking across every stream on that connection, reducing
aggregate throughput. Dedicated connections isolate that loss. For many
smaller, low-throughput streams, set `connectionPerStream: false`; shared
multiplexing is recommended there to reduce connection overhead.

**Methods:**

```typescript
async createStream(
    tableProperties: TableProperties,
    clientId: string,
    clientSecret: string,
    options?: StreamConfigurationOptions
): Promise<ZerobusStream>
```

Creates a new ingestion stream using OAuth 2.0 Client Credentials authentication.

Automatically includes these headers:
- `"authorization": "Bearer <oauth_token>"` (fetched via OAuth 2.0 Client Credentials flow)
- `"x-databricks-zerobus-table-name": "<table_name>"`

Returns a `ZerobusStream` instance.

---

```typescript
async createStreamWithPersonalAccessToken(
    tableProperties: TableProperties,
    token: string,
    options?: StreamConfigurationOptions
): Promise<ZerobusStream>
```

*(Private Preview; requires server-side enablement.)* Creates a new ingestion stream
authenticated with a Databricks personal access token created with the `zerobus` API scope.
`tableProperties` and `options` work as for `createStream()`. The SDK sends the token as a
bearer token and never refreshes it, so once it expires or is revoked, the SDK does not
retry the authentication failure: stream creation rejects, or the stream fails during
recovery. An empty or whitespace-only token is rejected before connecting. Not available for Arrow Flight streams. See
[Personal access token](#personal-access-token-private-preview).

Automatically includes these headers:
- `"authorization": "Bearer <token>"`
- `"x-databricks-zerobus-table-name": "<table_name>"`

Returns a `ZerobusStream` instance.

---

```typescript
async recreateStream(stream: ZerobusStream): Promise<ZerobusStream>
```

Recreates a stream with the same configuration and automatically re-ingests all unacknowledged batches.

This method is the **recommended approach** for recovering from stream failures. It:
1. Retrieves all unacknowledged batches from the failed stream
2. Creates a new stream with identical configuration (same table, auth, options)
3. Re-ingests all unacknowledged batches in their original order
4. Returns the new stream ready for continued ingestion

**Parameters:**
- `stream` - The terminally failed stream to recreate. Do not call `stream.close()`
  first because the TypeScript wrapper releases its native handle on close.

**Returns:** Promise resolving to a new `ZerobusStream` with all unacknowledged batches re-ingested

Each stream can be recreated once, so its records are not replayed twice. A second
recreate of the same stream rejects with `isRetryable: false`; recreate the returned
stream instead. A recreate that starts while another runs waits for it, then rejects
the same way if the first one succeeded. A recreate whose new stream fails to open or
to take the replay can be retried; a failed replay may already have re-sent records, so
a retry can write them twice.

**Example:**
```typescript
try {
  await stream.ingestRecordsOffset(batch);
  await stream.flush();
} catch (error) {
  // recreateStream() rejects unless the native stream already failed closed.
  const newStream = await sdk.recreateStream(stream);
  try {
    await newStream.flush();
  } finally {
    await newStream.close();
  }
}
```

**Note:** This method preserves batch structure and re-ingests batches atomically. For
debugging, inspect `getUnackedBatches()` after a terminal failure and before closing the wrapper.

---

```typescript
async createUnaryClient(
    tableName: string,
    auth: UnaryClientAuth,
    options?: UnaryClientOptions
): Promise<UnaryClient>
```

Creates a client that ingests JSON records into one table with one unary request per
batch, without opening a stream. Use it for sparse traffic, such as a few batches per
minute; use `createStream()` for continuous ingestion. Each call resolves once the
server confirms the batch is durable. See [Unary Ingestion](#unary-ingestion).

**Parameters:**
- `tableName` (string) - Full table name in Unity Catalog (e.g., `"catalog.schema.table"`)
- `auth` (UnaryClientAuth) - Authentication; set exactly one of `oauth`, `headersProvider`,
  or `personalAccessToken`. See [UnaryClientAuth](#unaryclientauth).
- `options` (UnaryClientOptions, optional) - Retries, timeouts, and the payload limit; see
  [Unary Client Options](#unary-client-options)

**Returns:** Promise resolving to a `UnaryClient` ready for ingestion. The connection opens
on the first call, so creating the client sends nothing; wrong credentials reject the first
call.

**Rejects at once** for an empty table name, an auth object that does not set exactly one
variant, an empty or non-string `clientId`, `clientSecret` or token, an option out of range
(the message names the option), or a headers callback that throws or does not return
`[name, value]` string pairs that include `authorization` and
`x-databricks-zerobus-table-name`.

---

### ZerobusStream

Represents an active ingestion stream.

**Methods:**

```typescript
async ingestRecordOffset(payload: Buffer | string | object): Promise<bigint>
```

**(Recommended)** Ingests a single record. The Promise resolves immediately after the record is queued (before server acknowledgment); the round-trip happens in the background. The idiomatic flow is to ingest in a loop and then `flush()` once to confirm everything queued so far. The returned offset, together with `waitForOffset()`, lets you confirm a specific record when needed — prefer that for bulk over waiting after each record, since per-record waiting limits throughput to one round-trip per record.

```typescript
// Idiomatic flow: ingest in a loop, then flush once
let lastOffset: bigint | null = null;
for (const record of records) {
  lastOffset = await stream.ingestRecordOffset(record);  // Resolves immediately
}
await stream.flush();  // Resolves once everything queued so far is acknowledged
// (Or, to confirm a specific record: if (lastOffset !== null) await stream.waitForOffset(lastOffset))
```

---

```typescript
async ingestRecordsOffset(payloads: Array<Buffer | string | object>): Promise<bigint | null>
```

**(Recommended)** Ingests multiple records as a batch. The Promise resolves immediately after the batch is queued (before server acknowledgment); the round-trip happens in the background. Returns `null` for empty batches. As with `ingestRecordOffset()`, the idiomatic flow is to ingest in a loop and `flush()` once to confirm; reach for `waitForOffset()` when a specific batch must be confirmed before continuing.

---

```typescript
async waitForOffset(offsetId: bigint): Promise<void>
```

Waits for the server to acknowledge all records up to and including the specified offset ID. Acks are ordered, so waiting on the **last** offset confirms every prior record too. Use this when a specific record must be confirmed before continuing; for confirming a bulk run, `flush()` is usually simpler. Avoid calling it after every record in a tight loop, since that limits throughput to one record per round-trip.

---

```typescript
async ingestRecord(payload: Buffer | string | object): Promise<bigint>
```

**@deprecated** Use `ingestRecordOffset()` instead.

Ingests a single record. Unlike `ingestRecordOffset()`, the Promise only resolves **after the server acknowledges** the record. This is slower for high-throughput scenarios.

**Parameters:**
- `payload` - Record data. The SDK supports 4 input types for flexibility:
  - **JSON Mode** (`RecordType.Json`):
    - **Type 1 - object** (high-level): Plain JavaScript object - SDK auto-stringifies with `JSON.stringify()`
    - **Type 2 - string** (low-level): Pre-serialized JSON string
  - **Protocol Buffers Mode** (`RecordType.Proto`):
    - **Type 3 - Message** (high-level): Protobuf message object - SDK calls `.encode().finish()` automatically
    - **Type 4 - Buffer** (low-level): Pre-serialized protobuf bytes

**All 4 Type Examples:**
```typescript
// JSON Type 1: object (high-level) - SDK auto-stringifies
await stream.ingestRecord({ device: 'sensor-1', temp: 25 });

// JSON Type 2: string (low-level) - pre-serialized
await stream.ingestRecord(JSON.stringify({ device: 'sensor-1', temp: 25 }));

// Protobuf Type 3: Message object (high-level) - SDK auto-serializes
const message = MyMessage.create({ device: 'sensor-1', temp: 25 });
await stream.ingestRecord(message);

// Protobuf Type 4: Buffer (low-level) - pre-serialized bytes
const buffer = Buffer.from(MyMessage.encode(message).finish());
await stream.ingestRecord(buffer);
```

**Note:** The SDK automatically detects protobufjs message objects by checking if the constructor has a static `.encode()` method. This works seamlessly with messages created via `MyMessage.create()` or `new MyMessage()`.

**Returns:** Promise resolving to the offset ID when the server acknowledges the record

---

```typescript
async ingestRecords(payloads: Array<Buffer | string | object>): Promise<bigint | null>
```

**@deprecated** Use `ingestRecordsOffset()` instead.

Ingests multiple records as a batch. Unlike `ingestRecordsOffset()`, the Promise only resolves **after the server acknowledges** the batch. This is slower for high-throughput scenarios.

**Parameters:**
- `payloads` - Array of record data. Supports the same 4 types as `ingestRecord()`:
  - **JSON Mode**: Array of **objects** (Type 1) or **strings** (Type 2)
  - **Proto Mode**: Array of **Message objects** (Type 3) or **Buffers** (Type 4)
  - Mixed types within the same array are supported

**All 4 Type Examples:**
```typescript
// JSON Type 1: objects (high-level) - SDK auto-stringifies
await stream.ingestRecords([
  { device: 'sensor-1', temp: 25 },
  { device: 'sensor-2', temp: 26 }
]);

// JSON Type 2: strings (low-level) - pre-serialized
await stream.ingestRecords([
  JSON.stringify({ device: 'sensor-1', temp: 25 }),
  JSON.stringify({ device: 'sensor-2', temp: 26 })
]);

// Protobuf Type 3: Message objects (high-level) - SDK auto-serializes
await stream.ingestRecords([
  MyMessage.create({ device: 'sensor-1', temp: 25 }),
  MyMessage.create({ device: 'sensor-2', temp: 26 })
]);

// Protobuf Type 4: Buffers (low-level) - pre-serialized bytes
const buffers = [
  Buffer.from(MyMessage.encode(msg1).finish()),
  Buffer.from(MyMessage.encode(msg2).finish())
];
await stream.ingestRecords(buffers);
```

**Returns:** Promise resolving to:
- `bigint` - Offset ID when the server acknowledges the entire batch
- `null` - If the batch was empty (no records sent)

**Best Practices:**
- Batch size: 100-1,000 records for optimal throughput/latency balance
- Empty batches are allowed and return `null`

---

```typescript
async flush(): Promise<void>
```

Flushes all pending records and waits for acknowledgments. This is the recommended way to confirm a batch of `ingestRecordOffset()` / `ingestRecordsOffset()` calls: ingest in a loop without waiting, then `flush()` once at the end instead of calling `waitForOffset()` after every record.

```typescript
async close(): Promise<void>
```

Closes the stream gracefully, flushing all pending data. **Always call this in a finally block!**

```typescript
async getUnackedRecords(): Promise<Buffer[]>
```

Returns unacknowledged record payloads as a flat array for inspection purposes.

**Important:** This can only be called after a terminal stream failure. Do not call
`stream.close()` first: the TypeScript wrapper releases the underlying stream handle on close.

**Returns:** Array of Buffers containing the raw record payloads. JSON Buffers contain UTF-8
strings; convert them back to strings for replay. Protobuf and Avro Buffers can be replayed
directly.

**Use case:** For inspecting unacknowledged individual records when using `ingestRecord()`. For recovery, use `recreateStream()` or automatic recovery (default); for PAT rotation, see [Rotating a personal access token](#rotating-a-personal-access-token).

---

```typescript
async getUnackedBatches(): Promise<Buffer[][]>
```

Returns unacknowledged records grouped by their original batches for inspection purposes.

**Important:** This can only be called after a terminal stream failure. Do not call
`stream.close()` first: the TypeScript wrapper releases the underlying stream handle on close.

**Returns:** Array of arrays, where each inner array represents a batch of records as Buffers.
JSON Buffers contain UTF-8 strings; convert them back to strings for replay. Protobuf and Avro
Buffers can be replayed directly.

**Use case:** For inspecting unacknowledged batches when using `ingestRecords()`. Preserves the original batch structure. For recovery, use `recreateStream()` or automatic recovery (default); for PAT rotation, see [Rotating a personal access token](#rotating-a-personal-access-token).

**Example:**
```typescript
try {
  await stream.ingestRecords(batch1);
  await stream.ingestRecords(batch2);
  // ... error occurs
} catch (error) {
  const unackedBatches = await stream.getUnackedBatches();
  // unackedBatches[0] contains records from batch1 (if not acked)
  // unackedBatches[1] contains records from batch2 (if not acked)

  console.log(`Batches available for recovery: ${unackedBatches.length}`);
}
```

---

### UnaryClient

A client that ingests JSON records into one table without opening a stream. Create it
with [`createUnaryClient()`](#zerobussdk). It is safe to share; concurrent calls run in
parallel. There are no offsets, no `flush()`, and no `close()`. Every failure is a
rejection, a bad record included; the methods never throw at the call site.

**Methods:**

```typescript
async ingestRecords(records: Array<string | object>): Promise<UnaryIngestResult>
```

Sends all records in one request and resolves once the server confirms they are durable.
All-or-nothing: one invalid record rejects the whole batch. An empty batch resolves at
once without sending anything. Each record must be one JSON object: a plain object
(auto-stringified) or a JSON object string; an array or a scalar such as `'42'` rejects the
batch, and Buffers and protobuf messages are rejected.

A rejection for a bad record or a batch over the payload limit comes before anything is
sent, so nothing was written. For a bad record, the message names its 0-based index. For a
batch over `maxIngestPayloadBytes`, the message names the 0-based index where the running
size of the whole request went over the limit, and the size up to it: split the batch and
resend all of it, not only the records from that index on. After the request was sent (for
example a timeout or an unavailable server), it is unknown whether the batch was written.

---

```typescript
async ingestRecord(record: string | object): Promise<UnaryIngestResult>
```

Sends one record, the same as `ingestRecords()` with one record. Prefer `ingestRecords()`;
use this only for very sparse single records.

---

### UnaryIngestResult

The result of a successful unary ingest call. It has no fields today: the server returns
no data. Fields may be added later.

### UnaryClientOptions

Configuration options for a unary client. Unset fields keep the defaults listed in
[Unary Client Options](#unary-client-options).

**Interface:**

```typescript
interface UnaryClientOptions {
    recovery?: boolean;                 // Default: true
    recoveryRetries?: number;           // Default: 4; integer, 0 to 4,294,967,295
    recoveryBackoffMs?: number;         // Default: 2,000; integer >= 0
    serverLackOfAckTimeoutMs?: number;  // Default: 60,000; integer >= 1
    maxIngestPayloadBytes?: number;     // Default: 10,420,224; integer >= 1
}
```

### UnaryClientAuth

Authentication of a unary client: set exactly one variant. The type is a union, so the
compiler rejects an object with no variant or with two.

**Type:**

```typescript
type UnaryClientAuth =
    | { oauth: OAuthCredentials; headersProvider?: never; personalAccessToken?: never }
    | { headersProvider: UnaryHeadersProvider; oauth?: never; personalAccessToken?: never }
    // Private Preview; needs the pat-auth feature
    | { personalAccessToken: string; oauth?: never; headersProvider?: never };

interface UnaryHeadersProvider {
    getHeadersCallback: () => Array<[string, string]> | Promise<Array<[string, string]>>;
}
```

The `headersProvider` callback may be async. It runs once when the client is created, and
its headers are then used for every call. They must include `authorization` (for example
`Bearer <token>`) and `x-databricks-zerobus-table-name` (the same full table name as
`tableName`), with lowercase names: `Authorization` is rejected at create. They are never
refreshed: once a token from the callback expires, every call fails, and you must create a
new client. Prefer `oauth`, which refreshes its token.

The personal access token variant (Private Preview) has the same prerequisites as
[PAT streams](#personal-access-token-private-preview): server-side enablement, the
`zerobus` API scope, and the `pat-auth` Cargo feature. Published npm binaries and
`npm run build:all` include the feature; for a source build, use
`npm run build -- --features pat-auth`. An empty or whitespace-only token is rejected at
create, and the SDK does not trim the token. The token is never refreshed. Once it expires
or is revoked, every call fails; create a new client with the new token.

### OAuthCredentials

OAuth 2.0 client credentials of a Databricks service principal.

**Interface:**

```typescript
interface OAuthCredentials {
    clientId: string;      // Must not be empty
    clientSecret: string;  // Must not be empty
}
```

---

### TableProperties

Configuration for the target table.

**Interface:**

```typescript
interface TableProperties {
    tableName: string;              // Fully qualified table name (e.g., "catalog.schema.table")
    descriptorProto?: string;       // Base64-encoded protobuf descriptor (Protocol Buffers)
    avroSchema?: string;            // Avro writer schema as JSON (Avro); mutually exclusive with descriptorProto
}
```

**Examples:**

```typescript
// JSON mode
const jsonTableProperties = { tableName: 'main.default.air_quality' };

// Protocol Buffers mode
const protoTableProperties = {
    tableName: 'main.default.air_quality',
    descriptorProto: descriptorBase64  // Required for protobuf
};
```

---

### StreamConfigurationOptions

Configuration options for stream behavior.

**Interface:**

```typescript
interface StreamConfigurationOptions {
    recordType?: RecordType;              // Optional; the schema on TableProperties selects the format. Default: RecordType.Proto
    maxInflightRequests?: number;         // Default: 1,000,000; at least 1; at most 268,435,455 on 32-bit targets
    recovery?: boolean;                   // Default: true
    recoveryTimeoutMs?: number;           // Default: 15,000
    recoveryBackoffMs?: number;           // Default: 2,000
    recoveryRetries?: number;             // Default: 4
    createRetries?: number;               // Integer 0–4294967295; otherwise creation rejects. Default: undefined (follows recovery and recoveryRetries)
    flushTimeoutMs?: number;              // Default: 300,000
    serverLackOfAckTimeoutMs?: number;    // Default: 60,000; at least 1
    streamPausedMaxWaitTimeMs?: number;   // Default: undefined (wait for full server duration)
}

enum RecordType {
    Json = 0,   // JSON encoding
    Proto = 1,  // Protocol Buffers encoding
    Avro = 2    // Avro encoding
}
```

## Best Practices

1. **Reuse SDK instances**: Create one `ZerobusSdk` instance per application
2. **Stream lifecycle**: Always close streams in a `finally` block to ensure all records are flushed
3. **Batch size**: Adjust `maxInflightRequests` based on your throughput requirements (default: 1,000,000)
4. **Error handling**: The stream handles errors internally with automatic retry. Only use `recreateStream()` for persistent failures after internal retries are exhausted.
5. **Use Protocol Buffers for production**: Protocol Buffers (the default) provides better performance and schema validation. Use JSON only when you need schema flexibility or for quick prototyping.
6. **Store credentials securely**: Use environment variables, never hardcode credentials
7. **Use batch ingestion**: For high-throughput scenarios, use `ingestRecordsOffset()` instead of individual `ingestRecordOffset()` calls
8. **Ingest in a loop, then `flush()`**: See [Acknowledgments and throughput](#acknowledgments-and-throughput) above for the full explanation.

## Platform Support

The SDK supports all platforms where Node.js and Rust are available.

### Pre-built Binaries

Pre-built native binaries are available for:

- **Linux**: x64, ARM64
- **macOS**: x64, ARM64
- **Windows**: x64

### Build from Source

Other platforms (e.g. Linux musl, FreeBSD) need to build from source during `npm install`, which requires:

- **Rust toolchain** (1.70+): Install via `curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh`
- Platform C/C++ build tools (Xcode CLT on macOS, build-essential on Debian/Ubuntu, etc.)

The build process happens automatically during installation and typically takes 2-3 minutes.

## Architecture

This SDK wraps the high-performance [Rust Zerobus SDK](https://github.com/databricks/zerobus-sdk/tree/main/rust) using [NAPI-RS](https://napi.rs):

```
┌─────────────────────────────┐
│   TypeScript Application    │
└─────────────┬───────────────┘
              │ (NAPI-RS bindings)
┌─────────────▼───────────────┐
│   Rust Zerobus SDK          │
│   - gRPC communication      │
│   - OAuth authentication    │
│   - Stream management       │
└─────────────┬───────────────┘
              │ (gRPC/TLS)
┌─────────────▼───────────────┐
│   Databricks Zerobus Service│
└─────────────────────────────┘
```

**Benefits:**
- **Native performance** - Rust implementation for high-throughput ingestion
- **Native async/await support** - Rust futures become JavaScript Promises
- **Automatic memory management** for native objects. You still must `await stream.close()` to flush and release the stream.
- **Type safety** - Compile-time checks on both sides

## Community and Contributing

This is an open source project. We welcome contributions, feedback, and bug reports.

- **[Contributing Guide](https://github.com/databricks/zerobus-sdk/blob/main/typescript/CONTRIBUTING.md)**: TypeScript-specific development setup and workflow.
- **[General Contributing Guide](https://github.com/databricks/zerobus-sdk/blob/main/CONTRIBUTING.md)**: Pull request process, commit requirements, and policies.
- **[Changelog](https://github.com/databricks/zerobus-sdk/blob/main/typescript/CHANGELOG.md)**: See the history of changes in the SDK.
- **[Security Policy](https://github.com/databricks/zerobus-sdk/blob/main/SECURITY.md)**: Read about our security process and how to report vulnerabilities.
- **[Developer Certificate of Origin (DCO)](https://github.com/databricks/zerobus-sdk/blob/main/DCO)**: Understand the agreement for contributions.

## License

This SDK is licensed under the Apache License 2.0. See [LICENSE](LICENSE) for the full text.
