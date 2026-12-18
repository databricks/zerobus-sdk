# Avro Examples (Beta)

This directory contains examples for Avro-based ingestion using `ZerobusAvroStream`.

> **Beta.** Avro support is in development: ephemeral streams only.

## Overview

Declare the Avro **writer schema** (JSON) once, on `streamBuilder().avro(schemaJson)`. Then
ingest through `ingestRecordOffset` / `ingestRecordsOffset`, passing either:

| Approach | Type | Description |
|----------|------|-------------|
| **Record object** | `GenericRecord` | The SDK encodes it against the writer schema |
| **Pre-encoded** | `byte[]` | A raw Avro datum you encoded yourself, passed through unchanged |

**Pre-encoded datum contract.** The `byte[]` must be a **bare Avro binary datum** encoded with
the writer schema (the Avro binary-encoding spec), positional and complete — every writer field
present. Avro container/object-container files, single-object encoding (the `C3 01` + fingerprint
framing), and Confluent/schema-registry-framed bytes (the magic-byte + schema-id prefix) are
**not** accepted. Encode a bare datum with `GenericDatumWriter` and `EncoderFactory.binaryEncoder`
(see `SingleRecordExample.encode`).

**Union branch selection.** For an untagged scalar in a multi-branch union, the branch chosen is
implementation-defined and differs across SDKs — e.g. for `["long","int","string"]` the value `5`
selects `long` in the Python SDK but `int` in the Java, Rust, and TypeScript SDKs. The stored
value is always exact, but the choice decides which physical struct member (`member0` vs
`member1`) is populated. For a deterministic, cross-SDK-identical result, build the value as the
exact Avro type of the branch you want (e.g. a Java `int` vs `long`).

## Building and Running

Requires Java 11+ and the `org.apache.avro:avro` dependency on the classpath. Find the endpoint
values in the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id).

```bash
cd examples
SDK_JAR=$(ls ../target/zerobus-ingest-sdk-*-jar-with-dependencies.jar | head -n 1)

# Compile (AVRO_JAR = path to your org.apache.avro:avro jar)
javac -d . -cp "$SDK_JAR:$AVRO_JAR" \
  avro/SingleRecordExample.java \
  avro/BatchIngestionExample.java

# Set environment variables
export ZEROBUS_SERVER_ENDPOINT="<your-zerobus-server-endpoint>"
export DATABRICKS_WORKSPACE_URL="<your-databricks-workspace-url>"
export ZEROBUS_TABLE_NAME="catalog.schema.table"
export DATABRICKS_CLIENT_ID="your-client-id"
export DATABRICKS_CLIENT_SECRET="your-client-secret"

# Run single record example
java -cp ".:$SDK_JAR:$AVRO_JAR" \
  com.databricks.zerobus.examples.avro.SingleRecordExample

# Run batch example
java -cp ".:$SDK_JAR:$AVRO_JAR" \
  com.databricks.zerobus.examples.avro.BatchIngestionExample
```

## API Overview

### Creating an Avro Stream

```java
try (ZerobusAvroStream stream = sdk.streamBuilder()
        .table(tableName)
        .oauth(clientId, clientSecret)
        .avro(schemaJson)
        .build()
        .join()) {
    // ingest...
}
```

### Single Record Ingestion

```java
// Method 1: GenericRecord (auto-encodes against the writer schema)
GenericRecord record = new GenericData.Record(schema);
record.put("device_name", "sensor-1");
record.put("temp", 25);
record.put("humidity", 65L);
stream.ingestRecordOffset(record); // queue only — do NOT wait here

// Method 2: Pre-encoded bare datum
stream.ingestRecordOffset(encode(writer, record));

stream.flush(); // wait once for all pending acknowledgments
```

Ingest in a loop, then `flush()` once — never wait per record (that forces a server round-trip
each time).

## Examples

| Example | Description |
|---------|-------------|
| `SingleRecordExample` | Both single-record methods: `GenericRecord`, then pre-encoded `byte[]` |
| `BatchIngestionExample` | Both batch methods: a list of `GenericRecord`, then a list of `byte[]` |

## Value conventions

Use the Avro type's natural Java value: `string` → `String`, `int` → `int`, `long` → `long`,
`float`/`double` → `float`/`double`, `boolean` → `boolean`, `bytes`/`fixed` → `ByteBuffer` /
`GenericFixed`, `enum` → `GenericData.EnumSymbol`, `array`/`map`/`record` → the Avro generic
containers. Logical types follow Avro's conventions (e.g. `timestamp-millis` as epoch
milliseconds). See the top-level [examples README](../README.md) for prerequisites.
