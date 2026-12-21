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

**Union branch selection.** For an untagged scalar in a multi-branch union, the branch written is
implementation-defined and differs across SDKs — e.g. for `["long","int","string"]` the value `5`
goes to `long` in the Python SDK but `int` in the Java, Rust, and TypeScript SDKs. For a union that
maps to a Delta struct the branch sets which member (`member0`, `member1`, …) is filled. In other
SDKs the choice can also change the value (an integer written to a `float` branch is rounded); Java
instead matches the branch by the value's Java type with no widening, so e.g. an `Integer` on
`["float","long"]` fails with `NonRetriableException`. For a deterministic result, give the value
the Java type of the branch you want — an `Integer` for `int`, a `Long` for `long`. Two branches
with the same logical type (two `decimal` branches, say) always take the first for a `BigDecimal`;
for the other, pass its raw value (a `ByteBuffer`, or a `GenericData.Fixed` built with that
branch's schema).

## Building and Running

Avro (Beta) needs Java 11+ and the `org.apache.avro:avro` jar **with its transitive deps** on the
classpath. Because `avro` is a `provided` dependency it is not bundled in
`jar-with-dependencies`, so build an `AVRO_CP` and compile and run these examples with it as shown
in the top-level [examples README](../README.md#avro-examples). Set `ZEROBUS_SERVER_ENDPOINT`,
`DATABRICKS_WORKSPACE_URL`, `ZEROBUS_TABLE_NAME`, `DATABRICKS_CLIENT_ID`, and
`DATABRICKS_CLIENT_SECRET` first; find the endpoint values in the [connection URL
table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id).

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
