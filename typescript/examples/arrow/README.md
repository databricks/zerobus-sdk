# Arrow Flight Example

High-throughput columnar ingestion via Arrow Flight. Each batch is supplied
as an Arrow IPC stream (`tableToIPC(table, 'stream')` from `apache-arrow`).

`batch.ts` opens one stream, ingests 10 batches (5 rows each), waits for the last
offset, flushes, and closes.
`nested.ts` uses a shared schema to ingest struct, list, and map columns.
`variant.ts` encodes a Delta VARIANT column from JSON texts with `buildVariantColumn`.

## Variant example

A Delta `VARIANT` is a `Struct<metadata: Binary, value: Binary>` column with non-nullable
children holding encoded variant bytes. `buildVariantColumn` builds that column from an
array of JSON texts in one native call, and `variantStructType` returns the exact type for
the schema field:

```typescript
import * as arrow from 'apache-arrow';
import { buildVariantColumn, variantStructType } from '@databricks/zerobus-ingest-sdk';

const device = arrow.vectorFromArray(['s1', 's2', 's3'], new arrow.Utf8());
const schema = new arrow.Schema([
    new arrow.Field('device', new arrow.Utf8(), true),
    // Cast to your apache-arrow types; the SDK's declarations cannot name them for you.
    new arrow.Field('event', variantStructType(arrow) as unknown as arrow.Struct, true),
]);

// Each entry is JSON text (call JSON.stringify yourself), or null for a SQL NULL.
// Pass your apache-arrow module so the column combines with your own makeData/RecordBatch.
const event = buildVariantColumn(['{"order":{"id":42,"total":4.5}}', null, 'null'], arrow);
const data = arrow.makeData({
    type: new arrow.Struct(schema.fields),
    length: 3,
    children: [device.data[0], event.data[0] as unknown as arrow.Data],
});
```

A JS null row is a SQL NULL; a variant null is the JSON text `null` (the JS string
`'null'`). Fractions become
doubles, never decimals (unlike Databricks SQL `parse_json`); integers outside the signed
64-bit range become doubles, and duplicate JSON object keys are last-wins. The call runs
synchronously on the JS thread (roughly 2.4 µs per row for small objects, 49 µs per row
for 2.5 KB objects). The helpers need the `variant` Cargo feature (`npm run
build:variant`, or `npm run build:all`).

## Compression

`ArrowStreamConfigurationOptions.ipcCompression` is optional:

| `ipcCompression` | Behaviour |
|---|---|
| `undefined` (default) | Same as `IpcCompressionType.Zstd`. |
| `IpcCompressionType.Zstd`     | ZSTD — slower but smaller payloads. |
| `IpcCompressionType.Lz4Frame` | LZ4_FRAME — fast compression, modest ratio. |
| `IpcCompressionType.None`     | No compression on the wire. |

## Available data types

`ArrowTableProperties.schemaFields` supports these scalar types. For nested types, use
`ArrowSchemaTableProperties` with an `apache-arrow` `Schema` as `arrowSchema` or a schema-only
IPC `Buffer` as `schemaIpc`. See the
[Arrow schema rules](../../README.md#option-4-using-arrow-flight).

| `ArrowDataType` | Description |
|---|---|
| `Boolean` | Boolean values |
| `Int8`, `Int16`, `Int32`, `Int64` | Signed integers |
| `UInt8`, `UInt16`, `UInt32`, `UInt64` | Unsigned integers |
| `Float32`, `Float64` | Floating point |
| `Utf8`, `LargeUtf8` | Strings |
| `Binary`, `LargeBinary` | Binary data |
| `Date32`, `Date64` | Dates |
| `TimestampMicros`, `TimestampNanos` | Timestamps |

## Building Arrow tables in JS

`apache-arrow` JS dictionary-encodes string columns by default and infers
non-nullable fields for typed-array-backed columns. The example constructs
a `RecordBatch` with an explicit `Schema` so every field is nullable to
match the Delta target:

```typescript
const schema = new Schema([
    new Field('device_name', new Utf8(), true),
    new Field('temp',        new Int32(), true),
    new Field('humidity',    new Int64(), true),
]);
const dev = vectorFromArray(['s1', 's2'], new Utf8());
const t   = makeVector(Int32Array.from([21, 19]));
const h   = makeVector(BigInt64Array.from([55n, 60n]));
const data = makeData({
    type: new Struct(schema.fields),
    length: 2,
    children: [dev.data[0], t.data[0], h.data[0]],
});
const tables = [new Table(new RecordBatch(schema, data))];
for (const table of tables) {
    await stream.ingestBatch(Buffer.from(tableToIPC(table, 'stream')));
}
await stream.flush();
```

## Run

1. Set environment variables (see [Prerequisites](../README.md#prerequisites))

2. Build with Arrow Flight and run the example:

```bash
npm run build:debug:arrow
npm run example:arrow
```

To run the nested example, create a dedicated target table with the following columns
and set `ZEROBUS_TABLE_NAME` to its name:

```sql
CREATE TABLE catalog.schema.nested_arrow_example (
  device STRUCT<id: INT, label: STRING>,
  samples ARRAY<INT>,
  metrics MAP<STRING, BIGINT>
);
```

Then run:

```bash
npm run example:arrow:nested
```

To run the variant example, create a dedicated target table matching the example schema
and set `ZEROBUS_TABLE_NAME` to its name:

```sql
CREATE TABLE catalog.schema.variant_example (
  device STRING,
  event VARIANT
);
```

Then build with the `variant` feature, which includes Arrow Flight, and run:

```bash
npm run build:debug:variant
npm run example:arrow:variant
```
