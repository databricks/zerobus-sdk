# Arrow Flight Example

High-throughput columnar ingestion via Arrow Flight. Each batch is supplied
as an Arrow IPC stream (`tableToIPC(table, 'stream')` from `apache-arrow`).

`batch.ts` opens one stream, ingests 10 batches (5 rows each), waits for the last
offset, flushes, and closes.
`nested.ts` uses a shared schema to ingest struct, list, and map columns.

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
