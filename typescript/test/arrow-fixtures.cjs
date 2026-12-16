'use strict';

// From typescript/: node test/arrow-fixtures.cjs test/fixtures
const arrow = require('apache-arrow');

function makeNestedFixture(a = arrow) {
  const field = (name, type, nullable) => new a.Field(name, type, nullable);
  const record = new a.Struct([
    field('id', new a.Int32(), false),
    field('label', new a.Utf8(), true),
  ]);
  const map = new a.Map_(field('entries', new a.Struct([
    field('key', new a.Utf8(), false),
    field('value', new a.Int64(), true),
  ]), false), false);
  const variant = new a.Struct([
    field('metadata', new a.Binary(), false),
    field('value', new a.Binary(), false),
  ]);
  const schema = new a.Schema([
    field('record', record, false),
    field('numbers', new a.List(field('item', new a.Int32(), true)), true),
    field('records', new a.List(field('item', record, false)), true),
    field('attributes', map, true),
    field('variant', variant, true),
  ]);
  const values = [
    [{ id: 1, label: null }],
    [[1, null, 3]],
    [[{ id: 2, label: 'nested' }]],
    [new Map([['x', 3n]])],
    [{ metadata: Uint8Array.of(1), value: Uint8Array.of(2) }],
  ];
  const children = schema.fields.map((f, i) => a.vectorFromArray(values[i], f.type).data[0]);
  const data = a.makeData({ type: new a.Struct(schema.fields), length: 1, children });
  const table = new a.Table(new a.RecordBatch(schema, data));
  return { schema, batchIpc: Buffer.from(a.tableToIPC(table, 'stream')) };
}

async function serializeViaWrapper(schema) {
  const { ZerobusSdk } = require('../wrapper');
  const sdk = new ZerobusSdk('https://1234567890.zerobus.us-west-2.cloud.databricks.com', 'https://example.com');
  let forwarded;
  sdk._native = { createArrowStream: (props) => { forwarded = props; return {}; } };
  await sdk.createArrowStream({ tableName: 'catalog.schema.table', arrowSchema: schema }, 'id', 'secret');
  return forwarded.schemaIpc;
}

module.exports = { makeNestedFixture, serializeViaWrapper };

if (require.main === module) {
  (async () => {
    const fs = require('node:fs');
    const path = require('node:path');
    const output = process.argv[2];
    if (!output) throw new Error('Pass an output directory and optionally a schema module');
    const fixture = process.argv[3] ? require(path.resolve(process.argv[3])) : makeNestedFixture();
    const batchIpc = fixture.batchIpc || Buffer.from(fixture.tableToIPC(fixture.table, 'stream'));
    fs.writeFileSync(path.join(output, 'nested-schema.ipc'), await serializeViaWrapper(fixture.schema));
    fs.writeFileSync(path.join(output, 'nested-batch.ipc'), batchIpc);
  })().catch((error) => {
    console.error(error);
    process.exit(1);
  });
}
