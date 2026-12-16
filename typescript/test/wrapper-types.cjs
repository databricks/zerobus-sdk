'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const packageRoot = path.resolve(__dirname, '..');
const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'zerobus-wrapper-types-'));
try {
  const sdkDir = path.join(dir, 'sdk');
  fs.mkdirSync(sdkDir);
  for (const file of ['index.d.ts', 'wrapper.d.ts']) {
    fs.copyFileSync(path.join(packageRoot, file), path.join(sdkDir, file));
  }
  const common = `
    import { ZerobusSdk, ZerobusStream, RecordType, type ArrowSchemaLike } from './sdk/wrapper';
    import { ZerobusSdk as NativeSdk } from './sdk/index';
    const sdk = new ZerobusSdk('https://1.example.com', 'https://example.com');
    const native: NativeSdk = sdk;
    const constructor: typeof NativeSdk = ZerobusSdk;
    const schema: ArrowSchemaLike = { fields: [] };
    const stream: Promise<ZerobusStream> = sdk.createStream({ tableName: 't' }, 'id', 'secret', { recordType: RecordType.Json });
    void [native, constructor, stream, schema];
  `;
  const arrow = `
    import { ArrowDataType, type ArrowField, type ArrowTableProperties, type ArrowSchemaTableProperties, type ZerobusArrowStream } from './sdk/wrapper';
    type Assert<T extends true> = T;
    type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;
    type LegacyShape = Assert<Same<ArrowTableProperties, { tableName: string; schemaFields: ArrowField[] }>>;
    type LegacyKeys = Assert<Same<keyof ArrowTableProperties, 'tableName' | 'schemaFields'>>;
    type ArrowInput = Assert<Same<Parameters<typeof sdk.createArrowStream>[0], ArrowTableProperties | ArrowSchemaTableProperties>>;
    interface ExtendedArrowTableProperties extends ArrowTableProperties { label: string }
    const fields: ArrowTableProperties = { tableName: 't', schemaFields: [{ name: 'x', dataType: ArrowDataType.Int32 }] };
    const countFields = (props: ArrowTableProperties): number => props.schemaFields.length;
    const readFields = (props: ArrowTableProperties): ArrowField[] => props.schemaFields;
    // @ts-expect-error The original ArrowTableProperties requires schemaFields.
    const missingFields: ArrowTableProperties = { tableName: 't' };
    const extended: ExtendedArrowTableProperties = { ...fields, label: 'table' };
    const ipc: ArrowSchemaTableProperties = { tableName: 't', schemaIpc: Buffer.from([]) };
    const object: ArrowSchemaTableProperties = { tableName: 't', arrowSchema: schema };
    // @ts-expect-error ArrowSchemaTableProperties needs arrowSchema or schemaIpc.
    const noSchema: ArrowSchemaTableProperties = { tableName: 't' };
    // @ts-expect-error ArrowSchemaTableProperties accepts only one of arrowSchema and schemaIpc.
    const bothSchemas: ArrowSchemaTableProperties = { tableName: 't', arrowSchema: schema, schemaIpc: Buffer.from([]) };
    // @ts-expect-error Null inputs do not count as a schema.
    const nullSchemas: ArrowSchemaTableProperties = { tableName: 't', arrowSchema: null, schemaIpc: null };
    const results: Promise<ZerobusArrowStream>[] = [
      sdk.createArrowStream(fields, 'id', 'secret'), sdk.createArrowStream(ipc, 'id', 'secret'),
      sdk.createArrowStream(object, 'id', 'secret', { maxInflightBatches: 10 }),
    ];
    void [results, countFields(fields), readFields(fields), extended, missingFields, noSchema, bothSchemas, nullSchemas];
  `;
  const featureless = `
    // @ts-expect-error Arrow Flight is not present in a featureless build.
    sdk.createArrowStream({ tableName: 't', arrowSchema: schema }, 'id', 'secret');
  `;
  const consumer = path.join(dir, 'consumer.ts');
  fs.writeFileSync(consumer, common + (process.argv[2] === 'arrow' ? arrow : featureless));
  execFileSync(process.execPath, [
    path.join(packageRoot, 'node_modules/typescript/bin/tsc'), '--noEmit', '--strict',
    '--target', 'ES2022', '--module', 'NodeNext', '--moduleResolution', 'NodeNext',
    '--typeRoots', path.join(packageRoot, 'node_modules/@types'), consumer,
  ], { cwd: dir, stdio: 'inherit' });
  console.log(`Wrapper types pass without optional peers (${process.argv[2]})`);
} finally {
  fs.rmSync(dir, { recursive: true, force: true });
}
