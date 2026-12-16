import {
    Field,
    Int32,
    Int64,
    List,
    Map_,
    RecordBatch,
    Schema,
    Struct,
    Table,
    Utf8,
    makeData,
    tableToIPC,
    vectorFromArray,
} from 'apache-arrow';
import { ArrowSchemaTableProperties, ZerobusSdk } from '../../wrapper';
import { requiredEnv } from '../config';

const SERVER_ENDPOINT = requiredEnv('ZEROBUS_SERVER_ENDPOINT');
const WORKSPACE_URL = requiredEnv('DATABRICKS_WORKSPACE_URL');
const TABLE_NAME = requiredEnv('ZEROBUS_TABLE_NAME');
const CLIENT_ID = requiredEnv('DATABRICKS_CLIENT_ID');
const CLIENT_SECRET = requiredEnv('DATABRICKS_CLIENT_SECRET');

// Arrow fields default to non-nullable; match the table at every level.
const deviceType = new Struct([
    new Field('id', new Int32(), true),
    new Field('label', new Utf8(), true),
]);
const samplesType = new List(new Field('item', new Int32(), true));
const metricsType = new Map_<Utf8, Int64>(new Field('entries', new Struct<{ key: Utf8; value: Int64 }>([
    new Field('key', new Utf8(), false),
    new Field('value', new Int64(), true),
]), false), false);
const schema = new Schema([
    new Field('device', deviceType, true),
    new Field('samples', samplesType, true),
    new Field('metrics', metricsType, true),
]);

function buildBatchIpc(batchIndex: number): Buffer {
    const devices = vectorFromArray([{ id: batchIndex, label: `sensor-${batchIndex}` }], deviceType);
    const samples = vectorFromArray([[20, 21, 22]], samplesType);
    const metrics = vectorFromArray([new Map([['count', 3n]])], metricsType);
    const data = makeData({
        type: new Struct(schema.fields),
        length: 1,
        children: [devices.data[0], samples.data[0], metrics.data[0]],
    });
    return Buffer.from(tableToIPC(new Table(new RecordBatch(schema, data)), 'stream'));
}

export async function main() {
    const sdk = new ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL);
    const tableProperties: ArrowSchemaTableProperties = { tableName: TABLE_NAME, arrowSchema: schema };
    const stream = await sdk.createArrowStream(tableProperties, CLIENT_ID, CLIENT_SECRET);
    try {
        for (let i = 0; i < 10; i++) {
            await stream.ingestBatch(buildBatchIpc(i));
        }
        await stream.flush();
    } finally {
        await stream.close();
    }
}

if (require.main === module) {
    main().catch((error) => {
        console.error('FAILED:', error);
        process.exitCode = 1;
    });
}
