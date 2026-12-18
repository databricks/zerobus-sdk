import * as arrow from 'apache-arrow';
import { ArrowSchemaTableProperties, buildVariantColumn, variantStructType, ZerobusSdk } from '../../wrapper';
import { requiredEnv } from '../config';

const SERVER_ENDPOINT = requiredEnv('ZEROBUS_SERVER_ENDPOINT');
const WORKSPACE_URL = requiredEnv('DATABRICKS_WORKSPACE_URL');
const TABLE_NAME = requiredEnv('ZEROBUS_TABLE_NAME');
const CLIENT_ID = requiredEnv('DATABRICKS_CLIENT_ID');
const CLIENT_SECRET = requiredEnv('DATABRICKS_CLIENT_SECRET');

// The variant column holds encoded variant bytes built from JSON text. A JS null row is a
// SQL NULL; a variant null is the JSON text null (the JS string 'null'). Fractions become
// doubles, never decimals, and integers outside the signed 64-bit range become doubles.
const VARIANT_JSONS = [
    '{"order":{"id":42,"items":["coffee","tea"],"total":4.5}}',
    '[1,2,3]',
    '"sensor-check"',
    '42',
    'null', // a variant null, still a valid variant value
    null, // a SQL NULL
];

// variantStructType(arrow) returns the exact Struct<metadata: Binary, value: Binary> layout the
// server requires; cast it to your apache-arrow type when declaring the schema field.
const schema = new arrow.Schema([
    new arrow.Field('device', new arrow.Utf8(), true),
    new arrow.Field('event', variantStructType(arrow) as unknown as arrow.Struct, true),
]);

// Each batch carries every variant value once; a long-running stream would batch the same
// way and call flush() periodically instead of once at the end.
function buildBatchIpc(batchIndex: number): Buffer {
    const device = arrow.vectorFromArray(
        VARIANT_JSONS.map((_, row) => `sensor-${batchIndex}-${row}`),
        new arrow.Utf8()
    );
    // Pass your apache-arrow module so the column comes from the same copy as this batch.
    const event = buildVariantColumn(VARIANT_JSONS, arrow);
    const data = arrow.makeData({
        type: new arrow.Struct(schema.fields),
        length: VARIANT_JSONS.length,
        children: [device.data[0], event.data[0] as unknown as arrow.Data],
    });
    return Buffer.from(arrow.tableToIPC(new arrow.Table(new arrow.RecordBatch(schema, data)), 'stream'));
}

async function main() {
    const sdk = new ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL);
    const tableProperties: ArrowSchemaTableProperties = { tableName: TABLE_NAME, arrowSchema: schema };
    const stream = await sdk.createArrowStream(tableProperties, CLIENT_ID, CLIENT_SECRET);
    try {
        for (let i = 0; i < 5; i++) {
            await stream.ingestBatch(buildBatchIpc(i));
        }
        await stream.flush();
    } finally {
        await stream.close();
    }
}

main().catch((error) => {
    console.error('FAILED:', error);
    process.exit(1);
});
