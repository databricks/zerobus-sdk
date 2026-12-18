/**
 * JSON Unary Ingestion Example
 *
 * This example demonstrates:
 * - Creating a unary client with createUnaryClient()
 * - Sending one batch in one call with ingestRecords()
 * - Unary semantics: the call resolves once the batch is durable
 *
 * A unary client opens no stream and has no flush() or close(). Use it for
 * sparse traffic, such as a few batches per minute. For continuous ingestion,
 * use a stream (see batch.ts).
 */

import { ZerobusSdk, UnaryClientAuth } from '../../wrapper';
import { requiredEnv } from '../config';

const SERVER_ENDPOINT = requiredEnv('ZEROBUS_SERVER_ENDPOINT');
const WORKSPACE_URL = requiredEnv('DATABRICKS_WORKSPACE_URL');
const TABLE_NAME = requiredEnv('ZEROBUS_TABLE_NAME');
const CLIENT_ID = requiredEnv('DATABRICKS_CLIENT_ID');
const CLIENT_SECRET = requiredEnv('DATABRICKS_CLIENT_SECRET');

/**
 * AirQuality record structure matching the table schema:
 * - device_name: STRING
 * - temp: INT
 * - humidity: BIGINT (use number in JS - JSON.stringify doesn't support BigInt)
 */
interface AirQuality {
    device_name: string;
    temp: number;
    humidity: number;  // BIGINT in table, but use number for JSON serialization
}

async function main() {
    console.log('JSON Unary Ingestion Example');
    console.log('='.repeat(60));

    // Initialize SDK
    const sdk = new ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL);

    // Create the unary client once per table and reuse it. Nothing is sent
    // until the first call, and there is nothing to flush or close afterwards.
    const auth: UnaryClientAuth = {
        oauth: { clientId: CLIENT_ID, clientSecret: CLIENT_SECRET }
    };
    const client = await sdk.createUnaryClient(TABLE_NAME, auth);
    console.log('Unary client created');

    // Records: plain objects (the SDK stringifies them) or JSON strings.
    const batch: AirQuality[] = [
        { device_name: 'sensor-001', temp: 22, humidity: 65 },
        { device_name: 'sensor-002', temp: 23, humidity: 67 },
        { device_name: 'sensor-003', temp: 24, humidity: 69 }
    ];

    // One call for the whole batch; it resolves once every record is durable.
    await client.ingestRecords(batch);
    console.log(`Batch of ${batch.length} records is durable`);
}

// Run the example
main().catch((error) => {
    console.error('Fatal error:', error);
    process.exit(1);
});
