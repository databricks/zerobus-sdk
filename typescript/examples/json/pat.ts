/**
 * Simple example: JSON ingestion with personal access token authentication (Private Preview).
 * Optimized for readability, not throughput.
 *
 * This example demonstrates streaming to Zerobus with a Databricks personal access
 * token (PAT) instead of an OAuth client ID and secret. Create the PAT with the
 * `zerobus` API scope in the workspace that the Zerobus endpoint belongs to, and
 * export it as DATABRICKS_TOKEN. The SDK sends the token as given; it does not
 * refresh it, so creating or recovering a stream fails once the token expires or
 * is revoked.
 *
 * PAT authentication requires server-side enablement and the `pat-auth` Cargo feature.
 */

import { ZerobusSdk, StreamConfigurationOptions, TableProperties, RecordType } from '../../wrapper';
import { requiredEnv } from '../config';

const SERVER_ENDPOINT = requiredEnv('ZEROBUS_SERVER_ENDPOINT');
// The SDK constructor requires the workspace URL, but PAT authentication does not use it.
const WORKSPACE_URL = requiredEnv('DATABRICKS_WORKSPACE_URL');
const TABLE_NAME = requiredEnv('ZEROBUS_TABLE_NAME');
const DATABRICKS_TOKEN = requiredEnv('DATABRICKS_TOKEN');

const NUM_RECORDS = 100;

/**
 * AirQuality record structure matching the table schema:
 * - device_name: STRING
 * - temp: INT
 * - humidity: BIGINT (use number in JS - JSON.stringify doesn't support BigInt)
 */
interface AirQuality {
    device_name: string;
    temp: number;
    humidity: number;
}

async function main() {
    console.log('JSON Ingestion Example (personal access token)');
    console.log('='.repeat(60));

    const sdk = new ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL);

    // Configure table properties (no descriptor needed for JSON)
    const tableProperties: TableProperties = {
        tableName: TABLE_NAME
    };

    const options: StreamConfigurationOptions = {
        recordType: RecordType.Json
    };

    const stream = await sdk.createStreamWithPersonalAccessToken(
        tableProperties,
        DATABRICKS_TOKEN,
        options
    );
    console.log(`Stream created for ${TABLE_NAME}`);

    try {
        // Queue records in a loop, then flush once. Never wait per record.
        for (let i = 0; i < NUM_RECORDS; i++) {
            const record: AirQuality = {
                device_name: `sensor-${i % 10}`,
                temp: 20 + (i % 15),
                humidity: 50 + (i % 40)
            };
            await stream.ingestRecordOffset(record);
        }
        await stream.flush();
        console.log(`Ingested and acknowledged ${NUM_RECORDS} records`);
    } finally {
        await stream.close();
        console.log('Stream closed');
    }
}

// Run the example
main().catch((error) => {
    console.error('Fatal error:', error);
    process.exit(1);
});
