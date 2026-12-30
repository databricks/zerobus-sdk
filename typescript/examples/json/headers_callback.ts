/**
 * Simple example: JSON ingestion with a custom headers callback.
 * Optimized for readability, not throughput.
 *
 * This example demonstrates streaming to Zerobus with headers that your own code
 * supplies, instead of an OAuth client ID and secret. The callback is async, as one
 * that fetches a token from a secret store would be. Here it reads a personal access
 * token (PAT) from DATABRICKS_TOKEN: create the PAT with the `zerobus` API scope in
 * the workspace that the Zerobus endpoint belongs to.
 *
 * The SDK calls the callback once, when the stream is created, and does not refresh
 * the headers. PAT authentication requires server-side enablement.
 */

import { ZerobusSdk, StreamConfigurationOptions, TableProperties, RecordType } from '../../wrapper';
import { requiredEnv } from '../config';

const SERVER_ENDPOINT = requiredEnv('ZEROBUS_SERVER_ENDPOINT');
// The SDK constructor requires the workspace URL, but a headers callback does not use it.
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

/**
 * Returns the token to send. A real callback might fetch it over the network; the SDK
 * waits for it with no time limit, so give such a request its own timeout, for example
 * `fetch(url, { signal: AbortSignal.timeout(10_000) })`.
 */
async function loadToken(): Promise<string> {
    return DATABRICKS_TOKEN;
}

async function main() {
    console.log('JSON Ingestion Example (headers callback)');
    console.log('='.repeat(60));

    const sdk = new ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL);

    // Configure table properties (no descriptor needed for JSON)
    const tableProperties: TableProperties = {
        tableName: TABLE_NAME
    };

    const options: StreamConfigurationOptions = {
        recordType: RecordType.Json
    };

    const stream = await sdk.createStream(
        tableProperties,
        '', // client ID: not used with a headers provider
        '', // client secret: not used with a headers provider
        options,
        {
            getHeadersCallback: async () => [
                ['authorization', `Bearer ${await loadToken()}`],
                ['x-databricks-zerobus-table-name', TABLE_NAME]
            ]
        }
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
