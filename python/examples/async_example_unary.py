"""
Asynchronous Ingestion Example - Unary Client

This example sends JSON batches with a unary client, without opening a stream.
Each ingest_records() call sends one batch in one request and returns once the
server confirms the records are durable. There are no offsets, flush() or close().

Use a unary client for sparse traffic, such as a few batches per minute. For
continuous or high-volume ingestion, use a stream: it keeps many records in
flight, while each unary call waits for the server.

Delivery is at-least-once: with recovery on (the default), a retried batch can
be written more than once. Set recovery=False in UnaryClientOptions to disable
automatic retries. After an error that follows the send, it is unknown whether
the batch was written, and sending it again can write it twice. A cancelled call
leaves the same doubt.

Record format: JSON. Each record is JSON text or a JSON-serializable value, and
must be one JSON object.

Authentication: OAuth 2.0 client credentials. create_unary_client also accepts
PersonalAccessToken, FederatedToken, or a HeadersProvider instance as auth.
"""

import asyncio
import logging

from example_config import required_env

from zerobus.sdk.aio import ZerobusSdk
from zerobus.sdk.shared import OAuthCredentials, UnaryClientOptions

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


SERVER_ENDPOINT = required_env("ZEROBUS_SERVER_ENDPOINT")
WORKSPACE_URL = required_env("DATABRICKS_WORKSPACE_URL")
TABLE_NAME = required_env("ZEROBUS_TABLE_NAME")
CLIENT_ID = required_env("DATABRICKS_CLIENT_ID")
CLIENT_SECRET = required_env("DATABRICKS_CLIENT_SECRET")

BATCH_SIZE = 50


def create_sample_json_record(index):
    """Create a sample record as a dict. A JSON string is accepted as well."""
    return {
        "device_name": f"sensor-{index % 10}",
        "temp": 20 + (index % 15),
        "humidity": 50 + (index % 40),
    }


async def main():
    print("Starting asynchronous unary ingestion example (JSON)...")
    print("=" * 60)

    sdk = ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL, application_name="my-app/1.0")

    # Create the client once per table and reuse it. Nothing is sent until the first call.
    options = UnaryClientOptions(recovery_retries=4, server_lack_of_ack_timeout_ms=60000)
    client = await sdk.create_unary_client(TABLE_NAME, OAuthCredentials(CLIENT_ID, CLIENT_SECRET), options)
    logger.info("Unary client created for %s", TABLE_NAME)

    # One call for the whole batch; it returns once all records are durable.
    batch = [create_sample_json_record(i) for i in range(BATCH_SIZE)]
    await client.ingest_records(batch)
    logger.info("Batch of %d records is durable", len(batch))

    # Low-volume only: one record per call waits for one server round trip each.
    await client.ingest_record(create_sample_json_record(BATCH_SIZE))
    logger.info("Single record is durable")

    print("=" * 60)
    print(f"Ingested {BATCH_SIZE + 1} records")


if __name__ == "__main__":
    asyncio.run(main())
