"""
Asynchronous Ingestion Example - Multiplexed Stream (Beta)

This example opens a multiplexed stream: several sub-streams to one table, with records
distributed round-robin across them. Use it when one stream is the throughput bottleneck and
global ordering is not required. Records keep their order within a sub-stream, but there is no
order across sub-streams.

Each ingest call returns a message ID: an opaque int that identifies the sub-stream and the
record's position in it. Message IDs are not ordered and may be negative. Confirm durability
with flush(), not by waiting on each message ID.

Multiplexed streams support JSON, protobuf, and Avro records. Pass auth as OAuth, a
HeadersProvider (or any object with a get_headers() method), a FederatedToken, or a
PersonalAccessToken. Options go in MultiplexedStreamOptions, whose ack_callback takes a
MultiplexedAckCallback that receives message IDs.
"""

import asyncio
import logging
import threading

# Import the generated protobuf module
import record_pb2
from example_config import required_env

from zerobus import MultiplexedAckCallback, MultiplexedStreamOptions, OAuth, TableProperties
from zerobus.sdk.aio import ZerobusSdk

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

SERVER_ENDPOINT = required_env("ZEROBUS_SERVER_ENDPOINT")
WORKSPACE_URL = required_env("DATABRICKS_WORKSPACE_URL")
TABLE_NAME = required_env("ZEROBUS_TABLE_NAME")
CLIENT_ID = required_env("DATABRICKS_CLIENT_ID")
CLIENT_SECRET = required_env("DATABRICKS_CLIENT_SECRET")

STREAM_COUNT = 4
NUM_RECORDS = 1000
BATCH_SIZE = 100


class CountingCallback(MultiplexedAckCallback):
    """Counts acknowledged submissions. Sub-streams may call it concurrently, so it locks."""

    def __init__(self):
        super().__init__()
        self._lock = threading.Lock()
        self.acked = 0

    def on_ack(self, message_id: int) -> None:
        with self._lock:
            self.acked += 1

    def on_error(self, message_id: int, error_message: str) -> None:
        logger.error("Message %d failed: %s", message_id, error_message)


async def main():
    sdk = ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL)
    callback = CountingCallback()
    stream = await sdk.create_multiplexed_stream(
        TableProperties(TABLE_NAME, record_pb2.AirQuality.DESCRIPTOR),
        OAuth(CLIENT_ID, CLIENT_SECRET),
        STREAM_COUNT,
        # A budget for the whole stream: each sub-stream gets max_inflight_records // STREAM_COUNT.
        options=MultiplexedStreamOptions(max_inflight_records=100_000, ack_callback=callback),
    )
    logger.info("Opened a multiplexed stream with %d sub-streams", STREAM_COUNT)

    try:
        # Queue the records, then flush once to confirm them on every sub-stream.
        for i in range(NUM_RECORDS):
            await stream.ingest_record(record_pb2.AirQuality(device_name=f"sensor-{i}", temp=20 + i % 10, humidity=50))
        await stream.flush()
        logger.info("%d records are durable", NUM_RECORDS)

        # A batch lands on one sub-stream, and one message ID covers it.
        for start in range(0, NUM_RECORDS, BATCH_SIZE):
            batch = [
                record_pb2.AirQuality(device_name=f"sensor-batch-{i}", temp=20 + i % 10, humidity=50)
                for i in range(start, start + BATCH_SIZE)
            ]
            await stream.ingest_records(batch)
        await stream.flush()
        logger.info("%d batched records are durable", NUM_RECORDS)
    finally:
        await stream.close()

    # close() waits at most callback_max_wait_time_ms for in-flight callbacks. Each single record
    # and each batch is one submission.
    logger.info("The callback saw %d acknowledged submissions", callback.acked)
    # Records that were never acknowledged stay available after close, so they can be
    # ingested into a new stream. After a successful flush and close, there are none.
    logger.info("Unacknowledged records after close: %d", len(list(await stream.get_unacked_records())))


if __name__ == "__main__":
    asyncio.run(main())
