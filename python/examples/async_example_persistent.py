"""
Asynchronous Ingestion Example - Persistent Stream

This example creates a persistent (Eos) stream or resumes an existing one.

On the first run, the server creates a durable stream. The example saves its stream_id to a
file before it ingests any record, so a crash can't lose the ID. On a later run, the example
reads the ID from that file and resumes the same stream. It sends only the records that the
server has not committed yet, so no record is written twice.

The ID file is persistent-stream-id.txt, or the path in ZEROBUS_STREAM_ID_FILE. To resume a
specific stream instead, set ZEROBUS_PERSISTENT_STREAM_ID to its ID.

Persistent streams support JSON and protobuf records. Authentication uses OAuth or a custom
headers provider.

The API is experimental because the persistent stream API in the Rust core is in development.
"""

import asyncio
import json
import logging
import os

from example_config import required_env

from zerobus.sdk.aio import ZerobusSdk

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

SERVER_ENDPOINT = required_env("ZEROBUS_SERVER_ENDPOINT")
WORKSPACE_URL = required_env("DATABRICKS_WORKSPACE_URL")
TABLE_NAME = required_env("ZEROBUS_TABLE_NAME")
CLIENT_ID = required_env("DATABRICKS_CLIENT_ID")
CLIENT_SECRET = required_env("DATABRICKS_CLIENT_SECRET")
STREAM_ID = os.getenv("ZEROBUS_PERSISTENT_STREAM_ID")
STREAM_ID_FILE = os.getenv("ZEROBUS_STREAM_ID_FILE", "persistent-stream-id.txt")

NUM_RECORDS = 100


def saved_stream_id():
    """Return the stream ID to resume, or None to create a new stream."""
    if STREAM_ID:
        return STREAM_ID
    try:
        with open(STREAM_ID_FILE) as f:
            return f.read().strip() or None
    except FileNotFoundError:
        return None


async def open_stream(builder):
    stream_id = saved_stream_id()
    if stream_id:
        stream = await builder.resume(stream_id)
        logger.info("Resumed persistent stream %s. Committed offset at resume: %s", stream_id, stream.resume_watermark)
        return stream

    stream = await builder.build()
    # Save the ID before you ingest any record. Without it, you can't resume the stream.
    try:
        with open(STREAM_ID_FILE, "w") as f:
            f.write(stream.stream_id)
    except OSError:
        await stream.close()
        raise
    logger.info("Created persistent stream %s. Saved its ID to %s.", stream.stream_id, STREAM_ID_FILE)
    return stream


async def main():
    sdk = ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL)
    builder = sdk.persistent_stream_builder().table(TABLE_NAME).oauth(CLIENT_ID, CLIENT_SECRET).json()
    stream = await open_stream(builder)

    try:
        # Each ingest_record_offset() call uses one offset, so record i has offset i. The records up
        # to the committed offset are already in the table, so send only the rest. Sending one of
        # them again would write it as a new row.
        watermark = stream.resume_watermark
        start = 0 if watermark is None else watermark + 1

        # Queue the records, then flush once to confirm them.
        for i in range(start, NUM_RECORDS):
            await stream.ingest_record_offset(json.dumps({"device_name": f"sensor-{i}", "temp": 20 + i % 10}))
        await stream.flush()
        logger.info("Sent %d new records. All %d records are durable.", max(NUM_RECORDS - start, 0), NUM_RECORDS)
    finally:
        # Closing ends this connection only. The persistent stream stays available to resume.
        await stream.close()


if __name__ == "__main__":
    asyncio.run(main())
