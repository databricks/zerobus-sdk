"""
Synchronous Ingestion Example - Persistent Stream

This example creates a persistent (Eos) stream or resumes an existing one.

On the first run, leave ZEROBUS_PERSISTENT_STREAM_ID unset. The server creates a durable
stream, and this example prints its stream_id. Save that ID. On a later run, set
ZEROBUS_PERSISTENT_STREAM_ID to the saved ID to resume the same stream from the last offset the
server committed. Delivery into Delta stays exactly-once.

On the first run you can also set ZEROBUS_OFFSET_ID_SEED to start the new stream at that offset
instead of 0. A seed applies only to a new stream; resume() rejects it, so the variable is ignored
when ZEROBUS_PERSISTENT_STREAM_ID is set. The server must support seeds.

Persistent streams support JSON and protobuf records. Authentication uses OAuth or a custom
headers provider.

The API is experimental because the persistent stream API in the Rust core is in development.
"""

import json
import logging
import os

from example_config import required_env

from zerobus.sdk.sync import ZerobusSdk

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

SERVER_ENDPOINT = required_env("ZEROBUS_SERVER_ENDPOINT")
WORKSPACE_URL = required_env("DATABRICKS_WORKSPACE_URL")
TABLE_NAME = required_env("ZEROBUS_TABLE_NAME")
CLIENT_ID = required_env("DATABRICKS_CLIENT_ID")
CLIENT_SECRET = required_env("DATABRICKS_CLIENT_SECRET")
STREAM_ID = os.getenv("ZEROBUS_PERSISTENT_STREAM_ID")
OFFSET_ID_SEED = os.getenv("ZEROBUS_OFFSET_ID_SEED")

NUM_RECORDS = 100


def main():
    sdk = ZerobusSdk(SERVER_ENDPOINT, WORKSPACE_URL)
    builder = sdk.persistent_stream_builder().table(TABLE_NAME).oauth(CLIENT_ID, CLIENT_SECRET).json()

    if STREAM_ID:
        stream = builder.resume(STREAM_ID)
        logger.info("Resumed persistent stream %s. Committed offset at resume: %s", STREAM_ID, stream.resume_watermark)
    else:
        if OFFSET_ID_SEED is not None:
            builder.offset_id_seed(int(OFFSET_ID_SEED))
        stream = builder.build()
        logger.info("Created persistent stream %s. Save this ID to resume later.", stream.stream_id)

    try:
        # Each ingest call takes the next offset after the watermark: from 0 (or the seed) on a
        # new stream, and after the committed offset on a resume.
        first_offset = 0 if stream.resume_watermark is None else stream.resume_watermark + 1
        # Queue the records, then flush once to confirm them.
        for i in range(NUM_RECORDS):
            stream.ingest_record_offset(json.dumps({"device_name": f"sensor-{i}", "temp": 20 + i % 10}))
        stream.flush()
        logger.info("All queued records are durable; the first has offset %s", first_offset)
    finally:
        # Closing ends this connection only. The persistent stream stays available to resume.
        stream.close()


if __name__ == "__main__":
    main()
