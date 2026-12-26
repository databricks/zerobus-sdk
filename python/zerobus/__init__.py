"""
Databricks Zerobus Ingest SDK for Python.

High-performance SDK for ingesting records into Databricks tables via the Zerobus service.
This version is backed by a Rust core for optimal performance while maintaining a Pythonic API.

Example (Sync):
    >>> import os
    >>> from zerobus import ZerobusSdk, TableProperties, AckCallback
    >>> server_endpoint = os.environ["ZEROBUS_SERVER_ENDPOINT"]
    >>> workspace_url = os.environ["DATABRICKS_WORKSPACE_URL"]
    >>>
    >>> # Define a custom callback
    >>> class MyCallback(AckCallback):
    ...     def on_ack(self, offset):
    ...         print(f"Submission acknowledged at offset {offset}")
    >>>
    >>> sdk = ZerobusSdk(
    ...     host=server_endpoint,
    ...     unity_catalog_url=workspace_url,
    ...     application_name="my-app/1.0",  # optional
    ... )
    >>>
    >>> props = TableProperties("catalog.schema.table")
    >>> stream = sdk.create_stream(
    ...     client_id="your-client-id",
    ...     client_secret="your-client-secret",
    ...     table_properties=props
    ... )
    >>>
    >>> # New optimized API
    >>> offset = stream.ingest_record_offset('{"value": "data"}')
    >>> stream.flush()
    >>> stream.close()

Example (Async):
    >>> import asyncio
    >>> import os
    >>> from zerobus.sdk.aio import ZerobusSdk, TableProperties
    >>> server_endpoint = os.environ["ZEROBUS_SERVER_ENDPOINT"]
    >>> workspace_url = os.environ["DATABRICKS_WORKSPACE_URL"]
    >>>
    >>> async def main():
    ...     sdk = ZerobusSdk(
    ...         host=server_endpoint,
    ...         unity_catalog_url=workspace_url,
    ...         application_name="my-app/1.0",
    ...     )
    ...     props = TableProperties("catalog.schema.table")
    ...     stream = await sdk.create_stream(
    ...         client_id="your-client-id",
    ...         client_secret="your-client-secret",
    ...         table_properties=props,
    ...     )
    ...     offset = await stream.ingest_record_offset('{"value": "data"}')
    ...     await stream.flush()
    ...     await stream.close()
    >>>
    >>> asyncio.run(main())
"""

# Import from Rust core
import zerobus._zerobus_core as _core
from zerobus.sdk.shared.arrow import ArrowStreamConfigurationOptions, IPCCompression
from zerobus.sdk.shared.auth import FederatedToken, OAuthCredentials, PersonalAccessToken
from zerobus.sdk.shared.config import UnaryClientOptions
from zerobus.sdk.shared.oauth import OAuthToken
from zerobus.sdk.sync import UnaryClient, ZerobusArrowStream, ZerobusSdk, ZerobusStream, get_token

__version__ = "1.6.1"

# Re-export common types
TableProperties = _core.TableProperties
StreamConfigurationOptions = _core.StreamConfigurationOptions
StreamStats = _core.StreamStats
LastStreamError = _core.LastStreamError
RecordType = _core.RecordType
AckCallback = _core.AckCallback
ZerobusException = _core.ZerobusException
NonRetriableException = _core.NonRetriableException
HeadersProvider = _core.HeadersProvider
RecordAcknowledgment = _core.sync.RecordAcknowledgment
UnaryIngestResult = _core.UnaryIngestResult

__all__ = [
    # Sync SDK (default)
    "ZerobusSdk",
    "ZerobusStream",
    # Arrow
    "ZerobusArrowStream",
    "ArrowStreamConfigurationOptions",
    "IPCCompression",
    "RecordAcknowledgment",
    # Common types
    "TableProperties",
    "StreamConfigurationOptions",
    "StreamStats",
    "LastStreamError",
    "UnaryClient",
    "UnaryClientOptions",
    "UnaryIngestResult",
    "RecordType",
    "AckCallback",
    # Authentication
    "HeadersProvider",
    "FederatedToken",
    "PersonalAccessToken",
    "OAuthCredentials",
    "OAuthToken",
    "get_token",
    # Exceptions
    "ZerobusException",
    "NonRetriableException",
    # Version
    "__version__",
]
