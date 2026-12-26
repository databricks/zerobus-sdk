"""
Sync Python SDK for the Zerobus service (Rust-backed).

This module provides high-performance synchronous ingestion backed by a Rust core.
"""

from zerobus.sdk.sync.zerobus_sdk import (
    HeadersProvider,
    LastStreamError,
    NonRetriableException,
    OAuthToken,
    PersistentStream,
    PersistentStreamBuilder,
    RecordAcknowledgment,
    RecordType,
    StreamConfigurationOptions,
    StreamStats,
    TableProperties,
    UnaryClient,
    UnaryClientOptions,
    UnaryIngestResult,
    ZerobusArrowStream,
    ZerobusException,
    ZerobusSdk,
    ZerobusStream,
    get_token,
)

__all__ = [
    "ZerobusSdk",
    "PersistentStream",
    "PersistentStreamBuilder",
    "ZerobusStream",
    "ZerobusArrowStream",
    "RecordAcknowledgment",
    "TableProperties",
    "StreamConfigurationOptions",
    "StreamStats",
    "LastStreamError",
    "UnaryClient",
    "UnaryClientOptions",
    "UnaryIngestResult",
    "RecordType",
    "HeadersProvider",
    "OAuthToken",
    "get_token",
    "ZerobusException",
    "NonRetriableException",
]
