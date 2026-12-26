"""
Shared utilities for Zerobus SDK.

This module provides Python wrappers around Rust types with comprehensive
documentation and type hints.
"""

# Re-export Rust types that don't need wrappers
from zerobus._zerobus_core import (
    HeadersProvider,
    LastStreamError,
    NonRetriableException,
    RecordType,
    StreamStats,
    TableProperties,
    UnaryIngestResult,
    ZerobusException,
)

# Import Python wrappers with documentation
from zerobus.sdk.shared.auth import FederatedToken, IdpTokenSupplier, OAuthCredentials, PersonalAccessToken
from zerobus.sdk.shared.config import AckCallback, StreamConfigurationOptions, UnaryClientOptions
from zerobus.sdk.shared.oauth import OAuthToken

__all__ = [
    "AckCallback",
    "FederatedToken",
    "HeadersProvider",
    "IdpTokenSupplier",
    "LastStreamError",
    "NonRetriableException",
    "OAuthCredentials",
    "OAuthToken",
    "PersonalAccessToken",
    "RecordType",
    "StreamConfigurationOptions",
    "StreamStats",
    "TableProperties",
    "UnaryClientOptions",
    "UnaryIngestResult",
    "ZerobusException",
]
