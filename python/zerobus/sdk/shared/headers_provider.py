"""
Headers provider for custom authentication.

This module re-exports HeadersProvider from the Rust core for backward compatibility.
A user-agent value returned by a HeadersProvider is sent before the SDK value
in the same header. A user-agent from a headers provider must also be ASCII.
The SDK cannot check it, and the server drops a non-ASCII user-agent.
If it holds a producer/ token, the server uses that token, not the one set
with producer_id.

Note: The Rust SDK handles OAuth authentication internally by default.
Only use HeadersProvider if you need custom authentication.
"""

# Re-export from Rust core
from zerobus._zerobus_core import HeadersProvider

__all__ = [
    "HeadersProvider",
]
