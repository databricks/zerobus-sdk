"""
Alternative authentication methods for Zerobus streams and unary clients.

This module defines the opt-in values for the ``auth`` argument of
``create_stream``, used instead of a Databricks OAuth client_id/client_secret:
:class:`FederatedToken` authenticates with an external identity provider (for
example Entra ID), and :class:`PersonalAccessToken` with a Databricks personal
access token. ``create_unary_client`` takes one of these, or
:class:`OAuthCredentials`, as its required ``auth`` argument.
"""

import uuid
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Optional, Union

# A zero-arg callback returning the current external IdP token (e.g. an Entra ID
# JWT), either synchronously (``str``) or asynchronously (an awaitable of
# ``str``).
IdpTokenSupplier = Callable[[], Union[str, Awaitable[str]]]


@dataclass(frozen=True)
class FederatedToken:
    """Authenticate a Zerobus stream or unary client by federating an external IdP
    token, passed as the ``auth`` argument to ``create_stream`` or
    ``create_unary_client``.

    Immutable: a distinct callback is a distinct ``FederatedToken``. Because
    ``_cache_identity`` is fixed at construction and partitions the account-level
    token cache, mutating ``idp_token_supplier`` on an already-used instance would
    keep serving the first callback's cached token (the new callback only runs on
    a miss). Freezing forbids that, so build a new ``FederatedToken`` to switch
    identities.

    Args:
        idp_token_supplier: A zero-arg callable returning the current external
            IdP token as a non-empty string, synchronous (``str``) or asynchronous
            (an awaitable of ``str``; async requires the async SDK). An empty or
            whitespace-only token fails with ``NonRetriableException``. Called only when
            a fresh token must be minted, not on every request. Keep a *synchronous*
            callback fast: it runs inline and holds the interpreter (GIL) while it
            blocks, so a slow blocking one stalls the SDK for the whole IdP
            round-trip and is not interrupted by ``recovery_timeout_ms`` (for a unary client,
            ``server_lack_of_ack_timeout_ms``). This is
            true on the async SDK too — a sync callback is invoked before the
            await point, so it blocks the event loop / a worker just as it blocks
            the sync SDK. For real network I/O, use the async SDK with an
            ``async def`` callback (which the SDK awaits without holding the GIL),
            or return an already-cached token from a fast sync callback.
        databricks_client_id: The Databricks service principal client_id for
            workload identity federation, or ``None`` for account-level
            federation.
    """

    idp_token_supplier: IdpTokenSupplier
    databricks_client_id: Optional[str] = None

    # A stable per-instance identity that partitions the account-level token cache:
    # reusing one FederatedToken shares its cached exchanged token, a distinct
    # instance isolates. Kept as a stable string rather than the native handle's
    # pointer, since the handle is rebuilt per stream and a dropped pointer can be
    # reused by the allocator. Generated once per instance; unused for workload
    # identity federation, which keys by ``databricks_client_id``.
    _cache_identity: str = field(default_factory=lambda: uuid.uuid4().hex, init=False, repr=False, compare=False)


def _require_non_empty_token(token: str) -> str:
    """Return ``token`` unchanged if it is a string that is not empty or whitespace-only.

    Never echoes the token in the error. As in the Rust core, only the check strips it.
    """
    if not isinstance(token, str) or not token.strip():
        raise ValueError("personal access token must be a non-empty string")
    return token


@dataclass(frozen=True)
class PersonalAccessToken:
    """Authenticate a Zerobus stream or unary client with a Databricks personal
    access token (PAT), passed as the ``auth`` argument to ``create_stream`` or
    ``create_unary_client``.

    Private Preview: PAT authentication for Zerobus requires server-side
    enablement.

    The PAT must be created with the ``zerobus`` API scope in the workspace that the
    Zerobus endpoint belongs to. The SDK sends it as a bearer token and cannot refresh
    it: once it expires or is revoked, creating or recovering a stream, or making a
    unary call, fails with an authentication error.

    Works with ``create_stream`` and ``create_unary_client``. Persistent streams take
    the token through ``PersistentStreamBuilder.personal_access_token`` instead.
    Arrow Flight streams do not support PAT authentication yet. ``ZerobusSdk`` still
    needs the workspace URL, but PAT authentication does not use it.

    The token is left out of ``repr()``, so printing or logging the object does not
    reveal it.

    Args:
        token: The personal access token. Must be a string that is not empty or
            whitespace-only. The SDK does not strip it.

    Raises:
        ValueError: If ``token`` is empty, whitespace-only, or not a string.
    """

    token: str = field(repr=False)

    def __post_init__(self) -> None:
        _require_non_empty_token(self.token)


@dataclass(frozen=True)
class OAuthCredentials:
    """Authenticate a unary client with Databricks OAuth client credentials, passed as
    the ``auth`` argument to ``create_unary_client``.

    The client secret is left out of ``repr()``, so printing or logging the object
    does not reveal it.

    Args:
        client_id: The OAuth client ID of the service principal.
        client_secret: The OAuth client secret of the service principal.

    Raises:
        ValueError: If either value is not a string, or is empty or whitespace-only.
            The SDK does not strip valid values.
    """

    client_id: str
    client_secret: str = field(repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.client_id, str) or not self.client_id.strip():
            raise ValueError("client_id must be a non-empty string")
        if not isinstance(self.client_secret, str) or not self.client_secret.strip():
            raise ValueError("client_secret must be a non-empty string")


__all__ = [
    "FederatedToken",
    "IdpTokenSupplier",
    "OAuthCredentials",
    "PersonalAccessToken",
]
