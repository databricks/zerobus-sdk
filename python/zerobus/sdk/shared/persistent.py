"""
Builder for persistent (Eos) streams, shared by the sync and async SDKs.

A persistent stream records its identity and committed offset on the server. After a
restart, ``resume(stream_id)`` opens the same stream and delivery into Delta stays
exactly-once. This is a first open, not an automatic reconnect of an established stream.
The sync and async builders in ``zerobus.sdk.sync`` and ``zerobus.sdk.aio`` add the
``build()`` and ``resume()`` methods.

Persistent streams support the JSON and protobuf record formats, with OAuth, a personal
access token, or a custom headers provider for authentication. The Avro format and
external-IdP federation are not supported.
"""

from typing import Any, Optional, Union

import zerobus._zerobus_core as _core
from zerobus.sdk.shared.auth import PersonalAccessToken, _require_non_empty_token

_MAX_U32 = 2**32 - 1
_MAX_I64 = 2**63 - 1
_MAX_OFFSET_ID_SEED = 2**62


def _int_in_range(name: str, value: int, maximum: int = _MAX_I64, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise ValueError(f"{name} must be an integer between {minimum} and {maximum}")
    return value


class _PersistentStreamBuilderBase:
    """Collects the settings of a persistent stream. Setters return the builder."""

    def __init__(self, native_sdk):
        self._sdk = native_sdk
        self._table_name: Optional[str] = None
        self._client_id: Optional[str] = None
        self._client_secret: Optional[str] = None
        self._headers_provider = None
        self._personal_access_token: Optional[str] = None
        self._descriptor: Any = None
        self._json = False
        self._settings = {}

    def table(self, table_name: str):
        """Set the fully qualified Unity Catalog table name (``catalog.schema.table``)."""
        self._table_name = table_name
        return self

    def _clear_auth(self) -> None:
        self._client_id = self._client_secret = None
        self._headers_provider = None
        self._personal_access_token = None

    def oauth(self, client_id: str, client_secret: str):
        """Authenticate with OAuth client credentials. Replaces an earlier authentication setter."""
        self._clear_auth()
        self._client_id = client_id
        self._client_secret = client_secret
        return self

    def headers_provider(self, provider):
        """Authenticate with a custom ``HeadersProvider``. Replaces an earlier authentication setter."""
        self._clear_auth()
        self._headers_provider = provider
        return self

    def personal_access_token(self, token: Union[str, PersonalAccessToken]):
        """Authenticate with a Databricks personal access token (PAT).

        Private Preview: PAT authentication for Zerobus requires server-side
        enablement.

        The PAT must be created with the ``zerobus`` API scope in the workspace that the
        Zerobus endpoint belongs to; see ``PersonalAccessToken``. Replaces an earlier
        authentication setter.

        The SDK cannot refresh the token. Once it expires, call ``resume(stream_id)``
        on a new builder that has a fresh token.

        Args:
            token: The token string, or a ``PersonalAccessToken`` wrapping it.

        Raises:
            ValueError: If ``token`` is empty or whitespace-only, or neither a
                string nor a ``PersonalAccessToken``.
        """
        if isinstance(token, PersonalAccessToken):
            token = token.token
        token = _require_non_empty_token(token)
        self._clear_auth()
        self._personal_access_token = token
        return self

    def json(self):
        """Select the JSON record format."""
        self._json = True
        self._descriptor = None
        return self

    def compiled_proto(self, descriptor):
        """Select the protobuf record format.

        Args:
            descriptor: The serialized ``FileDescriptorProto`` as ``bytes``, or a protobuf
                ``Descriptor`` object, as accepted by ``TableProperties``.
        """
        self._descriptor = descriptor
        self._json = False
        return self

    def recovery(self, enabled: bool):
        """Enable or disable automatic reconnects after an established stream is lost.

        When ``create_retries`` is unset, this also determines whether the first open
        is retried, up to ``recovery_retries`` times. An explicit ``create_retries``
        controls first-open retries regardless of this setting.
        """
        if not isinstance(enabled, bool):
            raise ValueError("recovery must be a bool")
        self._settings["recovery"] = enabled
        return self

    def recovery_timeout_ms(self, ms: int):
        """Set the timeout in milliseconds for each recovery attempt."""
        self._settings["recovery_timeout_ms"] = _int_in_range("recovery_timeout_ms", ms)
        return self

    def recovery_backoff_ms(self, ms: int):
        """Set the base backoff time in milliseconds between retries.

        Each wait is this value plus random jitter of up to the same amount, so it lies
        between this value and twice this value. A longer server RetryInfo delay, or a
        token endpoint's Retry-After after a 408 or 429 (honored up to 60 s), takes the
        place of this value in both, so a 60 s delay waits 60 to 120 s.
        """
        self._settings["recovery_backoff_ms"] = _int_in_range("recovery_backoff_ms", ms)
        return self

    def recovery_retries(self, n: int):
        """Set the maximum reconnect retries after an established stream is lost.

        When ``create_retries`` is unset and ``recovery`` is enabled, this also bounds
        first-open retries. When recovery is disabled, there are no reconnects, and an
        unset ``create_retries`` means no first-open retries.
        """
        self._settings["recovery_retries"] = _int_in_range("recovery_retries", n, _MAX_U32)
        return self

    def create_retries(self, n: int):
        """Set the maximum retries for the first open of a stream.

        Both ``build()`` and ``resume()`` are first opens. The corresponding options on
        regular and Arrow streams also apply to stream creation and recreation.
        When unset (the default), the first open is retried up to ``recovery_retries``
        times while ``recovery`` is enabled, and not at all when it is disabled. Setting
        it to ``n`` retries the first open up to ``n`` times whether or not ``recovery``
        is enabled. Other non-retryable errors are not retried. While the first open has
        at least one retry, one auth rejection is retried once after the credential is
        refreshed (not with a personal access token, which can't be refreshed), and that
        retry uses one of the retries; with ``0`` an auth rejection is not retried.
        Reconnects after an established stream is lost still follow ``recovery`` and
        ``recovery_retries``.

        A retry of ``build()`` is not idempotent: if the server creates the stream but
        the response is lost, the retry creates a second stream that is never returned.
        A retry of ``resume()`` reuses the stream id and is safe. Use ``create_retries(0)``
        to keep ``build()`` to one attempt. It also makes ``resume()`` on the same builder a
        single attempt, so call ``resume()`` on a builder without it.

        Args:
            n: Number of first-open retries, an integer from 0 to 4294967295.

        Raises:
            TypeError: If ``n`` is not an ``int`` (a ``bool`` is not accepted).
            ValueError: If ``n`` is outside that range.
        """
        # A bool is an int subclass in Python but is not a retry count.
        if isinstance(n, bool) or not isinstance(n, int):
            raise TypeError("create_retries must be an int")
        if not 0 <= n <= _MAX_U32:
            raise ValueError(f"create_retries must be an integer between 0 and {_MAX_U32}")
        self._settings["create_retries"] = n
        return self

    def offset_id_seed(self, seed: int):
        """Set the offset of the first record of a new stream. Applies only to ``build()``.

        Without it, a new stream numbers its ingest calls from 0. With it, the first ingest
        call gets offset ``seed`` and each later call the next offset, so the offsets can
        follow a gap-free numbering your source already has; a batch from
        ``ingest_records_offset()`` takes one offset for all its records. A seed above 0 makes
        ``resume_watermark`` ``seed - 1`` on the new stream. A server without seed support
        ignores a seed above 0, and the stream then fails on its first record.

        ``resume()`` rejects this setting, even when ``seed`` is 0, because a resumed stream
        continues after its committed offset, so call ``resume()`` on a builder without it.

        Args:
            seed: The offset of the first record, an integer from 0 to 2^62.

        Raises:
            TypeError: If ``seed`` is not an ``int`` (a ``bool`` is not accepted).
            ValueError: If ``seed`` is outside 0 to 2^62.
        """
        if isinstance(seed, bool) or not isinstance(seed, int):
            raise TypeError("offset_id_seed must be an int")
        if not 0 <= seed <= _MAX_OFFSET_ID_SEED:
            raise ValueError(f"offset_id_seed must be from 0 to 2^62, got {seed}")
        self._settings["offset_id_seed"] = seed
        return self

    def server_lack_of_ack_timeout_ms(self, ms: int):
        """Set the timeout in milliseconds for server acknowledgment. Must be at least 1.

        A value of 0 raises ValueError here.
        """
        self._settings["server_lack_of_ack_timeout_ms"] = _int_in_range("server_lack_of_ack_timeout_ms", ms, minimum=1)
        return self

    def flush_timeout_ms(self, ms: int):
        """Set the timeout in milliseconds for flush operations."""
        self._settings["flush_timeout_ms"] = _int_in_range("flush_timeout_ms", ms)
        return self

    def max_inflight_requests(self, n: int):
        """Set the maximum number of in-flight requests. Must be at least 1.

        A value above 9,223,372,036,854,775,807 raises ValueError here. A value
        above 576,460,752,303,423,487 on 64-bit targets (268,435,455 on 32-bit
        targets) makes stream creation raise a non-retryable error, and so
        does a value below the maximum whose memory cannot be reserved. On
        Linux, the OS can still kill the process later if it overcommits
        memory.
        """
        self._settings["max_inflight_requests"] = _int_in_range("max_inflight_requests", n, minimum=1)
        return self

    def max_ingest_payload_bytes(self, n: int):
        """Set the maximum total encoded record size in bytes for one ingest call.

        Must be at least 1: a value of 0 raises ValueError here.
        """
        self._settings["max_ingest_payload_bytes"] = _int_in_range("max_ingest_payload_bytes", n, minimum=1)
        return self

    def ack_callback(self, callback):
        """Set an ``AckCallback`` that runs when the server acknowledges an ingest."""
        self._settings["ack_callback"] = callback
        return self

    def callback_max_wait_time_ms(self, ms: Optional[int]):
        """Set the maximum wait in milliseconds for callbacks after close. ``None`` waits without limit."""
        if ms is not None:
            _int_in_range("callback_max_wait_time_ms", ms)
        self._settings["callback_max_wait_time_ms_set"] = True
        self._settings["callback_max_wait_time_ms"] = ms
        return self

    def _native_args(self):
        """Validate the collected settings and return the arguments of the native open call."""
        if not self._table_name:
            raise ValueError("table is required: call table(...) before build() or resume()")
        has_oauth = self._client_id is not None or self._client_secret is not None
        if has_oauth and (self._client_id is None or self._client_secret is None):
            raise ValueError("oauth requires both client_id and client_secret")
        auth_methods = (has_oauth, self._headers_provider is not None, self._personal_access_token is not None)
        if sum(auth_methods) != 1:
            raise ValueError(
                "authentication is required: call exactly one of oauth(...), headers_provider(...), "
                "or personal_access_token(...)"
            )
        if self._descriptor is None and not self._json:
            raise ValueError("record format is required: call json() or compiled_proto(...)")

        table_properties = _core.TableProperties(self._table_name, self._descriptor)
        settings = _core.PersistentStreamSettings(
            client_id=self._client_id,
            client_secret=self._client_secret,
            headers_provider=self._headers_provider,
            personal_access_token=self._personal_access_token,
            **self._settings,
        )
        return table_properties, settings

    @staticmethod
    def _check_stream_id(stream_id: str) -> str:
        if not isinstance(stream_id, str) or not stream_id:
            raise ValueError("stream_id must be a non-empty string")
        return stream_id
