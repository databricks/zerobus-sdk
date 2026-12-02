"""Type stubs for _zerobus_core Rust module."""

from typing import Any, Awaitable, Callable, List, Optional, Tuple, Union

from typing_extensions import Self

# =============================================================================
# COMMON TYPES
# =============================================================================

class RecordType:
    """Type of records to ingest into the stream."""

    value: int
    UNSPECIFIED: RecordType
    PROTO: RecordType
    JSON: RecordType
    AVRO: RecordType

    def __int__(self) -> int: ...
    def __eq__(self, other: Self) -> bool: ...
    def __repr__(self) -> str: ...

class TableProperties:
    """Table properties for the stream."""

    # Readable attributes (getters). descriptor_proto is a constructor-only param
    # (no getter), so it is intentionally not listed here.
    table_name: str
    # Avro writer schema (JSON); mutually exclusive with descriptor_proto
    avro_schema: Optional[str]
    # Record format this stream will use: "proto", "json", or "avro"
    record_format: str

    def __init__(
        self,
        table_name: str,
        descriptor_proto: Optional[Union[bytes, Any]] = None,
        avro_schema: Optional[str] = None,
    ) -> None:
        """
        Create table properties.

        Args:
            table_name: Fully qualified table name (catalog.schema.table)
            descriptor_proto: Protocol buffer descriptor - can be:
                - bytes: Serialized FileDescriptorProto
                - Descriptor: Protobuf Descriptor object (e.g., MyMessage.DESCRIPTOR)
                - None: For JSON mode (no descriptor needed)
            avro_schema: Avro writer schema (JSON string); mutually exclusive with descriptor_proto
        """
        ...

    def __repr__(self) -> str: ...

class AckCallback:
    """
    Base class for logical ingest submission acknowledgment callbacks.

    Subclass this in Python to create custom callbacks that are invoked
    once per successfully queued logical ingest submission that later
    acknowledges or fails. A batch that is accepted by the stream produces
    one callback, not one callback per record in the batch. Pre-queue
    validation, size, type, and closed-stream failures raise immediately
    and do not generate a callback. ``close()`` waits at most
    ``callback_max_wait_time_ms`` (default 5000) for in-flight callbacks,
    so a callback per queued submission is not guaranteed if that budget
    expires.

    Example:
        class MyCallback(AckCallback):
            def on_ack(self, offset: int):
                print(f"Submission acknowledged at offset {offset}")

            def on_error(self, offset: int, error_message: str):
                print(f"Submission at offset {offset} failed: {error_message}")
    """

    def __init__(self) -> None: ...
    def on_ack(self, offset: int) -> None:
        """
        Called when a logical ingest submission is acknowledged by the server.

        Args:
            offset: The offset of the acknowledged submission
        """
        ...

    def on_error(self, offset: int, error_message: str) -> None:
        """
        Called when a logical ingest submission encounters an error.

        Args:
            offset: The offset of the failed submission
            error_message: Description of the error
        """
        ...

class MultiplexedAckCallback:
    """
    Base class for multiplexed stream (Beta) acknowledgment callbacks.

    Subclass this in Python and pass an instance as ``MultiplexedStreamOptions.ack_callback``.
    One instance is shared by every sub-stream, so its methods may be called concurrently.
    Each method receives the message ID that the ingest call returned. A batch is one logical
    submission and produces one callback. As with ``AckCallback``, ``close()`` waits at most
    ``callback_max_wait_time_ms`` for in-flight callbacks.

    Example:
        class MyCallback(MultiplexedAckCallback):
            def on_ack(self, message_id: int):
                print(f"Message {message_id} acknowledged")

            def on_error(self, message_id: int, error_message: str):
                print(f"Message {message_id} failed: {error_message}")
    """

    def __init__(self) -> None: ...
    def on_ack(self, message_id: int) -> None:
        """
        Called when a logical ingest submission is acknowledged by the server.

        Args:
            message_id: The message ID that the ingest call returned
        """
        ...

    def on_error(self, message_id: int, error_message: str) -> None:
        """
        Called when a logical ingest submission encounters an error.

        Args:
            message_id: The message ID that the ingest call returned
            error_message: Description of the error
        """
        ...

class StreamConfigurationOptions:
    """
    Configuration options for the stream.

    All parameters are optional and will use defaults if not specified.
    """

    max_inflight_records: int
    """Maximum number of records that can be sent to the server before waiting for acknowledgment (default: 1000000)"""

    recovery: bool
    """Whether to enable automatic recovery of the stream in case of failure (default: True)"""

    recovery_timeout_ms: int
    """Timeout for stream recovery in milliseconds for one attempt (default: 15000)"""

    recovery_backoff_ms: int
    """Backoff time in milliseconds between recovery attempts (default: 2000)"""

    recovery_retries: int
    """Number of retries for stream recovery (default: 4)"""

    server_lack_of_ack_timeout_ms: int
    """Number of ms in which, if we do not receive an acknowledgement, the server is considered unresponsive (default: 60000)"""

    flush_timeout_ms: int
    """Timeout for flushing the stream in milliseconds (default: 300000)"""

    record_type: RecordType
    """Optional record format; when not UNSPECIFIED it must match the format inferred from TableProperties (default: RecordType.UNSPECIFIED)"""

    stream_paused_max_wait_time_ms: Optional[int]
    """Maximum time in milliseconds to wait during graceful stream close (default: None - wait for full server duration)"""

    callback_max_wait_time_ms: Optional[int]
    """Maximum time in milliseconds to wait for callbacks to finish after calling close() (default: 5000)"""

    ack_callback: Optional[AckCallback]
    """Callback invoked once per successfully queued ingest submission that later acknowledges or fails (default: None)"""

    def __init__(
        self,
        max_inflight_records: int = 1000000,
        recovery: bool = True,
        recovery_timeout_ms: int = 15000,
        recovery_backoff_ms: int = 2000,
        recovery_retries: int = 4,
        server_lack_of_ack_timeout_ms: int = 60000,
        flush_timeout_ms: int = 300000,
        record_type: RecordType = ...,
        stream_paused_max_wait_time_ms: Optional[int] = None,
        callback_max_wait_time_ms: Optional[int] = 5000,
        ack_callback: Optional[AckCallback] = None,
    ) -> None:
        """
        Create stream configuration options.

        Args:
            max_inflight_records: Maximum number of unacknowledged records (default: 1000000)
            recovery: Enable automatic stream recovery (default: True)
            recovery_timeout_ms: Recovery operation timeout in ms (default: 15000)
            recovery_backoff_ms: Delay between recovery attempts in ms (default: 2000)
            recovery_retries: Maximum number of recovery attempts (default: 4)
            server_lack_of_ack_timeout_ms: Server acknowledgment timeout in ms (default: 60000)
            flush_timeout_ms: Flush operation timeout in ms (default: 300000)
            record_type: Optional record format; must match the format inferred from TableProperties when not UNSPECIFIED (default: RecordType.UNSPECIFIED)
            stream_paused_max_wait_time_ms: Max wait time during graceful close in ms (default: None)
            callback_max_wait_time_ms: Max wait time for callbacks after close in ms (default: 5000)
            ack_callback: Callback invoked once per successfully queued ingest submission that later acknowledges or fails (default: None)
        """
        ...

    def __repr__(self) -> str: ...

class MultiplexedStreamOptions(StreamConfigurationOptions):
    """Options for a multiplexed stream (Beta).

    The same fields as ``StreamConfigurationOptions``, except that ``ack_callback`` takes a
    ``MultiplexedAckCallback`` (any other type raises ``TypeError``), shared by every
    sub-stream. ``max_inflight_records`` is a budget for the whole stream: each sub-stream gets
    ``max_inflight_records // stream_count``, so it must be at least ``stream_count``. A plain
    ``StreamConfigurationOptions`` with ``ack_callback`` set is rejected for multiplexed
    streams. Passed to ``create_stream`` without ``ack_callback``, it acts as a plain
    ``StreamConfigurationOptions``; with one, ``create_stream`` raises ``ValueError``.
    """

    ack_callback: Optional[MultiplexedAckCallback]  # type: ignore[assignment]

    def __init__(self, **kwargs: Any) -> None: ...

class PersistentStreamSettings:
    """Settings collected by ``PersistentStreamBuilder``. Internal; not for direct use."""

    def __init__(
        self,
        client_id: Optional[str] = None,
        client_secret: Optional[str] = None,
        headers_provider: Optional[Any] = None,
        personal_access_token: Optional[str] = None,
        recovery: Optional[bool] = None,
        recovery_timeout_ms: Optional[int] = None,
        recovery_backoff_ms: Optional[int] = None,
        recovery_retries: Optional[int] = None,
        server_lack_of_ack_timeout_ms: Optional[int] = None,
        flush_timeout_ms: Optional[int] = None,
        max_inflight_requests: Optional[int] = None,
        max_ingest_payload_bytes: Optional[int] = None,
        ack_callback: Optional[AckCallback] = None,
        callback_max_wait_time_ms_set: bool = False,
        callback_max_wait_time_ms: Optional[int] = None,
    ) -> None: ...

# =============================================================================
# EXCEPTIONS
# =============================================================================

class ZerobusException(Exception):
    """Base class for all exceptions in the Zerobus SDK.

    Retryable failures (network issues, temporary server errors) are raised as this type.
    """

    ...

class NonRetriableException(ZerobusException):
    """Indicates a non-retriable error has occurred."""

    ...

# =============================================================================
# AUTHENTICATION
# =============================================================================

class HeadersProvider:
    """
    Base class for custom authentication headers (subclassable from Python).

    For custom authentication, subclass this and implement get_headers().
    For standard OAuth 2.0, use the client_id/client_secret parameters
    in create_stream() - OAuth is handled internally by the Rust SDK.
    """

    def __init__(self) -> None: ...
    def get_headers(self) -> List[Tuple[str, str]]:
        """
        Return authentication headers as a list of (key, value) tuples.

        Must include:
        - ("authorization", "Bearer <token>")
        - ("x-databricks-zerobus-table-name", "<table_name>")
        """
        ...

    def invalidate(self) -> None:
        """Optional hook to drop cached auth state after the server rejects a token.

        The default is a no-op. Override it in a subclass that caches credentials
        so a rejected token is re-fetched on the next get_headers() call.
        """
        ...

class IdpSupplier:
    """
    Opaque, short-lived handle wrapping one external-IdP token supplier.

    Rebuilt per create_stream from a FederatedToken's idp_token_supplier callback
    and bound to that SDK's event loop and sync/async policy (via allow_async).
    Cross-stream cache sharing is preserved by cache_identity, the owning
    FederatedToken's stable per-instance id, which partitions the account-level
    token cache. Managed internally by the SDK; not constructed directly by user
    code.
    """

    def __init__(
        self,
        idp_token_supplier: Callable[[], Union[str, Awaitable[str]]],
        allow_async: bool,
        cache_identity: str,
    ) -> None: ...

# =============================================================================
# SYNC SDK
# =============================================================================

class sync:
    """Synchronous Zerobus SDK."""

    class RecordAcknowledgment:
        """Future-like object for waiting on record acknowledgment."""

        def wait_for_ack(self, timeout_sec: Optional[float] = None) -> int:
            """
            Wait for the acknowledgment and return the offset ID.

            Args:
                timeout_sec: Optional timeout in seconds

            Returns:
                The offset ID of the acknowledged record

            Raises:
                RuntimeError: If called more than once
            """
            ...

        def is_done(self) -> bool:
            """Check if the acknowledgment is done."""
            ...

    class ZerobusStream:
        """Manages a single, stateful stream for ingesting records."""

        def ingest_record(self, payload: bytes | str) -> "RecordAcknowledgment":
            """
            Ingest a single record and return RecordAcknowledgment (legacy API).

            .. deprecated:: 0.3.0
                Use :meth:`ingest_record_offset` instead for better performance.
                This method returns an intermediate acknowledgment object that requires
                an additional wait_for_ack() call. The new API returns offsets directly.

            Args:
                payload: bytes (for Proto) or str (for Json)

            Returns:
                RecordAcknowledgment that can be awaited
            """
            ...

        def ingest_record_offset(self, payload: bytes | str) -> int:
            """
            Ingest a single record and return the offset directly (optimized API).

            Args:
                payload: bytes (for Proto) or str (for Json)

            Returns:
                The offset ID
            """
            ...

        def ingest_record_nowait(self, payload: bytes | str) -> None:
            """
            Ingest a single record without waiting for acknowledgment (fire-and-forget).

            Args:
                payload: bytes (for Proto) or str (for Json)
            """
            ...

        def ingest_records_offset(self, payloads: List[bytes] | List[str]) -> Optional[int]:
            """
            Ingest multiple records and return one offset for the whole batch (batch API).

            Args:
                payloads: List of bytes (for Proto) or list of str (for Json)

            Returns:
                The offset ID for the batch, or None if empty list
            """
            ...

        def ingest_records_nowait(self, payloads: List[bytes] | List[str]) -> None:
            """
            Ingest multiple records without waiting (batch fire-and-forget).

            Args:
                payloads: List of bytes (for Proto) or list of str (for Json)
            """
            ...

        def wait_for_offset(self, offset: int, timeout_sec: Optional[float] = None) -> None:
            """
            Wait for a specific offset to be acknowledged.

            Args:
                offset: The offset to wait for
                timeout_sec: Optional timeout in seconds
            """
            ...

        def flush(self) -> None:
            """Flush the stream, waiting for all pending records to be acknowledged."""
            ...

        def close(self) -> None:
            """Close the stream gracefully."""
            ...

        def get_unacked_records(self) -> int:
            """Get the number of unacknowledged records."""
            ...

    class PersistentStream:
        """A durable, recoverable ingestion stream (Eos).

        Create or resume one with ``ZerobusSdk.persistent_stream_builder()``. Ingest in a loop,
        then call ``flush()`` once to confirm the batch.
        """

        @property
        def stream_id(self) -> Optional[str]:
            """The durable stream identity. Persist it to resume the stream later."""
            ...

        @property
        def resume_watermark(self) -> Optional[int]:
            """The offset the server had committed when the stream opened, or ``None`` if nothing
            was committed yet (always ``None`` for a new stream)."""
            ...

        @property
        def is_closed(self) -> bool:
            """Whether the stream is closed. A close that is in progress counts as closed."""
            ...

        def ingest_record_offset(self, payload: Any) -> int:
            """Queue a record and return its offset. Does not wait for the acknowledgment."""
            ...

        def ingest_records_offset(self, payloads: Any) -> Optional[int]:
            """Queue a batch and return one offset for it, or ``None`` for an empty batch."""
            ...

        def wait_for_offset(self, offset: int) -> None:
            """Wait until the server acknowledges ``offset``."""
            ...

        def flush(self) -> None:
            """Wait until the server acknowledges all pending records."""
            ...

        def close(self) -> None:
            """Flush pending records and close the stream."""
            ...

    class MultiplexedStream:
        """A stream that distributes records round-robin across several sub-streams (Beta).

        Created by ``ZerobusSdk.create_multiplexed_stream*``. Ingest methods return an opaque
        message ID, which is not ordered and may be negative. Thread-safe.
        """

        @property
        def is_closed(self) -> bool:
            """Whether the stream is closed, by ``close`` or after a call reports a sub-stream failure.

            A ``close`` or ``get_unacked_*`` call that is in progress counts as closed.
            """
            ...

        def ingest_record(self, payload: Any) -> int:
            """Queue a record on the next sub-stream and return its message ID."""
            ...

        def ingest_records(self, payloads: Any) -> Optional[int]:
            """Queue a batch on one sub-stream and return its message ID.

            Returns ``None`` for an empty batch. On a closed or failed stream, an empty batch
            raises like any other.
            """
            ...

        def wait_for_message_id(self, message_id: int) -> None:
            """Wait until the record or batch behind ``message_id`` is acknowledged."""
            ...

        def flush(self) -> None:
            """Wait until every sub-stream's pending records are acknowledged."""
            ...

        def close(self) -> None:
            """Flush pending records and close every sub-stream.

            When close returns, all callbacks have run, unless close waited longer than
            ``callback_max_wait_time_ms`` (default 5 s).
            """
            ...

        def get_unacked_records(self) -> List[bytes]:
            """Unacknowledged records across every sub-stream. Closes the stream first."""
            ...

        def get_unacked_batches(self) -> List[List[bytes]]:
            """Unacknowledged batches across every sub-stream. Closes the stream first."""
            ...

    class ZerobusSdk:
        """Main entry point for synchronous Zerobus ingestion."""

        def open_persistent_stream(
            self,
            table_properties: TableProperties,
            settings: PersistentStreamSettings,
            resume_stream_id: Optional[str] = None,
        ) -> "PersistentStream":
            """Open a new persistent stream, or resume one when ``resume_stream_id`` is set."""
            ...

        def __init__(
            self,
            host: str,
            unity_catalog_url: str,
            application_name: Optional[str] = None,
            connection_per_stream: bool = True,
        ) -> None:
            """
            Create a synchronous Zerobus SDK instance.

            Args:
                host: Zerobus server endpoint
                unity_catalog_url: Unity Catalog / workspace URL
                application_name: Optional caller identifier (conventionally
                    "<product>/<version>") appended to the HTTP user-agent header on
                    gRPC requests toward the Zerobus server.
                connection_per_stream: Whether each JSON/protobuf stream gets a
                    dedicated gRPC connection. Defaults to True.
            """
            ...

        def set_use_tls(self, use_tls: bool) -> None:
            """
            Set whether to use TLS for connections (default: True).

            Set to False for testing with local mock servers.

            Args:
                use_tls: Whether to use TLS
            """
            ...

        def create_stream(
            self,
            table_properties: TableProperties,
            client_id: str,
            client_secret: str,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "ZerobusStream":
            """
            Create a new stream with OAuth authentication.

            Args:
                table_properties: Table properties
                client_id: OAuth client ID
                client_secret: OAuth client secret
                options: Optional configuration options

            Returns:
                A new ZerobusStream
            """
            ...

        def create_stream_with_headers_provider(
            self,
            table_properties: TableProperties,
            headers_provider: HeadersProvider,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "ZerobusStream":
            """
            Create a new stream with custom headers provider.

            Args:
                table_properties: Table properties
                headers_provider: Custom headers provider
                options: Optional configuration options

            Returns:
                A new ZerobusStream
            """
            ...

        def create_stream_pat(
            self,
            table_properties: TableProperties,
            token: str,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "ZerobusStream":
            """
            Create a new stream authenticated with a Databricks personal access token.

            Private Preview: PAT authentication for Zerobus requires server-side
            enablement.

            Args:
                table_properties: Table properties
                token: Personal access token created with the ``zerobus`` API scope
                    in the workspace the Zerobus endpoint belongs to; must be non-empty
                options: Optional configuration options

            Returns:
                A new ZerobusStream
            """
            ...

        def create_stream_federated(
            self,
            table_properties: TableProperties,
            idp_supplier: IdpSupplier,
            databricks_client_id: Optional[str] = None,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "ZerobusStream":
            """
            Create a new stream with external-IdP federation (RFC 8693 token exchange).

            Args:
                table_properties: Table properties
                idp_supplier: Short-lived supplier handle, rebuilt per create_stream
                    (so it binds to this SDK's event loop and sync/async policy); the
                    cache identity carried on the FederatedToken partitions the
                    account-level token cache. The supplier carries a GC-visible
                    holder for the callback (and any async context) that it references
                    only weakly; the stream takes the sole retained strong reference,
                    so a self-referential owner/stream/callback cycle stays collectable
                databricks_client_id: Service principal client_id for workload
                    identity federation, or None for account-level federation
                options: Optional configuration options

            Returns:
                A new ZerobusStream
            """
            ...

        def create_multiplexed_stream(
            self,
            client_id: str,
            client_secret: str,
            table_properties: TableProperties,
            stream_count: int,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "MultiplexedStream":
            """Open a multiplexed stream (Beta) with OAuth authentication.

            ``options`` may be a ``MultiplexedStreamOptions``, whose ``ack_callback`` receives
            message IDs.
            """
            ...

        def create_multiplexed_stream_with_headers_provider(
            self,
            table_properties: TableProperties,
            headers_provider: HeadersProvider,
            stream_count: int,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "MultiplexedStream":
            """Open a multiplexed stream (Beta) with a custom headers provider."""
            ...

        def create_multiplexed_stream_federated(
            self,
            table_properties: TableProperties,
            idp_supplier: IdpSupplier,
            databricks_client_id: Optional[str],
            stream_count: int,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "MultiplexedStream":
            """Open a multiplexed stream (Beta) with external-IdP federation."""
            ...

        def create_multiplexed_stream_pat(
            self,
            table_properties: TableProperties,
            token: str,
            stream_count: int,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "MultiplexedStream":
            """Open a multiplexed stream (Beta) with a Databricks personal access token."""
            ...

        def recreate_stream(self, old_stream: "ZerobusStream") -> "ZerobusStream":
            """
            Recreate a closed stream with the same configuration.

            Args:
                old_stream: The closed stream to recreate

            Returns:
                A new ZerobusStream
            """
            ...

# =============================================================================
# ASYNC SDK
# =============================================================================

class aio:
    """Asynchronous Zerobus SDK."""

    class ZerobusStream:
        """Manages a single, stateful stream for ingesting records (async)."""

        async def ingest_record_offset(self, payload: bytes | str) -> int:
            """
            Ingest a single record and return the offset directly.

            Args:
                payload: bytes (for Proto) or str (for Json)

            Returns:
                The offset ID
            """
            ...

        def ingest_record_nowait(self, payload: bytes | str) -> None:
            """
            Ingest a single record without waiting (fire-and-forget).

            Args:
                payload: bytes (for Proto) or str (for Json)
            """
            ...

        async def ingest_records_offset(self, payloads: List[bytes] | List[str]) -> Optional[int]:
            """
            Ingest multiple records and return one offset for the whole batch.

            Args:
                payloads: List of bytes (for Proto) or list of str (for Json)

            Returns:
                The offset ID for the batch, or None if empty list
            """
            ...

        def ingest_records_nowait(self, payloads: List[bytes] | List[str]) -> None:
            """
            Ingest multiple records without waiting (batch fire-and-forget).

            Args:
                payloads: List of bytes (for Proto) or list of str (for Json)
            """
            ...

        async def wait_for_offset(self, offset: int, timeout_sec: Optional[float] = None) -> None:
            """
            Wait for a specific offset to be acknowledged.

            Args:
                offset: The offset to wait for
                timeout_sec: Optional timeout in seconds
            """
            ...

        async def flush(self) -> None:
            """Flush the stream, waiting for all pending records."""
            ...

        async def close(self) -> None:
            """Close the stream gracefully."""
            ...

        def get_unacked_records(self) -> int:
            """Get the number of unacknowledged records."""
            ...

    class PersistentStream:
        """A durable, recoverable ingestion stream (Eos).

        Create or resume one with ``ZerobusSdk.persistent_stream_builder()``. Ingest in a loop,
        then call ``flush()`` once to confirm the batch.
        """

        @property
        def stream_id(self) -> Optional[str]:
            """The durable stream identity. Persist it to resume the stream later."""
            ...

        @property
        def resume_watermark(self) -> Optional[int]:
            """The offset the server had committed when the stream opened, or ``None`` if nothing
            was committed yet (always ``None`` for a new stream)."""
            ...

        @property
        def is_closed(self) -> bool:
            """Whether the stream is closed. A close that is in progress counts as closed."""
            ...

        async def ingest_record_offset(self, payload: Any) -> int:
            """Queue a record and return its offset. Does not wait for the acknowledgment."""
            ...

        async def ingest_records_offset(self, payloads: Any) -> Optional[int]:
            """Queue a batch and return one offset for it, or ``None`` for an empty batch."""
            ...

        async def wait_for_offset(self, offset: int) -> None:
            """Wait until the server acknowledges ``offset``."""
            ...

        async def flush(self) -> None:
            """Wait until the server acknowledges all pending records."""
            ...

        async def close(self) -> None:
            """Flush pending records and close the stream."""
            ...

    class MultiplexedStream:
        """A stream that distributes records round-robin across several sub-streams (Beta).

        Created by ``ZerobusSdk.create_multiplexed_stream*``. Ingest methods return an opaque
        message ID, which is not ordered and may be negative. Safe to share across tasks.
        """

        @property
        def is_closed(self) -> bool:
            """Whether the stream is closed, by ``close`` or after a call reports a sub-stream failure.

            A ``close`` or ``get_unacked_*`` call that is in progress counts as closed.
            """
            ...

        async def ingest_record(self, payload: Any) -> int:
            """Queue a record on the next sub-stream and return its message ID (async)."""
            ...

        async def ingest_records(self, payloads: Any) -> Optional[int]:
            """Queue a batch on one sub-stream and return its message ID (async).

            Returns ``None`` for an empty batch. On a closed or failed stream, an empty batch
            raises like any other.
            """
            ...

        async def wait_for_message_id(self, message_id: int) -> None:
            """Wait until the record or batch behind ``message_id`` is acknowledged (async)."""
            ...

        async def flush(self) -> None:
            """Wait until every sub-stream's pending records are acknowledged (async)."""
            ...

        async def close(self) -> None:
            """Flush pending records and close every sub-stream (async).

            When close returns, all callbacks have run, unless close waited longer than
            ``callback_max_wait_time_ms`` (default 5 s).
            """
            ...

        async def get_unacked_records(self) -> List[bytes]:
            """Unacknowledged records across every sub-stream. Closes the stream first (async)."""
            ...

        async def get_unacked_batches(self) -> List[List[bytes]]:
            """Unacknowledged batches across every sub-stream. Closes the stream first (async)."""
            ...

    class ZerobusSdk:
        """Main entry point for asynchronous Zerobus ingestion."""

        async def open_persistent_stream(
            self,
            table_properties: TableProperties,
            settings: PersistentStreamSettings,
            resume_stream_id: Optional[str] = None,
        ) -> "PersistentStream":
            """Open a new persistent stream, or resume one when ``resume_stream_id`` is set."""
            ...

        def __init__(
            self,
            host: str,
            unity_catalog_url: str,
            application_name: Optional[str] = None,
            connection_per_stream: bool = True,
        ) -> None:
            """
            Create an asynchronous Zerobus SDK instance.

            Args:
                host: Zerobus server endpoint
                unity_catalog_url: Unity Catalog / workspace URL
                application_name: Optional caller identifier (conventionally
                    "<product>/<version>") appended to the HTTP user-agent header on
                    gRPC requests toward the Zerobus server.
                connection_per_stream: Whether each JSON/protobuf stream gets a
                    dedicated gRPC connection. Defaults to True.
            """
            ...

        async def set_use_tls(self, use_tls: bool) -> None:
            """
            Set whether to use TLS for connections (default: True).

            Set to False for testing with local mock servers.

            Args:
                use_tls: Whether to use TLS
            """
            ...

        async def create_stream(
            self,
            table_properties: TableProperties,
            client_id: str,
            client_secret: str,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "ZerobusStream":
            """
            Create a new stream with OAuth authentication.

            Args:
                table_properties: Table properties
                client_id: OAuth client ID
                client_secret: OAuth client secret
                options: Optional configuration options

            Returns:
                A new ZerobusStream
            """
            ...

        async def create_stream_with_headers_provider(
            self,
            table_properties: TableProperties,
            headers_provider: HeadersProvider,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "ZerobusStream":
            """
            Create a new stream with custom headers provider.

            Args:
                table_properties: Table properties
                headers_provider: Custom headers provider
                options: Optional configuration options

            Returns:
                A new ZerobusStream
            """
            ...

        async def create_stream_pat(
            self,
            table_properties: TableProperties,
            token: str,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "ZerobusStream":
            """
            Create a new stream authenticated with a Databricks personal access token.

            Private Preview: PAT authentication for Zerobus requires server-side
            enablement.

            Args:
                table_properties: Table properties
                token: Personal access token created with the ``zerobus`` API scope
                    in the workspace the Zerobus endpoint belongs to; must be non-empty
                options: Optional configuration options

            Returns:
                A new ZerobusStream
            """
            ...

        async def create_stream_federated(
            self,
            table_properties: TableProperties,
            idp_supplier: IdpSupplier,
            databricks_client_id: Optional[str] = None,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "ZerobusStream":
            """
            Create a new stream with external-IdP federation (RFC 8693 token exchange).

            Args:
                table_properties: Table properties
                idp_supplier: Short-lived supplier handle, rebuilt per create_stream
                    (so it binds to this SDK's event loop and sync/async policy); the
                    cache identity carried on the FederatedToken partitions the
                    account-level token cache. The supplier carries a GC-visible
                    holder for the callback (and any async context) that it references
                    only weakly; the stream takes the sole retained strong reference,
                    so a self-referential owner/stream/callback cycle stays collectable
                databricks_client_id: Service principal client_id for workload
                    identity federation, or None for account-level federation
                options: Optional configuration options

            Returns:
                A new ZerobusStream
            """
            ...

        async def create_multiplexed_stream(
            self,
            client_id: str,
            client_secret: str,
            table_properties: TableProperties,
            stream_count: int,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "MultiplexedStream":
            """Open a multiplexed stream (Beta) with OAuth authentication (async).

            ``options`` may be a ``MultiplexedStreamOptions``, whose ``ack_callback`` receives
            message IDs.
            """
            ...

        async def create_multiplexed_stream_with_headers_provider(
            self,
            table_properties: TableProperties,
            headers_provider: HeadersProvider,
            stream_count: int,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "MultiplexedStream":
            """Open a multiplexed stream (Beta) with a custom headers provider (async)."""
            ...

        async def create_multiplexed_stream_federated(
            self,
            table_properties: TableProperties,
            idp_supplier: IdpSupplier,
            databricks_client_id: Optional[str],
            stream_count: int,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "MultiplexedStream":
            """Open a multiplexed stream (Beta) with external-IdP federation (async)."""
            ...

        async def create_multiplexed_stream_pat(
            self,
            table_properties: TableProperties,
            token: str,
            stream_count: int,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "MultiplexedStream":
            """Open a multiplexed stream (Beta) with a Databricks personal access token (async)."""
            ...

        async def recreate_stream(self, old_stream: "ZerobusStream") -> "ZerobusStream":
            """
            Recreate a closed stream with the same configuration.

            Args:
                old_stream: The closed stream to recreate

            Returns:
                A new ZerobusStream
            """
            ...

# Arrow Flight

class arrow:
    """Arrow Flight support submodule."""

    class IPCCompression:
        """Arrow IPC compression codec."""

        NONE: "IPCCompression"
        """No compression."""

        LZ4_FRAME: "IPCCompression"
        """LZ4 frame compression."""

        ZSTD: "IPCCompression"
        """Zstandard compression (default)."""

    class ArrowStreamConfigurationOptions:
        """Configuration options for Arrow Flight streams."""

        max_inflight_batches: int
        """Maximum number of batches in-flight (pending acknowledgment). Default: 1000"""

        recovery: bool
        """Enable automatic stream recovery on retryable failures. Default: True"""

        recovery_timeout_ms: int
        """Timeout per recovery attempt in milliseconds. Default: 15000"""

        recovery_backoff_ms: int
        """Backoff between recovery attempts in milliseconds. Default: 2000"""

        recovery_retries: int
        """Maximum recovery retry attempts. Default: 4"""

        server_lack_of_ack_timeout_ms: int
        """Server acknowledgment timeout in milliseconds. Default: 60000"""

        flush_timeout_ms: int
        """Flush timeout in milliseconds. Default: 300000"""

        connection_timeout_ms: int
        """Connection establishment timeout in milliseconds. Default: 30000"""

        ipc_compression: "arrow.IPCCompression"
        """IPC compression codec. Default: IPCCompression.ZSTD"""

        stream_paused_max_wait_time_ms: Optional[int]
        """Maximum ACK-wait cap during server-initiated graceful rotation.
        None uses the server grace period available after reserving bounded
        transport-cleanup time, 0 skips ACK waiting, and positive values cap the
        ACK wait at min(value, remaining grace) milliseconds. Bounded transport
        cleanup still runs when ACK waiting is skipped. Default: None"""

        def __init__(
            self,
            *,
            max_inflight_batches: int = 1000,
            recovery: bool = True,
            recovery_timeout_ms: int = 15000,
            recovery_backoff_ms: int = 2000,
            recovery_retries: int = 4,
            server_lack_of_ack_timeout_ms: int = 60000,
            flush_timeout_ms: int = 300000,
            connection_timeout_ms: int = 30000,
            ipc_compression: "arrow.IPCCompression" = ...,
            stream_paused_max_wait_time_ms: Optional[int] = None,
        ) -> None: ...
        def __repr__(self) -> str: ...

    class ZerobusArrowStream:
        """Synchronous Arrow Flight stream for ingesting pyarrow RecordBatches."""

        @property
        def is_closed(self) -> bool: ...
        @property
        def table_name(self) -> str: ...
        def ingest_batch(self, ipc_bytes: bytes) -> int:
            """Ingest a RecordBatch (as IPC bytes) and return the logical offset."""
            ...

        def wait_for_offset(self, offset: int) -> None:
            """Wait for the server to acknowledge the batch at the given offset."""
            ...

        def flush(self) -> None:
            """Flush all pending batches, waiting for acknowledgment."""
            ...

        def close(self) -> None:
            """Close the stream gracefully."""
            ...

        def get_unacked_batches(self) -> List[bytes]:
            """Return unacknowledged batches as Arrow IPC bytes."""
            ...

    class AsyncZerobusArrowStream:
        """Asynchronous Arrow Flight stream for ingesting pyarrow RecordBatches."""

        @property
        def is_closed(self) -> bool: ...
        @property
        def table_name(self) -> str: ...
        async def ingest_batch(self, ipc_bytes: bytes) -> int:
            """Ingest a RecordBatch (as IPC bytes) and return the logical offset."""
            ...

        async def wait_for_offset(self, offset: int) -> None:
            """Wait for the server to acknowledge the batch at the given offset."""
            ...

        async def flush(self) -> None:
            """Flush all pending batches, waiting for acknowledgment."""
            ...

        async def close(self) -> None:
            """Close the stream gracefully."""
            ...

        async def get_unacked_batches(self) -> List[bytes]:
            """Return unacknowledged batches as Arrow IPC bytes."""
            ...
