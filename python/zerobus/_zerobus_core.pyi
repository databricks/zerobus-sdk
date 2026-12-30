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

    Callbacks run on SDK threads, so do not block them. From a callback, these sync
    calls raise ``NonRetriableException``, because they can wait: ingests, including
    ``ingest_record_offset()`` (it can wait for queue space); ``wait_for_offset()``,
    ``wait_for_ack()``, ``flush()``, ``close()``, ``get_unacked_records()`` and
    ``get_unacked_batches()``; creating or recreating a stream or unary client, and
    unary ``ingest_record()`` and ``ingest_records()``. ``zerobus.get_token()``
    works, but it blocks the callback thread for the whole token request. While it
    waits, the stream's later callbacks wait too, and their acks queue up in memory
    with no limit (the stream's in-flight limit does not cap them). It also holds a
    runtime thread that the SDK's other streams use. To write records from a
    callback, hand them to the thread that owns the stream, for example through a
    ``queue.Queue``. In async code, hand them to the event loop with
    ``loop.call_soon_threadsafe()`` or ``asyncio.run_coroutine_threadsafe()``.
    Getters such as ``is_closed`` and ``stream_id`` work. ``ingest_record_nowait()``
    and ``ingest_records_nowait()`` also work. They raise at the call on a closed or
    failed stream and for a record or batch over the payload limit, so catch
    ``ZerobusException`` there. They drop enqueue errors, and ``flush()`` can return
    before they queue the record, so a record can be lost with no error. An
    exception that escapes ``on_ack()`` or ``on_error()`` is only printed to stderr,
    and the rest of that callback does not run.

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

class StreamConfigurationOptions:
    """
    Configuration options for the stream.

    All parameters are optional and will use defaults if not specified.
    """

    max_inflight_records: int
    """Maximum number of records that can be sent to the server before waiting for acknowledgment (default: 1000000).

    Minimum 1: 0 makes stream creation raise a non-retryable error. On 32-bit targets, a
    value above 268,435,455 makes stream creation raise a non-retryable error. On any
    target, so does a value whose memory cannot be reserved. On Linux, the OS can still
    kill the process later if it overcommits memory.
    """

    recovery: bool
    """Enable reconnects after an established stream is lost. When create_retries is None,
    this also determines whether the first open is retried (default: True)."""

    recovery_timeout_ms: int
    """Timeout for stream recovery in milliseconds for one attempt (default: 15000)"""

    recovery_backoff_ms: int
    """Base backoff in milliseconds between stream creation and recovery retries (default: 2000).

    Each wait is this value plus random jitter of up to the same amount, so it lies
    between this value and twice this value. A longer server RetryInfo delay, or a token
    endpoint's Retry-After after a 408 or 429 (honored up to 60 s), takes the place of
    this value in both, so a 60 s delay waits 60 to 120 s. A value of 0 retries
    immediately unless the server sends such a delay.
    """

    recovery_retries: int
    """Maximum reconnect attempts after an established stream is lost. While create_retries is None, also bounds first-open retries when recovery is enabled (default: 4)"""

    create_retries: Optional[int]
    """Maximum retries for a first open, or None to follow recovery_retries (default: None).

    First opens include stream creation and recreate_stream(). The corresponding builder
    and Arrow options apply to persistent build() and resume(), create_arrow_stream(),
    and recreate_arrow_stream(). None: the first open is retried up to recovery_retries
    times when recovery is True, and not at all when recovery is False. An integer n from
    0 to 4294967295 retries the first open up to n times regardless of recovery; other
    non-retryable errors are not retried. While the first open has at least one retry,
    one auth rejection is retried once after the credential is refreshed (not with a
    personal access token, which can't be refreshed), and that retry uses one of the
    retries; with 0 an auth rejection is not retried. Reconnects still
    follow recovery and recovery_retries. A non-integer value, including bool, raises
    TypeError; an integer outside that range raises ValueError.
    """

    server_lack_of_ack_timeout_ms: int
    """Number of ms in which, if we do not receive an acknowledgement, the server is considered unresponsive (default: 60000).

    Minimum 1: 0 makes stream creation raise a non-retryable error.
    """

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
        create_retries: Optional[int] = None,
    ) -> None:
        """
        Create stream configuration options.

        Args:
            max_inflight_records: Maximum number of unacknowledged records (default: 1000000; minimum 1, as 0 makes stream creation raise a non-retryable error; on 32-bit targets, a value above 268,435,455 makes stream creation raise a non-retryable error)
            recovery: Enable automatic stream recovery of established streams; with recovery off and create_retries unset, a refused first open is not retried (default: True)
            recovery_timeout_ms: Recovery operation timeout in ms (default: 15000)
            recovery_backoff_ms: Base delay between retry attempts in ms; plus random
            jitter of up to the same amount; a server RetryInfo delay or a token
            endpoint's Retry-After after a 408 or 429 (honored up to 60 s), when sent, is
            a minimum. (default: 2000)
            recovery_retries: Maximum number of reconnect attempts; while create_retries is None, also bounds first-open retries when recovery is enabled (default: 4)
            server_lack_of_ack_timeout_ms: Server acknowledgment timeout in ms (default: 60000; minimum 1, as 0 makes stream creation raise a non-retryable error)
            flush_timeout_ms: Flush operation timeout in ms (default: 300000)
            record_type: Optional record format; must match the format inferred from TableProperties when not UNSPECIFIED (default: RecordType.UNSPECIFIED)
            stream_paused_max_wait_time_ms: Max wait time during graceful close in ms (default: None)
            callback_max_wait_time_ms: Max wait time for callbacks after close in ms (default: 5000)
            ack_callback: Callback invoked once per successfully queued ingest submission that later acknowledges or fails (default: None)
            create_retries: Retries for the first open, 0 to 4294967295, or None to follow recovery_retries (default: None). See the create_retries attribute.
        """
        ...

    def __repr__(self) -> str: ...

class UnaryClientOptions:
    """Options for a unary client; the defaults are the Rust core's.

    Creating the client raises ``ValueError`` for an out-of-range value. An integer
    option outside the 64-bit range raises ``ValueError`` and one given a ``bool``
    raises ``TypeError``, both at once.
    """

    recovery: bool
    """Whether a call that failed with a retryable error is sent again (default: True)"""

    recovery_retries: int
    """Maximum number of retries of a failed call, 0 to 4294967295 (default: 4)"""

    recovery_backoff_ms: int
    """Base backoff in ms between retries, 0 or more, plus random jitter of up to the same amount (default: 2000)"""

    server_lack_of_ack_timeout_ms: int
    """Timeout in ms for each call attempt; must be greater than 0 (default: 60000)"""

    max_ingest_payload_bytes: int
    """Maximum request body size in bytes per call; must be greater than 0 (default: 10420224)"""

    record_type: RecordType
    """UNSPECIFIED or JSON (both mean JSON); PROTO and AVRO raise ValueError (default: RecordType.UNSPECIFIED)"""

    def __init__(
        self,
        *,
        recovery: bool = True,
        recovery_retries: int = 4,
        recovery_backoff_ms: int = 2000,
        server_lack_of_ack_timeout_ms: int = 60000,
        max_ingest_payload_bytes: int = 10420224,
        record_type: RecordType = ...,
    ) -> None: ...
    def __repr__(self) -> str: ...

class UnaryIngestResult:
    """The result of a successful unary ingest call. It has no fields."""

    ...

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
        create_retries: Optional[int] = None,
        server_lack_of_ack_timeout_ms: Optional[int] = None,
        flush_timeout_ms: Optional[int] = None,
        max_inflight_requests: Optional[int] = None,
        max_ingest_payload_bytes: Optional[int] = None,
        ack_callback: Optional[AckCallback] = None,
        callback_max_wait_time_ms_set: bool = False,
        callback_max_wait_time_ms: Optional[int] = None,
        offset_id_seed: Optional[int] = None,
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

    A user-agent value returned by a HeadersProvider is sent before the SDK value
    in the same header. A user-agent from a headers provider must be ASCII: the
    SDK does not check it, and the server drops a non-ASCII user-agent.
    If it holds a producer/ token, the server uses that token, not the one set
    with producer_id.

    For custom authentication, subclass this and implement get_headers().
    For standard OAuth 2.0, use the client_id/client_secret parameters
    in create_stream() - OAuth is handled internally by the Rust SDK.
    """

    def __init__(self) -> None: ...
    def get_headers(self) -> List[Tuple[str, str]]:
        """
        Return authentication headers as a list of (key, value) tuples.

        The SDK uses the returned headers and adds no "authorization" header of its
        own; include the headers your endpoint needs to authenticate the request,
        usually ("authorization", "Bearer <token>"). The SDK also does not add
        "x-databricks-zerobus-table-name" on gRPC streams, so include it when the
        endpoint needs it, as the built-in providers do for the Databricks endpoint.
        Headers must be valid gRPC metadata; a "-bin" name is decoded from its
        standard base64 value and sent as binary metadata. On Arrow Flight streams,
        created with create_arrow_stream_with_headers_provider(), the SDK sets the
        table-name header itself and ignores the provider's value.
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

def get_token(
    workspace_url: str,
    table_name: str,
    client_id: str,
    client_secret: str,
    workspace_id: str,
) -> Tuple[str, Optional[int]]:
    """Backs ``zerobus.get_token``; returns ``(access_token, expires_at_unix_ms)``."""
    ...

def _run_ack_callback(callback: AckCallback, offset: int, error_message: str) -> None:
    """TESTING ONLY: calls ``callback.on_ack(offset)`` and then
    ``callback.on_error(offset, error_message)`` on an SDK thread, the way a stream
    does. Present only in a wheel built with ``--features testing``."""
    ...

def _block_on_noop(sdk: sync.ZerobusSdk) -> None:
    """TESTING ONLY: blocks on a no-op future on ``sdk``'s runtime, the way a sync
    call does. Present only in a wheel built with ``--features testing``."""
    ...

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

    class UnaryClient:
        """Ingests JSON records into one table without opening a stream.

        One unary client can be shared across threads. Calls release the GIL while
        sending and can run in parallel; record conversion happens under the GIL.
        This thread-safety guarantee does not apply to synchronous streams.
        An exception raised by HeadersProvider.get_headers() is not retried; the
        call raises NonRetriableException.
        """

        def ingest_records(self, records: List[str] | List[Any]) -> UnaryIngestResult:
            """
            Send the records in one call and return once they are durable.

            Each record is JSON text or a JSON-serializable value. A retried batch can
            be written more than once (at-least-once); see UnaryClientOptions.recovery.
            An empty list sends nothing.

            Args:
                records: A list of records

            Raises:
                ValueError: A value has a circular reference (from json.dumps)
                TypeError: A value is not JSON-serializable, or the batch is a single
                    string, bytes-like value, or mapping, or is not iterable
                NonRetriableException: A record is not exactly one JSON object, the
                    batch is larger than max_ingest_payload_bytes, or the server gives
                    a terminal rejection, such as INVALID_ARGUMENT, NOT_FOUND, or
                    PERMISSION_DENIED
                ZerobusException: A retryable error remains after retries
            """
            ...

        def ingest_record(self, record: str | Any) -> UnaryIngestResult:
            """
            Send one record and return once it is durable. Each call waits for the server.

            Args:
                record: JSON text or a JSON-serializable value

            Raises:
                ValueError: The value has a circular reference (from json.dumps)
                TypeError: The value is not JSON-serializable
                NonRetriableException: The record is not exactly one JSON object, it
                    exceeds max_ingest_payload_bytes, or the server gives a terminal
                    rejection
                ZerobusException: A retryable error remains after retries
            """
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

            Raises:
                NonRetriableException: The record is over the payload limit, or the
                    stream was closed
                ZerobusException: The stream failed; the error is the one the offset
                    call raises

            The call checks the record before it returns. Only the enqueue runs in a
            detached task, which drops its error. While close() runs or waits to run,
            the call cannot check the stream: it returns, and the record can be
            dropped with no error.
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

            Raises:
                NonRetriableException: The batch is over the payload limit (the error
                    names the record that takes it over), or the stream was closed
                ZerobusException: The stream failed; the error is the one the offset
                    call raises

            The call checks the batch before it returns. Only the enqueue runs in a
            detached task, which drops its error. While close() runs or waits to run,
            the call cannot check the stream: it returns, and the batch can be
            dropped with no error. An empty list does nothing, even on a closed
            stream.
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
            was committed yet. A new stream created with ``offset_id_seed`` above 0 reports
            ``offset_id_seed - 1``, and so does a resume before its first commit."""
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
            no_tls: bool = False,  # TESTING ONLY; requires the `testing` build feature
            producer_id: Optional[str] = None,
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
                producer_id: Optional producer id: the name of the application or
                    component that writes the data. Unlike application_name, which names the
                    client software and its version (for example "my-app/1.0"), the producer id
                    is a stable name for the writer, with no version. The SDK sends it as a
                    "producer/<id>" token in the user-agent header, after the SDK
                    prefix and before the application name. The SDK value is
                    zerobus-sdk-py/<version>[ producer/<id>][ <application_name>].
                    Surrounding whitespace is
                    trimmed and a blank value means no producer id. After trimming it must be at most
                    128 bytes of ASCII letters, digits and !#$%&'*+-.^_`|~/; otherwise
                    NonRetriableException is raised.
                    NonRetriableException is also raised if a producer id is set and the
                    application name is not ASCII.
                    A user-agent from a headers provider must be ASCII: the SDK does not
                    check it, and the server drops a non-ASCII user-agent.
                    If it holds a producer/ token, the server uses that token, not the
                    one set with producer_id.
                    A user-agent returned by a headers provider is sent before the
                    SDK value in the same header.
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
                    in the workspace the Zerobus endpoint belongs to; must not be empty or
                    whitespace-only
                options: Optional configuration options

            Returns:
                A new ZerobusStream
            """
            ...

        def create_stream_no_auth(
            self,
            table_properties: TableProperties,
            options: Optional[StreamConfigurationOptions] = None,
        ) -> "ZerobusStream":
            """
            TESTING ONLY: create a new stream that sends no authentication headers.

            For the conformance harness against a local mock; never use it against a
            real endpoint. Raises ``ValueError`` unless the wheel was built with
            ``--features testing``.

            Args:
                table_properties: Table properties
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

        def create_unary_client(
            self,
            table_name: str,
            options: Optional[UnaryClientOptions] = None,
            *,
            client_id: Optional[str] = None,
            client_secret: Optional[str] = None,
            headers_provider: Optional[HeadersProvider] = None,
            personal_access_token: Optional[str] = None,
            idp_supplier: Optional[IdpSupplier] = None,
            databricks_client_id: Optional[str] = None,
        ) -> "UnaryClient":
            """
            Create a unary client. Give exactly one authentication mode: client_id with
            client_secret, headers_provider (called before every call attempt),
            personal_access_token, or idp_supplier (with databricks_client_id for
            workload identity federation).

            Args:
                table_name: Fully qualified table name
                options: Optional unary client options

            Returns:
                A new UnaryClient
            """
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

    class UnaryClient:
        """Ingests JSON records into one table without opening a stream (async).

        One client can be shared by many tasks; concurrent calls run in parallel.
        An exception raised by HeadersProvider.get_headers() is not retried; the
        call raises NonRetriableException.
        """

        def ingest_records(self, records: List[str] | List[Any]) -> Awaitable[UnaryIngestResult]:
            """
            Send the records in one call and return once they are durable.

            Each record is JSON text or a JSON-serializable value. A retried batch can
            be written more than once (at-least-once); see UnaryClientOptions.recovery.
            An empty list sends nothing.
            This native method converts records when called. The public async wrapper
            converts records when its coroutine runs.

            Args:
                records: A list of records

            Raises:
                ValueError: A value has a circular reference (from json.dumps)
                TypeError: A value is not JSON-serializable, or the batch is a single
                    string, bytes-like value, or mapping, or is not iterable
                NonRetriableException: A record is not exactly one JSON object, the
                    batch is larger than max_ingest_payload_bytes, or the server gives
                    a terminal rejection, such as INVALID_ARGUMENT, NOT_FOUND, or
                    PERMISSION_DENIED
                ZerobusException: A retryable error remains after retries
            """
            ...

        def ingest_record(self, record: str | Any) -> Awaitable[UnaryIngestResult]:
            """
            Send one record and return once it is durable. Each call waits for the server.

            Args:
                record: JSON text or a JSON-serializable value

            Raises:
                ValueError: The value has a circular reference (from json.dumps)
                TypeError: The value is not JSON-serializable
                NonRetriableException: The record is not exactly one JSON object, it
                    exceeds max_ingest_payload_bytes, or the server gives a terminal
                    rejection
                ZerobusException: A retryable error remains after retries
            """
            ...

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

            Raises:
                NonRetriableException: The record is over the payload limit, or the
                    stream was closed
                ZerobusException: The stream failed; the error is the one the offset
                    call raises

            The call checks the record before it returns. Only the enqueue runs in a
            detached task, which drops its error. While close() runs or waits to run,
            the call cannot check the stream: it returns, and the record can be
            dropped with no error.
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

            Raises:
                NonRetriableException: The batch is over the payload limit (the error
                    names the record that takes it over), or the stream was closed
                ZerobusException: The stream failed; the error is the one the offset
                    call raises

            The call checks the batch before it returns. Only the enqueue runs in a
            detached task, which drops its error. While close() runs or waits to run,
            the call cannot check the stream: it returns, and the batch can be
            dropped with no error. An empty list does nothing, even on a closed
            stream.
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
            was committed yet. A new stream created with ``offset_id_seed`` above 0 reports
            ``offset_id_seed - 1``, and so does a resume before its first commit."""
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
            producer_id: Optional[str] = None,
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
                producer_id: Optional producer id: the name of the application or
                    component that writes the data. Unlike application_name, which names the
                    client software and its version (for example "my-app/1.0"), the producer id
                    is a stable name for the writer, with no version. The SDK sends it as a
                    "producer/<id>" token in the user-agent header, after the SDK
                    prefix and before the application name. The SDK value is
                    zerobus-sdk-py/<version>[ producer/<id>][ <application_name>].
                    Surrounding whitespace is
                    trimmed and a blank value means no producer id. After trimming it must be at most
                    128 bytes of ASCII letters, digits and !#$%&'*+-.^_`|~/; otherwise
                    NonRetriableException is raised.
                    NonRetriableException is also raised if a producer id is set and the
                    application name is not ASCII.
                    A user-agent from a headers provider must be ASCII: the SDK does not
                    check it, and the server drops a non-ASCII user-agent.
                    If it holds a producer/ token, the server uses that token, not the
                    one set with producer_id.
                    A user-agent returned by a headers provider is sent before the
                    SDK value in the same header.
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
                    in the workspace the Zerobus endpoint belongs to; must not be empty or
                    whitespace-only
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

        async def create_unary_client(
            self,
            table_name: str,
            options: Optional[UnaryClientOptions] = None,
            *,
            client_id: Optional[str] = None,
            client_secret: Optional[str] = None,
            headers_provider: Optional[HeadersProvider] = None,
            personal_access_token: Optional[str] = None,
            idp_supplier: Optional[IdpSupplier] = None,
            databricks_client_id: Optional[str] = None,
        ) -> "UnaryClient":
            """
            Create a unary client. Give exactly one authentication mode: client_id with
            client_secret, headers_provider (called before every call attempt),
            personal_access_token, or idp_supplier (with databricks_client_id for
            workload identity federation).

            Args:
                table_name: Fully qualified table name
                options: Optional unary client options

            Returns:
                A new UnaryClient
            """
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

    @staticmethod
    async def get_token(
        workspace_url: str,
        table_name: str,
        client_id: str,
        client_secret: str,
        workspace_id: str,
    ) -> Tuple[str, Optional[int]]:
        """Backs ``zerobus.sdk.aio.get_token``; returns ``(access_token, expires_at_unix_ms)``."""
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
        """Maximum number of batches in-flight (pending acknowledgment). Default: 1000.

        On 32-bit targets, a value above 536,870,911 makes stream creation raise a non-retryable
        error.
        """

        recovery: bool
        """Enable reconnects after an established stream is lost. When create_retries is
        None, this also determines whether the first open is retried. Default: True"""

        recovery_timeout_ms: int
        """Timeout per recovery attempt in milliseconds. Default: 15000"""

        recovery_backoff_ms: int
        """Base backoff between stream creation and recovery retries in milliseconds.

        Each wait is this value plus random jitter of up to the same amount, so it lies
        between this value and twice this value. A longer server RetryInfo delay, or a
        token endpoint's Retry-After after a 408 or 429 (honored up to 60 s), takes the
        place of this value in both, so a 60 s delay waits 60 to 120 s. A value of 0
        retries immediately unless the server sends such a delay. A
        server-initiated stream rotation is not a failure: its reconnect waits only a
        random 0 to 250 ms, at most this value.
        Default: 2000
        """

        recovery_retries: int
        """Maximum reconnect attempts after an established stream is lost. While create_retries is None, also bounds first-open retries when recovery is enabled. Default: 4"""

        create_retries: Optional[int]
        """Maximum retries for a first open, or None to follow recovery_retries.

        First opens include create_arrow_stream() and recreate_arrow_stream(). The
        corresponding regular stream and builder options apply to stream creation and
        recreation and persistent build() and resume(). None: the first open is retried up
        to recovery_retries times when recovery is True, and not at all when recovery is
        False. An integer n from 0 to 4294967295 retries the first open up to n times
        regardless of recovery; other non-retryable errors are not retried. While the
        first open has at least one retry, one auth rejection is retried once after the
        credential is refreshed (not with a personal access token, which can't be
        refreshed), and that retry uses one of the retries; with 0 an auth rejection is
        not retried. Reconnects still follow recovery and recovery_retries.
        A non-integer value, including bool, raises TypeError; an integer outside that
        range raises ValueError. Default: None
        """

        server_lack_of_ack_timeout_ms: int
        """Server acknowledgment timeout in milliseconds. Default: 60000. Minimum 1: 0 makes stream creation raise a non-retryable error."""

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
            create_retries: Optional[int] = None,
        ) -> None: ...
        def __repr__(self) -> str: ...

    class ZerobusArrowStream:
        """Synchronous Arrow Flight stream for ingesting pyarrow RecordBatches."""

        @property
        def is_closed(self) -> bool:
            """Whether the stream is closed. Inside an ``AckCallback``, a close in progress
            counts as closed; elsewhere this waits for a running ``close()`` to return."""
            ...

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
        def is_closed(self) -> bool:
            """Whether the stream is closed. Raises RuntimeError while a close in progress holds the stream lock."""
            ...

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
