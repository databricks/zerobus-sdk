"""
Synchronous Zerobus SDK (Rust-backed).

This module provides a high-performance synchronous interface for ingesting records
into Databricks tables via the Zerobus service. The implementation is backed by a
Rust core for optimal performance while maintaining a Pythonic API.

Example:
    >>> import os
    >>> from zerobus.sdk.sync import ZerobusSdk, TableProperties
    >>> server_endpoint = os.environ["ZEROBUS_SERVER_ENDPOINT"]
    >>> workspace_url = os.environ["DATABRICKS_WORKSPACE_URL"]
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
    >>> # Optimized API - returns offset directly
    >>> offset = stream.ingest_record_offset('{"value": "record_data"}')
    >>>
    >>> # Batch API - returns one offset for the batch
    >>> batch_offset = stream.ingest_records_offset([
    ...     '{"value": "record1"}',
    ...     '{"value": "record2"}',
    ... ])
    >>>
    >>> stream.flush()  # Ensure all records are sent
    >>> stream.close()
"""

from typing import Iterator, Optional, Union

# Import Rust-backed implementations
import zerobus._zerobus_core as _core
from zerobus.sdk.shared.auth import (
    FederatedToken,
    OAuthCredentials,
    PersonalAccessToken,
    _require_non_empty_token,
)
from zerobus.sdk.shared.config import UnaryClientOptions
from zerobus.sdk.shared.oauth import OAuthToken, _from_native
from zerobus.sdk.shared.persistent import _PersistentStreamBuilderBase

# Import base Rust SDK classes
_RustZerobusSdk = _core.sync.ZerobusSdk
_RustZerobusStream = _core.sync.ZerobusStream
PersistentStream = _core.sync.PersistentStream


class ZerobusStream:
    """
    Python wrapper around Rust ZerobusStream.

    Wraps the Rust implementation to provide iterator-based APIs for better
    compatibility with the old Python SDK. Handles Avro encoding transparently.
    """

    def __init__(self, rust_stream: _RustZerobusStream, avro_encoder=None):
        self._inner = rust_stream
        self._avro = avro_encoder  # AvroEncoder for an Avro stream, else None

    def _encode_payload(self, payload):
        """Encode payload to Avro bytes on an Avro stream; else pass through."""
        return payload if self._avro is None else self._avro.encode(payload)

    def _encode_payloads(self, payloads):
        """Encode a batch on an Avro stream; else pass through."""
        return payloads if self._avro is None else self._avro.encode_batch(payloads)

    # Forward all methods to Rust, converting iterables as needed
    def ingest_record(self, payload):
        """Ingest a record and return a RecordAcknowledgment (deprecated - use ingest_record_offset)."""
        payload = self._encode_payload(payload)
        return self._inner.ingest_record(payload)

    def ingest_record_offset(self, payload):
        """Submit record and return offset immediately (no waiting).

        Returns as soon as the record is queued; the SDK sends it and tracks its
        acknowledgment in the background. The idiomatic flow is to ingest in a loop
        and call ``flush()`` once to confirm durability (or use an ``AckCallback``).
        """
        payload = self._encode_payload(payload)
        return self._inner.ingest_record_offset(payload)

    def ingest_record_nowait(self, payload):
        """Submit record without waiting (fire-and-forget).

        Spawns a detached task and discards enqueue errors. ``flush()`` can complete
        before the task allocates an offset, so this is not a safe durability path.
        Prefer ``ingest_record_offset()`` or ``ingest_records_offset()``.
        """
        payload = self._encode_payload(payload)
        return self._inner.ingest_record_nowait(payload)

    def ingest_records_offset(self, payloads):
        """Submit batch of records and return final offset."""
        payloads = self._encode_payloads(payloads)
        return self._inner.ingest_records_offset(payloads)

    def ingest_records_nowait(self, payloads):
        """Submit batch of records without waiting.

        Same detached-task caveats as ``ingest_record_nowait()``. Prefer
        ``ingest_records_offset()``.
        """
        payloads = self._encode_payloads(payloads)
        return self._inner.ingest_records_nowait(payloads)

    def wait_for_offset(self, offset: int):
        """Block until a specific offset is acknowledged.

        Use when you need to confirm a specific record before continuing; acks are
        ordered, so waiting on the last offset returned confirms all prior records too.
        For bulk durability, prefer ingesting in a loop and calling ``flush()`` once.
        """
        return self._inner.wait_for_offset(offset)

    def flush(self):
        """Flush all pending records, blocking until they are acknowledged.

        The idiomatic way to confirm durability: ingest in a loop, then call ``flush()``
        once to confirm everything queued so far is committed.
        """
        return self._inner.flush()

    def close(self):
        """Close the stream."""
        return self._inner.close()

    def stats(self) -> "_core.StreamStats":
        """(Beta) Return a snapshot of the stream's counters as a ``StreamStats``.

        Doesn't wait on the stream: it can be called from any thread, while ``flush()`` or
        ``close()`` runs, and after the stream is closed, when it reports the last values.
        """
        return self._inner.stats()

    def get_unacked_records(self) -> Iterator[bytes]:
        """
        Get iterator of unacknowledged records.

        Returns:
            Iterator[bytes]: Iterator yielding record payloads that have been ingested but not yet acknowledged.
        """
        records = self._inner.get_unacked_records()
        return iter(records)

    def get_unacked_batches(self) -> Iterator[list[bytes]]:
        """
        Get iterator of unacknowledged batches.

        Returns:
            Iterator[List[bytes]]: Iterator yielding batches, where each batch is a list of record payloads.
        """
        batches = self._inner.get_unacked_batches()
        return iter(batches)

    @property
    def stream_id(self):
        """Get the stream ID (placeholder)."""
        return self._inner.stream_id if hasattr(self._inner, "stream_id") else "stream-placeholder-id"

    def get_state(self):
        """Get the current stream state (placeholder)."""
        return self._inner.get_state() if hasattr(self._inner, "get_state") else 1


class ZerobusArrowStream:
    """
    Synchronous Arrow Flight stream for ingesting pyarrow RecordBatches.

    Example:
        >>> import pyarrow as pa
        >>> schema = pa.schema([("temp", pa.int32())])
        >>> stream = sdk.create_arrow_stream("catalog.schema.table", schema, client_id, client_secret)
        >>> batch = pa.record_batch({"temp": [22, 23]}, schema=schema)
        >>> offset = stream.ingest_batch(batch)
        >>> stream.flush()
        >>> stream.close()
    """

    def __init__(self, rust_stream):
        self._inner = rust_stream

    def ingest_batch(self, batch) -> int:
        """
        Ingest a pyarrow.RecordBatch or pyarrow.Table.

        Args:
            batch: A pyarrow.RecordBatch or pyarrow.Table to ingest.

        Returns:
            The offset ID assigned to this batch.
        """
        from zerobus.sdk.shared.arrow import _serialize_batch

        ipc_bytes = _serialize_batch(batch)
        return self._inner.ingest_batch(ipc_bytes)

    def wait_for_offset(self, offset: int):
        """Block until a specific offset is acknowledged.

        Use when you need to confirm a specific batch before continuing; acks are
        ordered, so waiting on the last offset returned confirms all prior batches too.
        For bulk durability, prefer ingesting batches in a loop and calling ``flush()``.
        """
        return self._inner.wait_for_offset(offset)

    def flush(self):
        """Flush all pending batches, blocking until they are acknowledged.

        The idiomatic way to confirm durability: ingest batches in a loop, then call
        ``flush()`` once to confirm everything queued so far is committed.
        """
        return self._inner.flush()

    def close(self):
        """Close the stream gracefully."""
        return self._inner.close()

    @property
    def is_closed(self) -> bool:
        """Check if the stream has been closed."""
        return self._inner.is_closed

    def stats(self) -> "_core.StreamStats":
        """(Beta) Return a snapshot of the stream's counters as a ``StreamStats``.

        Doesn't wait on the stream: it can be called from any thread, while ``flush()`` or
        ``close()`` runs, and after the stream is closed, when it reports the last values.
        """
        return self._inner.stats()

    @property
    def table_name(self) -> str:
        """Get the table name."""
        return self._inner.table_name

    def get_unacked_batches(self) -> list:
        """
        Get unacknowledged batches as a list of pyarrow.RecordBatch.

        The stream must be closed before calling this method.

        Returns:
            List of pyarrow.RecordBatch objects.
        """
        from zerobus.sdk.shared.arrow import _deserialize_batch

        ipc_list = self._inner.get_unacked_batches()
        return [_deserialize_batch(ipc_bytes) for ipc_bytes in ipc_list]


class PersistentStreamBuilder(_PersistentStreamBuilderBase):
    """Fluent builder that creates or resumes a persistent (Eos) stream.

    Obtain one from ``ZerobusSdk.persistent_stream_builder()``, set the table, authentication
    and record format, then call ``build()`` or ``resume()``.

    Example:
        >>> stream = (
        ...     sdk.persistent_stream_builder()
        ...     .table("catalog.schema.events")
        ...     .oauth("client-id", "client-secret")
        ...     .json()
        ...     .build()
        ... )
        >>> stream_id = stream.stream_id  # persist this to resume after a restart
    """

    def build(self) -> PersistentStream:
        """Open a new persistent stream. The server assigns its ``stream_id``.

        Raises:
            ValueError: If the table, authentication, or record format is not set.
        """
        table_properties, settings = self._native_args()
        return self._sdk.open_persistent_stream(table_properties, settings)

    def resume(self, stream_id: str) -> PersistentStream:
        """Open an existing persistent stream by its ``stream_id``.

        This is a first open governed by ``create_retries``, not an automatic reconnect.
        The table and record format must match those the stream was created with. New
        records get offsets that start after ``resume_watermark``.

        Raises:
            ValueError: If the table, authentication, or record format is not set.
            NonRetriableException: If ``offset_id_seed`` was set, even to 0.
        """
        table_properties, settings = self._native_args()
        return self._sdk.open_persistent_stream(table_properties, settings, self._check_stream_id(stream_id))


class ZerobusSdk:
    """Python wrapper around Rust ZerobusSdk that provides unified create_stream API."""

    def __init__(
        self,
        host: str,
        unity_catalog_url: str,
        application_name: Optional[str] = None,
        connection_per_stream: bool = True,
        *,
        producer_id: Optional[str] = None,
        _no_tls: bool = False,
    ):
        """
        Create a Zerobus SDK instance.

        Args:
            host: Zerobus server endpoint URL. For the format on each cloud, see
                https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id.
            unity_catalog_url: Databricks workspace URL used for Unity Catalog and OAuth.
            application_name: Optional caller identifier (conventionally
                "<product>/<version>") appended to the HTTP user-agent header on
                gRPC requests toward the Zerobus server.
            connection_per_stream: Whether each JSON/protobuf stream gets a
                dedicated gRPC connection. Defaults to True. Set to False to
                share one connection across streams.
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
            _no_tls: TESTING ONLY. Connect over plaintext (``http://``) without TLS.
                Requires a wheel built with ``--features testing``; raises
                ``ValueError`` otherwise.
        """
        self._inner = _RustZerobusSdk(
            host, unity_catalog_url, application_name, connection_per_stream, _no_tls, producer_id
        )

    def create_arrow_stream(
        self, table_name: str, schema, client_id: str, client_secret: str, options=None
    ) -> ZerobusArrowStream:
        """
        Create an Arrow Flight stream with OAuth client credentials.

        Args:
            table_name: Fully qualified table name (catalog.schema.table).
            schema: A pyarrow.Schema defining the table schema.
            client_id: OAuth client ID.
            client_secret: OAuth client secret.
            options: Optional ArrowStreamConfigurationOptions.

        Returns:
            A ZerobusArrowStream ready for ingesting RecordBatches.
        """
        from zerobus.sdk.shared.arrow import _serialize_schema

        schema_bytes = _serialize_schema(schema)
        rust_stream = self._inner.create_arrow_stream(table_name, schema_bytes, client_id, client_secret, options)
        return ZerobusArrowStream(rust_stream)

    def create_arrow_stream_with_headers_provider(
        self, table_name: str, schema, headers_provider, options=None
    ) -> ZerobusArrowStream:
        """
        Create an Arrow Flight stream with a custom headers provider.

        Args:
            table_name: Fully qualified table name (catalog.schema.table).
            schema: A pyarrow.Schema defining the table schema.
            headers_provider: Custom headers provider for authentication.
            options: Optional ArrowStreamConfigurationOptions.

        Returns:
            A ZerobusArrowStream ready for ingesting RecordBatches.
        """
        from zerobus.sdk.shared.arrow import _serialize_schema

        schema_bytes = _serialize_schema(schema)
        rust_stream = self._inner.create_arrow_stream_with_headers_provider(
            table_name, schema_bytes, headers_provider, options
        )
        return ZerobusArrowStream(rust_stream)

    def recreate_arrow_stream(self, old_stream: ZerobusArrowStream) -> ZerobusArrowStream:
        """
        Recreate a closed Arrow stream with the same configuration,
        re-ingesting unacknowledged batches.

        Args:
            old_stream: The closed Arrow stream to recreate.

        Returns:
            A new ZerobusArrowStream.
        """
        rust_stream = self._inner.recreate_arrow_stream(old_stream._inner)
        return ZerobusArrowStream(rust_stream)

    def create_stream(
        self,
        client_id: str = None,
        client_secret: str = None,
        table_properties=None,
        options=None,
        headers_provider=None,
        *,
        auth=None,
        _no_auth: bool = False,
    ):
        """
        Create a stream with OAuth, external-IdP federation, a personal access token,
        or a custom headers provider.

        Args:
            client_id: OAuth client ID
            client_secret: OAuth client secret
            table_properties: Table configuration
            options: Optional stream configuration
            headers_provider: Optional custom headers provider (if set, overrides OAuth)
            auth: Optional FederatedToken for external-IdP (e.g. Entra ID) federation,
                or PersonalAccessToken for a Databricks personal access token (Private
                Preview); when set, client_id/client_secret are not required.
            _no_auth: TESTING ONLY. Send no authentication headers. Requires a wheel
                built with ``--features testing``; cannot be combined with other auth args.
        """
        if _no_auth:
            if client_id is not None or client_secret is not None or auth is not None or headers_provider is not None:
                raise ValueError(
                    "_no_auth=True cannot be combined with client_id/client_secret, auth=, or headers_provider="
                )
            if table_properties is None:
                raise ValueError("table_properties is required")
            from zerobus.sdk.shared.avro import make_encoder

            avro_encoder = make_encoder(table_properties.avro_schema)
            rust_stream = self._inner.create_stream_no_auth(table_properties, options)
            return ZerobusStream(rust_stream, avro_encoder=avro_encoder)

        if auth is not None and (client_id is not None or client_secret is not None):
            raise ValueError(
                "client_id/client_secret cannot be combined with auth=; "
                "pass table_properties as a keyword when using auth=, "
                "e.g. create_stream(table_properties=..., auth=...)"
            )
        if table_properties is None:
            raise ValueError("table_properties is required")

        from zerobus.sdk.shared.avro import make_encoder

        avro_encoder = make_encoder(table_properties.avro_schema)

        if isinstance(auth, PersonalAccessToken):
            rust_stream = self._inner.create_stream_pat(table_properties, auth.token, options)
        elif auth is not None:
            if not isinstance(auth, FederatedToken):
                raise ValueError("auth= must be a FederatedToken or PersonalAccessToken instance")
            # External-IdP federation (RFC 8693). Build a FRESH native supplier per
            # stream (not memoized on the FederatedToken, which would freeze the
            # first loop's task-locals and policy). allow_async=False: the sync SDK
            # cannot drive an awaitable, so an async callback is rejected as misuse.
            # Reuse still shares the cache via the stable _cache_identity.
            native_supplier = _core.IdpSupplier(auth.idp_token_supplier, False, auth._cache_identity)
            # The native supplier holds the callback (and any async context) on a
            # GC-visible holder that it references only weakly; create_stream_federated
            # moves the sole retained strong reference onto the stream, keeping a
            # self-referential owner/stream/callback cycle collectable.
            rust_stream = self._inner.create_stream_federated(
                table_properties, native_supplier, auth.databricks_client_id, options
            )
        elif headers_provider is not None:
            # Use custom headers provider (ignores client_id/client_secret)
            rust_stream = self._inner.create_stream_with_headers_provider(table_properties, headers_provider, options)
        else:
            # Use OAuth authentication
            if client_id is None or client_secret is None:
                raise ValueError("client_id and client_secret are required unless auth= or headers_provider= is given")
            rust_stream = self._inner.create_stream(client_id, client_secret, table_properties, options)
        return ZerobusStream(rust_stream, avro_encoder=avro_encoder)

    def create_unary_client(
        self,
        table_name: str,
        auth: Union[OAuthCredentials, PersonalAccessToken, FederatedToken, _core.HeadersProvider],
        options: Optional[UnaryClientOptions] = None,
    ) -> "UnaryClient":
        """
        Create a unary client that ingests JSON records into one table without
        opening a stream.

        Each ``ingest_records`` call sends its batch in one request and returns once
        the server confirms the records are durable. Creating the client sends
        nothing; the connection opens on the first call.

        Args:
            table_name: Fully qualified table name (catalog.schema.table).
            auth: How the client authenticates; required. One of
                :class:`OAuthCredentials`, :class:`PersonalAccessToken` (Private
                Preview), :class:`FederatedToken`, or a :class:`HeadersProvider`
                instance, whose ``get_headers()`` is called before every call attempt.
                An exception raised by ``get_headers()`` is not retried; the call
                raises ``NonRetriableException``.
            options: Optional :class:`UnaryClientOptions`.

        Returns:
            A :class:`UnaryClient`.

        Raises:
            ValueError: ``table_name`` is not a string or is empty or whitespace-only,
                ``auth`` is not one of the types above, or an option is out of range
                (see :class:`UnaryClientOptions`).
            NonRetriableException: The endpoint cannot be parsed. Credentials are
                first used on the first call.
        """
        _require_non_empty_token(table_name, name="table_name")
        if isinstance(auth, OAuthCredentials):
            return self._inner.create_unary_client(
                table_name, options, client_id=auth.client_id, client_secret=auth.client_secret
            )
        if isinstance(auth, PersonalAccessToken):
            return self._inner.create_unary_client(table_name, options, personal_access_token=auth.token)
        if isinstance(auth, FederatedToken):
            # A fresh native supplier per client, as in create_stream; the client keeps
            # the strong reference to its callback holder.
            native_supplier = _core.IdpSupplier(auth.idp_token_supplier, False, auth._cache_identity)
            return self._inner.create_unary_client(
                table_name, options, idp_supplier=native_supplier, databricks_client_id=auth.databricks_client_id
            )
        if isinstance(auth, _core.HeadersProvider):
            return self._inner.create_unary_client(table_name, options, headers_provider=auth)
        raise ValueError(
            "auth must be an OAuthCredentials, PersonalAccessToken, FederatedToken or HeadersProvider instance"
        )

    def persistent_stream_builder(self) -> PersistentStreamBuilder:
        """
        Start building a persistent (Eos) stream.

        A persistent stream records its identity and committed offset on the server, so
        ``PersistentStreamBuilder.resume()`` can open it after a restart with exactly-once
        delivery. Resume is a first open governed by ``create_retries``. It supports JSON
        and protobuf records, with OAuth, a personal access token, or a custom headers
        provider.
        """
        return PersistentStreamBuilder(self._inner)

    def recreate_stream(self, old_stream: ZerobusStream):
        """Recreate a stream from an old stream, preserving the Avro encoder if set."""
        rust_stream = self._inner.recreate_stream(old_stream._inner)
        return ZerobusStream(rust_stream, avro_encoder=old_stream._avro)


def get_token(
    workspace_url: str,
    table_name: str,
    client_id: str,
    client_secret: str,
    workspace_id: str,
) -> OAuthToken:
    """
    Fetch the table-scoped OAuth token the SDK uses for its streams, e.g. for a
    Kafka producer's SASL/OAUTHBEARER callback. Every call mints a new token.

    Raises:
        NonRetriableException: Invalid input, or the request was rejected.
        ZerobusException: The token endpoint failed or timed out (retryable).
    """
    return _from_native(_core.get_token(workspace_url, table_name, client_id, client_secret, workspace_id))


# Direct re-exports
RecordAcknowledgment = _core.sync.RecordAcknowledgment
UnaryClient = _core.sync.UnaryClient
UnaryIngestResult = _core.UnaryIngestResult

# Re-export common types for convenience
HeadersProvider = _core.HeadersProvider
RecordType = _core.RecordType
StreamConfigurationOptions = _core.StreamConfigurationOptions
TableProperties = _core.TableProperties
StreamStats = _core.StreamStats
LastStreamError = _core.LastStreamError
AckCallback = _core.AckCallback
ZerobusException = _core.ZerobusException
NonRetriableException = _core.NonRetriableException

__all__ = [
    "ZerobusSdk",
    "ZerobusStream",
    "PersistentStream",
    "PersistentStreamBuilder",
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
    "AckCallback",
    "HeadersProvider",
    "OAuthToken",
    "get_token",
    "ZerobusException",
    "NonRetriableException",
]
