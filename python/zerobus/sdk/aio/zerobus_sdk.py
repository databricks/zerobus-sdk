"""
Asynchronous Zerobus SDK (Rust-backed).

This module provides a high-performance asynchronous interface for ingesting records
into Databricks tables via the Zerobus service. The implementation is backed by a
Rust core with native async/await support for optimal performance in async applications.

Example:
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
    ...         application_name="my-app/1.0",  # optional
    ...     )
    ...
    ...     props = TableProperties("catalog.schema.table")
    ...     stream = await sdk.create_stream(
    ...         client_id="your-client-id",
    ...         client_secret="your-client-secret",
    ...         table_properties=props
    ...     )
    ...
    ...     # Optimized async API - returns offset directly
    ...     offset = await stream.ingest_record_offset('{"value": "record_data"}')
    ...     print(f"Queued at offset {offset}")
    ...
    ...     # Batch API - returns one offset for the batch
    ...     batch_offset = await stream.ingest_records_offset([
    ...         '{"value": "record1"}',
    ...         '{"value": "record2"}',
    ...     ])
    ...
    ...     await stream.flush()  # Ensure all records are sent
    ...     await stream.close()
    >>>
    >>> asyncio.run(main())
"""

import asyncio
import concurrent.futures
import threading
from typing import Any, Iterator, List, Optional, Union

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

# Import base Rust stream class
_RustZerobusStream = _core.aio.ZerobusStream
_RustAsyncZerobusArrowStream = _core.arrow.AsyncZerobusArrowStream
_RustPersistentStream = _core.aio.PersistentStream


# The core's error text for a recreate that starts while another runs.
_RECREATE_RUNNING = (
    "Stream is in invalid state: the stream is already being recreated; use the stream that recreate returns"
)


class _RecreateCall:
    """One recreate call of a source stream, and the future it awaits now."""

    __slots__ = ("waiter", "resumed")

    def __init__(self):
        # The future this call awaits, or None between awaits.
        self.waiter = None
        # Completes when this call awaits again or lets go of the handoff. A
        # concurrent.futures.Future, so a call on another event loop or thread can
        # wait for it.
        self.resumed = concurrent.futures.Future()


class _RecreateHandoff:
    """Keeps a recreated stream until a recreate call of the same source returns it.

    The native recreate calls ``finish`` when it ends: with the new stream as soon
    as the core recreate returns, or with no stream when it fails or its future is
    dropped. A cancel can reach the awaiting task before that, so:

    - While a call awaits the recreate, another call raises, as the core would.
    - A call after a cancel waits for the native recreate to end. Then it returns
      the kept stream, or calls the core again if no stream was kept.
    """

    __slots__ = ("_lock", "_stream", "_owner", "_running")

    def __init__(self):
        # finish() runs on a core thread, so every field change takes the lock.
        self._lock = threading.Lock()
        self._stream = None
        # The call that awaits the recreate, or None.
        self._owner = None
        # Completes when the native recreate ends. A concurrent.futures.Future, not an
        # asyncio one, so a retry on another event loop or thread can wait for it.
        self._running = None

    def finish(self, stream=None):
        """Records the end of the native recreate. Called on a core thread."""
        with self._lock:
            if stream is not None:
                self._stream = stream
            running, self._running = self._running, None
        if running is not None:
            try:
                running.set_result(None)
            except concurrent.futures.InvalidStateError:
                pass

    async def _claim(self, call):
        """Makes ``call`` the awaiting call, or raises while another call awaits."""
        while True:
            with self._lock:
                owner = self._owner
                waiter = owner.waiter if owner is not None else None
                # task.cancel() cancels the future the task awaits at once, but the
                # task leaves recreate() only when it runs again. A call whose future
                # is cancelled no longer awaits, so this call takes over at once.
                if owner is None or (waiter is not None and waiter.cancelled()):
                    self._owner = call
                    return
                if waiter is not None and not waiter.done():
                    raise _core.NonRetriableException(_RECREATE_RUNNING)
                resumed = owner.resumed
            # The owner's future is done, or the owner is between awaits. It may still
            # be cancelled, return the stream or await again. Wait until it awaits
            # again or lets go, then look again.
            await asyncio.shield(asyncio.wrap_future(resumed))

    async def _wait(self, call, awaitable):
        with self._lock:
            call.waiter = asyncio.ensure_future(awaitable)
            awaited, call.resumed = call.resumed, concurrent.futures.Future()
        # This call awaits now: wake the calls that wait for it, so they raise.
        awaited.set_result(None)
        try:
            return await call.waiter
        finally:
            with self._lock:
                call.waiter = None

    async def recreate(self, start):
        """Returns the kept stream, or the result of ``start(self)``."""
        call = _RecreateCall()
        await self._claim(call)
        try:
            while True:
                with self._lock:
                    stream, self._stream = self._stream, None
                    if stream is not None:
                        return stream
                    running = self._running
                    if running is None:
                        self._running = concurrent.futures.Future()
                        break
                # A cancelled recreate still runs: wait for it to end. The shield keeps
                # a cancel of this call from cancelling the shared future.
                await self._wait(call, asyncio.shield(asyncio.wrap_future(running)))
            try:
                recreate = start(self)
            except BaseException:
                # The native recreate did not start, so it never calls finish().
                self.finish()
                raise
            stream = await self._wait(call, recreate)
            with self._lock:
                # finish() kept the stream too; this call returns it instead.
                if self._stream is stream:
                    self._stream = None
            return stream
        finally:
            with self._lock:
                # A call that took over after a cancel owns the handoff now.
                if self._owner is call:
                    self._owner = None
            # Wake the waiting calls only after this call lets go, so none of them
            # sees it still own the handoff while it awaits nothing.
            call.resumed.set_result(None)


class ZerobusStream:
    """
    Python wrapper around Rust ZerobusStream that provides optimized ingest_record.

    This wrapper implements a two-stage await pattern for ingest_record:
    1. First await: Submits record quickly and returns a future
    2. Second await: Waits for acknowledgment

    This allows batching submissions without blocking on acknowledgments.
    Handles Avro encoding transparently when avro_schema is set.
    """

    def __init__(self, rust_stream: _RustZerobusStream, avro_encoder=None):
        self._inner = rust_stream
        self._avro = avro_encoder  # AvroEncoder for an Avro stream, else None
        # Made with the stream, so concurrent recreates of it share one handoff.
        self._recreate_handoff = _RecreateHandoff()

    def _encode_payload(self, payload):
        """Encode payload to Avro bytes on an Avro stream; else pass through."""
        return payload if self._avro is None else self._avro.encode(payload)

    def _encode_payloads(self, payloads):
        """Encode a batch on an Avro stream; else pass through."""
        return payloads if self._avro is None else self._avro.encode_batch(payloads)

    async def ingest_record(self, payload: Any):
        """Ingest a single record (deprecated - use ingest_record_offset).

        This method uses a two-stage await pattern for optimal performance:
        - First await (this method): Submits the record and returns quickly with a future
        - Second await (the returned future): Waits for server acknowledgment

        Example:
            # Fast submission - queue all records quickly
            futures = []
            for record in records:
                future = await stream.ingest_record(record)  # Returns quickly!
                futures.append(future)

            # Wait for all acknowledgments concurrently
            await asyncio.gather(*futures)

        Args:
            payload: Record data (bytes, str, dict, or protobuf Message)

        Returns:
            An awaitable future that, when awaited, waits for acknowledgment and returns the offset
        """
        # Encode if avro
        payload = self._encode_payload(payload)
        # Stage 1: Submit record and get offset (fast!)
        offset = await self._inner.ingest_record_offset(payload)

        # Stage 2: Return a lazy coroutine that only starts waiting when awaited
        async def wait_for_ack():
            await self._inner.wait_for_offset(offset)
            return offset

        return wait_for_ack()

    # Forward all other methods to the inner Rust stream
    async def ingest_record_offset(self, payload: Any):
        """Submit record and return offset immediately (no waiting).

        Resolves as soon as the record is queued; the SDK sends it and tracks its
        acknowledgment in the background. The idiomatic flow is to ingest in a loop and
        ``await flush()`` once to confirm durability (or use an ``AckCallback``).
        """
        payload = self._encode_payload(payload)
        return await self._inner.ingest_record_offset(payload)

    def ingest_record_nowait(self, payload: Any):
        """Submit record without waiting (fire-and-forget).

        Spawns a detached task and discards enqueue errors. ``flush()`` can complete
        before the task allocates an offset, so this is not a safe durability path.
        Prefer ``ingest_record_offset()`` or ``ingest_records_offset()``.
        """
        payload = self._encode_payload(payload)
        return self._inner.ingest_record_nowait(payload)

    async def ingest_records_offset(self, payloads):
        """Submit batch of records and return final offset."""
        payloads = self._encode_payloads(payloads)
        return await self._inner.ingest_records_offset(payloads)

    def ingest_records_nowait(self, payloads):
        """Submit batch of records without waiting.

        Same detached-task caveats as ``ingest_record_nowait()``. Prefer
        ``ingest_records_offset()``.
        """
        payloads = self._encode_payloads(payloads)
        return self._inner.ingest_records_nowait(payloads)

    async def wait_for_offset(self, offset: int):
        """Block until a specific offset is acknowledged.

        Use when you need to confirm a specific record before continuing; acks are
        ordered, so waiting on the last offset returned confirms all prior records too.
        For bulk durability, prefer ingesting in a loop and ``await flush()`` once (or an
        ``AckCallback``).
        """
        return await self._inner.wait_for_offset(offset)

    async def flush(self):
        """Flush all pending records, awaiting until they are acknowledged.

        The idiomatic way to confirm durability: ingest in a loop, then ``await flush()``
        once to confirm everything queued so far is committed.
        """
        return await self._inner.flush()

    async def close(self):
        """Close the stream."""
        return await self._inner.close()

    async def get_unacked_records(self) -> Iterator[bytes]:
        """
        Get iterator of unacknowledged records.

        Returns:
            Iterator[bytes]: Iterator yielding record payloads that have been ingested but not yet acknowledged.
        """
        records = await self._inner.get_unacked_records()
        return iter(records)

    async def get_unacked_batches(self):
        """
        Get iterator of unacknowledged batches.

        Returns:
            Iterator[List[bytes]]: Iterator yielding batches, where each batch is a list of record payloads.
        """
        batches = await self._inner.get_unacked_batches()
        return iter(batches)

    @property
    def stream_id(self):
        """Get the stream ID (placeholder)."""
        return "stream-placeholder-id"

    def get_state(self):
        """Get the current stream state (placeholder)."""
        return 1  # OPENED state


class ZerobusArrowStream:
    """
    Asynchronous Arrow Flight stream for ingesting pyarrow RecordBatches.

    """

    def __init__(self, rust_stream: _RustAsyncZerobusArrowStream):
        self._inner = rust_stream
        # Made with the stream, so concurrent recreates of it share one handoff.
        self._recreate_handoff = _RecreateHandoff()

    async def ingest_batch(self, batch) -> int:
        """
        Ingest a pyarrow.RecordBatch or pyarrow.Table.

        Args:
            batch: A pyarrow.RecordBatch or pyarrow.Table to ingest.

        Returns:
            The offset ID assigned to this batch.
        """
        from zerobus.sdk.shared.arrow import _serialize_batch

        ipc_bytes = _serialize_batch(batch)
        return await self._inner.ingest_batch(ipc_bytes)

    async def wait_for_offset(self, offset: int):
        """Block until a specific offset is acknowledged.

        Use when you need to confirm a specific batch before continuing; acks are
        ordered, so waiting on the last offset returned confirms all prior batches too.
        For bulk durability, prefer ingesting batches in a loop and ``await flush()``.
        """
        return await self._inner.wait_for_offset(offset)

    async def flush(self):
        """Flush all pending batches, awaiting until they are acknowledged.

        The idiomatic way to confirm durability: ingest batches in a loop, then
        ``await flush()`` once to confirm everything queued so far is committed.
        """
        return await self._inner.flush()

    async def close(self):
        """Close the stream gracefully."""
        return await self._inner.close()

    @property
    def is_closed(self) -> bool:
        """Whether the stream is closed. A close that is in progress counts as closed.

        After a cancelled ``close()`` (for example an ``asyncio.wait_for``
        timeout), this may return ``False``. If the close was still waiting for
        another call, such as ``flush()``, the stream stays open. Otherwise
        ingests already fail until the stream's teardown ends. Await ``close()``
        again to finish closing.
        """
        return self._inner.is_closed

    @property
    def table_name(self) -> str:
        """Get the table name."""
        return self._inner.table_name

    async def get_unacked_batches(self) -> list:
        """
        Get unacknowledged batches as a list of pyarrow.RecordBatch.

        Returns:
            List of pyarrow.RecordBatch objects.
        """
        from zerobus.sdk.shared.arrow import _deserialize_batch

        ipc_list = await self._inner.get_unacked_batches()
        return [_deserialize_batch(ipc_bytes) for ipc_bytes in ipc_list]


class UnaryClient:
    """Ingest JSON records into one table without opening a stream.

    Use the client on the event loop that created it. It can be shared by many
    tasks. Its methods are coroutines, so ``asyncio.create_task`` works. Record
    conversion and the request start when the coroutine runs, not when it is created.
    """

    def __init__(self, rust_client: _core.aio.UnaryClient):
        self._inner = rust_client

    async def ingest_records(self, records: Union[List[str], List[Any]]) -> "UnaryIngestResult":
        """Send a batch of JSON records and wait until they are durable.

        Each record is JSON text or a JSON-serializable value. An empty batch
        sends nothing. A retry can write the batch more than once. If the call is
        cancelled, it is unknown whether the batch was written; sending it again
        can write it twice, even with ``recovery=False``. Don't change the batch
        until the call finishes.

        Raises:
            ValueError: A record has a circular reference (from ``json.dumps``).
            TypeError: A record cannot be serialized, or the batch is not iterable
                or is a string, bytes-like value, or mapping.
            NonRetriableException: A record is not exactly one JSON object, the
                batch is too large, or the server gives a terminal rejection.
            ZerobusException: A retryable error remains after retries.
        """
        return await self._inner.ingest_records(records)

    async def ingest_record(self, record: Union[str, Any]) -> "UnaryIngestResult":
        """Send one JSON record and wait until it is durable.

        Each call waits for the server. If the call is cancelled, it is unknown
        whether the record was written; sending it again can write it twice, even
        with ``recovery=False``. See ``ingest_records`` for errors and retry behavior.
        """
        return await self._inner.ingest_record(record)


class PersistentStream:
    """
    A durable, recoverable ingestion stream (Eos).

    Create or resume one with ``ZerobusSdk.persistent_stream_builder()``. Ingest in a loop,
    then ``await flush()`` once to confirm the batch.

    This wrapper makes every method a coroutine function, so ``asyncio.create_task(stream.flush())``
    works. The native methods return futures, which ``create_task`` rejects.
    """

    def __init__(self, rust_stream: _RustPersistentStream):
        self._inner = rust_stream

    @property
    def stream_id(self) -> Optional[str]:
        """The durable stream identity. Persist it to resume the stream later."""
        return self._inner.stream_id

    @property
    def resume_watermark(self) -> Optional[int]:
        """The offset the server had committed when the stream opened, or ``None`` if nothing
        was committed yet. A new stream created with ``offset_id_seed`` above 0 reports
        ``offset_id_seed - 1``, and so does a resume before its first commit."""
        return self._inner.resume_watermark

    @property
    def is_closed(self) -> bool:
        """Whether the stream is closed. A close that is in progress counts as closed."""
        return self._inner.is_closed

    async def ingest_record_offset(self, payload: Any) -> int:
        """Queue a record and return its offset. Does not wait for the acknowledgment."""
        return await self._inner.ingest_record_offset(payload)

    async def ingest_records_offset(self, payloads) -> Optional[int]:
        """Queue a batch and return one offset for it, or ``None`` for an empty batch."""
        return await self._inner.ingest_records_offset(payloads)

    async def wait_for_offset(self, offset: int) -> None:
        """Wait until the server acknowledges ``offset``."""
        await self._inner.wait_for_offset(offset)

    async def flush(self) -> None:
        """Wait until the server acknowledges all pending records."""
        await self._inner.flush()

    async def close(self) -> None:
        """Flush pending records and close the stream."""
        await self._inner.close()


class PersistentStreamBuilder(_PersistentStreamBuilderBase):
    """Fluent builder that creates or resumes a persistent (Eos) stream.

    Obtain one from ``ZerobusSdk.persistent_stream_builder()``, set the table, authentication
    and record format, then call ``build()`` or ``resume()``.

    Example:
        >>> stream = await (
        ...     sdk.persistent_stream_builder()
        ...     .table("catalog.schema.events")
        ...     .oauth("client-id", "client-secret")
        ...     .json()
        ...     .build()
        ... )
        >>> stream_id = stream.stream_id  # persist this to resume after a restart
    """

    async def build(self) -> PersistentStream:
        """Open a new persistent stream. The server assigns its ``stream_id``.

        Raises:
            ValueError: If the table, authentication, or record format is not set.
        """
        table_properties, settings = self._native_args()
        return PersistentStream(await self._sdk.open_persistent_stream(table_properties, settings))

    async def resume(self, stream_id: str) -> PersistentStream:
        """Open an existing persistent stream by its ``stream_id``.

        This is a first open governed by ``create_retries``, not an automatic reconnect.
        The table and record format must match those the stream was created with. New
        records get offsets that start after ``resume_watermark``.

        Raises:
            ValueError: If the table, authentication, or record format is not set.
            NonRetriableException: If ``offset_id_seed`` was set, even to 0.
        """
        table_properties, settings = self._native_args()
        return PersistentStream(
            await self._sdk.open_persistent_stream(table_properties, settings, self._check_stream_id(stream_id))
        )


class ZerobusSdk:
    """Python wrapper around Rust ZerobusSdk that returns wrapped streams."""

    def __init__(
        self,
        host: str,
        unity_catalog_url: str,
        application_name: Optional[str] = None,
        connection_per_stream: bool = True,
        *,
        producer_id: Optional[str] = None,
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
        """
        self._inner = _core.aio.ZerobusSdk(
            host, unity_catalog_url, application_name, connection_per_stream, producer_id
        )

    async def create_arrow_stream(
        self, table_name: str, schema, client_id: str, client_secret: str, options=None
    ) -> ZerobusArrowStream:
        """
        Create an Arrow Flight stream with OAuth client credentials (async).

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
        rust_stream = await self._inner.create_arrow_stream(table_name, schema_bytes, client_id, client_secret, options)
        return ZerobusArrowStream(rust_stream)

    async def create_arrow_stream_with_headers_provider(
        self, table_name: str, schema, headers_provider, options=None
    ) -> ZerobusArrowStream:
        """
        Create an Arrow Flight stream with a custom headers provider (async).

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
        rust_stream = await self._inner.create_arrow_stream_with_headers_provider(
            table_name, schema_bytes, headers_provider, options
        )
        return ZerobusArrowStream(rust_stream)

    async def recreate_arrow_stream(self, old_stream: ZerobusArrowStream) -> ZerobusArrowStream:
        """Recreate a closed Arrow stream with the same configuration.

        After a successful recreate, recreate the returned stream, not this one
        again. If opening the new stream or replaying the batches fails, the old
        stream can be retried, but the retry can write batches twice.

        To apply a timeout without cancelling the recreate, keep its task and use
        `asyncio.shield`, as shown in `recreate_stream`. If the task is cancelled,
        keep `old_stream` and call `recreate_arrow_stream(old_stream)` again, then
        use, flush and close the stream it returns. A recreate that finished keeps
        its new stream on `old_stream` until that call, which returns it with no
        second replay. If the cancel stopped the recreate first, the call recreates
        again, which can write batches twice. A call made while the cancelled
        recreate still runs waits for it to end.

        Raises:
            NonRetriableException: The stream was already recreated, or another
                recreate of it is running.
        """
        rust_stream = await old_stream._recreate_handoff.recreate(
            lambda handoff: self._inner.recreate_arrow_stream(old_stream._inner, handoff=handoff)
        )
        return ZerobusArrowStream(rust_stream)

    async def create_stream(
        self,
        client_id: str = None,
        client_secret: str = None,
        table_properties=None,
        options=None,
        headers_provider=None,
        *,
        auth=None,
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
            auth: Optional FederatedToken for external-IdP (e.g. Entra ID) federation
                (its idp_token_supplier may be a sync or async callable), or
                PersonalAccessToken for a Databricks personal access token (Private
                Preview); when set, client_id/client_secret are not required.
        """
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
            rust_stream = await self._inner.create_stream_pat(table_properties, auth.token, options)
        elif auth is not None:
            if not isinstance(auth, FederatedToken):
                raise ValueError("auth= must be a FederatedToken or PersonalAccessToken instance")
            # External-IdP federation (RFC 8693). Build a FRESH native supplier per
            # stream, here inside the running loop so allow_async=True can capture
            # the current loop's task-locals to drive an async callback. Not
            # memoized on the FederatedToken (a cached handle would freeze the first
            # loop, breaking a later asyncio.run()). Reuse shares via _cache_identity.
            native_supplier = _core.IdpSupplier(auth.idp_token_supplier, True, auth._cache_identity)
            # The native supplier holds the callback (and the captured loop/context)
            # on a GC-visible holder that it references only weakly;
            # create_stream_federated moves the sole retained strong reference onto
            # the stream, keeping a self-referential owner/stream/callback cycle
            # collectable.
            rust_stream = await self._inner.create_stream_federated(
                table_properties, native_supplier, auth.databricks_client_id, options
            )
        elif headers_provider is not None:
            # Use custom headers provider (ignores client_id/client_secret)
            rust_stream = await self._inner.create_stream_with_headers_provider(
                table_properties, headers_provider, options
            )
        else:
            # Use OAuth authentication
            if client_id is None or client_secret is None:
                raise ValueError("client_id and client_secret are required unless auth= or headers_provider= is given")
            rust_stream = await self._inner.create_stream(client_id, client_secret, table_properties, options)
        return ZerobusStream(rust_stream, avro_encoder=avro_encoder)

    async def create_unary_client(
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
        nothing; the connection opens on the first call. Use the client on the
        event loop that created it. If a call is cancelled, it is unknown whether
        its batch was written. Sending it again can write it twice, even with
        ``recovery=False``.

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
            rust_client = await self._inner.create_unary_client(
                table_name, options, client_id=auth.client_id, client_secret=auth.client_secret
            )
        elif isinstance(auth, PersonalAccessToken):
            rust_client = await self._inner.create_unary_client(table_name, options, personal_access_token=auth.token)
        elif isinstance(auth, FederatedToken):
            # A fresh native supplier per client, as in create_stream; the client keeps
            # the strong reference to its callback holder.
            native_supplier = _core.IdpSupplier(auth.idp_token_supplier, True, auth._cache_identity)
            rust_client = await self._inner.create_unary_client(
                table_name, options, idp_supplier=native_supplier, databricks_client_id=auth.databricks_client_id
            )
        elif isinstance(auth, _core.HeadersProvider):
            rust_client = await self._inner.create_unary_client(table_name, options, headers_provider=auth)
        else:
            raise ValueError(
                "auth must be an OAuthCredentials, PersonalAccessToken, FederatedToken or HeadersProvider instance"
            )
        return UnaryClient(rust_client)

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

    async def recreate_stream(self, old_stream: ZerobusStream):
        """Recreate a stream from an old stream, preserving the Avro encoder if set.

        After a successful recreate, recreate the returned stream, not this one
        again. If opening the new stream or replaying the records fails, the old
        stream can be retried, but the retry can write records twice.

        To apply a timeout without cancelling the recreate, keep its task and shield it::

            import asyncio

            task = asyncio.ensure_future(sdk.recreate_stream(old_stream))
            try:
                new_stream = await asyncio.wait_for(asyncio.shield(task), timeout=30)
            except asyncio.TimeoutError:
                new_stream = await task

        If the task is cancelled, keep `old_stream` and call
        `recreate_stream(old_stream)` again, then use, flush and close the stream it
        returns. A recreate that finished keeps its new stream on `old_stream` until
        that call, which returns it with no second replay. If the cancel stopped the
        recreate first, the call recreates again, which can write records twice. A
        call made while the cancelled recreate still runs waits for it to end.

        Raises:
            NonRetriableException: The stream was already recreated, or another
                recreate of it is running.
        """
        rust_stream = await old_stream._recreate_handoff.recreate(
            lambda handoff: self._inner.recreate_stream(old_stream._inner, handoff=handoff)
        )
        return ZerobusStream(rust_stream, avro_encoder=old_stream._avro)


async def get_token(
    workspace_url: str,
    table_name: str,
    client_id: str,
    client_secret: str,
    workspace_id: str,
) -> OAuthToken:
    """
    Async variant of ``zerobus.get_token``.

    Raises:
        NonRetriableException: Invalid input, or the request was rejected.
        ZerobusException: The token endpoint failed or timed out (retryable).
    """
    raw = await _core.aio.get_token(workspace_url, table_name, client_id, client_secret, workspace_id)
    return _from_native(raw)


# Direct re-exports
UnaryIngestResult = _core.UnaryIngestResult

# Re-export common types for convenience
HeadersProvider = _core.HeadersProvider
RecordType = _core.RecordType
StreamConfigurationOptions = _core.StreamConfigurationOptions
TableProperties = _core.TableProperties
AckCallback = _core.AckCallback
ZerobusException = _core.ZerobusException
NonRetriableException = _core.NonRetriableException

__all__ = [
    "ZerobusSdk",
    "ZerobusStream",
    "PersistentStream",
    "PersistentStreamBuilder",
    "ZerobusArrowStream",
    "TableProperties",
    "StreamConfigurationOptions",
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
