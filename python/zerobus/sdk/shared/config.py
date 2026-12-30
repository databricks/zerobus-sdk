"""
Configuration classes for Zerobus SDK.

This module provides documentation for configuration types exported from the Rust core.
The actual implementation is in the Rust layer, but this module adds Python-friendly
documentation and examples.
"""

# Re-export from Rust core with added documentation
from zerobus._zerobus_core import AckCallback, StreamConfigurationOptions, UnaryClientOptions

# Add module-level documentation
AckCallback.__doc__ = """
Base class for logical ingest submission acknowledgment callbacks.

Subclass this in Python to create custom callbacks that are invoked once per
successfully queued logical ingest submission that later acknowledges or fails.
A batch that is accepted by the stream produces one callback, not one callback
per record in the batch. Pre-queue validation, size, type, and closed-stream
failures raise immediately and do not generate a callback. ``close()`` waits at
most ``callback_max_wait_time_ms`` (default 5000) for in-flight callbacks, so a
callback per queued submission is not guaranteed if that budget expires.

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
    >>> class MyCallback(AckCallback):
    ...     def on_ack(self, offset: int):
    ...         print(f"Submission acknowledged at offset {offset}")
    ...
    ...     def on_error(self, offset: int, error_message: str):
    ...         print(f"Error at offset {offset}: {error_message}")
    ...
    >>> options = StreamConfigurationOptions(ack_callback=MyCallback())

Methods:
    on_ack(offset: int) -> None:
        Called when a logical ingest submission is acknowledged by the server.

        Args:
            offset: The offset of the acknowledged submission

    on_error(offset: int, error_message: str) -> None:
        Called when a logical ingest submission encounters an error.

        Args:
            offset: The offset of the failed submission
            error_message: Description of the error
"""

StreamConfigurationOptions.__doc__ = """
Configuration options for stream behavior.

All parameters are optional and will use defaults if not specified.

Args:
    record_type: Optional. The record format is inferred from TableProperties (a
        descriptor selects Protobuf, an avro_schema selects Avro, neither selects JSON).
        A value other than RecordType.UNSPECIFIED must match that inferred format, else
        stream creation raises ValueError. Default: RecordType.UNSPECIFIED
    max_inflight_records: Maximum number of records that can be sent to the
        server before waiting for acknowledgment. Default: 1000000. Minimum 1:
        0 makes stream creation raise a non-retryable error. On 32-bit
        targets, a value above 268,435,455 makes stream creation raise a
        non-retryable error. On any target, so does a value whose memory
        cannot be reserved. On Linux, the OS can still kill the process
        later if it overcommits memory.
    recovery: Whether to enable automatic recovery of the stream in case of
        failure (reconnects after an established stream is lost). With recovery off
        and create_retries unset, a refused first open is not retried. Default: True
    recovery_timeout_ms: Timeout for stream recovery in milliseconds (for one
        attempt of recovery). Default: 15000
    recovery_backoff_ms: Base backoff time in milliseconds between stream creation
        and recovery retries. Each wait is this value plus random jitter of up to the
        same amount, so it lies between this value and twice this value. A longer server
        RetryInfo delay, or a token endpoint's Retry-After after a 408 or 429 (honored up
        to 60 s), takes the place of this value in both, so a 60 s delay waits 60 to
        120 s. A value of 0 retries immediately unless the server sends such a delay.
        Default: 2000
    recovery_retries: Maximum number of reconnect attempts after an established stream
        is lost. While create_retries is None, it also bounds the first-open retries
        when recovery is enabled. Default: 4
    create_retries: Maximum retries for a first open, including create_stream(),
        recreate_stream(), and, with the corresponding builder or Arrow option,
        persistent build() and resume(), create_arrow_stream(), and
        recreate_arrow_stream(). None (default) follows recovery_retries: the first open
        is retried up to recovery_retries times when recovery is True, and not at all
        when it is False. An integer n from 0 to 4294967295 retries the first open up to
        n times whether or not recovery is enabled; other non-retryable errors are not
        retried. While the first open has at least one retry, one auth rejection is
        retried once after the credential is refreshed (not with a personal access
        token, which can't be refreshed), and that retry uses one of the retries; with 0
        an auth rejection is not retried. A non-integer value, including
        bool, raises TypeError; an integer outside that range raises ValueError.
        Reconnects still follow recovery and recovery_retries. Default: None
    server_lack_of_ack_timeout_ms: The number of ms in which, if we do not
        receive an acknowledgement, the server is considered unresponsive.
        Default: 60000. Minimum 1: 0 makes stream creation raise a non-retryable error.
    flush_timeout_ms: Timeout for flushing the stream in milliseconds.
        Default: 300000
    stream_paused_max_wait_time_ms: Maximum time in milliseconds to wait during
        graceful stream close. When the server sends a CloseStreamSignal, the SDK
        can pause and wait for in-flight records to be acknowledged.
        - None: Wait for the full server-specified duration (most graceful)
        - 0: Immediate recovery, close stream right away
        - x: Wait up to min(x, server_duration) milliseconds
        Default: None
    callback_max_wait_time_ms: Maximum time in milliseconds to wait for callbacks
        to finish after calling close() on the stream.
        - None: Wait forever
        - x: Wait up to x milliseconds
        Default: 5000
    ack_callback: Callback invoked once per successfully queued logical ingest
        submission when it later acknowledges or fails. A batch that is accepted
        by the stream produces one callback. Pre-queue failures do not generate a
        callback. Must be a class extending AckCallback. Default: None

Example:
    >>> from zerobus.sdk.shared import StreamConfigurationOptions, AckCallback
    >>>
    >>> class MyCallback(AckCallback):
    ...     def on_ack(self, offset: int):
    ...         print(f"Ack: {offset}")
    ...
    >>> options = StreamConfigurationOptions(
    ...     max_inflight_records=10000,
    ...     recovery=True,
    ...     ack_callback=MyCallback()
    ... )
"""

UnaryClientOptions.__doc__ = """
Configuration options for a unary client (``create_unary_client``).

All parameters are optional and use the Rust core's defaults. ``create_unary_client``
raises ValueError for a value outside the range given here. An integer option outside
the 64-bit range raises ValueError and one given a ``bool`` raises TypeError, both at
once, in the constructor or when it is set.

Args:
    recovery: Whether a call that failed with a retryable error is sent again.
        recovery=False disables automatic retries. After an error that follows
        the send, it is unknown whether the batch was written, and sending it
        again can write it twice. Default: True
    recovery_retries: Maximum number of retries of a failed call, from 0 to
        4294967295. Default: 4
    recovery_backoff_ms: Base backoff time in milliseconds between retries, 0 or
        more. Each wait is this value plus random jitter of up to the same amount.
        A longer server RetryInfo delay, or a token endpoint's Retry-After after a 408
        or 429 (honored up to 60 s), takes the place of this value in both.
        Default: 2000
    server_lack_of_ack_timeout_ms: Timeout in milliseconds for each call attempt,
        from getting the headers until the server confirms the batch is durable.
        This bound assumes HeadersProvider.get_headers(),
        HeadersProvider.invalidate() and the IdP supplier return promptly. The
        timeout cannot interrupt a blocking callback.
        Must be greater than 0. Default: 60000
    max_ingest_payload_bytes: Maximum request body size in bytes per call, counting
        the brackets and commas of the JSON array of records. A larger batch raises
        NonRetriableException before anything is sent. Must be greater than 0.
        Default: 10420224 (10 MiB minus 64 KiB)
    record_type: RecordType.UNSPECIFIED (default) or RecordType.JSON, which both mean
        JSON. Unary clients accept only JSON records, so RecordType.PROTO and
        RecordType.AVRO raise ValueError.

Example:
    >>> from zerobus.sdk.shared import UnaryClientOptions
    >>> options = UnaryClientOptions(recovery_retries=2, recovery_backoff_ms=500)
"""

__all__ = ["AckCallback", "StreamConfigurationOptions", "UnaryClientOptions"]
