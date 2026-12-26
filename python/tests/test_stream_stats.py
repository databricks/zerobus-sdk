"""Tests for ``stats()`` on every stream type, against a local endpoint that opens streams."""

import asyncio
import datetime
import inspect
import threading
import time

import pytest

from tests.retry_helpers import Headers
from tests.stream_helpers import ARROW, PERSISTENT, AckingEndpoint
from zerobus import _zerobus_core as core
from zerobus.sdk import aio, sync
from zerobus.sdk.shared import RecordType, StreamConfigurationOptions, TableProperties

TABLE = "catalog.schema.table"


def _options(**overrides):
    return StreamConfigurationOptions(record_type=RecordType.JSON, recovery_backoff_ms=1, **overrides)


def _sync_stream(endpoint, **overrides):
    sdk = sync.ZerobusSdk(endpoint.url, "http://127.0.0.1:1")
    return sdk.create_stream(
        table_properties=TableProperties(TABLE), options=_options(**overrides), headers_provider=Headers()
    )


async def _aio_stream(endpoint, **overrides):
    sdk = aio.ZerobusSdk(endpoint.url, "http://127.0.0.1:1")
    return await sdk.create_stream(
        table_properties=TableProperties(TABLE), options=_options(**overrides), headers_provider=Headers()
    )


def _records(count):
    return [f'{{"id": {i}}}' for i in range(count)]


def _assert_fresh(stats):
    assert isinstance(stats, core.StreamStats)
    assert stats.records_in_flight == 0
    assert stats.last_acked_offset is None
    assert stats.reconnects == 0
    assert stats.last_error is None


def _assert_utc(timestamp):
    assert isinstance(timestamp, datetime.datetime)
    assert timestamp.utcoffset() == datetime.timedelta(0)


class TestSyncStream:
    def test_fresh_stream_reports_nothing(self):
        with AckingEndpoint() as endpoint:
            stream = _sync_stream(endpoint)
            _assert_fresh(stream.stats())
            stream.close()

    def test_counts_records_until_acknowledged(self):
        with AckingEndpoint(hold_acks=True) as endpoint:
            stream = _sync_stream(endpoint)
            for record in _records(3):
                stream.ingest_record_offset(record)
            stream.ingest_records_offset(_records(2))
            held = stream.stats()
            assert held.records_in_flight == 5
            assert held.last_acked_offset is None

            endpoint.release_acks()
            stream.flush()
            flushed = stream.stats()
            assert flushed.records_in_flight == 0
            assert flushed.last_acked_offset == 3
            stream.close()

    def test_works_after_close(self):
        with AckingEndpoint() as endpoint:
            stream = _sync_stream(endpoint)
            stream.ingest_records_offset(_records(2))
            stream.flush()
            stream.close()
            stats = stream.stats()
            assert stats.records_in_flight == 0
            assert stats.last_acked_offset == 0

    def test_terminal_error_is_recorded(self):
        with AckingEndpoint(fail_streams=1, fail_status=9, fail_message=b"workspace blocked") as endpoint:
            stream = _sync_stream(endpoint, recovery=False)
            stream.ingest_record_offset(_records(1)[0])
            with pytest.raises(core.NonRetriableException):
                stream.flush()
            stats = stream.stats()
            assert stats.records_in_flight == 1
            error = stats.last_error
            assert isinstance(error, core.LastStreamError)
            assert error.grpc_code == 9
            assert error.is_retryable is False
            assert "workspace blocked" in error.message
            assert error.retry_delay is None
            _assert_utc(error.timestamp)
            assert "grpc_code=9" in repr(stats)

    def test_server_retry_delay_is_reported(self):
        with AckingEndpoint(fail_streams=1, fail_status=8, fail_message=b"slow down", retry_delay_s=2) as endpoint:
            stream = _sync_stream(endpoint, recovery=False)
            stream.ingest_record_offset(_records(1)[0])
            with pytest.raises(core.ZerobusException):
                stream.flush()
            error = stream.stats().last_error
            assert error.grpc_code == 8
            assert error.is_retryable is True
            assert error.retry_delay == datetime.timedelta(seconds=2)

    def test_recovery_counts_a_reconnect_and_keeps_the_error(self):
        with AckingEndpoint(fail_streams=1, fail_status=14, fail_message=b"going away") as endpoint:
            stream = _sync_stream(endpoint, recovery=True)
            stream.ingest_record_offset(_records(1)[0])
            stream.flush()
            stats = stream.stats()
            assert endpoint.streams_opened == 2
            assert stats.reconnects == 1
            assert stats.records_in_flight == 0
            assert stats.last_acked_offset == 0
            assert stats.last_error.grpc_code == 14
            assert stats.last_error.is_retryable is True
            stream.close()


class TestAsyncStream:
    def test_stats_is_not_a_coroutine(self):
        assert not inspect.iscoroutinefunction(aio.ZerobusStream.stats)
        assert not inspect.iscoroutinefunction(core.aio.ZerobusStream.stats)

    def test_counts_records_until_acknowledged(self):
        async def run(endpoint):
            stream = await _aio_stream(endpoint)
            _assert_fresh(stream.stats())
            await stream.ingest_records_offset(_records(3))
            assert stream.stats().records_in_flight == 3
            endpoint.release_acks()
            await stream.flush()
            stats = stream.stats()
            assert stats.records_in_flight == 0
            assert stats.last_acked_offset == 0
            await stream.close()
            assert stream.stats().last_acked_offset == 0

        with AckingEndpoint(hold_acks=True) as endpoint:
            asyncio.run(run(endpoint))

    def test_terminal_error_is_recorded(self):
        async def run(endpoint):
            stream = await _aio_stream(endpoint, recovery=False)
            await stream.ingest_record_offset(_records(1)[0])
            with pytest.raises(core.NonRetriableException):
                await stream.flush()
            error = stream.stats().last_error
            assert error.grpc_code == 9
            assert error.is_retryable is False
            _assert_utc(error.timestamp)

        with AckingEndpoint(fail_streams=1, fail_status=9) as endpoint:
            asyncio.run(run(endpoint))


def _wait_until(condition):
    """Poll ``condition``; the 30 s bound only stops a hung test."""
    for _ in range(3000):
        if condition():
            return
        time.sleep(0.01)
    raise AssertionError("condition never became true")


def _persistent_builder(sdk, endpoint):
    return sdk.persistent_stream_builder().table(TABLE).headers_provider(Headers()).json().recovery(False)


class TestPersistentStream:
    def test_sync_counts_records_until_acknowledged(self):
        with AckingEndpoint(kind=PERSISTENT, hold_acks=True) as endpoint:
            sdk = sync.ZerobusSdk(endpoint.url, "http://127.0.0.1:1")
            stream = _persistent_builder(sdk, endpoint).build()
            _assert_fresh(stream.stats())
            stream.ingest_records_offset(_records(2))
            assert stream.stats().records_in_flight == 2
            endpoint.release_acks()
            stream.flush()
            stats = stream.stats()
            assert stats.records_in_flight == 0
            assert stats.last_acked_offset == 0
            stream.close()
            assert stream.stats().last_acked_offset == 0

    def test_does_not_wait_behind_close(self):
        with AckingEndpoint(kind=PERSISTENT, hold_acks=True) as endpoint:
            sdk = sync.ZerobusSdk(endpoint.url, "http://127.0.0.1:1")
            stream = _persistent_builder(sdk, endpoint).build()
            stream.ingest_record_offset(_records(1)[0])
            closer = threading.Thread(target=stream.close)
            closer.start()
            try:
                # close() holds the stream's lock while it waits for the held acknowledgment, and
                # is_closed reads True while it does.
                _wait_until(lambda: stream.is_closed)
                result = []
                reader = threading.Thread(target=lambda: result.append(stream.stats()))
                reader.start()
                reader.join(30)
                assert not reader.is_alive(), "stats() waited behind close()"
                assert result[0].records_in_flight == 1
            finally:
                endpoint.release_acks()
                closer.join(30)
            assert not closer.is_alive()
            assert stream.stats().records_in_flight == 0

    def test_aio_reports_acknowledgments(self):
        async def run(endpoint):
            sdk = aio.ZerobusSdk(endpoint.url, "http://127.0.0.1:1")
            stream = await _persistent_builder(sdk, endpoint).build()
            assert not inspect.iscoroutinefunction(stream.stats)
            _assert_fresh(stream.stats())
            await stream.ingest_record_offset(_records(1)[0])
            await stream.flush()
            stats = stream.stats()
            assert stats.records_in_flight == 0
            assert stats.last_acked_offset == 0
            await stream.close()

        with AckingEndpoint(kind=PERSISTENT) as endpoint:
            asyncio.run(run(endpoint))


class TestArrowStream:
    @pytest.fixture
    def pa(self):
        return pytest.importorskip("pyarrow")

    def _batch(self, pa, schema):
        return pa.record_batch({"id": [1, 2]}, schema=schema)

    def test_sync_counts_rows_until_acknowledged(self, pa):
        from zerobus.sdk.shared.arrow import ArrowStreamConfigurationOptions

        schema = pa.schema([("id", pa.int64())])
        with AckingEndpoint(kind=ARROW, hold_acks=True, rows_per_batch=2) as endpoint:
            sdk = sync.ZerobusSdk(endpoint.url, "http://127.0.0.1:1")
            stream = sdk.create_arrow_stream_with_headers_provider(
                TABLE, schema, Headers(), ArrowStreamConfigurationOptions(recovery=False)
            )
            _assert_fresh(stream.stats())
            stream.ingest_batch(self._batch(pa, schema))
            stream.ingest_batch(self._batch(pa, schema))
            assert stream.stats().records_in_flight == 4
            endpoint.release_acks()
            stream.flush()
            stats = stream.stats()
            assert stats.records_in_flight == 0
            assert stats.last_acked_offset == 1
            stream.close()
            assert stream.stats().last_acked_offset == 1

    def test_aio_reports_acknowledgments(self, pa):
        from zerobus.sdk.shared.arrow import ArrowStreamConfigurationOptions

        schema = pa.schema([("id", pa.int64())])

        async def run(endpoint):
            sdk = aio.ZerobusSdk(endpoint.url, "http://127.0.0.1:1")
            stream = await sdk.create_arrow_stream_with_headers_provider(
                TABLE, schema, Headers(), ArrowStreamConfigurationOptions(recovery=False)
            )
            assert not inspect.iscoroutinefunction(stream.stats)
            _assert_fresh(stream.stats())
            await stream.ingest_batch(self._batch(pa, schema))
            await stream.flush()
            stats = stream.stats()
            assert stats.records_in_flight == 0
            assert stats.last_acked_offset == 0
            await stream.close()

        with AckingEndpoint(kind=ARROW, rows_per_batch=2) as endpoint:
            asyncio.run(run(endpoint))


class TestStatsTypes:
    def test_exported_from_every_package(self):
        import zerobus
        from zerobus import sdk
        from zerobus.sdk import shared

        for module in (zerobus, sdk, sync, aio, shared):
            assert module.StreamStats is core.StreamStats
            assert module.LastStreamError is core.LastStreamError
            assert "StreamStats" in module.__all__
            assert "LastStreamError" in module.__all__

    def test_cannot_be_constructed_or_modified(self):
        with pytest.raises(TypeError):
            core.StreamStats()
        with pytest.raises(TypeError):
            core.LastStreamError()
        with AckingEndpoint() as endpoint:
            stream = _sync_stream(endpoint)
            stats = stream.stats()
            with pytest.raises(AttributeError):
                stats.records_in_flight = 1
            stream.close()
