"""Unit tests for HarnessClient request construction.

The executor tests exercise the harness through FakeHarness, so they never build the real
IngestRecord/IngestRecords request. These tests swap the gRPC stub for a recorder and assert
the exact request the client builds, covering the record_json vs record_bytes branches.
"""

import asyncio
from types import SimpleNamespace

import grpc

from zerobus_test_runner._generated import test_harness_pb2 as harness_pb
from zerobus_test_runner.clients import HarnessClient, MockAdminClient, Unparsed


class RecordingStub:
    """Captures each request and returns a canned response, so no socket is used."""

    def __init__(self):
        self.requests = []

    def IngestRecord(self, req, timeout=None):
        self.requests.append(req)
        return _resolved(harness_pb.IngestRecordResponse(offset=7))

    def IngestRecords(self, req, timeout=None):
        self.requests.append(req)
        return _resolved(harness_pb.IngestRecordsResponse(offset=9))


def _resolved(value):
    async def _coro():
        return value

    return _coro()


def _client_with(stub):
    client = HarnessClient("127.0.0.1:1")
    client._stub = stub
    return client


def test_ingest_record_json_sets_only_record_json():
    async def go():
        stub = RecordingStub()
        client = _client_with(stub)
        offset, fault = await client.ingest_record("s", '{"id": 1}')
        await client.aclose()
        return stub, offset, fault

    stub, offset, fault = asyncio.run(go())
    assert (offset, fault) == (7, None)
    req = stub.requests[0]
    assert req.record_json == '{"id": 1}' and req.record_bytes == b""


def test_ingest_record_bytes_sets_only_record_bytes():
    async def go():
        stub = RecordingStub()
        client = _client_with(stub)
        await client.ingest_record("s", record_bytes=b"\x08\x01")
        await client.aclose()
        return stub

    req = asyncio.run(go()).requests[0]
    assert req.record_bytes == b"\x08\x01" and req.record_json == ""


def test_ingest_records_bytes_sets_repeated_record_bytes():
    async def go():
        stub = RecordingStub()
        client = _client_with(stub)
        offset, _ = await client.ingest_records("s", records_bytes=[b"a", b"b"])
        await client.aclose()
        return stub, offset

    stub, offset = asyncio.run(go())
    assert offset == 9
    req = stub.requests[0]
    assert list(req.record_bytes) == [b"a", b"b"] and list(req.record_json) == []


def test_ingest_records_json_sets_repeated_record_json():
    async def go():
        stub = RecordingStub()
        client = _client_with(stub)
        await client.ingest_records("s", ['{"id": 1}', '{"id": 2}'])
        await client.aclose()
        return stub

    req = asyncio.run(go()).requests[0]
    assert list(req.record_json) == ['{"id": 1}', '{"id": 2}'] and list(req.record_bytes) == []


class _AdminStub:
    """Returns canned captured bytes for GetCapturedRecordBytes; no socket."""

    def __init__(self, raw):
        self._raw = raw

    def GetCapturedRecordBytes(self, req, timeout=None):
        return _resolved(SimpleNamespace(record_bytes=self._raw))


def _admin_with(stub):
    client = MockAdminClient("127.0.0.1:1")
    client._stub = stub
    return client


def test_captured_record_json_parses_valid_and_sentinels_invalid():
    async def go(raw):
        client = _admin_with(_AdminStub(raw))
        value = await client.captured_record_json("s", 0)
        await client.aclose()
        return value

    assert asyncio.run(go(b'{"a": 1}')) == {"a": 1}
    # Invalid JSON becomes an Unparsed sentinel (never equal to an expect value), not a raise.
    bad = asyncio.run(go(b"{bad"))
    assert isinstance(bad, Unparsed)
    assert bad != {"a": 1} and "bad" in repr(bad)


class _NotFoundStub:
    """Raises NOT_FOUND for GetCapturedRecordBytes, as the mock does for a record it never saw."""

    def GetCapturedRecordBytes(self, req, timeout=None):
        async def _raise():
            raise grpc.aio.AioRpcError(
                grpc.StatusCode.NOT_FOUND, grpc.aio.Metadata(), grpc.aio.Metadata(), details="no record"
            )

        return _raise()


def test_captured_record_json_returns_none_when_not_found():
    async def go():
        client = _admin_with(_NotFoundStub())
        value = await client.captured_record_json("s", 0)
        await client.aclose()
        return value

    # A record the mock never saw is None (a FAIL for the scenario), not a raise.
    assert asyncio.run(go()) is None
