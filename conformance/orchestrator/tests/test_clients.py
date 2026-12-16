"""Unit tests for HarnessClient request construction.

The executor tests exercise the harness through FakeHarness, so they never build the real
IngestRecord/IngestRecords request. These tests swap the gRPC stub for a recorder and assert
the exact request the client builds, covering the record_json vs record_bytes branches.
"""

import asyncio

from zerobus_test_runner._generated import test_harness_pb2 as harness_pb
from zerobus_test_runner.clients import HarnessClient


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
