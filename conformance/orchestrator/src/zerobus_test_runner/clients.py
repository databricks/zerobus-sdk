"""Async gRPC clients for the two control planes (TestHarness and MockAdmin).

Method names mirror the step executor's vocabulary. A transport failure is re-raised as a
typed error that names the failing side (HarnessError / MockError) so the runner reports
ERROR -- unless the harness process exited during the cell, which the runner reads as an SDK
crash and scores FAIL. An error the SDK under test reported is returned in-band as an
SdkFault, not raised.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Optional

import grpc

from zerobus_test_runner._generated import mock_admin_pb2 as admin_pb
from zerobus_test_runner._generated import mock_admin_pb2_grpc as admin_grpc
from zerobus_test_runner._generated import test_harness_pb2 as harness_pb
from zerobus_test_runner._generated import test_harness_pb2_grpc as harness_grpc
from zerobus_test_runner.errors import HarnessError, MockError

# Quick calls (create, ingest, mock queries) use the short deadline. Calls that block on the
# SDK's own acknowledgment (await, flush, close) use the long one, so the orchestrator never
# cuts the SDK off before its own ack/flush timeout fires.
DEFAULT_RPC_TIMEOUT_S = 60.0
WAIT_RPC_TIMEOUT_S = 600.0

# The mock accepts records up to 10 MiB; gRPC's 4 MiB receive default would truncate a large
# captured record. Raise both directions on every channel.
_CHANNEL_OPTIONS = [
    ("grpc.max_receive_message_length", 16 << 20),
    ("grpc.max_send_message_length", 16 << 20),
]


@dataclass(frozen=True)
class SdkFault:
    """An error the SDK under test reported in-band. Distinct from a harness or mock failure."""

    message: str
    retryable: bool


@dataclass(frozen=True)
class CreateResult:
    """The outcome of CreateStream. At most one of fault/unwired is set; neither on success. unwired
    is the harness's free-text reason when it has no code path for the requested mode (it answered
    Unwired, not an SDK error); the orchestrator checks it against the capability table."""

    stream_id: str
    fault: Optional[SdkFault]
    unwired: Optional[str]


class Unparsed:
    """Captured bytes that are not valid JSON: the SDK's JSON encoder produced invalid output -- an
    encoding FAIL for the scenario, not an infra ERROR. captured_record_json returns this rather
    than let json.loads raise (which the runner reports as ERROR and drops the checks). It never
    compares equal, so the expect fails and shows the raw text."""

    def __init__(self, raw: bytes):
        self.raw = raw

    def __eq__(self, other: object) -> bool:
        return False

    def __hash__(self) -> int:
        return id(self)

    def __repr__(self) -> str:
        return f"<invalid JSON: {self.raw!r}>"


def _fault(resp) -> Optional[SdkFault]:
    """The SdkError the harness set on a rejected action, or None on success.

    Presence (HasField), not message text, marks a failure: an SDK error with an empty message is
    still a failure (some SDKs raise with a null/empty message).
    """
    if not resp.HasField("error"):
        return None
    return SdkFault(resp.error.message or "<empty SDK error>", resp.error.retryable)


async def _call(coro, what: str, err_cls):
    try:
        return await coro
    except grpc.aio.AioRpcError as e:
        raise err_cls(f"{what} failed: {e.code().name}: {e.details()}", code=e.code()) from e


class HarnessClient:
    """Client for ``zerobus.conformance.harness.TestHarness``.

    Each action returns its payload paired with an optional SdkFault; a gRPC status instead
    raises HarnessError.
    """

    def __init__(self, endpoint: str, rpc_timeout: float = DEFAULT_RPC_TIMEOUT_S):
        self._channel = grpc.aio.insecure_channel(endpoint, options=_CHANNEL_OPTIONS)
        self._stub = harness_grpc.TestHarnessStub(self._channel)
        self._t = rpc_timeout
        self._wait_t = max(WAIT_RPC_TIMEOUT_S, rpc_timeout)

    async def _call(self, coro, what: str):
        return await _call(coro, what, HarnessError)

    async def create_stream(
        self,
        *,
        protocol: str,
        fmt: str,
        server_endpoint: str,
        table_path: str,
        file_descriptor_proto_bytes: bytes = b"",
        avro_schema_json: str = "",
        arrow_schema_ipc: bytes = b"",
        json_as_object: bool = False,
        preencoded: bool = False,
    ) -> CreateResult:
        req = harness_pb.CreateStreamRequest(
            # Enum values are prefixed (PROTOCOL_GRPC, RECORD_FORMAT_PROTO); Value() rejects an unknown name.
            protocol=harness_pb.Protocol.Value(f"PROTOCOL_{protocol.upper()}"),
            format=harness_pb.RecordFormat.Value(f"RECORD_FORMAT_{fmt.upper()}"),
            server_endpoint=server_endpoint,
            table_path=table_path,
            file_descriptor_proto_bytes=file_descriptor_proto_bytes,
            avro_schema_json=avro_schema_json,
            arrow_schema_ipc=arrow_schema_ipc,
            json_as_object=json_as_object,
            preencoded=preencoded,
        )
        resp = await self._call(self._stub.CreateStream(req, timeout=self._t), "harness.CreateStream")
        unwired = resp.unwired.reason or "<no reason>" if resp.HasField("unwired") else None
        return CreateResult(resp.stream_id, _fault(resp), unwired)

    async def ingest_record(
        self, stream_id: str, record_json: str = "", *, record_bytes: Optional[bytes] = None
    ) -> tuple[int, Optional[SdkFault]]:
        # record_bytes is the pre-encoded path (PREENCODED tuples); record_json is the default.
        if record_bytes is not None:
            req = harness_pb.IngestRecordRequest(stream_id=stream_id, record_bytes=record_bytes)
        else:
            req = harness_pb.IngestRecordRequest(stream_id=stream_id, record_json=record_json)
        resp = await self._call(self._stub.IngestRecord(req, timeout=self._t), "harness.IngestRecord")
        return resp.offset, _fault(resp)

    async def ingest_records(
        self, stream_id: str, records_json: Optional[list[str]] = None, *, records_bytes: Optional[list[bytes]] = None
    ) -> tuple[int, Optional[SdkFault]]:
        if records_bytes is not None:
            req = harness_pb.IngestRecordsRequest(stream_id=stream_id, record_bytes=records_bytes)
        else:
            req = harness_pb.IngestRecordsRequest(stream_id=stream_id, record_json=records_json or [])
        resp = await self._call(self._stub.IngestRecords(req, timeout=self._t), "harness.IngestRecords")
        return resp.offset, _fault(resp)

    async def await_write_completed(self, stream_id: str, offset: int) -> Optional[SdkFault]:
        req = harness_pb.AwaitRequest(stream_id=stream_id, offset=offset)
        resp = await self._call(
            self._stub.AwaitWriteCompleted(req, timeout=self._wait_t), "harness.AwaitWriteCompleted"
        )
        return _fault(resp)

    async def flush(self, stream_id: str) -> Optional[SdkFault]:
        resp = await self._call(
            self._stub.Flush(harness_pb.FlushRequest(stream_id=stream_id), timeout=self._wait_t), "harness.Flush"
        )
        return _fault(resp)

    async def close_stream(self, stream_id: str, timeout: Optional[float] = None) -> Optional[SdkFault]:
        resp = await self._call(
            self._stub.Close(harness_pb.CloseRequest(stream_id=stream_id), timeout=timeout or self._wait_t),
            "harness.Close",
        )
        return _fault(resp)

    async def shutdown(self) -> None:
        await self._call(self._stub.Shutdown(harness_pb.Empty(), timeout=self._t), "harness.Shutdown")

    async def aclose(self) -> None:
        await self._channel.close()


class MockAdminClient:
    """Client for ``zerobus.conformance.mock.MockAdmin``.

    Counters are global; an empty stream_id means "the whole mock".
    """

    def __init__(self, endpoint: str, rpc_timeout: float = DEFAULT_RPC_TIMEOUT_S):
        self._channel = grpc.aio.insecure_channel(endpoint, options=_CHANNEL_OPTIONS)
        self._stub = admin_grpc.MockAdminStub(self._channel)
        self._t = rpc_timeout

    async def _call(self, coro, what: str):
        return await _call(coro, what, MockError)

    async def _count(self, rpc: str, stream_id: str = "") -> int:
        resp = await self._call(
            getattr(self._stub, rpc)(admin_pb.StreamQuery(stream_id=stream_id), timeout=self._t), f"mock.{rpc}"
        )
        return resp.count

    async def call_count(self, stream_id: str = "") -> int:
        return await self._count("GetCallCount", stream_id)

    async def captured_message_count(self, stream_id: str = "") -> int:
        return await self._count("GetCapturedMessageCount", stream_id)

    async def on_completed_count(self, stream_id: str = "") -> int:
        return await self._count("GetOnCompletedCount", stream_id)

    async def cancel_count(self, stream_id: str = "") -> int:
        return await self._count("GetCancelCount", stream_id)

    async def captured_record_count(self, stream_id: str = "") -> int:
        return await self._count("GetCapturedRecordCount", stream_id)

    async def abort_count(self, stream_id: str = "") -> int:
        return await self._count("GetAbortCount", stream_id)

    async def ack_offset(self, stream_id: str = "") -> int:
        resp = await self._call(
            self._stub.GetAckOffset(admin_pb.StreamQuery(stream_id=stream_id), timeout=self._t), "mock.GetAckOffset"
        )
        return resp.offset

    async def captured_record_bytes(self, stream_id: str, offset: int) -> Optional[bytes]:
        """The bytes captured at an offset, or None if the mock captured nothing there. A missing
        record is the SDK failing to deliver (a FAIL for the scenario), not a mock/infra fault, so
        NOT_FOUND returns None rather than raising MockError."""
        req = admin_pb.RecordQuery(stream_id=stream_id, offset=offset)
        try:
            resp = await self._stub.GetCapturedRecordBytes(req, timeout=self._t)
        except grpc.aio.AioRpcError as e:
            if e.code() == grpc.StatusCode.NOT_FOUND:
                return None
            raise MockError(f"mock.GetCapturedRecordBytes failed: {e.code().name}: {e.details()}") from e
        return resp.record_bytes

    async def captured_record_json(self, stream_id: str, offset: int) -> Any:
        """The record captured at an offset, parsed from the JSON text the SDK sent, or None if the
        mock captured nothing there. Lets a scenario assert the value the SDK's JSON encoder produced
        without a byte-for-byte match (JSON text is not canonical across SDKs).

        Invalid JSON is the SDK's encoder failing (a scenario FAIL), not an infra fault, so a decode
        error returns an Unparsed sentinel (which no expect value equals) rather than raising (an
        ERROR that drops the checks)."""
        raw = await self.captured_record_bytes(stream_id, offset)
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except ValueError:  # json.JSONDecodeError subclasses ValueError
            return Unparsed(raw)

    async def inject_stream_error(
        self,
        after_offset: int = -1,
        retryable: bool = True,
        persistent: bool = False,
        on_create: bool = False,
    ) -> None:
        req = admin_pb.InjectStreamErrorRequest(
            after_offset=after_offset, retryable=retryable, persistent=persistent, on_create=on_create
        )
        await self._call(self._stub.InjectStreamError(req, timeout=self._t), "mock.InjectStreamError")

    async def reset(self) -> None:
        await self._call(self._stub.Reset(admin_pb.Empty(), timeout=self._t), "mock.Reset")

    async def shutdown(self) -> None:
        await self._call(self._stub.Shutdown(admin_pb.Empty(), timeout=self._t), "mock.Shutdown")

    async def aclose(self) -> None:
        await self._channel.close()
