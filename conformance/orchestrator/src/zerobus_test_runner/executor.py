"""Step executor: walks a recorded scenario for one concrete (sdk, transport, format).

harness and mock are duck-typed to HarnessClient / MockAdminClient; tests pass fakes with
the same method names.

Error handling splits by origin. A harness or mock RPC failure raises (HarnessError /
MockError) and the runner reports ERROR, unless the harness process exited during the cell,
which the runner scores as an SDK crash (FAIL). An error the SDK under test reported comes
back in-band as an SdkFault: an unexpected one fails a check, an expected terminal one
satisfies expect_terminal_failure. Either way the stream is then dead and later actions on
it skip.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Iterable, Optional

import grpc

from zerobus_test_runner.capability import mode_wired, object_mode
from zerobus_test_runner.clients import DEFAULT_RPC_TIMEOUT_S, SdkFault
from zerobus_test_runner.data.schemas import load_schema
from zerobus_test_runner.errors import HarnessError
from zerobus_test_runner.proto_encode import ProtoEncoder
from zerobus_test_runner.scenario import (
    _JSON_RESULT_QUERIES,
    AwaitWrite,
    Close,
    CreateStream,
    Expect,
    ExpectIngestRejected,
    ExpectSdkError,
    ExpectTerminalFailure,
    Flush,
    Ingest,
    IngestMany,
    MockInject,
    OffsetRef,
    RecordRef,
    ScenarioError,
    StreamRef,
    Target,
)


def json_equal(a: Any, b: Any) -> bool:
    """JSON value equality that respects JSON types, unlike Python ==. A JSON bool is distinct from
    a number, so True != 1 catches a bool/number swap. JSON has one number type, so an expected
    float (b) matches an int of equal value (an SDK may write 0.0 as 0); an expected int stays
    strict, so an int field written as a float still fails. Recurses objects and arrays. Used only
    for captured_record_json."""
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b  # a JSON bool only equals a JSON bool
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(json_equal(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(json_equal(x, y) for x, y in zip(a, b))
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if isinstance(b, float):
            return a == b  # one JSON number type: an expected float matches 0 or 0.0
        return type(a) is int and a == b  # an expected int must stay an integer
    return a == b


@dataclass(frozen=True)
class Check:
    description: str
    passed: bool
    expected: Any = None
    actual: Any = None


class Executor:
    """Walks a recorded step list for one concrete (sdk, transport, format)."""

    def __init__(
        self, *, harness, mock, sdk: str, transport: str, fmt: str, server_endpoint: str, input_mode: str = "object"
    ):
        self._h = harness
        self._m = mock
        self._sdk = sdk
        self._transport = transport
        self._fmt = fmt
        self._endpoint = server_endpoint
        # A bytes-input scenario pre-encodes each record to proto wire bytes, sent in record_bytes;
        # the harness forwards them to the SDK's byte-based ingest. Proto only.
        self._preencoded = input_mode == "bytes"
        self._streams: dict[int, str] = {}  # StreamRef.index -> harness stream id
        # StreamRef.index -> encoder, only on a pre-encoded (bytes-input) stream: the orchestrator
        # encodes each record to proto bytes and the harness forwards them.
        self._encoders: dict[int, ProtoEncoder] = {}
        self._offsets: dict[int, int] = {}  # id(RecordRef) -> offset
        self._closed: set[int] = set()  # StreamRef.index values the scenario closed
        self._after_close: set[int] = set()  # streams whose fault arrived after a clean close
        self._terminal_expected: set[int] = set()
        self._sdk_error_expected: set[int] = set()  # streams with an expect_sdk_error
        self._rejection_expected: set[int] = set()  # streams with an expect_ingest_rejected
        self._ingest_rejected: dict[int, str] = {}  # StreamRef.index -> message of the refused ingest
        self._faults: dict[int, SdkFault] = {}  # StreamRef.index -> the SDK fault seen
        self._create_failed: set[int] = set()  # streams whose create_stream itself faulted
        self._checks: list[Check] = []
        self._probe_done = False

    @property
    def checks(self) -> list[Check]:
        """Checks recorded so far. Readable after run() raises, so the runner keeps partial results."""
        return self._checks

    @property
    def probe_done(self) -> bool:
        """True when the create step gave a capability-conformance verdict and the body did not run.
        A PASS with this set is a proven absence (the one "does not wire ... (expected)" check)."""
        return self._probe_done

    async def run(self, steps: Iterable) -> list[Check]:
        """Execute all steps in order. Assertion misses become checks; infra faults raise."""
        steps = list(steps)
        self._terminal_expected = {s.stream.index for s in steps if isinstance(s, ExpectTerminalFailure)}
        self._sdk_error_expected = {s.stream.index for s in steps if isinstance(s, ExpectSdkError)}
        self._rejection_expected = {s.stream.index for s in steps if isinstance(s, ExpectIngestRejected)}
        self._probe_done = False
        try:
            for step in steps:
                await self._exec(step)
                # A create that gives a capability-conformance verdict (unwired, or a capability
                # that appeared) ends the scenario: with one create per scenario, the remaining
                # steps have no stream to act on. A create fault is recorded and later steps skip.
                if self._probe_done:
                    break
        finally:
            await self._close_open_streams()
        return self._checks

    async def _exec(self, step) -> None:
        match step:
            case CreateStream():
                art = load_schema(step.schema)
                res = await self._h.create_stream(
                    protocol=self._transport,
                    fmt=self._fmt,
                    server_endpoint=self._endpoint,
                    table_path=step.table,
                    file_descriptor_proto_bytes=art.file_descriptor_proto_bytes if self._fmt == "proto" else b"",
                    avro_schema_json=art.avro_schema_json if self._fmt == "avro" else "",
                    arrow_schema_ipc=art.arrow_schema_ipc if self._fmt == "arrow" else b"",
                    json_as_object=step.json_as_object if self._fmt == "json" else False,
                    preencoded=self._preencoded,
                )
                idx = step.out.index
                # The object-encoding mode this create exercises (None when there is no object path
                # to probe), and whether the capability table expects this SDK to wire it.
                mode = object_mode(
                    self._fmt,
                    "bytes" if self._preencoded else "object",
                    step.json_as_object if self._fmt == "json" else False,
                )
                expected_wired = mode_wired(self._sdk, mode)
                # Capability-conformance combination table (README, "## Read the results"). An
                # unwired answer or a capability that appeared is a verdict on the capability, and
                # ends the cell.
                if res.unwired is not None:
                    if mode is not None and not expected_wired:
                        # Proven absence: no code path for this mode, exactly as the table expects.
                        self._checks.append(
                            Check(f"{self._sdk} does not wire {mode} (expected)", passed=True, actual=res.unwired)
                        )
                    else:
                        want = f"wire {mode}" if mode is not None else "open the stream"
                        self._checks.append(
                            Check(
                                f"stream@{idx}: harness should {want}, but reported unwired",
                                passed=False,
                                actual=res.unwired,
                            )
                        )
                    self._probe_done = True
                    return
                if res.fault is not None:
                    # Record the create fault. An expect_sdk_error step awaits and asserts it; without
                    # one it is an unexpected failure, and later steps skip on the dead stream.
                    self._faults[idx] = res.fault
                    self._create_failed.add(idx)
                    if idx not in self._sdk_error_expected:
                        self._checks.append(Check(f"stream@{idx} created", passed=False, actual=res.fault.message))
                    return
                if mode is not None and not expected_wired:
                    # Capability appeared: the table says this SDK has no path for the mode, but the
                    # harness opened one. The forcing function -- update the table and wire the body.
                    self._streams[idx] = res.stream_id  # register so cleanup closes it
                    self._checks.append(
                        Check(
                            f"{self._sdk} now wires {mode}; update the capability table",
                            passed=False,
                            actual="stream opened where unwired was expected",
                        )
                    )
                    self._probe_done = True
                    return
                self._streams[idx] = res.stream_id
                if self._preencoded:
                    self._encoders[idx] = ProtoEncoder(art.file_descriptor_proto_bytes)
            case Ingest():
                if self._dead(step.stream.index):
                    return
                enc = self._encoders.get(step.stream.index)
                try:
                    if enc is not None:
                        off, fault = await self._h.ingest_record(
                            self._stream(step.stream), record_bytes=enc.encode(step.record)
                        )
                    else:
                        off, fault = await self._h.ingest_record(self._stream(step.stream), self._json(step.record))
                except HarnessError as e:
                    if self._absorb_conversion_rejection(step.stream.index, e):
                        return
                    raise
                if self._absorb_inband_rejection(step.stream.index, fault):
                    return
                if self._record_fault(step.stream.index, fault):
                    return
                self._offsets[id(step.out)] = off
            case IngestMany():
                if self._dead(step.stream.index):
                    return
                enc = self._encoders.get(step.stream.index)
                try:
                    if enc is not None:
                        offset, fault = await self._h.ingest_records(
                            self._stream(step.stream), records_bytes=[enc.encode(r) for r in step.records]
                        )
                    else:
                        payloads = [self._json(r) for r in step.records]
                        offset, fault = await self._h.ingest_records(self._stream(step.stream), payloads)
                except HarnessError as e:
                    if self._absorb_conversion_rejection(step.stream.index, e):
                        return
                    raise
                if self._absorb_inband_rejection(step.stream.index, fault):
                    return
                if self._record_fault(step.stream.index, fault):
                    return
                self._offsets[id(step.out)] = offset
            case Flush():
                if self._dead(step.stream.index):
                    return
                self._record_fault(step.stream.index, await self._h.flush(self._stream(step.stream)))
            case Close():
                if self._dead(step.stream.index):
                    return
                self._record_fault(step.stream.index, await self._h.close_stream(self._stream(step.stream)))
                self._closed.add(step.stream.index)
            case AwaitWrite():
                if self._dead(step.rec.stream.index):
                    return
                fault = await self._h.await_write_completed(self._stream(step.rec.stream), self._offset(step.rec))
                self._record_fault(step.rec.stream.index, fault)
            case MockInject():
                await self._m.inject_stream_error(
                    after_offset=step.after_offset,
                    retryable=step.retryable,
                    persistent=step.persistent,
                    on_create=step.on_create,
                )
            case ExpectTerminalFailure():
                idx = step.stream.index
                fault = self._faults.get(idx)
                # A create-time fault does not count: the terminal failure must come from the
                # injected abort on an ingest/flush/close, not from stream creation.
                ok = fault is not None and not fault.retryable and idx not in self._create_failed
                self._checks.append(
                    Check(
                        f"stream@{idx} fails terminally (non-retryable)",
                        passed=ok,
                        actual=fault.message if fault else "no terminal error",
                    )
                )
            case ExpectSdkError():
                idx = step.stream.index
                fault = self._faults.get(idx)
                # An SDK error must surface. after_close requires it to come from a post-close call,
                # not from the close itself. retryable None accepts either class; True/False pins it.
                ok = fault is not None and (not step.after_close or idx in self._after_close)
                ok = ok and (step.retryable is None or fault.retryable == step.retryable)
                where = " after close()" if step.after_close else ""
                want = {None: "an", True: "a retryable", False: "a non-retryable"}[step.retryable]
                got = "no SDK error" if fault is None else ("retryable" if fault.retryable else "non-retryable")
                # A fault at or before close() does not satisfy after_close: name where it came from.
                if fault is not None and step.after_close and idx not in self._after_close:
                    got = f"{got} at or before close()"
                self._checks.append(
                    Check(
                        f"stream@{idx} surfaces {want} SDK error{where}",
                        passed=ok,
                        actual=f"{got}: {fault.message}" if fault else got,
                    )
                )
            case ExpectIngestRejected():
                idx = step.stream.index
                msg = self._ingest_rejected.get(idx)
                self._checks.append(
                    Check(
                        f"stream@{idx} ingest rejected (record refused)",
                        passed=msg is not None,
                        actual=msg if msg is not None else "record was accepted, not rejected",
                    )
                )
            case Expect():
                await self._expect(step)
            case _:
                raise ScenarioError(f"unknown step type {type(step).__name__}")

    def _dead(self, idx: int) -> bool:
        return idx in self._faults

    def _absorb_conversion_rejection(self, idx: int, err: HarnessError) -> bool:
        """A harness INVALID_ARGUMENT on an ingest means the SDK or harness could not convert the
        value (e.g. a lone surrogate). On a rejection-expecting stream that is the asserted outcome,
        not an ERROR: record it; the stream stays usable. Any other status, or an unexpected stream,
        still raises."""
        if idx in self._rejection_expected and err.code == grpc.StatusCode.INVALID_ARGUMENT:
            self._ingest_rejected.setdefault(idx, str(err))
            return True
        return False

    def _absorb_inband_rejection(self, idx: int, fault: Optional[SdkFault]) -> bool:
        """An in-band non-retryable SDK error on a rejection-expecting stream: the SDK refused this
        record. Record it but keep the stream usable (per expect_ingest_rejected), so an SDK that
        broke the whole stream fails on the later flush/close instead of passing here."""
        if idx in self._rejection_expected and fault is not None and not fault.retryable:
            self._ingest_rejected.setdefault(idx, fault.message)
            return True
        return False

    def _record_fault(self, idx: int, fault: Optional[SdkFault]) -> bool:
        """Record an SDK fault on a stream. Returns True if one was present (the stream is
        now dead). An unexpected fault also fails a check; an expected one is left for the
        ExpectTerminalFailure step."""
        if fault is None:
            return False
        self._faults[idx] = fault
        # A faulting Close records before _closed.add (see the Close case), so it is not after_close;
        # a fault from a later ingest/flush on the closed stream is.
        if idx in self._closed:
            self._after_close.add(idx)
        if idx not in self._terminal_expected and idx not in self._sdk_error_expected:
            self._checks.append(Check(f"stream@{idx} has no unexpected SDK error", passed=False, actual=fault.message))
        return True

    async def _close_open_streams(self) -> None:
        """Close every stream this run opened and the scenario did not already close, so none
        outlives the run in the reused harness. Faulted streams are closed too: the harness only
        drops a stream from its map on Close, and closing a dead stream returns at once. Best-effort
        with a short deadline (a hung harness must not add 600 s per stream); errors are ignored."""
        for idx, sid in self._streams.items():
            if idx in self._closed:
                continue
            try:
                await self._h.close_stream(sid, timeout=DEFAULT_RPC_TIMEOUT_S)
            except Exception:
                pass

    async def _expect(self, step: Expect) -> None:
        dead_msg = self._dead_dependency(step)
        if dead_msg is not None:
            # An assertion on a record whose stream already failed cannot be evaluated: fail the
            # check with the SDK's message rather than raising (which would become ERROR and drop it).
            self._checks.append(Check(f"{step.target.label}: stream faulted", passed=False, actual=dead_msg))
            return
        actual = await self._query(step.target)
        if step.at_least is not None:
            expected = self._resolve(step.at_least)
            self._checks.append(
                Check(f"{step.target.label} >= {show_value(expected)}", actual >= expected, expected, actual)
            )
        else:
            expected = self._resolve(step.equals)
            # captured_record_json is compared by JSON type, so a bool/number swap (or invalid
            # JSON, which arrives as an Unparsed sentinel) fails; every other query is a plain int.
            if step.target.query in _JSON_RESULT_QUERIES:
                passed = json_equal(actual, expected)
            else:
                passed = actual == expected
            self._checks.append(Check(f"{step.target.label} == {show_value(expected)}", passed, expected, actual))

    @staticmethod
    def _json(record: dict) -> str:
        return json.dumps(record, sort_keys=True)

    async def _query(self, target: Target) -> Any:
        args = {}
        for k, v in target.args.items():
            # The mock counts globally today; send global regardless of the stream ref until
            # the mock filters by stream (see issue #1068). The per-stream DSL is the seam.
            args[k] = "" if k == "stream_id" else self._resolve(v)
        return await getattr(self._m, target.query)(**args)

    def _dead_dependency(self, step: Expect) -> Optional[str]:
        """The SDK fault message if the expect depends on an offset from a stream that already
        failed (so the offset was never resolved), else None."""
        for v in (*step.target.args.values(), step.equals, step.at_least):
            if isinstance(v, OffsetRef) and id(v.record) not in self._offsets and self._dead(v.record.stream.index):
                return self._faults[v.record.stream.index].message
        return None

    def _resolve(self, v: Any) -> Any:
        if isinstance(v, OffsetRef):
            return self._offset(v.record)
        return v

    def _stream(self, ref: StreamRef) -> str:
        try:
            return self._streams[ref.index]
        except KeyError:
            raise ScenarioError(f"stream step {ref.index} was not executed before use") from None

    def _offset(self, rec: RecordRef) -> int:
        try:
            return self._offsets[id(rec)]
        except KeyError:
            raise ScenarioError(f"record step {rec.index} was not ingested before use") from None


def show_value(v: Any) -> str:
    if isinstance(v, (bytes, bytearray)):
        head = bytes(v[:32]).hex()
        return f"<{len(v)} bytes {head}{'...' if len(v) > 32 else ''}>"
    return repr(v)
