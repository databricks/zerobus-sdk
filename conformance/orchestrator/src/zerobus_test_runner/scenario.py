"""Scenario builder DSL and load-time validator.

A scenario runs once, combo-blind, recording steps against a Recorder with no server I/O.
The runtime replays that step list later for one concrete (sdk, transport, format).
"""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

from zerobus_test_runner.capability import CAPABILITIES, INPUT_MODES, TRANSPORTS, admits, valid_tuples
from zerobus_test_runner.paths import SCHEMAS_DIR

KNOWN_FORMATS = frozenset({"proto", "json", "avro", "arrow"})

# Mock observations that return bytes (everything else returns an int count/offset). Used to
# type-check an expect() bound at record time so a mismatched literal can't TypeError at runtime.
_BYTES_RESULT_QUERIES = frozenset({"captured_record_bytes"})

# Mock observations that return a parsed JSON value (object/array/scalar), compared by value not
# bytes, so a scenario can assert the value an SDK's JSON encoder produced.
_JSON_RESULT_QUERIES = frozenset({"captured_record_json"})


class ScenarioError(Exception):
    """Author error: bad gate, bad ref, recording failure, failed validation."""


# --------------------------------------------------------------------------- gates


@dataclass(frozen=True)
class Gate:
    """Applicability selector. None in a dimension is a wildcard."""

    formats: Optional[frozenset] = None
    transports: Optional[frozenset] = None
    sdks: Optional[frozenset] = None

    def matches(self, sdk: str, transport: str, fmt: str) -> bool:
        return (
            (self.sdks is None or sdk in self.sdks)
            and (self.transports is None or transport in self.transports)
            and (self.formats is None or fmt in self.formats)
        )


def formats(*names: str) -> Gate:
    if not names:
        raise ScenarioError("formats() needs at least one format name")
    bad = [n for n in names if n not in KNOWN_FORMATS]
    if bad:
        raise ScenarioError(f"unknown format(s) {bad}; known: {sorted(KNOWN_FORMATS)}")
    return Gate(formats=frozenset(names))


def gate(*, formats=None, sdks=None, transports=None) -> Gate:
    """Applicability gate over any dimension(s); unspecified dimensions are wildcards.

    e.g. gate(formats=["arrow"], sdks=["rust", "python", "java"]).
    """
    for name, val in (("formats", formats), ("sdks", sdks), ("transports", transports)):
        if isinstance(val, str):
            raise ScenarioError(f"gate({name}=...) must be a list or set, not a string")
    if formats is not None:
        bad = [n for n in formats if n not in KNOWN_FORMATS]
        if bad:
            raise ScenarioError(f"unknown format(s) {bad}; known: {sorted(KNOWN_FORMATS)}")
    if sdks is not None:
        unknown = [s for s in sdks if s not in CAPABILITIES]
        if unknown:
            raise ScenarioError(f"unknown sdk(s) {unknown}; known: {sorted(CAPABILITIES)}")
    if transports is not None:
        unknown_t = [t for t in transports if t not in TRANSPORTS]
        if unknown_t:
            raise ScenarioError(f"unknown transport(s) {unknown_t}; known: {sorted(TRANSPORTS)}")
    return Gate(
        formats=frozenset(formats) if formats is not None else None,
        sdks=frozenset(sdks) if sdks is not None else None,
        transports=frozenset(transports) if transports is not None else None,
    )


# --------------------------------------------------------------------------- refs


@dataclass(eq=False)  # identity equality on purpose: no __eq__/__bool__ traps
class _Ref:
    owner: "Recorder"
    index: int  # position of the step that produced this ref


@dataclass(eq=False)
class StreamRef(_Ref):
    pass


@dataclass(eq=False)
class OffsetRef(_Ref):
    """Symbolic: the offset the harness returned for a record. Resolved at execution."""

    record: "RecordRef"


@dataclass(eq=False)
class RecordRef(_Ref):
    stream: StreamRef
    offset: OffsetRef = field(init=False)

    def __post_init__(self) -> None:
        self.offset = OffsetRef(self.owner, self.index, self)


@dataclass(frozen=True, eq=False)
class Target:
    """A MockAdmin observation. query is the MockAdminClient method name."""

    query: str
    args: dict
    label: str


# --------------------------------------------------------------------------- steps


@dataclass(eq=False)
class CreateStream:
    schema: str
    table: str
    out: StreamRef
    # JSON only: open the stream so the harness feeds records to the SDK's object JSON ingest
    # (the SDK serializes), not its string ingest. Other formats ignore it.
    json_as_object: bool = False


@dataclass(eq=False)
class Ingest:
    stream: StreamRef
    record: dict
    out: RecordRef


@dataclass(eq=False)
class IngestMany:
    """Queue a batch in one call. The SDK's batch ingest returns a single offset for the
    whole batch, so this produces one RecordRef (that batch offset), not one per record."""

    stream: StreamRef
    records: list
    out: RecordRef


@dataclass(eq=False)
class Flush:
    stream: StreamRef


@dataclass(eq=False)
class Close:
    stream: StreamRef


@dataclass(eq=False)
class AwaitWrite:
    rec: RecordRef


@dataclass(eq=False)
class MockInject:
    """Action: arm a stream abort on the mock (fault injection). persistent fires on every attempt,
    else once; on_create aborts the open (CreateStream) instead of an ingest."""

    after_offset: int
    retryable: bool
    persistent: bool = False
    on_create: bool = False


@dataclass(eq=False)
class Expect:
    target: Target
    equals: Any = None
    at_least: Any = None


@dataclass(eq=False)
class ExpectTerminalFailure:
    """Validation: the stream fails terminally (non-retryable), as a correct SDK reports."""

    stream: StreamRef


@dataclass(eq=False)
class ExpectSdkError:
    """Validation: the stream surfaced an SDK error. retryable True/False pins the exposed class;
    retryable=None accepts either class. after_close requires the fault to arrive after a clean
    close(), not from the close itself."""

    stream: StreamRef
    retryable: Optional[bool]
    after_close: bool = False


@dataclass(eq=False)
class ExpectIngestRejected:
    """Validation: an ingest is refused and the record never queues (e.g. an unencodable value).
    Unlike ExpectTerminalFailure, the stream stays usable."""

    stream: StreamRef


# --------------------------------------------------------------------------- recorder


class Recorder:
    """The s object handed to a scenario function."""

    def __init__(self) -> None:
        self.steps: list = []
        self.sdk = _SdkRecorder(self)
        self.mock = _MockRecorder(self)

    def expect(self, target: Target, equals: Any = None, at_least: Any = None) -> None:
        if not isinstance(target, Target):
            raise ScenarioError("expect(): first argument must be an s.mock.* observation")
        if (equals is None) == (at_least is None):
            raise ScenarioError("expect(): pass exactly one of equals= or at_least=")
        bound = equals if equals is not None else at_least
        wants_bytes = target.query in _BYTES_RESULT_QUERIES
        wants_json = target.query in _JSON_RESULT_QUERIES
        if not isinstance(bound, _Ref):  # a RecordRef/OffsetRef resolves to an int offset at runtime
            if wants_bytes:
                if not isinstance(bound, (bytes, bytearray)):
                    raise ScenarioError(f"expect(): {target.label} returns bytes; the bound must be bytes")
            elif wants_json:
                try:
                    json.dumps(bound)
                except (TypeError, ValueError) as e:
                    raise ScenarioError(f"expect(): {target.label} bound must be a JSON value: {e}") from e
            elif not isinstance(bound, int):
                raise ScenarioError(f"expect(): {target.label} returns an int; the bound must be an int")
        if (wants_bytes or wants_json) and at_least is not None:
            raise ScenarioError(f"expect(): {target.label} is compared by equality; at_least is not meaningful")
        self.steps.append(Expect(target, equals, at_least))

    def expect_terminal_failure(self, stream: Any) -> None:
        """Assert the stream fails terminally (pair with inject_stream_error(retryable=False))."""
        self._check_stream(stream, "expect_terminal_failure()")
        self.steps.append(ExpectTerminalFailure(stream))

    def expect_ingest_rejected(self, stream: Any) -> None:
        """Assert an ingest is refused and the record never queues -- in-band (a non-retryable SDK
        error) or by the harness refusing to convert it. Record-level: the stream stays usable."""
        self._check_stream(stream, "expect_ingest_rejected()")
        self.steps.append(ExpectIngestRejected(stream))

    def expect_sdk_error(self, stream: Any, *, retryable: Optional[bool], after_close: bool = False) -> None:
        """Assert the stream surfaced an SDK error. retryable (required) True/False pins the exposed
        class (pair with inject_stream_error); retryable=None accepts either class. after_close=True
        requires the fault to come after a clean close(), not from the close itself."""
        self._check_stream(stream, "expect_sdk_error()")
        if retryable is not None and not isinstance(retryable, bool):
            raise ScenarioError("expect_sdk_error(): retryable must be a bool or None")
        if not isinstance(after_close, bool):
            raise ScenarioError("expect_sdk_error(): after_close must be a bool")
        self.steps.append(ExpectSdkError(stream, retryable, after_close))

    def _check_stream(self, stream: Any, what: str) -> StreamRef:
        if not isinstance(stream, StreamRef) or stream.owner is not self:
            raise ScenarioError(f"{what}: expected a StreamRef returned by this scenario's s.sdk.create_stream")
        return stream


class _SdkRecorder:
    def __init__(self, rec: Recorder) -> None:
        self._r = rec

    def create_stream(self, schema: str, table: str = "cat.schema.table", *, json_as_object: bool = False) -> StreamRef:
        if not isinstance(schema, str) or not schema.strip():
            raise ScenarioError("create_stream(): schema must be a non-empty schema name")
        if not isinstance(json_as_object, bool):
            raise ScenarioError("create_stream(): json_as_object must be a bool")
        ref = StreamRef(self._r, len(self._r.steps))
        self._r.steps.append(CreateStream(schema, table, ref, json_as_object=json_as_object))
        return ref

    def ingest(self, stream: StreamRef, record: dict) -> RecordRef:
        self._r._check_stream(stream, "ingest()")
        if not isinstance(record, dict):
            raise ScenarioError("ingest(): record must be a JSON-object dict")
        try:
            json.dumps(record, allow_nan=False)
        except (TypeError, ValueError) as e:
            raise ScenarioError(f"ingest(): record is not strict JSON: {e}") from e
        ref = RecordRef(self._r, len(self._r.steps), stream)
        self._r.steps.append(Ingest(stream, copy.deepcopy(record), ref))
        return ref

    def ingest_many(self, stream: StreamRef, records: list) -> RecordRef:
        """Queue a batch in one call. Returns the single RecordRef for the batch's offset
        (SDK batch ingest assigns one offset to the whole batch)."""
        self._r._check_stream(stream, "ingest_many()")
        if not isinstance(records, (list, tuple)) or not records:
            raise ScenarioError("ingest_many(): records must be a non-empty list of JSON-object dicts")
        copies = []
        for record in records:
            if not isinstance(record, dict):
                raise ScenarioError("ingest_many(): each record must be a JSON-object dict")
            try:
                json.dumps(record, allow_nan=False)
            except (TypeError, ValueError) as e:
                raise ScenarioError(f"ingest_many(): record is not strict JSON: {e}") from e
            copies.append(copy.deepcopy(record))
        ref = RecordRef(self._r, len(self._r.steps), stream)
        self._r.steps.append(IngestMany(stream, copies, ref))
        return ref

    def flush(self, stream: StreamRef) -> None:
        self._r._check_stream(stream, "flush()")
        self._r.steps.append(Flush(stream))

    def close(self, stream: StreamRef) -> None:
        self._r._check_stream(stream, "close()")
        self._r.steps.append(Close(stream))

    def await_write(self, rec: RecordRef) -> None:
        """Wait for the record's durable ack. The wait is bounded by the SDK's own ack/flush
        timeout (no per-call timeout), matching the SDK's wait_for_offset surface."""
        if not isinstance(rec, RecordRef) or rec.owner is not self._r:
            raise ScenarioError("await_write(): expected a RecordRef returned by this scenario's s.sdk.ingest")
        self._r.steps.append(AwaitWrite(rec))


class _MockRecorder:
    def __init__(self, rec: Recorder) -> None:
        self._r = rec

    def inject_stream_error(
        self, after_offset: int = -1, retryable: bool = True, persistent: bool = False, on_create: bool = False
    ) -> None:
        """Action (not an assertion): arm a stream abort.

        after_offset is the wire offset on the live connection; it restarts at 0 after a
        reconnect, and -1 aborts on the first record. persistent=False fires once; persistent=True
        fires on every attempt, so a retryable fault is retried until recovery gives up. on_create=True
        aborts the open (CreateStream) instead of an ingest, and after_offset is then ignored.
        """
        if not isinstance(after_offset, int) or isinstance(after_offset, bool):
            raise ScenarioError("inject_stream_error(): after_offset must be an int")
        if after_offset < -1:
            raise ScenarioError("inject_stream_error(): after_offset must be >= -1 (-1 = abort on the first record)")
        if not isinstance(retryable, bool):
            raise ScenarioError("inject_stream_error(): retryable must be a bool")
        if not isinstance(persistent, bool):
            raise ScenarioError("inject_stream_error(): persistent must be a bool")
        if not isinstance(on_create, bool):
            raise ScenarioError("inject_stream_error(): on_create must be a bool")
        self._r.steps.append(MockInject(after_offset, retryable, persistent, on_create))

    def _stream_target(self, query: str, stream: Optional[StreamRef], label: str, required: bool = False) -> Target:
        if stream is None and required:
            raise ScenarioError(f"{label}() requires a StreamRef")
        if stream is not None:
            self._r._check_stream(stream, label)
        return Target(query, {"stream_id": stream}, label)

    def call_count(self) -> Target:
        return Target("call_count", {}, "mock.call_count()")

    def captured_message_count(self) -> Target:
        return Target("captured_message_count", {}, "mock.captured_message_count()")

    def on_completed_count(self, stream: Optional[StreamRef] = None) -> Target:
        return self._stream_target("on_completed_count", stream, "mock.on_completed_count")

    def cancel_count(self, stream: Optional[StreamRef] = None) -> Target:
        return self._stream_target("cancel_count", stream, "mock.cancel_count")

    def abort_count(self, stream: Optional[StreamRef] = None) -> Target:
        return self._stream_target("abort_count", stream, "mock.abort_count")

    def captured_record_count(self, stream: StreamRef) -> Target:
        return self._stream_target("captured_record_count", stream, "mock.captured_record_count", required=True)

    def ack_offset(self, stream: StreamRef) -> Target:
        return self._stream_target("ack_offset", stream, "mock.ack_offset", required=True)

    def _record_at_offset(self, query: str, label: str, stream: StreamRef, offset: Any) -> Target:
        """A per-record observation keyed by (stream, offset). Shared by the bytes and JSON
        accessors; offset is r.offset or a non-negative int on the same stream."""
        self._r._check_stream(stream, f"{label}()")
        if isinstance(offset, RecordRef):
            offset = offset.offset
        if isinstance(offset, OffsetRef):
            if offset.owner is not self._r:
                raise ScenarioError(f"{label}(): offset ref belongs to another scenario")
            if offset.record.stream is not stream:
                raise ScenarioError(f"{label}(): offset belongs to a different stream")
        elif not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
            raise ScenarioError(f"{label}(): offset must be r.offset or a non-negative int")
        return Target(query, {"stream_id": stream, "offset": offset}, f"mock.{label}")

    def captured_record_bytes(self, stream: StreamRef, offset: Any) -> Target:
        return self._record_at_offset("captured_record_bytes", "captured_record_bytes", stream, offset)

    def captured_record_json(self, stream: StreamRef, offset: Any) -> Target:
        """The captured record parsed from JSON, compared by value (JSON text is not canonical)."""
        return self._record_at_offset("captured_record_json", "captured_record_json", stream, offset)


# --------------------------------------------------------------------------- scenario + registry


@dataclass
class Scenario:
    name: str
    fn: Callable[[Recorder], None]
    applies: Optional[Gate]
    input_mode: str = "object"
    allow_use_after_close: bool = False
    _recorder: Optional[Recorder] = None

    def recording(self) -> Recorder:
        """Run the scenario body once (combo-blind) and cache the recorded steps."""
        if self._recorder is None:
            rec = Recorder()
            try:
                self.fn(rec)
            except ScenarioError:
                raise
            except Exception as e:
                raise ScenarioError(f"scenario '{self.name}' failed while recording: {e!r}") from e
            self._recorder = rec
        return self._recorder

    @property
    def steps(self) -> list:
        return self.recording().steps

    def schema_names(self) -> list[str]:
        return sorted({s.schema for s in self.steps if isinstance(s, CreateStream)})


REGISTRY: dict[str, Scenario] = {}


def scenario(applies: Optional[Gate] = None, input_mode: str = "object", allow_use_after_close: bool = False):
    """Register a scenario function. Does not execute the body.

    input_mode "bytes" hands the SDK pre-encoded proto wire bytes instead of a structured record
    (see capability.INPUT_MODES); it is proto-only and gate the scenario to proto/gRPC.
    allow_use_after_close lifts the ingest/flush/close-after-close guard, for the lifecycle suite
    that drives a deliberate misuse and asserts a clean closed-stream error (never a crash)."""
    if applies is not None and not isinstance(applies, Gate):
        raise ScenarioError("scenario(applies=...) must be a Gate (e.g. formats('proto')) or None")
    if input_mode not in INPUT_MODES:
        raise ScenarioError(f"scenario(input_mode={input_mode!r}) must be one of {INPUT_MODES}")

    def decorate(fn: Callable[[Recorder], None]) -> Callable[[Recorder], None]:
        def origin(f: Callable) -> tuple:
            # Source location: a re-import re-registers cleanly, but two different functions
            # sharing a name are rejected instead of silently overwriting.
            return (f.__code__.co_filename, f.__code__.co_firstlineno)

        existing = REGISTRY.get(fn.__name__)
        if existing is not None and origin(existing.fn) != origin(fn):
            raise ScenarioError(f"duplicate scenario name '{fn.__name__}'")
        REGISTRY[fn.__name__] = Scenario(fn.__name__, fn, applies, input_mode, allow_use_after_close)
        return fn

    return decorate


# --------------------------------------------------------------------------- validator


def static_admitted_tuples(sc: Scenario) -> list[tuple]:
    """(sdk, transport, format) tuples that pass gates 1-3 across the full static capability table."""
    out = []
    for sdk in CAPABILITIES:
        for transport, fmt in valid_tuples():
            if admits(sdk, transport, fmt, sc.applies, KNOWN_FORMATS, sc.input_mode) is None:
                out.append((sdk, transport, fmt))
    return out


def validate(sc: Scenario) -> list[str]:
    """Load-time checks. Returns problems; empty list means the scenario is well-formed."""
    problems: list[str] = []
    try:
        rec = sc.recording()
    except ScenarioError as e:
        return [str(e)]
    owner = rec

    produced: set[int] = set()
    closed: set[int] = set()
    ingested: set[int] = set()
    batch_refs: set[int] = set()  # RecordRefs from ingest_many: one batch offset, no per-record capture
    n_create = 0
    n_expect = 0
    n_terminal_failure = 0
    n_sdk_error = 0
    retryable_inject = False
    nonretryable_inject = False
    on_create_inject = False
    admitted = static_admitted_tuples(sc)
    admits_arrow = any(tr == "arrow_flight" for _, tr, _ in admitted)
    admits_nonjson = any(fmt != "json" for _, _, fmt in admitted)

    def bad_offset(ref: Any, idx: int, what: str) -> None:
        if not isinstance(ref, OffsetRef):
            problems.append(f"step {idx}: {what} is not an OffsetRef")
        elif ref.owner is not owner:
            problems.append(f"step {idx}: {what} belongs to another scenario")
        elif id(ref.record) not in produced:
            problems.append(f"step {idx}: {what} refers to a record that is not ingested yet")

    def bad_ref(ref: Any, kind: type, idx: int, what: str) -> bool:
        if not isinstance(ref, kind):
            problems.append(f"step {idx}: {what} is not a {kind.__name__}")
            return True
        if ref.owner is not owner:
            problems.append(f"step {idx}: {what} belongs to another scenario")
            return True
        if id(ref) not in produced:
            problems.append(f"step {idx}: {what} used before it is produced")
            return True
        return False

    for idx, step in enumerate(rec.steps):
        if isinstance(step, CreateStream):
            n_create += 1
            produced.add(id(step.out))
            if not (SCHEMAS_DIR / step.schema).is_dir():
                problems.append(f"step {idx}: unknown schema '{step.schema}' (no directory under conformance/schemas/)")
        elif isinstance(step, Ingest):
            if not bad_ref(step.stream, StreamRef, idx, "ingest stream"):
                if id(step.stream) in closed and not sc.allow_use_after_close:
                    problems.append(f"step {idx}: ingest after close")
                ingested.add(id(step.stream))
            produced.add(id(step.out))
        elif isinstance(step, IngestMany):
            if not bad_ref(step.stream, StreamRef, idx, "ingest_many stream"):
                if id(step.stream) in closed and not sc.allow_use_after_close:
                    problems.append(f"step {idx}: ingest_many after close")
                ingested.add(id(step.stream))
            produced.add(id(step.out))
            batch_refs.add(id(step.out))
        elif isinstance(step, Flush):
            if not bad_ref(step.stream, StreamRef, idx, "flush stream"):
                if id(step.stream) in closed and not sc.allow_use_after_close:
                    problems.append(f"step {idx}: flush after close")
        elif isinstance(step, Close):
            if not bad_ref(step.stream, StreamRef, idx, "close stream"):
                if id(step.stream) in closed and not sc.allow_use_after_close:
                    problems.append(f"step {idx}: close after close")
                closed.add(id(step.stream))
        elif isinstance(step, AwaitWrite):
            bad_ref(step.rec, RecordRef, idx, "await_write record")
        elif isinstance(step, MockInject):
            if step.retryable:
                retryable_inject = True
            else:
                nonretryable_inject = True
            if step.on_create:
                on_create_inject = True
        elif isinstance(step, ExpectTerminalFailure):
            n_expect += 1
            n_terminal_failure += 1
            bad_ref(step.stream, StreamRef, idx, "expect_terminal_failure stream")
        elif isinstance(step, ExpectSdkError):
            n_expect += 1
            n_sdk_error += 1
            if not bad_ref(step.stream, StreamRef, idx, "expect_sdk_error stream"):
                if step.after_close and id(step.stream) not in closed:
                    problems.append(
                        f"step {idx}: expect_sdk_error(after_close=True) needs an s.sdk.close() on the stream first"
                    )
        elif isinstance(step, ExpectIngestRejected):
            n_expect += 1
            if not bad_ref(step.stream, StreamRef, idx, "expect_ingest_rejected stream"):
                if id(step.stream) not in ingested:
                    problems.append(f"step {idx}: expect_ingest_rejected needs an ingest on the stream first")
        elif isinstance(step, Expect):
            n_expect += 1
            t = step.target
            stream_ref = t.args.get("stream_id")
            if stream_ref is not None:
                bad_ref(stream_ref, StreamRef, idx, f"{t.label} stream")
            if t.query == "captured_record_bytes" and admits_arrow:
                problems.append(f"step {idx}: captured_record_bytes is gRPC-only; gate with transports=['grpc']")
            # captured_record_json parses the JSON text the SDK sent; on a proto/avro/arrow cell the
            # mock holds binary and json.loads would raise at runtime. Keep it to the json format.
            if t.query == "captured_record_json" and admits_nonjson:
                problems.append(f"step {idx}: captured_record_json is JSON-only; gate with formats=['json']")
            off = t.args.get("offset")
            if isinstance(off, OffsetRef):
                bad_offset(off, idx, f"{t.label} offset")
                if isinstance(stream_ref, StreamRef) and off.record.stream is not stream_ref:
                    problems.append(f"step {idx}: {t.label} offset belongs to a different stream")
                if retryable_inject:
                    problems.append(
                        f"step {idx}: after a retryable inject, wire offsets reset on reconnect; assert on counts"
                    )
                if t.query in _BYTES_RESULT_QUERIES | _JSON_RESULT_QUERIES and id(off.record) in batch_refs:
                    problems.append(
                        f"step {idx}: {t.label} has no per-record capture at a batch offset; assert on counts"
                    )
            for eq in (step.equals, step.at_least):
                if eq is None:
                    continue
                if isinstance(eq, OffsetRef):
                    bad_offset(eq, idx, "expected offset")
                    if isinstance(stream_ref, StreamRef) and eq.record.stream is not stream_ref:
                        problems.append(f"step {idx}: expected offset belongs to a different stream than {t.label}")
                    if retryable_inject:
                        problems.append(
                            f"step {idx}: after a retryable inject, wire offsets reset on reconnect; assert on counts"
                        )
                elif isinstance(eq, RecordRef):
                    problems.append(f"step {idx}: expected value is a RecordRef; use r.offset")
                elif isinstance(eq, _Ref):
                    problems.append(
                        f"step {idx}: expected value must be a literal or r.offset, not {type(eq).__name__}"
                    )

    if n_create == 0:
        problems.append("scenario never calls s.sdk.create_stream")
    if n_create > 1:
        # TODO: lift once MockAdmin filters counters by stream_id (they are global today).
        problems.append("only one s.sdk.create_stream per scenario: MockAdmin counters are global for now")
    if n_expect == 0:
        problems.append("scenario has no s.expect(...) assertion")
    if nonretryable_inject and n_terminal_failure == 0 and n_sdk_error == 0:
        problems.append(
            "inject_stream_error(retryable=False) needs an s.expect_terminal_failure(...) or s.expect_sdk_error(...)"
        )
    if on_create_inject and admits_arrow:
        # The Flight plane has no create arm (its DoPut path calls only take_inject), so on Arrow the
        # stream opens normally and the scenario fails with "no SDK error" -- reads as an SDK bug.
        problems.append("inject_stream_error(on_create=True) is gRPC-only; gate with transports=['grpc']")
    if not problems and not admitted:
        problems.append("gate admits no (sdk, transport, format) tuple in the capability table (dead or mistyped gate)")
    return problems


def load_scenarios(directory: Path) -> dict[str, Scenario]:
    """Import every scenario .py (registration only, bodies not run); return those defined in the
    directory. Walks subfolders, so scenarios can be grouped by domain (e.g. encoding/, ingest/)."""
    if not directory.is_dir():
        raise ScenarioError(f"scenarios directory not found: {directory}")
    dir_resolved = directory.resolve()
    for path in sorted(directory.rglob("*.py")):
        rel = path.relative_to(dir_resolved)
        # Skip a private file or anything under a private/cache dir (_helpers/, __pycache__/).
        if any(part.startswith("_") for part in rel.parts):
            continue
        # Name the module from its path relative to the scenarios dir, so two files with the same
        # stem in different folders do not collide in sys.modules (e.g. encoding/edges.py vs
        # errors/edges.py).
        mod_name = "conformance_scenarios." + ".".join(rel.with_suffix("").parts)
        spec = importlib.util.spec_from_file_location(mod_name, path)
        if spec is None or spec.loader is None:
            raise ScenarioError(f"cannot import scenario file {path}")
        module = importlib.util.module_from_spec(spec)
        # Register before exec: dataclasses with `from __future__ import annotations` resolve
        # the module via sys.modules during class creation.
        sys.modules[spec.name] = module
        try:
            spec.loader.exec_module(module)
        except ScenarioError as e:
            sys.modules.pop(spec.name, None)
            raise ScenarioError(f"error importing {path}: {e}") from e
        except Exception as e:
            sys.modules.pop(spec.name, None)
            raise ScenarioError(f"error importing {path}: {e!r}") from e
    return {
        name: sc
        for name, sc in REGISTRY.items()
        if Path(sc.fn.__code__.co_filename).resolve().is_relative_to(dir_resolved)
    }


def validate_or_raise(sc: Scenario) -> None:
    problems = validate(sc)
    if problems:
        raise ScenarioError(f"scenario '{sc.name}' is invalid:\n  - " + "\n  - ".join(problems))
