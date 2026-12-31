"""Gates 1 (validity), 2 (capability), 3 (applicability) and wiring.

Pure functions, no I/O. The runner calls classify() to decide, per (sdk, transport, format)
tuple, whether it runs or lands in a terminal state.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Iterable, Optional

if TYPE_CHECKING:
    from zerobus_test_runner.scenario import Gate

TRANSPORTS = ("grpc", "arrow_flight")
FORMATS = ("proto", "json", "avro", "arrow")

# Gate 1: protocol truth, SDK-independent. Anything not listed is INVALID.
VALID_FORMATS_BY_TRANSPORT = {
    "grpc": frozenset({"proto", "json", "avro"}),
    "arrow_flight": frozenset({"arrow"}),
}

# Gate 2: static capability table (cross product of each SDK's transports and formats).


@dataclass(frozen=True)
class Capability:
    transports: frozenset
    formats: frozenset


# What each SDK ships (gate 2), independent of what the conformance harness wires (see WIRED).
# avro ships on rust/python/typescript/java/dotnet; Arrow Flight ships on rust/python/cpp/typescript/java.
# Intentionally absent: purec (unreleased, no harness) and the cgo "go" SDK (no conformance harness;
# the pure-Go "purego" SDK is the Go target here).
CAPABILITIES = {
    "rust": Capability(frozenset({"grpc", "arrow_flight"}), frozenset({"proto", "json", "avro", "arrow"})),
    "python": Capability(frozenset({"grpc", "arrow_flight"}), frozenset({"proto", "json", "avro", "arrow"})),
    "typescript": Capability(frozenset({"grpc", "arrow_flight"}), frozenset({"proto", "json", "avro", "arrow"})),
    "java": Capability(frozenset({"grpc", "arrow_flight"}), frozenset({"proto", "json", "avro", "arrow"})),
    "cpp": Capability(frozenset({"grpc", "arrow_flight"}), frozenset({"proto", "json", "arrow"})),
    "dotnet": Capability(frozenset({"grpc"}), frozenset({"proto", "json", "avro"})),
    "purego": Capability(frozenset({"grpc"}), frozenset({"proto", "json"})),
}

# Tuples whose harness is actually implemented; a tuple that passes gates 1-3 but is not here is
# reported NOT_WIRED (distinct from UNSUPPORTED, which means the SDK does not ship it at all).
# grpc+proto is wired for every harnessed SDK (.NET, C++ and pure-Go via PREENCODED bytes); the
# rest are partial.
WIRED = frozenset(
    {(sdk, "grpc", "proto") for sdk in ("rust", "python", "typescript", "java", "cpp", "purego")}
    # .NET proto is wired via orchestrator-supplied pre-encoded bytes (issue #1329): the .NET SDK
    # ingests only encoded proto bytes and the harness must not encode them, so the orchestrator
    # encodes (see PREENCODED) and the harness forwards. Its JSON path is a plain pass-through.
    | {("dotnet", "grpc", "proto"), ("dotnet", "grpc", "json")}
    # json wired for the pure-Go harness (the SDK takes the record string unchanged)
    | {("purego", "grpc", "json")}
    # json wired for rust/python/java/cpp (the harness opens a JSON stream and forwards the record
    # string; the SDK validates and encodes it)
    | {(sdk, "grpc", "json") for sdk in ("rust", "python", "java", "cpp")}
    # avro wired for rust, python, typescript and java (each SDK's avro ingest encodes a record
    # object; the harness hands it the object and the SDK encodes against the writer schema)
    | {(sdk, "grpc", "avro") for sdk in ("rust", "python", "typescript", "java")}
    # arrow_flight wired for rust/python/java/typescript (cpp excluded; purego/dotnet unsupported)
    | {(sdk, "arrow_flight", "arrow") for sdk in ("rust", "python", "java", "typescript")}
    # json wired for typescript (the harness hands record_json to the SDK unchanged)
    | {("typescript", "grpc", "json")}
)

# Tuples whose SDK proto API takes only pre-encoded wire bytes -- it has no typed/object-message
# path. The orchestrator supplies the record already encoded (as record_bytes) and the harness
# forwards it. .NET (Google.Protobuf for C# has no dynamic message), C++ (ingest_proto_record takes
# bytes) and pure-Go (IngestRecordOffset takes ProtoRecord bytes) are bytes-only, so 'proto_object' is not
# wired for them (see mode_wired). A member here must also be in WIRED. See issue #1329.
PREENCODED = frozenset({(sdk, "grpc", "proto") for sdk in ("dotnet", "cpp", "purego")})

# Input modes a scenario can request. "object": hand the SDK a structured record (the default,
# via record_json; the harness/SDK encodes). "bytes": hand the SDK pre-encoded proto wire bytes
# (via record_bytes); the orchestrator encodes and the harness forwards. Bytes input is proto-only.
INPUT_MODES = ("object", "bytes")

# Tuples whose harness wires the pre-encoded (bytes-input) proto path: every harnessed SDK accepts
# pre-encoded proto bytes (rust ProtoBytes, python/purego/typescript byte payloads, cpp
# ingest_proto_record, .NET byte[], java ZerobusProtoStream.ingestRecordOffset(byte[])).
BYTES_WIRED = frozenset(
    {(sdk, "grpc", "proto") for sdk in ("rust", "python", "typescript", "purego", "cpp", "dotnet", "java")}
)

# Object-encoding modes: a capability beyond (transport, format). A create either opens the object
# path or the harness answers Unwired (fail-closed), and the orchestrator checks that answer against
# the expected disposition here (see object_mode / mode_wired and the create-step combination table
# in executor.py). These SDKs' JSON ingest takes a native object and serializes it; the others are
# string-only and refuse a json_as_object stream. The object proto path is wired wherever the SDK
# is not bytes-only (see PREENCODED).
JSON_OBJECT_WIRED = frozenset({"rust", "python", "typescript"})


def object_mode(fmt: str, input_mode: str, json_as_object: bool) -> Optional[str]:
    """The object-encoding mode a create exercises, or None when there is no object path to probe
    (string JSON, pre-encoded proto bytes, avro, arrow -- those are wired wherever the format is).
    'proto_object' builds a proto message from the schema; 'json_object' hands the SDK a native
    object to serialize."""
    if fmt == "proto" and input_mode == "object":
        return "proto_object"
    if fmt == "json" and json_as_object:
        return "json_object"
    return None


def mode_wired(sdk: str, mode: Optional[str]) -> bool:
    """Whether the SDK wires the object-encoding mode -- the expected disposition the harness's
    Unwired answer is checked against. True when there is no object path to probe (mode is None)."""
    if mode == "proto_object":
        return (sdk, "grpc", "proto") not in PREENCODED
    if mode == "json_object":
        return sdk in JSON_OBJECT_WIRED
    return True


class State(str, Enum):
    PASS = "PASS"
    FAIL = "FAIL"
    ERROR = "ERROR"
    NA = "N-A"
    UNSUPPORTED = "UNSUPPORTED"  # the SDK does not ship this transport/format
    NOT_WIRED = "NOT-WIRED"  # the SDK ships it, but the conformance harness has not wired it yet
    INVALID = "INVALID"


@dataclass(frozen=True)
class Classification:
    """state is None means the tuple should be executed."""

    state: Optional[State]
    reason: str = ""

    @property
    def runs(self) -> bool:
        return self.state is None


def is_valid(transport: str, fmt: str) -> bool:
    return fmt in VALID_FORMATS_BY_TRANSPORT.get(transport, frozenset())


def is_supported(sdk: str, transport: str, fmt: str) -> bool:
    cap = CAPABILITIES.get(sdk)
    return cap is not None and transport in cap.transports and fmt in cap.formats


def is_wired(sdk: str, transport: str, fmt: str, input_mode: str = "object") -> bool:
    """Whether the conformance harness implements this tuple (vs. merely the SDK shipping it).
    A bytes-input scenario checks the pre-encoded path's wiring (BYTES_WIRED), not WIRED."""
    table = BYTES_WIRED if input_mode == "bytes" else WIRED
    return (sdk, transport, fmt) in table


def needs_preencoded(sdk: str, transport: str, fmt: str) -> bool:
    """Whether the SDK's proto ingest takes only pre-encoded bytes (it has no object/message path).
    These are the SDKs that must answer Unwired to an object proto stream -- i.e. 'proto_object' is
    not wired for them (see mode_wired). See PREENCODED."""
    return (sdk, transport, fmt) in PREENCODED


def valid_tuples() -> list[tuple[str, str]]:
    """Every valid (transport, format) pair, in a stable order."""
    return [(t, f) for t in TRANSPORTS for f in FORMATS if is_valid(t, f)]


def admits(
    sdk: str,
    transport: str,
    fmt: str,
    gate: "Optional[Gate]",
    schema_formats: Iterable[str],
    input_mode: str = "object",
) -> Optional[Classification]:
    """Gates 1-3. Returns a terminal Classification, or None if the tuple passes them."""
    if not is_valid(transport, fmt):
        return Classification(State.INVALID, f"{fmt} is not a valid record encoding for {transport}")
    if not is_supported(sdk, transport, fmt):
        return Classification(State.UNSUPPORTED, f"{sdk} does not support {transport}/{fmt}")
    if gate is not None and not gate.matches(sdk, transport, fmt):
        return Classification(State.NA, "scenario gate excludes this tuple")
    if fmt not in set(schema_formats):
        return Classification(State.NA, f"schema has no {fmt} artifact")
    if input_mode == "bytes":
        # Pre-encoded bytes are proto wire bytes, so a bytes scenario only applies to proto.
        if fmt != "proto":
            return Classification(State.NA, f"bytes input is proto-only, not {fmt}")
    # An object proto stream on a bytes-only SDK runs: the harness answers Unwired and the
    # create-step combination table checks it (see executor.py). An object path such an SDK gains
    # then turns the cell red.
    return None


def classify(
    sdk: str,
    transport: str,
    fmt: str,
    gate: "Optional[Gate]",
    schema_formats: Iterable[str],
    input_mode: str = "object",
) -> Classification:
    """Full placement for one scenario: gates 1-3, then wiring."""
    terminal = admits(sdk, transport, fmt, gate, schema_formats, input_mode)
    if terminal is not None:
        return terminal
    if not is_wired(sdk, transport, fmt, input_mode):
        return Classification(State.NOT_WIRED, f"no conformance harness yet: {sdk}/{transport}/{fmt}")
    return Classification(None)
