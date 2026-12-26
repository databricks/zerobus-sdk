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
# grpc+proto is wired for every harnessed SDK (.NET via PREENCODED bytes); the rest are partial.
WIRED = frozenset(
    {(sdk, "grpc", "proto") for sdk in ("rust", "python", "typescript", "java", "cpp", "purego")}
    # .NET proto is wired via orchestrator-supplied pre-encoded bytes (issue #1329): the .NET SDK
    # ingests only encoded proto bytes and the harness must not encode them, so the orchestrator
    # encodes (see PREENCODED) and the harness forwards. Its JSON path is a plain pass-through.
    | {("dotnet", "grpc", "proto"), ("dotnet", "grpc", "json")}
    # json wired for the pure-Go harness (the SDK takes the record string unchanged)
    | {("purego", "grpc", "json")}
    # avro wired only where supported (rust, python)
    | {("rust", "grpc", "avro"), ("python", "grpc", "avro")}
    # arrow_flight wired for rust/python/java/typescript (cpp excluded; purego/dotnet unsupported)
    | {(sdk, "arrow_flight", "arrow") for sdk in ("rust", "python", "java", "typescript")}
    # json wired for typescript (the harness hands record_json to the SDK unchanged)
    | {("typescript", "grpc", "json")}
)

# Tuples whose harness cannot encode the record from a runtime descriptor, so the orchestrator
# supplies the record already encoded (as record_bytes) and the harness only forwards it. Today
# this is .NET proto: Google.Protobuf for C# has no dynamic message. A member here must also be
# in WIRED. See issue #1329.
PREENCODED = frozenset({("dotnet", "grpc", "proto")})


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


def is_wired(sdk: str, transport: str, fmt: str) -> bool:
    """Whether the conformance harness implements this tuple (vs. merely the SDK shipping it)."""
    return (sdk, transport, fmt) in WIRED


def needs_preencoded(sdk: str, transport: str, fmt: str) -> bool:
    """Whether the orchestrator must pre-encode the record (send record_bytes, not record_json)
    because the harness cannot build the record from a runtime descriptor. See PREENCODED."""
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
    if needs_preencoded(sdk, transport, fmt):
        # An object-record scenario has no path on a PREENCODED cell (.NET proto takes only
        # pre-encoded bytes), so it is N-A rather than silently pre-encoded.
        return Classification(State.NA, f"{sdk} {transport}/{fmt} ingests pre-encoded bytes, not objects")
    return None


def classify(
    sdk: str,
    transport: str,
    fmt: str,
    gate: "Optional[Gate]",
    schema_formats: Iterable[str],
) -> Classification:
    """Full placement for one scenario: gates 1-3, then wiring."""
    terminal = admits(sdk, transport, fmt, gate, schema_formats)
    if terminal is not None:
        return terminal
    if not is_wired(sdk, transport, fmt):
        return Classification(State.NOT_WIRED, f"no conformance harness yet: {sdk}/{transport}/{fmt}")
    return Classification(None)
