"""Load schema artifacts from ``conformance/schemas/<name>/``.

Source files are authored (``schema.proto``, ``schema.avsc``, ``schema.arrow.json``).
``build/<name>.desc`` is a generated FileDescriptorSet; it is rebuilt on each cache
miss so the orchestrator does not depend on a separate build step.
"""

from __future__ import annotations

import functools
import importlib.resources
from dataclasses import dataclass
from pathlib import Path

from google.protobuf import descriptor_pb2
from grpc_tools import protoc

from zerobus_test_runner.paths import SCHEMAS_DIR
from zerobus_test_runner.scenario import ScenarioError

# The source file each non-JSON format is implied by. JSON needs no artifact. One table,
# used both to discover a schema's formats and to load them.
FORMAT_ARTIFACTS = {
    "proto": "schema.proto",
    "avro": "schema.avsc",
    "arrow": "schema.arrow.json",
}


@dataclass(frozen=True)
class SchemaArtifacts:
    name: str
    formats: frozenset
    # Serialized google.protobuf.FileDescriptorProto of the record file (CreateStream payload).
    file_descriptor_proto_bytes: bytes
    avro_schema_json: str = ""
    # Arrow IPC-encoded schema (an IPC stream carrying just the schema), shipped to the
    # harness for the arrow_flight transport. Built from schema.arrow.json via pyarrow.
    arrow_schema_ipc: bytes = b""


def schema_dir(name: str) -> Path:
    return SCHEMAS_DIR / name


def supported_formats(name: str) -> frozenset:
    """Formats implied by which artifacts the schema ships. JSON needs no artifact."""
    d = schema_dir(name)
    if not d.is_dir():
        raise ScenarioError(f"unknown schema '{name}' (no directory {d})")
    found = {"json"}
    found |= {fmt for fmt, fname in FORMAT_ARTIFACTS.items() if (d / fname).is_file()}
    return frozenset(found)


def _file_descriptor_proto_bytes(name: str) -> bytes:
    """Compile on cache miss, so even changes to dependencies cannot leave stale output."""
    d = schema_dir(name)
    src = d / "schema.proto"
    out = d / "build" / f"{name}.desc"
    out.parent.mkdir(parents=True, exist_ok=True)
    wkt = importlib.resources.files("grpc_tools") / "_proto"
    rc = protoc.main(["protoc", f"-I{d}", f"-I{wkt}", f"--descriptor_set_out={out}", "--include_imports", src.name])
    if rc != 0:
        raise ScenarioError(f"protoc failed building descriptor set for schema '{name}' (rc={rc})")
    fds = descriptor_pb2.FileDescriptorSet.FromString(out.read_bytes())
    own = [f for f in fds.file if f.name == "schema.proto"]
    if len(own) != 1 or not own[0].message_type:
        raise ScenarioError(f"schema '{name}': schema.proto must declare at least one top-level message")
    # The SDK is handed only the record (first top-level) message's descriptor, which carries its
    # nested types but not a sibling top-level type. Reject a record that references a type outside
    # itself, so the schema fails here instead of passing and then being unresolvable at the SDK
    # (the mock ignores the descriptor, so it would not catch it). An external reference would need
    # the contract and SDKs to carry a FileDescriptorSet -- a product change, out of scope.
    file = own[0]
    record = file.message_type[0]
    root = f".{file.package}.{record.name}" if file.package else f".{record.name}"
    stack = [record]
    while stack:
        msg = stack.pop()
        stack.extend(msg.nested_type)
        for fld in msg.field:
            if fld.type_name and fld.type_name != root and not fld.type_name.startswith(root + "."):
                raise ScenarioError(
                    f"schema '{name}': field type {fld.type_name} is outside {record.name}; "
                    f"the SDK is sent only {record.name}'s descriptor -- nest the type inside it"
                )
    return file.SerializeToString()  # convention: the first message is the record


def _arrow_schema_ipc(name: str) -> bytes:
    """Build the Arrow schema from schema.arrow.json and serialize it as an IPC stream
    carrying just the schema (schema message + EOS, no batches)."""
    import json

    import pyarrow as pa

    spec = json.loads((schema_dir(name) / "schema.arrow.json").read_text())
    fields = []
    for f in spec["fields"]:
        try:
            dt = pa.type_for_alias(f["type"])
        except ValueError as e:
            raise ScenarioError(f"schema '{name}': unknown arrow type '{f['type']}'") from e
        fields.append(pa.field(f["name"], dt))
    sink = pa.BufferOutputStream()
    pa.ipc.new_stream(sink, pa.schema(fields)).close()
    return sink.getvalue().to_pybytes()


@functools.lru_cache(maxsize=None)
def load_schema(name: str) -> SchemaArtifacts:
    formats = supported_formats(name)
    return SchemaArtifacts(
        name=name,
        formats=formats,
        file_descriptor_proto_bytes=_file_descriptor_proto_bytes(name) if "proto" in formats else b"",
        avro_schema_json=(schema_dir(name) / "schema.avsc").read_text() if "avro" in formats else "",
        arrow_schema_ipc=_arrow_schema_ipc(name) if "arrow" in formats else b"",
    )
