"""Encode a canonical logical record into proto wire bytes.

Used only for a PREENCODED tuple (see capability.py): an SDK whose proto ingest takes only
encoded bytes cannot build a message from a runtime descriptor, so the orchestrator owns the
encoding and the harness forwards the bytes. The bytes produced here are the golden record for
that path.

The record message is the first top-level message in the schema's FileDescriptorProto, matching
the convention in data/schemas.py (the SDK is handed only that message's descriptor).
"""

from __future__ import annotations

from google.protobuf import descriptor_pb2, descriptor_pool, json_format, message_factory

from zerobus_test_runner.scenario import ScenarioError


class ProtoEncoder:
    """Builds the record message type once from a FileDescriptorProto, then encodes dicts to bytes."""

    def __init__(self, file_descriptor_proto_bytes: bytes):
        fdp = descriptor_pb2.FileDescriptorProto.FromString(file_descriptor_proto_bytes)
        if not fdp.message_type:
            raise ScenarioError("proto schema has no top-level message to encode")
        # A private pool so repeated builds (one per stream) never collide on the file name.
        pool = descriptor_pool.DescriptorPool()
        pool.Add(fdp)
        record = fdp.message_type[0].name
        full = f"{fdp.package}.{record}" if fdp.package else record
        self._cls = message_factory.GetMessageClass(pool.FindMessageTypeByName(full))

    def encode(self, record: dict) -> bytes:
        """Encode one canonical record. Keys are the schema's field names (snake_case); proto3
        JSON parsing also accepts them, so no camelCase conversion is needed.

        A record that does not fit the schema raises ValueError (not ScenarioError), so it ends
        as a per-tuple ERROR instead of aborting the whole invocation -- matching how the other
        harnesses surface a bad record (INVALID_ARGUMENT -> ERROR)."""
        msg = self._cls()
        try:
            json_format.ParseDict(record, msg)
        except json_format.ParseError as e:
            raise ValueError(f"record does not match the proto schema: {e}") from e
        return msg.SerializeToString()
