"""Unit tests for the harness record converters (no SDK or server needed)."""

import json

import pytest
from google.protobuf import descriptor_pb2

from zerobus_harness import records


def _schema(**top):
    return json.dumps(top)


class TestAvroNamedRefs:
    def test_namespace_qualified_ref(self):
        # Inner is defined under com.example; it is referenced by its full name.
        schema = _schema(
            type="record",
            name="Outer",
            namespace="com.example",
            fields=[
                {
                    "name": "a",
                    "type": {"type": "record", "name": "Inner", "fields": [{"name": "n", "type": "long"}]},
                },
                {"name": "b", "type": "com.example.Inner"},
            ],
        )
        build = records.AvroRecordBuilder(schema)
        assert build(json.dumps({"a": {"n": "1"}, "b": {"n": "2"}})) == {"a": {"n": 1}, "b": {"n": 2}}
        with pytest.raises(records.ConversionError, match="record_json.b has unknown field 'x'"):
            build(json.dumps({"a": {"n": 1}, "b": {"n": 2, "x": 0}}))

    def test_unqualified_ref_resolves_in_enclosing_namespace(self):
        schema = _schema(
            type="record",
            name="Outer",
            namespace="com.example",
            fields=[
                {
                    "name": "a",
                    "type": {"type": "record", "name": "Inner", "fields": [{"name": "n", "type": "long"}]},
                },
                {"name": "b", "type": "Inner"},
            ],
        )
        build = records.AvroRecordBuilder(schema)
        assert build(json.dumps({"a": {"n": 1}, "b": {"n": "3"}})) == {"a": {"n": 1}, "b": {"n": 3}}

    def test_dotted_name_is_already_qualified(self):
        # A dotted name ignores the enclosing namespace, and its own namespace becomes
        # the enclosing one for its fields.
        schema = _schema(
            type="record",
            name="Outer",
            namespace="com.example",
            fields=[
                {
                    "name": "a",
                    "type": {
                        "type": "record",
                        "name": "org.other.Inner",
                        "fields": [{"name": "n", "type": "long"}],
                    },
                },
                {"name": "b", "type": "org.other.Inner"},
            ],
        )
        build = records.AvroRecordBuilder(schema)
        assert build._resolve("Inner", "com.example") is None
        assert build(json.dumps({"a": {"n": 1}, "b": {"n": "4"}})) == {"a": {"n": 1}, "b": {"n": 4}}


class TestDescriptor:
    def test_file_is_proto3(self):
        proto = descriptor_pb2.FileDescriptorProto(name="row.proto", syntax="proto3", package="example")
        row = proto.message_type.add(name="Row")
        row.field.add(
            name="id",
            number=1,
            type=descriptor_pb2.FieldDescriptorProto.TYPE_INT64,
            label=descriptor_pb2.FieldDescriptorProto.LABEL_OPTIONAL,
        )
        resolved = records.descriptor_from_bytes(proto.SerializeToString())
        file_proto = descriptor_pb2.FileDescriptorProto.FromString(resolved.file_descriptor_bytes)
        assert file_proto == proto
        # An implicit default is not serialized under proto3.
        assert resolved.message_class(id=0).SerializeToString() == b""

    def test_nested_fixture_converts_and_encodes(self, tmp_path):
        from pathlib import Path
        from grpc_tools import protoc

        fixture = Path(__file__).resolve().parents[3] / "schemas" / "nested_record"
        output = tmp_path / "schema.desc"
        assert protoc.main(["protoc", f"-I{fixture}", f"--descriptor_set_out={output}", "schema.proto"]) == 0
        files = descriptor_pb2.FileDescriptorSet.FromString(output.read_bytes())
        resolved = records.descriptor_from_bytes(files.file[0].SerializeToString())
        message = records.record_from_json(resolved.message_class, '{"inner":{"value":"hi"}}')
        assert message.SerializeToString() == b"\x0a\x04\x0a\x02hi"
        with pytest.raises(records.ConversionError):
            records.record_from_json(resolved.message_class, '{"inner":{"bad":"hi"}}')
