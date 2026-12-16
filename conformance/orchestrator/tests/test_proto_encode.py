import pytest

from zerobus_test_runner.data.schemas import load_schema
from zerobus_test_runner.proto_encode import ProtoEncoder
from zerobus_test_runner.scenario import ScenarioError


def _encoder(schema: str) -> ProtoEncoder:
    return ProtoEncoder(load_schema(schema).file_descriptor_proto_bytes)


def test_encodes_simple_record_to_proto_wire_bytes():
    # field 1 (varint) = 1, field 2 (len-delimited) = "hello"; snake_case keys are accepted.
    out = _encoder("simple_record").encode({"id": 1, "message": "hello"})
    assert out == bytes.fromhex("0801120568656c6c6f")


def test_encodes_nested_message():
    out = _encoder("nested_record").encode({"inner": {"value": "x"}})
    assert out == bytes.fromhex("0a030a0178")


def test_default_and_missing_fields_are_omitted():
    # proto3 does not emit default-valued or absent scalars, so an empty record is empty bytes.
    enc = _encoder("simple_record")
    assert enc.encode({}) == b""
    assert enc.encode({"id": 0, "message": ""}) == b""


def test_unknown_field_raises_value_error_not_scenario_error():
    # ValueError ends as a per-tuple ERROR; a ScenarioError would abort the whole invocation.
    with pytest.raises(ValueError) as excinfo:
        _encoder("simple_record").encode({"nope": 1})
    assert not isinstance(excinfo.value, ScenarioError)


def test_encoder_is_reusable_across_records():
    enc = _encoder("simple_record")
    assert enc.encode({"id": 2, "message": "a"}) == b"\x08\x02\x12\x01a"
    assert enc.encode({"id": 3, "message": "b"}) == b"\x08\x03\x12\x01b"
