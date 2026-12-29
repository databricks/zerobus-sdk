"""Pre-encoded bytes ingestion over gRPC, all on all_types_record: the orchestrator encodes each
record to proto wire bytes, and the SDK ingests the bytes through its byte-based proto ingest. This
is the only proto path the harness wires for .NET, C++ and pure-Go; rust, python, typescript and
java also take pre-encoded bytes. Each scenario checks the SDK forwards the exact bytes unchanged
(byte-golden), plus the record count, the ack watermark and clean completion.

The gate is proto/gRPC, because pre-encoded bytes are proto wire bytes. Every harnessed SDK takes
pre-encoded proto bytes, so all seven run. Each scenario ingests one record at a time; the
batch_record_bytes suite covers the batch (ingest_many) path.
"""

from zerobus_test_runner import gate, scenario
from zerobus_test_runner.data.schemas import load_schema
from zerobus_test_runner.proto_encode import ProtoEncoder

PROTO = gate(formats=["proto"], transports=["grpc"])


def _encoder() -> ProtoEncoder:
    return ProtoEncoder(load_schema("all_types_record").file_descriptor_proto_bytes)


def _bytes(s, recs):
    """Ingest pre-encoded records, then check the counts and the exact bytes."""
    enc = _encoder()
    st = s.sdk.create_stream(schema="all_types_record")
    refs = [s.sdk.ingest(st, r) for r in recs]
    # Check the count and watermark after flush, which must return only once everything queued is
    # acked. Checking after close would hide a flush that returned early, since close drains too.
    s.sdk.flush(st)
    s.expect(s.mock.captured_record_count(st), equals=len(recs))
    s.expect(s.mock.ack_offset(st), equals=refs[-1].offset)
    s.sdk.close(st)
    s.expect(s.mock.on_completed_count(st), equals=1)
    s.expect(s.mock.cancel_count(st), equals=0)
    for ref, rec in zip(refs, recs):
        s.expect(s.mock.captured_record_bytes(st, ref.offset), equals=enc.encode(rec))


# An all-default record is zero bytes on the wire. The preencoded flag -- not a non-empty check --
# tells the harness to forward the empty bytes, not encode an empty record_json.
@scenario(applies=PROTO, input_mode="bytes")
def empty_record_bytes(s):
    _bytes(s, [{}])


# Scalar fields, pre-encoded and forwarded as is; the embedded NUL must survive the byte path.
@scenario(applies=PROTO, input_mode="bytes")
def scalar_values_bytes(s):
    _bytes(
        s,
        [
            {"long_col": 2**63 - 1},
            {"int_col": -(2**31)},
            {"string_col": "a\x00b"},
            {"bool_col": True},
            {"double_col": 0.1},
        ],
    )


# Many types, with a nested array, map, struct and variant: arbitrary pre-encoded proto crosses the
# SDK unchanged.
@scenario(applies=PROTO, input_mode="bytes")
def all_fields_bytes(s):
    _bytes(
        s,
        [
            {
                "long_col": 7,
                "string_col": "hello",
                "bool_col": True,
                "double_col": -2.25,
                "array_col": [1, -1, 2**63 - 1],
                "map_col": {"k": 9},
                "struct_col": {"a": 1, "b": "x"},
                "variant_col": '{"a":1}',
            }
        ],
    )
