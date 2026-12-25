"""Pre-encoded bytes ingestion over gRPC, all on all_types_record: the orchestrator encodes each
record to proto wire bytes and the SDK ingests those bytes directly through its byte-based proto
ingest (for .NET the only proto path; rust, python, typescript, purego and cpp also accept
pre-encoded bytes). Each scenario asserts the SDK forwards the exact bytes unchanged (byte-golden),
plus the record count, the ack watermark and clean completion.

Gated to proto/gRPC, since pre-encoded bytes are proto wire bytes. Every harnessed SDK accepts
pre-encoded proto bytes, so all seven run. Batches are left out: the mock has no gRPC batch-frame
path yet.
"""

from zerobus_test_runner import gate, scenario
from zerobus_test_runner.data.schemas import load_schema
from zerobus_test_runner.proto_encode import ProtoEncoder

PROTO = gate(formats=["proto"], transports=["grpc"])


def _encoder() -> ProtoEncoder:
    return ProtoEncoder(load_schema("all_types_record").file_descriptor_proto_bytes)


def _bytes(s, recs):
    """Ingest pre-encoded records on all_types_record, then assert the counts and the exact bytes."""
    enc = _encoder()
    st = s.sdk.create_stream(schema="all_types_record")
    refs = [s.sdk.ingest(st, r) for r in recs]
    s.sdk.flush(st)
    s.sdk.close(st)
    s.expect(s.mock.captured_record_count(st), equals=len(recs))
    s.expect(s.mock.ack_offset(st), equals=refs[-1].offset)
    s.expect(s.mock.on_completed_count(st), equals=1)
    s.expect(s.mock.cancel_count(st), equals=0)
    for ref, rec in zip(refs, recs):
        s.expect(s.mock.captured_record_bytes(st, ref.offset), equals=enc.encode(rec))


# An all-default record is zero-length on the wire; the preencoded flag (not a non-empty check)
# tells the harness to forward these empty bytes rather than encode an empty record_json.
@scenario(applies=PROTO, input_mode="bytes")
def empty_record_bytes(s):
    _bytes(s, [{}])


# Scalar fields pre-encoded and forwarded verbatim; the embedded NUL must survive the byte path.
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


# A record spanning many types, including nested array/map/struct/variant, to show that arbitrary
# pre-encoded proto content crosses the SDK unchanged.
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
