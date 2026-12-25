"""Proto value-edge scenarios over gRPC, all on all_types_record: empty record, int32 and int64
boundaries, floating point, decimal, bool, binary, temporal, array, map, struct, variant, unicode
strings, null-vs-unset and a rejected lone surrogate.

Each scenario ingests record objects and asserts the record counts and the exact proto wire bytes.
The SDK encodes the object into proto, so this suite runs only where there is a real object->proto
path: rust, python, typescript and java. .NET, C++ and pure-Go ingest only pre-encoded bytes, so they
are N-A here -- the bytes-ingestion suite covers their proto path.
"""

from zerobus_test_runner import gate, scenario
from zerobus_test_runner.data.schemas import load_schema
from zerobus_test_runner.proto_encode import ProtoEncoder

PROTO = gate(formats=["proto"], transports=["grpc"])

_INT64_IDS = [0, -1, 2**53 - 1, 2**53 + 1, -(2**63), 2**63 - 1]
# Empty, precomposed é, euro, emoji, embedded NUL, decomposed é (e + combining acute), bare combining
# acute. Escapes keep an editor from re-normalizing the decomposed form.
_MESSAGES = ["", "\u00e9", "\u20ac", "\U0001f600", "a\x00b", "e\u0301", "\u0301"]


def _encoder() -> ProtoEncoder:
    return ProtoEncoder(load_schema("all_types_record").file_descriptor_proto_bytes)


def _typed(s, recs):
    """Ingest records on all_types_record, then assert counts and exact proto wire bytes per record."""
    enc = _encoder()
    st = s.sdk.create_stream(schema="all_types_record")
    refs = [s.sdk.ingest(st, r) for r in recs]
    s.sdk.flush(st)
    s.sdk.close(st)
    _expect_counts(s, st, refs[-1], len(recs))
    for ref, rec in zip(refs, recs):
        s.expect(s.mock.captured_record_bytes(st, ref.offset), equals=enc.encode(rec))


def _expect_counts(s, st, last, n: int) -> None:
    s.expect(s.mock.captured_record_count(st), equals=n)
    s.expect(s.mock.ack_offset(st), equals=last.offset)
    s.expect(s.mock.on_completed_count(st), equals=1)
    s.expect(s.mock.cancel_count(st), equals=0)


# An all-default record is empty on the wire.
@scenario(applies=PROTO)
def empty_record(s):
    _typed(s, [{}])


# LONG maps to proto int64.
@scenario(applies=PROTO)
def int64_boundaries(s):
    _typed(s, [{"long_col": i} for i in _INT64_IDS])


@scenario(applies=PROTO)
def string_values(s):
    _typed(s, [{"string_col": m} for m in _MESSAGES])


# A null field reads as unset, so {long_col:1, string_col:null} encodes like {long_col:1}.
@scenario(applies=PROTO)
def null_vs_unset(s):
    enc = _encoder()
    st = s.sdk.create_stream(schema="all_types_record")
    r_null = s.sdk.ingest(st, {"long_col": 1, "string_col": None})
    r_unset = s.sdk.ingest(st, {"long_col": 2})
    s.sdk.flush(st)
    s.sdk.close(st)
    _expect_counts(s, st, r_unset, 2)
    s.expect(
        s.mock.captured_record_bytes(st, r_null.offset),
        equals=enc.encode({"long_col": 1}),
    )
    s.expect(
        s.mock.captured_record_bytes(st, r_unset.offset),
        equals=enc.encode({"long_col": 2}),
    )


# A lone surrogate (unpaired UTF-16 half) can't be a proto3 string. This runs on the object-encoding
# SDKs like the rest of the suite; .NET, C++ and pure-Go ingest pre-encoded bytes, so it is N-A
# there. On rust and python the harness's protobuf-JSON parse refuses the surrogate before the SDK,
# so nothing reaches the wire. typescript and java pass it to the SDK, which mis-handles it today, so
# they FAIL here until fixed.
@scenario(applies=PROTO)
def lone_surrogate_rejected(s):
    st = s.sdk.create_stream(schema="all_types_record")
    s.sdk.ingest(st, {"string_col": "\ud800"})
    s.sdk.flush(st)
    s.sdk.close(st)
    s.expect_ingest_rejected(st)
    s.expect(s.mock.captured_record_count(st), equals=0)


# --- Per-type edges. Each covers the type's wire form; a 0 / empty value tests the proto3 default
# (omitted from the wire). ------------------------------------------------------------------------


# INTEGER, SHORT and TINYINT all map to proto int32.
@scenario(applies=PROTO)
def int32_boundaries(s):
    _typed(s, [{"int_col": v} for v in (0, -1, 2**31 - 1, -(2**31))])


# FLOAT and DOUBLE. 0.1 is not exact in float32, so a double narrowed to float32 would not match.
@scenario(applies=PROTO)
def floating_point_values(s):
    _typed(
        s,
        [
            {"float_col": 0.0},
            {"float_col": 1.5},
            {"double_col": -2.25},
            {"double_col": 1048576.5},
            {"double_col": 0.1},
        ],
    )


# DECIMAL travels as decimal text in a string.
@scenario(applies=PROTO)
def decimal_values(s):
    _typed(s, [{"decimal_col": v} for v in ("0", "123.45", "-0.001", "1E2")])


@scenario(applies=PROTO)
def boolean_values(s):
    _typed(s, [{"bool_col": True}, {"bool_col": False}])


# BINARY travels as base64 in the JSON input.
@scenario(applies=PROTO)
def binary_values(s):
    _typed(s, [{"binary_col": ""}, {"binary_col": "AAE="}, {"binary_col": "/w=="}])


# DATE is int32 days since epoch; TIMESTAMP and TIMESTAMP_NTZ are int64 epoch micros.
@scenario(applies=PROTO)
def temporal_values(s):
    _typed(
        s,
        [
            {"date_col": 0},
            {"date_col": 20000},
            {"timestamp_col": 1700000000000000},
            {"timestamp_ntz_col": 1700000000000000},
        ],
    )


# ARRAY<LONG> is packed repeated int64; order is preserved.
@scenario(applies=PROTO)
def array_values(s):
    _typed(
        s,
        [
            {"array_col": []},
            {"array_col": [1]},
            {"array_col": [-(2**63), 0, 2**63 - 1]},
        ],
    )


# MAP<STRING, LONG>. One entry only: proto map wire order is unspecified, so a multi-entry map is not
# byte-stable across encoders.
@scenario(applies=PROTO)
def map_values(s):
    _typed(s, [{"map_col": {}}, {"map_col": {"k": 9}}])


# STRUCT. A present-but-empty nested message still appears on the wire.
@scenario(applies=PROTO)
def struct_values(s):
    _typed(s, [{"struct_col": {}}, {"struct_col": {"a": 7, "b": "x"}}])


# VARIANT travels as a JSON-encoded string.
@scenario(applies=PROTO)
def variant_values(s):
    _typed(s, [{"variant_col": v} for v in ('"hello"', "[1,2,3]", '{"a":1}')])
