"""JSON object-path value-edge encoding over gRPC, on all_types_record: empty record, int32 and
int64 boundaries, floating point, decimal, bool, binary, temporal, array, map, struct, variant,
unicode strings and null-vs-unset.

The SDK serializes a native object to JSON text (Rust JsonValue, a Python dict, a TypeScript
object). Each scenario asserts the SDK re-serialized every edge value faithfully: it parses the
JSON the mock captured and compares it to the record, by value (JSON text is not canonical -- field
order, spacing, number and escape form vary -- so bytes are not compared). Counts, acks and clean
completion are asserted too.

Only rust, python and typescript run here, because only they serialize the object themselves. .NET,
C++ and pure-Go take JSON as a string, so they encode nothing to test; Java's object path encodes
through a caller-supplied serializer, which is not the SDK. The JSON string path and the baseline
for those SDKs live in the simple-ingestion suite.

TypeScript holds JSON numbers as doubles, so integers past 2^53 cannot round-trip. Scenarios that
use such values run on rust and python only (JSON_WIDE).
"""

from zerobus_test_runner import gate, scenario

# rust, python and typescript serialize a native object to JSON themselves.
JSON = gate(
    formats=["json"], transports=["grpc"], sdks=["rust", "python", "typescript"]
)
# Integers past 2^53 lose precision as JS doubles, so TypeScript is left out.
JSON_WIDE = gate(formats=["json"], transports=["grpc"], sdks=["rust", "python"])

# Empty, precomposed é, euro, emoji, embedded NUL, decomposed é (e + combining acute), bare combining
# acute. Escapes keep an editor from re-normalizing the decomposed form.
_MESSAGES = ["", "\u00e9", "\u20ac", "\U0001f600", "a\x00b", "e\u0301", "\u0301"]

_EMPTY = [{}]  # an all-default record is an empty JSON object
# LONG. Values within a double round-trip on every SDK; those past 2^53 only on rust and python.
_INT64_SAFE = [{"long_col": i} for i in (0, -1, 2**53 - 1, 2**53, -(2**53))]
_INT64_WIDE = [{"long_col": i} for i in (2**53 + 1, -(2**53 + 1), -(2**63), 2**63 - 1)]
_STRINGS = [{"string_col": m} for m in _MESSAGES]
# INTEGER, SHORT and TINYINT are JSON numbers.
_INT32 = [{"int_col": v} for v in (0, -1, 2**31 - 1, -(2**31))]
# FLOAT and DOUBLE are JSON numbers.
_FLOATS = [
    {"float_col": 0.0},
    {"float_col": 1.5},
    {"double_col": -2.25},
    {"double_col": 0.1},
]
# DECIMAL is a JSON string of decimal text.
_DECIMALS = [{"decimal_col": v} for v in ("0", "123.45", "-0.001", "1E2")]
_BOOLS = [{"bool_col": True}, {"bool_col": False}]
# BINARY is a base64 JSON string.
_BINARY = [{"binary_col": ""}, {"binary_col": "AAE="}, {"binary_col": "/w=="}]
# DATE is a JSON number of days since epoch; TIMESTAMP and TIMESTAMP_NTZ are epoch-micros numbers.
_TEMPORAL = [
    {"date_col": 0},
    {"date_col": 20000},
    {"timestamp_col": 1700000000000000},
    {"timestamp_ntz_col": 1700000000000000},
]
# ARRAY<LONG> is a JSON array; longs past 2^53 go in the wide scenario.
_ARRAYS = [{"array_col": []}, {"array_col": [1]}, {"array_col": [-1, 0, 2**53]}]
_ARRAYS_WIDE = [{"array_col": [-(2**63), 2**63 - 1]}]
# MAP<STRING, LONG> is a JSON object.
_MAPS = [{"map_col": {}}, {"map_col": {"k": 9}}]
# STRUCT is a nested JSON object.
_STRUCTS = [{"struct_col": {}}, {"struct_col": {"a": 7, "b": "x"}}]
# VARIANT is a JSON string that holds JSON text.
_VARIANTS = [{"variant_col": v} for v in ('"hello"', "[1,2,3]", '{"a":1}')]


def _accept(s, recs):
    """Ingest the records as native objects, then assert counts, ack, completion and that each
    captured record parses back to the record the SDK was given."""
    st = s.sdk.create_stream(schema="all_types_record", json_as_object=True)
    refs = [s.sdk.ingest(st, r) for r in recs]
    s.sdk.flush(st)
    s.sdk.close(st)
    s.expect(s.mock.captured_record_count(st), equals=len(recs))
    s.expect(s.mock.ack_offset(st), equals=refs[-1].offset)
    s.expect(s.mock.on_completed_count(st), equals=1)
    s.expect(s.mock.cancel_count(st), equals=0)
    for ref, rec in zip(refs, recs):
        s.expect(s.mock.captured_record_json(st, ref.offset), equals=rec)


@scenario(applies=JSON)
def empty_record_json(s):
    _accept(s, _EMPTY)


@scenario(applies=JSON)
def int64_double_safe_json(s):
    _accept(s, _INT64_SAFE)


# int64 past 2^53: rust and python keep full precision; TypeScript cannot (doubles).
@scenario(applies=JSON_WIDE)
def int64_beyond_double_json(s):
    _accept(s, _INT64_WIDE)


@scenario(applies=JSON)
def string_values_json(s):
    _accept(s, _STRINGS)


# An explicit JSON null is serialized; an absent field is omitted.
@scenario(applies=JSON)
def null_vs_unset_json(s):
    _accept(s, [{"long_col": 1, "string_col": None}, {"long_col": 2}])


@scenario(applies=JSON)
def int32_boundaries_json(s):
    _accept(s, _INT32)


@scenario(applies=JSON)
def floating_point_values_json(s):
    _accept(s, _FLOATS)


@scenario(applies=JSON)
def decimal_values_json(s):
    _accept(s, _DECIMALS)


@scenario(applies=JSON)
def boolean_values_json(s):
    _accept(s, _BOOLS)


@scenario(applies=JSON)
def binary_values_json(s):
    _accept(s, _BINARY)


@scenario(applies=JSON)
def temporal_values_json(s):
    _accept(s, _TEMPORAL)


@scenario(applies=JSON)
def array_values_json(s):
    _accept(s, _ARRAYS)


# ARRAY<LONG> with elements past 2^53: rust and python only.
@scenario(applies=JSON_WIDE)
def array_beyond_double_json(s):
    _accept(s, _ARRAYS_WIDE)


@scenario(applies=JSON)
def map_values_json(s):
    _accept(s, _MAPS)


@scenario(applies=JSON)
def struct_values_json(s):
    _accept(s, _STRUCTS)


@scenario(applies=JSON)
def variant_values_json(s):
    _accept(s, _VARIANTS)
