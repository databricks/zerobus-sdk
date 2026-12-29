"""JSON object-path value-edge encoding over gRPC, on all_types_record.

The SDK turns a native object into JSON text. Each scenario parses the captured JSON and compares the
value, not the bytes, because JSON text is not canonical. It also checks the counts, the acks and a
clean close.

Per SDK:
- rust, python, typescript serialize the object themselves, so the body runs.
- .NET, C++, pure-Go and java have no SDK object-JSON path, so each cell answers unwired -- a
  proven-absence PASS, decided per cell (no sdks list). The simple-ingestion suite covers their JSON
  string path.
- TypeScript leaves out a scenario whose integer passes 2^53 (JSON_WIDE), because a JS double cannot
  hold it - a known limit.
"""

from zerobus_test_runner import gate, scenario
from zerobus_test_runner.capability import CAPABILITIES

# Open gate: every SDK runs.
JSON = gate(formats=["json"], transports=["grpc"])
# No TypeScript: a JS double cannot hold an integer larger than 2^53 (a known limit). Built from the
# capability table so the single exclusion stays current as SDKs are added.
JSON_WIDE = gate(
    formats=["json"],
    transports=["grpc"],
    sdks=[sdk for sdk in CAPABILITIES if sdk != "typescript"],
)

# Empty, precomposed é, euro, emoji, embedded NUL, decomposed é (e + combining acute), lone combining
# acute. The escapes stop an editor from re-normalizing the decomposed forms.
_MESSAGES = ["", "\u00e9", "\u20ac", "\U0001f600", "a\x00b", "e\u0301", "\u0301"]

_EMPTY = [{}]  # an all-default record is an empty JSON object
# LONG. A value inside a double round-trips on every SDK; a value past 2^53 only on rust and python.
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
    """Ingest the records as native objects. Check the count, the ack and a clean close, and that
    each captured record parses back to the record the SDK got."""
    st = s.sdk.create_stream(schema="all_types_record", json_as_object=True)
    refs = [s.sdk.ingest(st, r) for r in recs]
    # Check the count and watermark after flush (which must return only once acked); close drains
    # too, so checking after close would hide a flush that returned early.
    s.sdk.flush(st)
    s.expect(s.mock.captured_record_count(st), equals=len(recs))
    s.expect(s.mock.ack_offset(st), equals=refs[-1].offset)
    s.sdk.close(st)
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
