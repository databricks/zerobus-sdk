"""Happy-path ingestion on simple_record across every transport and data format: ingest, flush, close,
then assert the record count, the ack watermark (the last offset) and clean completion. This is the
baseline every (sdk, transport, format) cell passes; the encoding suites build on it.

simple_record is int64 + string only, so the same record is expressible in proto, json, avro and arrow.
The gate is left open, so each scenario runs on every valid transport x format combo (gRPC proto, json
and avro, and Arrow Flight arrow) for every SDK that wires it. These ingest record objects, so gRPC
proto is N-A on the bytes-only SDKs (.NET, C++, pure-Go), whose proto ingest takes only pre-encoded
bytes; the bytes-ingestion suite covers their proto path.
"""

from zerobus_test_runner import gate, scenario

# No restriction: run on every valid transport x format combo.
ANY = gate()

_RECORDS = [{"id": i, "message": f"m-{i}"} for i in range(8)]


def _expect_acked(s, st, last, n: int) -> None:
    s.expect(s.mock.captured_record_count(st), equals=n)
    s.expect(s.mock.ack_offset(st), equals=last.offset)
    s.expect(s.mock.on_completed_count(st), equals=1)
    s.expect(s.mock.cancel_count(st), equals=0)


# One record acked at its offset, the stream closed cleanly.
@scenario(applies=ANY)
def single_record(s):
    st = s.sdk.create_stream(schema="simple_record")
    r = s.sdk.ingest(st, {"id": 1, "message": "hello"})
    s.sdk.flush(st)
    s.sdk.close(st)
    _expect_acked(s, st, r, 1)


# Loop-then-flush: ingest several records, flush once, and the ack watermark reaches the last offset.
@scenario(applies=ANY)
def many_records(s):
    st = s.sdk.create_stream(schema="simple_record")
    refs = [s.sdk.ingest(st, r) for r in _RECORDS]
    s.sdk.flush(st)
    s.sdk.close(st)
    _expect_acked(s, st, refs[-1], len(_RECORDS))
