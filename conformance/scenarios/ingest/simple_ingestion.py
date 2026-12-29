"""Happy-path ingestion on simple_record over every transport and format: ingest, flush, close.
Flush must bring the record count and ack watermark (the last offset) up; close must complete
cleanly. This is the baseline every (sdk, transport, format) cell passes; the encoding suites build
on it.

simple_record is one int64 and one string, so proto, json, avro and arrow all express it. The gate
is open, so each scenario runs on every valid transport-format pair for every SDK that wires it.
These scenarios ingest record objects, so on a bytes-only SDK (.NET, C++, pure-Go) the gRPC proto
cell answers unwired -- a proven-absence PASS. The bytes-ingestion suite covers their proto path.
"""

from zerobus_test_runner import gate, scenario

# Open gate: every valid transport-format pair.
ANY = gate()

_RECORDS = [{"id": i, "message": f"m-{i}"} for i in range(8)]


def _ingest_flush_close(s, recs):
    # Check the count and watermark after flush, which must return only once everything queued is
    # acked. Checking after close would hide a flush that returned early, since close drains too.
    st = s.sdk.create_stream(schema="simple_record")
    refs = [s.sdk.ingest(st, r) for r in recs]
    s.sdk.flush(st)
    s.expect(s.mock.captured_record_count(st), equals=len(recs))
    s.expect(s.mock.ack_offset(st), equals=refs[-1].offset)
    s.sdk.close(st)
    s.expect(s.mock.on_completed_count(st), equals=1)
    s.expect(s.mock.cancel_count(st), equals=0)


# One record; flush acks it at its offset, then close completes cleanly.
@scenario(applies=ANY)
def single_record(s):
    _ingest_flush_close(s, [{"id": 1, "message": "hello"}])


# Loop then flush once; flush brings the watermark to the last offset.
@scenario(applies=ANY)
def many_records(s):
    _ingest_flush_close(s, _RECORDS)
