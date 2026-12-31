"""Batch ingestion of record objects on simple_record over every transport and format: ingest_many,
flush, close. The SDK's batch ingest assigns the whole batch one offset, so each scenario queues two
batches and checks the record count and that the offset advances one per batch (the second batch acks
at offset 1), not one per record, then a clean close.

simple_record is one int64 and one string, so proto, json, avro and arrow all express it. The gate is
open, so each scenario runs on every valid transport-format pair the harness wires. These ingest
record objects, so on a bytes-only SDK (.NET, C++, pure-Go) the gRPC proto cell answers unwired -- a
proven-absence PASS. A batch commits at one offset and its records are not keyed per offset, so there
is no per-record byte check here; single_record_object / single_record_bytes cover record content.
"""

from zerobus_test_runner import gate, scenario

# Open gate: every valid transport-format pair.
ANY = gate()

_RECORDS = [{"id": i, "message": f"m-{i}"} for i in range(8)]


def _batch(s, recs):
    # Two ingest_many calls on one stream, one flush. Each batch takes one offset, so the second
    # lands at offset 1 -- proving the batch offset advances per batch, not just that it starts at 0.
    # flush returns only once acked; close drains too, so a check after close would hide an early flush.
    st = s.sdk.create_stream(schema="simple_record")
    s.sdk.ingest_many(st, recs)
    ref = s.sdk.ingest_many(st, recs)  # a second batch on the same stream
    s.sdk.flush(st)
    s.expect(s.mock.captured_record_count(st), equals=2 * len(recs))
    s.expect(s.mock.ack_offset(st), equals=ref.offset)
    s.expect(s.mock.ack_offset(st), equals=1)
    s.sdk.close(st)
    s.expect(s.mock.on_completed_count(st), equals=1)
    s.expect(s.mock.cancel_count(st), equals=0)


# A one-record batch: the batch API with a single record still acks at the batch offset.
@scenario(applies=ANY)
def one_record_batch(s):
    _batch(s, [{"id": 1, "message": "hello"}])


# A many-record batch in one ingest_many call.
@scenario(applies=ANY)
def many_record_batch(s):
    _batch(s, _RECORDS)
