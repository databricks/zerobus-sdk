"""Close delivers every queued record and half-closes the stream, with no explicit flush.

close() must send every queued record and half-close the stream, not cancel it -- a cancel drops the
tail. Each scenario ingests, closes with no flush, and checks every record arrived and was acked by
the mock, the stream completed once, and it was not cancelled.

The mock acks eagerly and cannot hold an ack back, so these checks do not prove that close() waits for
the last ack before it returns.
"""

from zerobus_test_runner import gate, scenario

# Open gate: every valid transport-format pair.
ANY = gate()

_RECORDS = [{"id": i, "message": f"m-{i}"} for i in range(8)]


def _ingest_then_close(s, recs):
    # No flush: close itself delivers every queued record and half-closes.
    st = s.sdk.create_stream(schema="simple_record")
    refs = [s.sdk.ingest(st, r) for r in recs]
    s.sdk.close(st)
    s.expect(s.mock.captured_record_count(st), equals=len(recs))
    s.expect(s.mock.ack_offset(st), equals=refs[-1].offset)
    s.expect(s.mock.on_completed_count(st), equals=1)
    s.expect(s.mock.cancel_count(st), equals=0)


@scenario(applies=ANY)
def close_drains_one_record(s):
    _ingest_then_close(s, [{"id": 1, "message": "hello"}])


@scenario(applies=ANY)
def close_drains_many_records(s):
    _ingest_then_close(s, _RECORDS)
