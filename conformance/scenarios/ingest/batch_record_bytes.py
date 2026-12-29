"""Batch ingestion of pre-encoded bytes over gRPC, all on all_types_record: the orchestrator encodes
each record to proto wire bytes and the SDK ingests the batch through its byte-based batch ingest.
Every harnessed SDK takes pre-encoded bytes, so all seven run.

The SDK's batch ingest assigns the whole batch one offset, so each scenario queues two batches and
checks the record count and that the offset advances one per batch (the second batch acks at offset
1), not one per record, then a clean close. Its records are not keyed per offset, so there is no
per-record byte check here; single_record_bytes covers the exact bytes.
"""

from zerobus_test_runner import gate, scenario

PROTO = gate(formats=["proto"], transports=["grpc"])


def _batch(s, recs):
    # Two ingest_many calls on one stream, one flush. Each batch takes one offset, so the second
    # lands at offset 1 -- proving the batch offset advances per batch, not just that it starts at 0.
    # flush returns only once acked; close drains too, so a check after close would hide an early flush.
    st = s.sdk.create_stream(schema="all_types_record")
    s.sdk.ingest_many(st, recs)
    ref = s.sdk.ingest_many(st, recs)  # a second batch on the same stream
    s.sdk.flush(st)
    s.expect(s.mock.captured_record_count(st), equals=2 * len(recs))
    s.expect(s.mock.ack_offset(st), equals=ref.offset)
    s.expect(s.mock.ack_offset(st), equals=1)
    s.sdk.close(st)
    s.expect(s.mock.on_completed_count(st), equals=1)
    s.expect(s.mock.cancel_count(st), equals=0)


# Scalar fields across one batch, including a NUL-bearing string: each is accepted and counted.
@scenario(applies=PROTO, input_mode="bytes")
def scalar_values_batch(s):
    _batch(
        s,
        [
            {"long_col": 2**63 - 1},
            {"int_col": -(2**31)},
            {"string_col": "a\x00b"},
            {"bool_col": True},
            {"double_col": 0.1},
        ],
    )


# An empty (zero-byte) record and a many-typed record with nested array/map/struct/variant in one
# batch: each is accepted and counted.
@scenario(applies=PROTO, input_mode="bytes")
def mixed_batch(s):
    _batch(
        s,
        [
            {},
            {
                "long_col": 7,
                "string_col": "hello",
                "bool_col": True,
                "double_col": -2.25,
                "array_col": [1, -1, 2**63 - 1],
                "map_col": {"k": 9},
                "struct_col": {"a": 1, "b": "x"},
                "variant_col": '{"a":1}',
            },
        ],
    )
