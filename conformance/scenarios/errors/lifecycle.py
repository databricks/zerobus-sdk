"""Stream lifecycle misuse over gRPC: a use-after-close stays clean -- an SDK error or a silent
no-op -- never a crash.

A use-after-free crash (a freed native handle reused) is the worst outcome: the harness is a thin
pass-through, so its process crash is the SDK's, and the runner scores any mid-scenario crash as a
FAIL. These scenarios close the stream, misuse it, and assert the clean behaviour, never a crash.

Ingest-after-close is rejected on every SDK with a non-retryable closed-stream error, so that scenario
pins retryable=False -- a regression back to a retryable closed error (the bug #1365 fixed) fails here.
after_close requires the error to come from the post-close call, not from close() itself. Close-after-
close is a silent idempotent no-op on every SDK: the record count, the single completion and no cancel
all hold. Gated to gRPC/JSON, which every SDK wires.

Flush-after-close is an accepted divergence (neither path loses data): it errors on typescript/java/cpp
(they null the native handle on close) and is a silent no-op on rust/python/purego/dotnet (the core
flush has no closed-check and the record is already acked). Each behavior is pinned by its own `sdks=`
gate, so a regression that switches an SDK's group fails. The no-data-loss proof (an unacked record is
recoverable after close) needs an ack-hold + resume and lives in the durability suite.

Batch ingest after close is left out as follow-up scope; the mock already wires gRPC IngestRecordBatch.
"""

from zerobus_test_runner import gate, scenario
from zerobus_test_runner.capability import CAPABILITIES

GRPC_JSON = gate(formats=["json"], transports=["grpc"])
# The error group is explicit; the no-op group is every other SDK, derived from the capability table
# so a newly added SDK lands in one group (not neither, which would silently mark it not applicable).
_FLUSH_ERROR_SDKS = ["typescript", "java", "cpp"]
FLUSH_ERRORS = gate(formats=["json"], transports=["grpc"], sdks=_FLUSH_ERROR_SDKS)
FLUSH_NOOP = gate(
    formats=["json"],
    transports=["grpc"],
    sdks=[sdk for sdk in CAPABILITIES if sdk not in _FLUSH_ERROR_SDKS],
)


def _closed_stream(s):
    st = s.sdk.create_stream(schema="simple_record")
    s.sdk.ingest(st, {"id": 1, "message": "x"})
    s.sdk.flush(st)
    s.sdk.close(st)
    return st


@scenario(applies=GRPC_JSON, allow_use_after_close=True)
def ingest_after_close_rejected(s):
    st = _closed_stream(s)
    s.sdk.ingest(st, {"id": 2, "message": "y"})
    s.expect_sdk_error(st, retryable=False, after_close=True)


@scenario(applies=GRPC_JSON, allow_use_after_close=True)
def close_after_close_is_silent_noop(s):
    st = _closed_stream(s)
    s.sdk.close(st)
    s.expect(s.mock.captured_record_count(st), equals=1)
    s.expect(s.mock.on_completed_count(st), equals=1)
    s.expect(s.mock.cancel_count(st), equals=0)


@scenario(applies=FLUSH_ERRORS, allow_use_after_close=True)
def flush_after_close_errors(s):
    st = _closed_stream(s)
    s.sdk.flush(st)
    s.expect_sdk_error(st, retryable=False, after_close=True)


@scenario(applies=FLUSH_NOOP, allow_use_after_close=True)
def flush_after_close_is_silent_noop(s):
    st = _closed_stream(s)
    s.sdk.flush(st)
    s.expect(s.mock.captured_record_count(st), equals=1)
