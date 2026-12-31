"""Error classification over gRPC: a surfaced SDK error carries the right retryable class.

The core owns the retryable/non-retryable map; a wrapper only surfaces it as one `retryable` flag.
The error must reach the caller, so the mock aborts the stream open (CreateStream), where the retry
budget is bounded and recovery stays on:

- a non-retryable open error: the SDK gives up at once and surfaces `retryable=false`;
- a retryable open error on every attempt: the SDK retries the open until its create budget runs out,
  then surfaces `retryable=true`.

Gated to gRPC/JSON, which every SDK wires; Arrow Flight fans out later.
"""

from zerobus_test_runner import gate, scenario

GRPC_JSON = gate(formats=["json"], transports=["grpc"])


@scenario(applies=GRPC_JSON)
def non_retryable_error_surfaces_non_retryable(s):
    s.mock.inject_stream_error(retryable=False, on_create=True)
    st = s.sdk.create_stream(schema="simple_record")
    s.expect_sdk_error(st, retryable=False)


@scenario(applies=GRPC_JSON)
def retryable_error_surfaces_retryable(s):
    s.mock.inject_stream_error(retryable=True, persistent=True, on_create=True)
    st = s.sdk.create_stream(schema="simple_record")
    s.expect_sdk_error(st, retryable=True)
