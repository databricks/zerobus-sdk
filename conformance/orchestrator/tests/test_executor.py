import asyncio
import types

import grpc
import pytest

from tests.fakes import FakeHarness, FakeMock
from zerobus_test_runner.capability import Classification, State
from zerobus_test_runner.clients import MockAdminClient
from zerobus_test_runner.executor import Executor
from zerobus_test_runner.runner import Plan, RunResult, _run_one, _score_shutdown_crash, expand, guard_rail_error
from zerobus_test_runner.scenario import Scenario, _MockRecorder, formats

PROTO_HEX = "0801120568656c6c6f"  # independent reference encoding of {"id":1,"message":"hello"}
PLAN = Plan("rust", "grpc", "proto", Classification(None))


def _run(body, harness, mock, fmt="proto", transport="grpc", sdk="rust", input_mode="object"):
    sc = Scenario("t", body, None, input_mode)
    ex = Executor(
        harness=harness,
        mock=mock,
        sdk=sdk,
        transport=transport,
        fmt=fmt,
        server_endpoint="127.0.0.1:1",
        input_mode=input_mode,
    )
    return asyncio.run(ex.run(sc.steps))


def _happy(s):
    st = s.sdk.create_stream(schema="simple_record")
    for i in range(5):
        s.sdk.ingest(st, {"id": i, "message": f"m{i}"})
    s.sdk.flush(st)
    s.sdk.close(st)
    s.expect(s.mock.ack_offset(st), equals=4)
    s.expect(s.mock.captured_record_count(st), equals=5)
    s.expect(s.mock.on_completed_count(st), equals=1)
    s.expect(s.mock.cancel_count(st), equals=0)


def test_happy_path_is_queue_only_then_one_flush():
    h = FakeHarness()
    m = FakeMock(ack_offset=4, captured_record_count=5, on_completed_count=1, cancel_count=0)
    checks = _run(_happy, h, m)
    names = [c[0] for c in h.calls]
    assert names == ["create_stream"] + ["ingest_record"] * 5 + ["flush", "close_stream"]
    assert "await_write_completed" not in names  # the performance rule: never wait per record
    assert all(c.passed for c in checks)


def test_expect_evaluates_to_fail_with_expected_and_actual():
    m = FakeMock(ack_offset=3, captured_record_count=5, on_completed_count=1, cancel_count=0)  # off by one
    failed = [c for c in _run(_happy, FakeHarness(), m) if not c.passed]
    assert len(failed) == 1 and failed[0].expected == 4 and failed[0].actual == 3


def test_batch_ingest_returns_one_offset_and_queries_mock_globally():
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest_many(st, [{"id": i, "message": f"m{i}"} for i in range(3)])
        s.sdk.flush(st)
        s.expect(s.mock.ack_offset(st), equals=r.offset)  # the batch's single offset
        s.expect(s.mock.captured_record_count(st), equals=3)

    h = FakeHarness()
    m = FakeMock(ack_offset=0, captured_record_count=3)  # batch gets one offset
    checks = _run(body, h, m)
    # One IngestRecords RPC carries the whole batch; cleanup closes the unclosed stream.
    assert [c[0] for c in h.calls] == ["create_stream", "ingest_records", "flush", "close_stream"]
    assert h.calls[1] == ("ingest_records", "stream-A", [{"id": i, "message": f"m{i}"} for i in range(3)])
    assert all(c.passed for c in checks)
    # Q2/B: the per-stream DSL ref collapses to the global mock query ("").
    assert ("ack_offset", {"stream_id": ""}) in m.calls


def test_offset_refs_resolve_to_harness_returned_offsets():
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest(st, {"id": 1, "message": "hello"})
        s.expect(s.mock.captured_record_bytes(st, r.offset), equals=bytes.fromhex(PROTO_HEX))

    m = FakeMock(captured_record_bytes=lambda stream_id, offset: bytes.fromhex(PROTO_HEX) if offset == 0 else b"")
    checks = _run(body, FakeHarness(), m)
    assert len(checks) == 1 and checks[0].passed
    assert ("captured_record_bytes", {"stream_id": "", "offset": 0}) in m.calls


def test_bytes_input_sends_preencoded_bytes_not_json():
    # A bytes-input scenario: the orchestrator encodes each record and the harness forwards the
    # bytes to the SDK's byte ingest (.NET's only proto path). The fake records the raw bytes,
    # which must equal the reference encoding.
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "hello"})
        s.sdk.ingest_many(st, [{"id": 2, "message": "a"}, {"id": 3, "message": "b"}])

    h = FakeHarness()
    _run(body, h, FakeMock(), sdk="dotnet", input_mode="bytes")
    assert [c[0] for c in h.calls] == ["create_stream", "ingest_record", "ingest_records", "close_stream"]
    assert h.calls[0][1]["preencoded"] is True  # the bytes mode opens a pre-encoded stream
    assert h.calls[1] == ("ingest_record", "stream-A", bytes.fromhex(PROTO_HEX))
    # Batch carries one pre-encoded byte string per record.
    assert h.calls[2][2] == [b"\x08\x02\x12\x01a", b"\x08\x03\x12\x01b"]


def test_non_preencoded_proto_still_sends_json():
    # A proto SDK that is not PREENCODED (e.g. rust) keeps the JSON path; the fake decodes it.
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "hello"})

    h = FakeHarness()
    _run(body, h, FakeMock(), sdk="rust")
    assert h.calls[0][1]["preencoded"] is False  # object mode, not pre-encoded
    assert h.calls[1] == ("ingest_record", "stream-A", {"id": 1, "message": "hello"})


def _json_body(expected):
    def body(s):
        st = s.sdk.create_stream(schema="simple_record", json_as_object=True)
        r = s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect(s.mock.captured_record_json(st, r.offset), equals=expected)

    return body


def test_captured_record_json_compares_by_json_type():
    # The SDK encoded the field as the number 1, but the scenario asserts the bool true: a JSON
    # type swap must FAIL, even though Python treats True == 1.
    m = FakeMock(captured_record_bytes=lambda stream_id, offset: b'{"flag": 1}')
    checks = _run(_json_body({"flag": True}), FakeHarness(), m, fmt="json")
    assert checks[-1].passed is False
    # Same value and type passes.
    m2 = FakeMock(captured_record_bytes=lambda stream_id, offset: b'{"flag": true}')
    assert _run(_json_body({"flag": True}), FakeHarness(), m2, fmt="json")[-1].passed is True


def test_captured_record_json_distinguishes_int_from_float():
    m = FakeMock(captured_record_bytes=lambda stream_id, offset: b'{"n": 1.0}')
    assert _run(_json_body({"n": 1}), FakeHarness(), m, fmt="json")[-1].passed is False


def test_captured_record_json_float_bound_matches_int():
    # JSON has one number type: JSON.stringify writes 0.0 as 0, so a captured int 0 matches an
    # expected float 0.0. The reverse (expected int, captured float) still fails above.
    m = FakeMock(captured_record_bytes=lambda stream_id, offset: b'{"n": 0}')
    assert _run(_json_body({"n": 0.0}), FakeHarness(), m, fmt="json")[-1].passed is True


def _object_json_body(s):
    st = s.sdk.create_stream(schema="simple_record", json_as_object=True)
    s.sdk.ingest(st, {"id": 1, "message": "x"})
    s.sdk.flush(st)
    s.expect(s.mock.captured_record_count(st), equals=1)


def test_unwired_as_expected_is_a_proven_absence_pass():
    # A string-only SDK answers Unwired to a json_as_object stream. The capability table expects
    # that, so the cell passes on one "does not wire" check and the body never runs.
    h = FakeHarness(unwired_create="json object path not implemented")
    checks = _run(_object_json_body, h, FakeMock(), fmt="json", sdk="cpp")
    assert [c[0] for c in h.calls] == ["create_stream"]  # body skipped, nothing to close
    assert len(checks) == 1 and checks[0].passed
    assert "does not wire json_object" in checks[0].description


def test_capability_appeared_fails_to_force_a_table_update():
    # The table says cpp has no json-object path, but the harness opened the stream: FAIL, so the
    # author updates the capability table and wires the body.
    h = FakeHarness()  # no unwired, create succeeds
    checks = _run(_object_json_body, h, FakeMock(captured_record_count=1), fmt="json", sdk="cpp")
    assert checks[0].passed is False and "now wires json_object" in checks[0].description
    assert "create_stream" in [c[0] for c in h.calls] and "close_stream" in [c[0] for c in h.calls]


def test_unwired_where_path_is_expected_fails():
    # rust wires json_object, so an Unwired answer there is a regression (or an over-claiming table).
    h = FakeHarness(unwired_create="oops")
    checks = _run(_object_json_body, h, FakeMock(), fmt="json", sdk="rust")
    assert checks[0].passed is False and "should wire json_object" in checks[0].description


def test_object_proto_on_bytes_only_sdk_is_a_proven_absence():
    # The empty-records case this PR fixes: an object-proto create on a bytes-only SDK (cpp). The
    # harness answers Unwired, the body never runs, and the cell passes with a named DETAIL.
    h = FakeHarness(unwired_create="no object proto path")
    plan = Plan("cpp", "grpc", "proto", Classification(None))
    res = asyncio.run(_run_one(Scenario("t", _happy, None), plan, h, FakeMock(), "127.0.0.1:1"))
    assert [c[0] for c in h.calls] == ["create_stream"]
    assert res.state is State.PASS and res.detail == "cpp does not wire proto_object (expected)"


def test_unwired_with_no_mode_to_probe_fails():
    # Bytes input has no object path to probe, so an Unwired answer is unexpected: the harness
    # should open the stream.
    checks = _run(_happy, FakeHarness(unwired_create="x"), FakeMock(), sdk="rust", input_mode="bytes")
    assert checks[0].passed is False and "open the stream" in checks[0].description


def test_invalid_json_fails_the_check_not_errors():
    # Invalid JSON from the SDK's encoder is a scenario FAIL (shown with the raw text), not an
    # infra ERROR: the check runs and fails rather than raising out of the executor.
    m = FakeMock(captured_record_bytes=lambda stream_id, offset: b"{not json")
    checks = _run(_json_body({"id": 1, "message": "x"}), FakeHarness(), m, fmt="json")
    assert checks[-1].passed is False
    assert "not json" in repr(checks[-1].actual)


def test_sdk_error_through_await_is_one_fail_not_two():
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.await_write(r)
        s.expect(s.mock.ack_offset(st), equals=r.offset)

    h = FakeHarness(sdk_fault_on="await_write_completed", retryable=True, message="deadline exceeded")
    checks = _run(body, h, FakeMock(ack_offset=0))
    sdk_errors = [c for c in checks if not c.passed and c.actual == "deadline exceeded"]
    assert len(sdk_errors) == 1  # the SDK error surfaces exactly once


def test_infra_error_from_harness_becomes_error_state():
    res = asyncio.run(
        _run_one(Scenario("t", _happy, None), PLAN, FakeHarness(fail_on="ingest_record"), FakeMock(), "127.0.0.1:1")
    )
    assert res.state is State.ERROR and "UNAVAILABLE" in res.detail


def _terminal_body(s):
    s.mock.inject_stream_error(retryable=False)
    st = s.sdk.create_stream(schema="simple_record")
    s.sdk.ingest(st, {"id": 1, "message": "x"})
    s.sdk.flush(st)
    s.expect_terminal_failure(st)


@pytest.mark.parametrize(
    "harness, passes",
    [
        (FakeHarness(sdk_fault_on="flush", retryable=False), True),  # terminal SDK error -> pass
        (FakeHarness(sdk_fault_on="flush", retryable=True), False),  # retryable is not terminal
        (FakeHarness(), False),  # no error at all
    ],
)
def test_expect_terminal_failure_only_on_nonretryable_sdk_error(harness, passes):
    checks = _run(_terminal_body, harness, FakeMock())
    assert len(checks) == 1 and checks[0].passed is passes


def _classify_body(expected_retryable):
    # The error-classification shape: a create-time fault whose class expect_sdk_error pins.
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.expect_sdk_error(st, retryable=expected_retryable)

    return body


@pytest.mark.parametrize(
    "harness, expected, passes",
    [
        (FakeHarness(sdk_fault_on="create_stream", retryable=True), True, True),  # matching class -> pass
        (FakeHarness(sdk_fault_on="create_stream", retryable=False), True, False),  # wrong class -> fail
        (FakeHarness(sdk_fault_on="create_stream", retryable=False), False, True),  # matching class -> pass
        (FakeHarness(sdk_fault_on="create_stream", retryable=True), False, False),  # wrong class -> fail
        (FakeHarness(), True, False),  # no error surfaced -> fail
    ],
)
def test_expect_sdk_error_pins_the_retryable_class_on_a_create_fault(harness, expected, passes):
    checks = _run(_classify_body(expected), harness, FakeMock())
    assert len(checks) == 1 and checks[0].passed is passes


def test_create_fault_without_expect_sdk_error_fails_the_created_check():
    # A create fault not awaited by expect_sdk_error is an unexpected failure: the "created" check fails.
    def body(s):
        s.sdk.create_stream(schema="simple_record")

    checks = _run(body, FakeHarness(sdk_fault_on="create_stream", retryable=False), FakeMock())
    created = [c for c in checks if "created" in c.description]
    assert created and not created[0].passed


def test_harness_crash_does_not_count_as_terminal_failure():
    # A harness crash is an infra fault (ERROR), never a satisfied expect_terminal_failure.
    res = asyncio.run(
        _run_one(Scenario("t", _terminal_body, None), PLAN, FakeHarness(fail_on="flush"), FakeMock(), "127.0.0.1:1")
    )
    assert res.state is State.ERROR


class _ExitingProc:
    """Stand-in harness process: reveals its exit code on _wait(). Alive when the cell starts
    unless start_returncode is set -- then it is already dead (exited in an earlier cell)."""

    def __init__(self, exit_code, start_returncode=None):
        self._exit_code = exit_code
        self.proc = types.SimpleNamespace(returncode=start_returncode)

    async def _wait(self, timeout):
        self.proc.returncode = self._exit_code  # the OS exit lands during the bounded wait
        return self._exit_code is not None


@pytest.mark.parametrize("exit_code, state", [(-11, State.FAIL), (None, State.ERROR)])
def test_run_one_scores_a_harness_exit_during_a_cell_as_fail(exit_code, state):
    # A harness that exits during the cell is the SDK crashing -> FAIL; a live harness -> ERROR.
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)

    res = asyncio.run(
        _run_one(
            Scenario("t", body, None),
            PLAN,
            FakeHarness(fail_on="ingest_record"),
            FakeMock(),
            "127.0.0.1:1",
            _ExitingProc(exit_code),
        )
    )
    assert res.state is state


def test_run_one_does_not_blame_this_cell_for_a_harness_already_dead_at_start():
    # The harness proc is shared and not restarted. One already dead when the cell starts crashed in
    # an earlier cell, so this cell's RPC fault is infra (ERROR), not this cell's SDK crash (FAIL).
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)

    res = asyncio.run(
        _run_one(
            Scenario("t", body, None),
            PLAN,
            FakeHarness(fail_on="ingest_record"),
            FakeMock(),
            "127.0.0.1:1",
            _ExitingProc(-11, start_returncode=-11),
        )
    )
    assert res.state is State.ERROR


@pytest.mark.parametrize("exit_code, state", [(-11, State.FAIL), (None, State.PASS)])
def test_run_one_scores_a_harness_that_exits_after_the_last_rpc_as_fail(exit_code, state):
    # ex.run returns cleanly (no RPC error), but the harness proc then exits: a crash just after
    # the cell's last reply -> FAIL, even though the checks passed. A still-live proc -> PASS.
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)

    res = asyncio.run(
        _run_one(Scenario("t", body, None), PLAN, FakeHarness(), FakeMock(), "127.0.0.1:1", _ExitingProc(exit_code))
    )
    assert res.state is state


@pytest.mark.parametrize(
    "alive, rc, signaled, flips",
    [
        (True, -11, False, True),  # exited on its own, non-zero -> crash at shutdown
        (True, 134, False, True),  # an abort (SIGABRT) counts too
        (True, 0, False, False),  # clean shutdown
        (True, -11, True, False),  # we had to signal it (a timeout), not a crash
        (False, -11, False, False),  # already dead going into teardown
        (True, None, False, False),  # still running
    ],
)
def test_score_shutdown_crash_fails_passing_cells_only_on_an_unsignalled_nonzero_exit(alive, rc, signaled, flips):
    results = [RunResult(PLAN, State.PASS, "ok"), RunResult(PLAN, State.ERROR, "infra")]
    scored = _score_shutdown_crash(results, alive, rc, signaled)
    assert scored[0].state is (State.FAIL if flips else State.PASS)
    assert scored[1].state is State.ERROR  # a non-PASS cell is left alone


def _ingest_after_close_body(s):
    st = s.sdk.create_stream(schema="simple_record")
    s.sdk.ingest(st, {"id": 1, "message": "x"})
    s.sdk.flush(st)
    s.sdk.close(st)
    s.sdk.ingest(st, {"id": 2, "message": "y"})
    s.expect_sdk_error(st, retryable=False, after_close=True)


def test_after_close_expectation_rejects_a_faulting_close():
    # A close() that itself errors must not satisfy an after_close expectation: the post-close
    # ingest never runs, so no fault arrives after the close and the check fails.
    checks = _run(_ingest_after_close_body, FakeHarness(sdk_fault_on="close_stream", retryable=False), FakeMock())
    err = [c for c in checks if "SDK error" in c.description]
    assert err and not err[0].passed


def _clean_close_then_faulting_flush_body(s):
    st = s.sdk.create_stream(schema="simple_record")
    s.sdk.close(st)
    s.sdk.flush(st)
    s.expect_sdk_error(st, retryable=False, after_close=True)


def test_after_close_expectation_accepts_a_fault_from_a_post_close_call():
    # A clean close followed by a faulting flush fills _after_close, so the after_close expectation
    # is satisfied -- the mirror of the faulting-close case above.
    checks = _run(_clean_close_then_faulting_flush_body, FakeHarness(sdk_fault_on="flush", retryable=False), FakeMock())
    err = [c for c in checks if "SDK error" in c.description]
    assert err and err[0].passed


def test_actions_after_a_failure_are_skipped():
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.sdk.close(st)
        s.expect_terminal_failure(st)

    h = FakeHarness(sdk_fault_on="ingest_record", retryable=False)
    checks = _run(body, h, FakeMock())
    names = [c[0] for c in h.calls]
    assert "flush" not in names  # the flush step is skipped once the stream is dead
    assert names.count("close_stream") == 1  # the close step is skipped; cleanup closes the dead stream once
    assert len(checks) == 1 and checks[0].passed  # the terminal failure was observed


def test_open_stream_is_closed_at_end_of_run():
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)  # no explicit close
        s.expect(s.mock.ack_offset(st), equals=0)

    h = FakeHarness()
    _run(body, h, FakeMock(ack_offset=0))
    assert ("close_stream", "stream-A") in h.calls  # cleanup closed the leaked stream


def test_every_mock_query_is_a_client_method():
    queries = {n for n in dir(_MockRecorder) if not n.startswith("_") and n != "inject_stream_error"}
    assert queries <= set(dir(MockAdminClient))


def test_expansion_pins_and_enumerates_only_valid_tuples():
    sc = Scenario("t", _happy, None)
    unrestricted = expand(sc, "rust")
    assert [(p.transport, p.fmt) for p in unrestricted] == [
        ("grpc", "proto"),
        ("grpc", "json"),
        ("grpc", "avro"),
        ("arrow_flight", "arrow"),
    ]
    states = {(p.transport, p.fmt): p.classification for p in unrestricted}
    assert states[("grpc", "proto")].runs
    assert states[("arrow_flight", "arrow")].runs  # arrow is wired for rust

    pinned_invalid = expand(sc, "rust", "arrow_flight", "avro")
    assert pinned_invalid[0].classification.state is State.INVALID


def test_guard_rail_fires_for_dead_matrix_without_error():
    # rust has wired tuples; if none produced PASS/FAIL (and none ERRORed), the gate is dead.
    sc = Scenario("t", _happy, None)
    dead = [RunResult(Plan("rust", "grpc", "proto", Classification(State.NA, "x")), State.NA, "x")]
    assert guard_rail_error(sc, "rust", dead, unrestricted=True)
    assert guard_rail_error(sc, "rust", dead, unrestricted=False) is None  # restricted: no guard


def test_guard_rail_silent_on_error_matrix():
    # An all-ERROR matrix is an infra fault, already explained by its own row; not a dead gate.
    sc = Scenario("t", _happy, None)
    errored = [RunResult(Plan("rust", "grpc", "proto", Classification(None)), State.ERROR, "boom")]
    assert guard_rail_error(sc, "rust", errored, unrestricted=True) is None


def test_guard_rail_silent_for_sdk_with_no_wired_tuples():
    # An SDK with no wired tuples (go is not in the capability table) gives an all-NOT_WIRED/absent
    # matrix, which is not a dead gate (Teodor's false positive).
    sc = Scenario("t", _happy, None)
    unwired = [RunResult(Plan("go", "grpc", "proto", Classification(State.NOT_WIRED, "x")), State.NOT_WIRED, "x")]
    assert guard_rail_error(sc, "go", unwired, unrestricted=True) is None
    ran = [RunResult(Plan("rust", "grpc", "proto", Classification(None)), State.PASS)]
    assert guard_rail_error(sc, "rust", ran, unrestricted=True) is None


def test_create_fault_does_not_satisfy_terminal_failure():
    # A non-retryable error from create_stream must not count as the injected terminal failure.
    checks = _run(_terminal_body, FakeHarness(sdk_fault_on="create_stream", retryable=False), FakeMock())
    labels = [c.description for c in checks]
    assert any("created" in lbl and not c.passed for lbl, c in zip(labels, checks))  # create FAIL recorded
    terminal = [c for c in checks if "fails terminally" in c.description]
    assert terminal and not terminal[0].passed  # terminal expectation not satisfied by a create error


def test_expect_on_faulted_stream_is_fail_not_error():
    # ingest fails; the later expect on r.offset cannot resolve -> FAIL with the SDK message, not ERROR.
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.expect(s.mock.ack_offset(st), equals=r.offset)

    h = FakeHarness(sdk_fault_on="ingest_record", retryable=False, message="ingest rejected")
    res = asyncio.run(_run_one(Scenario("t", body, None), PLAN, h, FakeMock(ack_offset=0), "127.0.0.1:1"))
    assert res.state is State.FAIL  # not ERROR
    assert any("stream faulted" in c.description and c.actual == "ingest rejected" for c in res.checks)


def test_error_keeps_partial_checks():
    # A FAIL check is recorded, then a mock RPC fails -> ERROR, but the FAIL check is retained.
    from zerobus_test_runner.errors import MockError

    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect(s.mock.captured_record_count(st), equals=1)  # FAIL (mock returns 0)
        s.expect(s.mock.ack_offset(st), equals=0)  # this query raises MockError

    class BoomOnAck(FakeMock):
        async def ack_offset(self, **kw):
            raise MockError("mock.GetAckOffset failed: UNAVAILABLE")

    m = BoomOnAck(captured_record_count=0)
    res = asyncio.run(_run_one(Scenario("t", body, None), PLAN, FakeHarness(), m, "127.0.0.1:1"))
    assert res.state is State.ERROR
    assert any(not c.passed and "captured_record_count" in c.description for c in res.checks)


def _rejected_body(s):
    st = s.sdk.create_stream(schema="simple_record")
    s.sdk.ingest(st, {"id": 1, "message": "\ud800"})
    s.sdk.flush(st)
    s.sdk.close(st)
    s.expect_ingest_rejected(st)
    s.expect(s.mock.captured_record_count(st), equals=0)


def test_ingest_rejected_via_harness_invalid_argument_passes_and_keeps_stream_alive():
    # The harness refuses to convert the value (INVALID_ARGUMENT). With expect_ingest_rejected
    # that is the asserted outcome, not ERROR: the record never queues, the stream stays usable,
    # so flush and close still run.
    h = FakeHarness(fail_on="ingest_record", fail_code=grpc.StatusCode.INVALID_ARGUMENT)
    checks = _run(_rejected_body, h, FakeMock(captured_record_count=0))
    names = [c[0] for c in h.calls]
    assert "flush" in names and names.count("close_stream") == 1  # stream alive: flush/close ran
    assert all(c.passed for c in checks)
    assert any("ingest rejected" in c.description and c.passed for c in checks)


def test_ingest_rejected_via_inband_nonretryable_fault_passes():
    # Some SDKs reject the record in-band (a non-retryable SdkError) rather than at conversion.
    h = FakeHarness(sdk_fault_on="ingest_record", retryable=False, message="unpaired surrogate")
    checks = _run(_rejected_body, h, FakeMock(captured_record_count=0))
    assert all(c.passed for c in checks)
    rej = [c for c in checks if "ingest rejected" in c.description]
    assert rej and rej[0].passed and rej[0].actual == "unpaired surrogate"
    # The record is refused but the stream stays usable, so flush and close still run.
    assert "flush" in [c[0] for c in h.calls]


def test_ingest_accepted_fails_expect_ingest_rejected():
    # If the record is accepted (no rejection), the assertion fails, and the mock also captured it.
    checks = _run(_rejected_body, FakeHarness(), FakeMock(captured_record_count=1))
    assert any("ingest rejected" in c.description and not c.passed for c in checks)


def test_other_harness_status_still_errors_even_when_rejection_expected():
    # Only INVALID_ARGUMENT is a conversion rejection; any other status is a genuine infra ERROR.
    h = FakeHarness(fail_on="ingest_record", fail_code=grpc.StatusCode.UNAVAILABLE)
    res = asyncio.run(_run_one(Scenario("t", _rejected_body, None), PLAN, h, FakeMock(), "127.0.0.1:1"))
    assert res.state is State.ERROR and "UNAVAILABLE" in res.detail


def test_captured_record_bytes_missing_is_fail():
    # The mock returning None (no record captured) is a FAIL, not ERROR.
    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.expect(s.mock.captured_record_bytes(st, r.offset), equals=b"\x00")

    checks = _run(body, FakeHarness(), FakeMock(captured_record_bytes=None))
    assert len(checks) == 1 and not checks[0].passed and checks[0].actual is None
