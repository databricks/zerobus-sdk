import pytest

from zerobus_test_runner import formats, scenario
from zerobus_test_runner.scenario import (
    REGISTRY,
    Close,
    CreateStream,
    Expect,
    Flush,
    Gate,
    Ingest,
    RecordRef,
    Scenario,
    ScenarioError,
    StreamRef,
    gate,
    validate,
)


def _make(fn, applies=None):
    return Scenario(fn.__name__, fn, applies)


def test_recording_does_not_execute_and_keeps_order():
    calls = []

    def body(s):
        calls.append("body")  # would only be seen if the body ran
        st = s.sdk.create_stream(schema="simple_record")
        last = None
        for i in range(3):
            last = s.sdk.ingest(st, {"id": i, "message": f"m{i}"})
        s.sdk.flush(st)
        s.sdk.close(st)
        s.expect(s.mock.ack_offset(st), equals=last.offset)

    sc = _make(body)
    steps = sc.steps
    assert calls == ["body"]  # body ran exactly once, during recording
    assert [type(x) for x in steps] == [CreateStream, Ingest, Ingest, Ingest, Flush, Close, Expect]
    assert isinstance(steps[0].out, StreamRef)
    assert isinstance(steps[1].out, RecordRef)
    assert steps[-1].equals is steps[3].out.offset  # symbolic ref, resolved later
    assert validate(sc) == []


def test_formats_argument_checks():
    assert formats("proto").formats == frozenset({"proto"})
    with pytest.raises(ScenarioError):
        formats("protoo")
    with pytest.raises(ScenarioError):
        formats()


def test_scenario_decorator_rejects_bad_gate_and_registers_name():
    with pytest.raises(ScenarioError):
        scenario(applies="proto")  # not a Gate

    def unique_name_scenario_xyz(s):
        pass

    try:
        scenario()(unique_name_scenario_xyz)
        assert "unique_name_scenario_xyz" in REGISTRY
    finally:
        REGISTRY.pop("unique_name_scenario_xyz", None)


def test_refs_are_identity_based_and_owned_by_one_recording():
    def a(s):
        s.sdk.create_stream(schema="simple_record")

    def b(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})

    sb = _make(b)
    foreign = sb.steps[0].out

    # Using a stream from scenario b inside scenario a's recorder must be rejected at record time.
    def bad(s):
        s.sdk.flush(foreign)

    with pytest.raises(ScenarioError):
        _make(bad).steps


def test_validator_catches_use_before_define_and_closed_ingest():
    def use_before(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.close(st)
        s.sdk.ingest(st, {"id": 1, "message": "x"})  # ingest after close
        s.expect(s.mock.call_count(), equals=0)

    probs = validate(_make(use_before))
    assert any("ingest after close" in p for p in probs), probs

    def no_expect(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.flush(st)

    assert any("no s.expect" in p for p in validate(_make(no_expect)))


def test_validator_flags_dead_gate():
    def dead(s):  # arrow is valid only on arrow_flight, so (grpc, arrow) can never run
        st = s.sdk.create_stream(schema="simple_record")
        s.expect(s.mock.call_count(), equals=0)
        del st

    dead_gate = Gate(formats=frozenset({"arrow"}), transports=frozenset({"grpc"}))
    probs = validate(_make(dead, applies=dead_gate))
    assert any("dead or mistyped gate" in p for p in probs), probs


def test_offset_ref_to_ingested_record_is_valid():
    def ok_then_bad(s):
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect(s.mock.captured_record_bytes(st, r.offset), equals=b"\x00")

    # captured_record_bytes is gRPC-only, so the scenario must gate out arrow_flight.
    assert validate(_make(ok_then_bad, applies=gate(transports=["grpc"]))) == []


def test_duplicate_scenario_name_rejected():
    def first(s):
        pass

    def second(s):  # a different function defined on a different line
        pass

    first.__name__ = first.__qualname__ = "dup_name_zzz"
    second.__name__ = second.__qualname__ = "dup_name_zzz"
    scenario()(first)
    try:
        with pytest.raises(ScenarioError, match="duplicate"):
            scenario()(second)
    finally:
        REGISTRY.pop("dup_name_zzz", None)


def test_recordref_as_expected_value_rejected():
    def bad(s):
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect(s.mock.ack_offset(st), equals=r)  # should be r.offset, not the record

    assert any("RecordRef" in p for p in validate(_make(bad)))


def test_cross_stream_offset_rejected():
    def bad(s):
        a = s.sdk.create_stream(schema="simple_record")
        b = s.sdk.create_stream(schema="simple_record")
        ra = s.sdk.ingest(a, {"id": 1, "message": "x"})
        s.sdk.flush(a)
        s.sdk.flush(b)
        s.expect(s.mock.ack_offset(b), equals=ra.offset)  # offset from stream a

    assert any("different stream" in p for p in validate(_make(bad)))


def test_double_close_and_flush_after_close_flagged():
    def bad(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.close(st)
        s.sdk.close(st)
        s.sdk.flush(st)
        s.expect(s.mock.call_count(), equals=1)

    probs = validate(_make(bad))
    assert any("close after close" in p for p in probs), probs
    assert any("flush after close" in p for p in probs), probs


def test_expect_ingest_rejected_valid_after_an_ingest():
    def ok(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.sdk.close(st)
        s.expect_ingest_rejected(st)
        s.expect(s.mock.captured_record_count(st), equals=0)

    assert validate(_make(ok, applies=gate(transports=["grpc"]))) == []


def test_expect_ingest_rejected_without_an_ingest_flagged():
    def bad(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.expect_ingest_rejected(st)

    assert any("needs an ingest" in p for p in validate(_make(bad)))


def test_create_stream_rejects_empty_schema():
    with pytest.raises(ScenarioError):
        _make(lambda s: s.sdk.create_stream(schema="")).steps


def test_gate_transports_rejects_bare_string():
    with pytest.raises(ScenarioError):
        gate(transports="grpc")


def test_gate_formats_and_sdks_reject_bare_string():
    with pytest.raises(ScenarioError):
        gate(formats="proto")
    with pytest.raises(ScenarioError):
        gate(sdks="rust")


def test_one_create_stream_per_scenario():
    def two(s):
        a = s.sdk.create_stream(schema="simple_record")
        b = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(a, {"id": 1, "message": "x"})
        s.sdk.flush(a)
        s.expect(s.mock.captured_record_count(a), equals=1)

    assert any("only one s.sdk.create_stream" in p for p in validate(_make(two)))


def test_captured_record_bytes_rejected_for_arrow():
    def bad(s):
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect(s.mock.captured_record_bytes(st, r.offset), equals=b"\x00")

    # Ungated: admits arrow_flight tuples, where captured_record_bytes returns nothing.
    assert any("gRPC-only" in p for p in validate(_make(bad)))


def test_on_create_inject_rejected_for_arrow():
    def bad(s):
        s.mock.inject_stream_error(retryable=False, on_create=True)
        st = s.sdk.create_stream(schema="simple_record")
        s.expect_sdk_error(st, retryable=False)

    # Ungated: admits arrow_flight, where a create arm is ignored and the open never fails.
    assert any("on_create=True) is gRPC-only" in p for p in validate(_make(bad)))
    # Gated to grpc: no complaint.
    assert validate(_make(bad, applies=gate(transports=["grpc"]))) == []


def test_captured_record_json_rejected_without_json_gate():
    def bad(s):
        st = s.sdk.create_stream(schema="simple_record", json_as_object=True)
        r = s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect(s.mock.captured_record_json(st, r.offset), equals={"id": 1, "message": "x"})

    # Ungated: admits proto/avro tuples, where the mock holds binary and json.loads raises.
    assert any("JSON-only" in p for p in validate(_make(bad)))
    # Gated to json: no complaint.
    assert validate(_make(bad, applies=gate(formats=["json"]))) == []


def test_offset_assert_after_retryable_inject_flagged():
    def bad(s):
        s.mock.inject_stream_error(retryable=True)
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect(s.mock.ack_offset(st), equals=r.offset)

    assert any("assert on counts" in p for p in validate(_make(bad)))


def test_abort_count_target_usable():
    def ok(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect(s.mock.abort_count(st), equals=0)

    assert validate(_make(ok)) == []


def test_terminal_failure_primitive():
    def ok(s):
        s.mock.inject_stream_error(retryable=False)
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect_terminal_failure(st)

    assert validate(_make(ok)) == []

    def missing(s):
        s.mock.inject_stream_error(retryable=False)
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect(s.mock.call_count(), equals=1)

    assert any("expect_terminal_failure" in p for p in validate(_make(missing)))


def test_ingest_many_records_batch_and_validates():
    from zerobus_test_runner.scenario import IngestMany

    def body(s):
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest_many(st, [{"id": i, "message": f"m{i}"} for i in range(3)])
        s.sdk.flush(st)
        s.expect(s.mock.ack_offset(st), equals=r.offset)  # single batch offset

    # Ungated: admits gRPC too; the mock wires the IngestRecordBatch frame, so this validates.
    sc = _make(body)
    steps = sc.steps
    batch = [x for x in steps if isinstance(x, IngestMany)]
    assert len(batch) == 1 and isinstance(batch[0].out, RecordRef)
    assert len(batch[0].records) == 3
    assert validate(sc) == []


def test_per_record_capture_at_a_batch_offset_rejected():
    def bad(s):
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest_many(st, [{"id": 1, "message": "x"}])
        s.sdk.flush(st)
        s.expect(s.mock.captured_record_bytes(st, r.offset), equals=b"\x00")

    # A batch offset keys no per-record bytes, so the lookup would come back empty at runtime.
    assert any(
        "no per-record capture at a batch offset" in p for p in validate(_make(bad, applies=gate(transports=["grpc"])))
    )

    def ok(s):
        st = s.sdk.create_stream(schema="simple_record")
        r = s.sdk.ingest_many(st, [{"id": 1, "message": "x"}])
        s.sdk.flush(st)
        s.expect(s.mock.ack_offset(st), equals=r.offset)  # a count/ack assertion is fine

    assert validate(_make(ok, applies=gate(transports=["grpc"]))) == []


def test_ingest_many_rejects_empty_and_non_dict():
    with pytest.raises(ScenarioError):
        _make(lambda s: s.sdk.ingest_many(s.sdk.create_stream(schema="simple_record"), [])).steps
    with pytest.raises(ScenarioError):
        _make(lambda s: s.sdk.ingest_many(s.sdk.create_stream(schema="simple_record"), [1])).steps


def test_expect_rejects_mismatched_bound_type():
    def bytes_target_int_bound(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.expect(s.mock.captured_record_bytes(st, 0), equals=5)  # bytes observation, int bound

    def count_target_bytes_bound(s):
        st = s.sdk.create_stream(schema="simple_record")
        s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect(s.mock.captured_record_count(st), equals=b"\x00")  # int observation, bytes bound

    with pytest.raises(ScenarioError):
        _make(bytes_target_int_bound).steps
    with pytest.raises(ScenarioError):
        _make(count_target_bytes_bound).steps


def test_load_scenarios_handles_dataclass_future_annotations(tmp_path):
    from zerobus_test_runner.scenario import load_scenarios

    (tmp_path / "dc.py").write_text(
        "from __future__ import annotations\n"
        "from dataclasses import dataclass\n"
        "from zerobus_test_runner import scenario\n"
        "\n"
        "@dataclass\n"
        "class Helper:\n"
        "    x: int\n"
        "\n"
        "@scenario()\n"
        "def dc_scenario_xyz(s):\n"
        "    s.sdk.create_stream(schema='simple_record')\n"
        "    s.expect(s.mock.call_count(), equals=1)\n"
    )
    try:
        result = load_scenarios(tmp_path)
        assert "dc_scenario_xyz" in result
    finally:
        REGISTRY.pop("dc_scenario_xyz", None)


def test_load_scenarios_walks_subfolders(tmp_path):
    from zerobus_test_runner.scenario import load_scenarios

    body = (
        "from zerobus_test_runner import scenario\n"
        "@scenario()\n"
        "def {name}(s):\n"
        "    s.sdk.create_stream(schema='simple_record')\n"
        "    s.expect(s.mock.call_count(), equals=1)\n"
    )
    (tmp_path / "encoding").mkdir()
    (tmp_path / "encoding" / "field_value_edges.py").write_text(body.format(name="nested_scenario_xyz"))
    (tmp_path / "_helpers").mkdir()  # a private dir must be skipped
    (tmp_path / "_helpers" / "util.py").write_text(body.format(name="private_scenario_should_be_skipped"))
    try:
        result = load_scenarios(tmp_path)
        assert "nested_scenario_xyz" in result  # found under a subfolder
        assert "private_scenario_should_be_skipped" not in result  # under a _-prefixed dir
    finally:
        REGISTRY.pop("nested_scenario_xyz", None)
        REGISTRY.pop("private_scenario_should_be_skipped", None)


def test_committed_scenarios_load_and_validate():
    # Guard the real scenarios/: a bad committed scenario makes load_scenarios raise and every
    # `conformance/test run` exit 2. push.yml's orchestrator filter includes conformance/scenarios/**.
    from zerobus_test_runner.paths import SCENARIOS_DIR
    from zerobus_test_runner.scenario import load_scenarios

    scenarios = load_scenarios(SCENARIOS_DIR)
    assert scenarios
    for name, sc in scenarios.items():
        assert validate(sc) == [], name


def test_scenario_rejects_unknown_input_mode():
    with pytest.raises(ScenarioError):
        scenario(input_mode="bogus")


def test_expect_json_bound_must_be_a_json_value():
    # captured_record_json compares a JSON value, so a non-JSON bound (a set) is rejected at record
    # time, before any run.
    def bad(s):
        st = s.sdk.create_stream(schema="simple_record", json_as_object=True)
        r = s.sdk.ingest(st, {"id": 1, "message": "x"})
        s.sdk.flush(st)
        s.expect(s.mock.captured_record_json(st, r.offset), equals={1, 2})

    with pytest.raises(ScenarioError, match="JSON value"):
        _make(bad).steps
