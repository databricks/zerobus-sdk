from zerobus_test_runner import formats
from zerobus_test_runner.capability import State, classify, is_supported, is_wired, needs_preencoded, valid_tuples

PROTO_ONLY = formats("proto")
AVRO_ONLY = formats("avro")
SIMPLE = frozenset({"proto", "json", "avro"})


def test_valid_tuples_are_protocol_truth():
    assert valid_tuples() == [
        ("grpc", "proto"),
        ("grpc", "json"),
        ("grpc", "avro"),
        ("arrow_flight", "arrow"),
    ]


def test_gate_order_and_terminal_states():
    # Gate 1: avro over arrow_flight is INVALID regardless of SDK.
    assert classify("rust", "arrow_flight", "avro", None, SIMPLE).state is State.INVALID
    # Gate 2: purego does not support avro.
    assert classify("purego", "grpc", "avro", None, SIMPLE).state is State.UNSUPPORTED
    # Gate 3: scenario gate excludes avro.
    assert classify("rust", "grpc", "avro", PROTO_ONLY, SIMPLE).state is State.NA
    # Gate 3: schema without an arrow artifact.
    assert classify("rust", "arrow_flight", "arrow", None, SIMPLE).state is State.NA
    # Wiring: valid, supported, applicable, but harness not implemented (cpp ships Arrow Flight, the
    # harness does not wire it) -> NOT_WIRED, distinct from UNSUPPORTED (which would wrongly say the
    # SDK can't do it).
    c = classify("cpp", "arrow_flight", "arrow", None, frozenset({"arrow"}))
    assert c.state is State.NOT_WIRED and "no conformance harness" in c.reason
    # A wired tuple runs.
    assert classify("rust", "grpc", "proto", PROTO_ONLY, SIMPLE).runs


def test_capability_table_matches_shipped_sdks():
    # avro ships on rust/python/typescript/java/dotnet (not purego/cpp).
    assert is_supported("typescript", "grpc", "avro")
    assert is_supported("java", "grpc", "avro")
    assert not is_supported("purego", "grpc", "avro")
    assert is_supported("dotnet", "grpc", "avro")
    # Arrow Flight ships on cpp too (not purego/dotnet).
    assert is_supported("cpp", "arrow_flight", "arrow")
    assert not is_supported("purego", "arrow_flight", "arrow")
    assert not is_supported("dotnet", "arrow_flight", "arrow")


def test_supported_but_unwired_reports_not_wired_not_unsupported():
    # typescript ships avro, but the harness does not wire it yet: NOT_WIRED, not the false
    # UNSUPPORTED ("does not support").
    c = classify("typescript", "grpc", "avro", None, frozenset({"avro"}))
    assert c.state is State.NOT_WIRED and "no conformance harness" in c.reason
    assert classify("dotnet", "grpc", "avro", None, frozenset({"avro"})).state is State.NOT_WIRED
    # cpp ships Arrow Flight but the harness does not wire it yet.
    c2 = classify("cpp", "arrow_flight", "arrow", None, frozenset({"arrow"}))
    assert c2.state is State.NOT_WIRED and "no conformance harness" in c2.reason


def test_dotnet_proto_is_preencoded_and_na_for_object_scenarios():
    # .NET proto ingests only pre-encoded bytes (issue #1329). It stays wired + PREENCODED, but an
    # object-record scenario (the only kind today) is N-A on it: it has no object path. The
    # bytes-ingestion scenarios will opt it back in.
    assert needs_preencoded("dotnet", "grpc", "proto")
    assert is_wired("dotnet", "grpc", "proto")
    c = classify("dotnet", "grpc", "proto", None, SIMPLE)
    assert c.state is State.NA and "pre-encoded bytes" in c.reason
    # Other proto SDKs encode in their own harness, so they are not pre-encoded and they run.
    assert not needs_preencoded("rust", "grpc", "proto")
    assert classify("rust", "grpc", "proto", None, SIMPLE).runs
    # .NET JSON is a plain pass-through (object/string path), not pre-encoded, so it runs.
    assert not needs_preencoded("dotnet", "grpc", "json")
    assert classify("dotnet", "grpc", "json", None, SIMPLE).runs
    # Contrast: a genuinely unsupported tuple stays UNSUPPORTED.
    assert classify("dotnet", "arrow_flight", "arrow", None, frozenset({"arrow"})).state is State.UNSUPPORTED
