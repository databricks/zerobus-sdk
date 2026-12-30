"""Tests for the testing-only ``_no_tls`` / ``_no_auth`` knobs of the sync SDK.

The dispatch tests use a fake native ``_inner`` so no network or server is needed.
"""

import pytest

from tests.conftest import counting_records
from zerobus import (
    FederatedToken,
    NonRetriableException,
    StreamConfigurationOptions,
    TableProperties,
    ZerobusException,
    ZerobusSdk,
)
from zerobus import _zerobus_core as core
from zerobus.sdk.shared.avro import AvroEncoder


class _FakeInner:
    """Records which native create_stream_* method the wrapper dispatched to."""

    def __init__(self):
        self.calls = []

    def create_stream_no_auth(self, table_properties, options):
        self.calls.append(("no_auth", table_properties, options))
        return object()

    def __getattr__(self, name):
        # Any other native call is a test failure: record it so the test can assert none.
        def _native(*args, **kwargs):
            self.calls.append((name, args, kwargs))
            return object()

        return _native


class _Headers(core.HeadersProvider):
    def get_headers(self):
        return []


def _props():
    return TableProperties("cat.sch.tbl")


def _sync_sdk_with_fake():
    sdk = ZerobusSdk(host="https://example", unity_catalog_url="https://example")
    fake = _FakeInner()
    sdk._inner = fake
    return sdk, fake


class TestNoAuth:
    @pytest.mark.parametrize(
        "kwargs",
        [
            {"client_id": "id"},
            {"client_secret": "secret"},
            {"client_id": "id", "client_secret": "secret"},
            {"auth": FederatedToken(lambda: "t")},
            {"headers_provider": _Headers()},
        ],
    )
    def test_rejects_other_auth_without_native_call(self, kwargs):
        sdk, fake = _sync_sdk_with_fake()
        with pytest.raises(ValueError, match="_no_auth=True cannot be combined"):
            sdk.create_stream(table_properties=_props(), _no_auth=True, **kwargs)
        assert fake.calls == []

    def test_requires_table_properties(self):
        sdk, fake = _sync_sdk_with_fake()
        with pytest.raises(ValueError, match="table_properties is required"):
            sdk.create_stream(_no_auth=True)
        assert fake.calls == []

    def test_dispatches_to_create_stream_no_auth(self):
        sdk, fake = _sync_sdk_with_fake()
        props = _props()
        opts = StreamConfigurationOptions(recovery=False)
        sdk.create_stream(table_properties=props, options=opts, _no_auth=True)
        assert fake.calls == [("no_auth", props, opts)]

    def test_native_always_has_create_stream_no_auth(self):
        # Present in every wheel, so a default wheel raises a clear error, not AttributeError.
        assert hasattr(core.sync.ZerobusSdk, "create_stream_no_auth")


def _is_testing_build():
    try:
        ZerobusSdk("http://127.0.0.1:1", "", _no_tls=True)
    except ValueError:
        return False
    return True


class TestNoTls:
    @pytest.mark.skipif(_is_testing_build(), reason="wheel built with --features testing")
    def test_rejected_without_testing_feature(self):
        with pytest.raises(ValueError, match="testing-only"):
            ZerobusSdk("http://127.0.0.1:1", "", _no_tls=True)

    @pytest.mark.skipif(_is_testing_build(), reason="wheel built with --features testing")
    def test_no_auth_native_rejected_without_testing_feature(self):
        sdk = ZerobusSdk("https://example", "https://example")
        with pytest.raises(ValueError, match="testing-only"):
            sdk.create_stream(table_properties=_props(), _no_auth=True)

    @pytest.mark.skipif(not _is_testing_build(), reason="needs a wheel built with --features testing")
    def test_no_auth_reaches_network_in_testing_build(self):
        # Runs the real `testing` body of the native create_stream_no_auth: on a working
        # build the refused port yields a plain retryable ZerobusException; if the
        # harness's .no_auth() hook were lost, stream creation would fail first with a
        # non-retryable missing-auth error, which the assert below catches.
        sdk = ZerobusSdk("http://127.0.0.1:1", "", _no_tls=True)
        with pytest.raises(ZerobusException) as info:
            sdk.create_stream(
                table_properties=_props(),
                options=StreamConfigurationOptions(recovery=False),
                _no_auth=True,
            )
        assert not isinstance(info.value, NonRetriableException)

    @pytest.mark.skipif(not _is_testing_build(), reason="needs a wheel built with --features testing")
    @pytest.mark.parametrize(
        ("recovery", "create_retries", "expected"),
        [(True, None, 3), (False, None, 1), (True, 0, 1), (False, 2, 3)],
    )
    def test_no_auth_forwards_first_open_retry_budget(self, recovery, create_retries, expected):
        from tests.retry_helpers import RefusingEndpoint

        with RefusingEndpoint() as endpoint:
            sdk = ZerobusSdk(f"http://127.0.0.1:{endpoint.port}", "", _no_tls=True)
            options = StreamConfigurationOptions(
                recovery=recovery,
                recovery_retries=2,
                create_retries=create_retries,
                recovery_backoff_ms=1,
            )
            with pytest.raises(ZerobusException):
                sdk.create_stream(table_properties=_props(), options=options, _no_auth=True)
            assert endpoint.attempts == expected


@pytest.mark.skipif(not _is_testing_build(), reason="needs a wheel built with --features testing")
class TestBatchPayloadLimit:
    """A stream batch call stops converting at the first record over the limit."""

    def test_endless_iterable_stops_after_the_first_record_over_the_limit(self):
        records, pulled = counting_records("abcd", most=3)
        with pytest.raises(NonRetriableException) as info:
            core._extract_record_payloads(records, "json", 10)
        assert len(pulled) == 3
        assert str(info.value) == (
            "Invalid argument: Ingest payload too large: 12 bytes after record 2 "
            "exceeds the configured limit of 10 bytes."
        )

    def test_batch_exactly_at_the_limit_is_accepted(self):
        assert core._extract_record_payloads(["abcde", "fghij"], "json", 10) == 2
        assert core._extract_record_payloads([b"12345", b"67890"], "proto", 10) == 2

    def test_list_stops_at_the_first_record_over_the_limit(self):
        with pytest.raises(NonRetriableException, match="11 bytes after record 1 "):
            core._extract_record_payloads([b"12345", b"123456", object()], "proto", 10)

    def test_serialized_objects_count_their_encoded_size(self):
        # json.dumps({"a": 1}) is 8 bytes.
        assert core._extract_record_payloads([{"a": 1}], "json", 8) == 1
        with pytest.raises(NonRetriableException, match="16 bytes after record 1 "):
            core._extract_record_payloads([{"a": 1}, {"a": 1}], "json", 8)

    def test_offset_call_passes_the_record_over_the_limit_to_the_core(self):
        # The core checks the stream before the size, so a failed stream raises its
        # own error; the wrapper must not raise the size error first.
        records, pulled = counting_records("abcd", most=3)
        assert core._extract_record_payloads(records, "json", 10, pass_to_core=True) == 3
        assert len(pulled) == 3
        assert core._extract_record_payloads([b"12345", b"123456", object()], "proto", 10, pass_to_core=True) == 2
        assert core._extract_record_payloads(["abcde", "fghij"], "json", 10, pass_to_core=True) == 2

    def test_avro_batch_encodes_only_up_to_the_limit(self):
        records, pulled = counting_records(b"abcd", most=3)
        encoded = AvroEncoder("not-json").encode_batch(records)
        assert pulled == []
        with pytest.raises(NonRetriableException, match="12 bytes after record 2 "):
            core._extract_record_payloads(encoded, "avro", 10)
        assert len(pulled) == 3
