"""Tests for the testing-only knobs of the sync SDK: ``_no_tls``, ``_no_auth``, the
AckCallback hook and the async recreate handoff hook.

The dispatch tests use a fake native ``_inner`` so no network or server is needed.
"""

import asyncio
import threading

import pytest

from zerobus import (
    AckCallback,
    FederatedToken,
    NonRetriableException,
    OAuthCredentials,
    StreamConfigurationOptions,
    TableProperties,
    ZerobusException,
    ZerobusSdk,
)
from zerobus import _zerobus_core as core

BLOCKING_CALL_IN_CALLBACK_MESSAGE = (
    "Blocking SDK methods (such as flush, close, wait_for_offset, ingest_record_offset and "
    "create_stream) cannot be called from an AckCallback: callbacks run on SDK threads that "
    "must not block. Hand the work to the thread that owns the stream instead."
)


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


class TestCallbackGuard:
    @pytest.mark.skipif(not _is_testing_build(), reason="needs a wheel built with --features testing")
    def test_blocking_calls_from_a_callback_raise(self):
        # The testing hook runs the callback on an SDK worker thread, as a stream does.
        # Without the guard, these calls would panic there or try to connect.
        sdk = ZerobusSdk("http://127.0.0.1:1", "", _no_tls=True)
        options = StreamConfigurationOptions(recovery=False)
        calls = (
            lambda: sdk.create_stream(table_properties=_props(), options=options, _no_auth=True),
            lambda: sdk.create_unary_client("cat.sch.tbl", OAuthCredentials("id", "secret")),
            lambda: core._block_on_noop(sdk._inner),
        )
        errors = []

        class Callback(AckCallback):
            def _check(self):
                for call in calls:
                    try:
                        call()
                    except BaseException as error:
                        errors.append((type(error).__name__, str(error)))
                    else:
                        errors.append(("no error", ""))

            def on_ack(self, offset):
                self._check()

            def on_error(self, offset, message):
                self._check()

        core._run_ack_callback(Callback(), 1, "error")
        assert errors == [("NonRetriableException", BLOCKING_CALL_IN_CALLBACK_MESSAGE)] * 6


class _Handoff:
    """Records the calls the native recreate makes to ``finish`` on a core thread."""

    def __init__(self):
        self.calls = []
        self.finished = threading.Event()

    def finish(self, *args):
        self.calls.append(args)
        self.finished.set()


class TestRecreateHandoff:
    @pytest.mark.skipif(not _is_testing_build(), reason="needs a wheel built with --features testing")
    def test_finishes_with_the_new_stream(self):
        # The hook runs the native recreate future with a fake core result.
        handoff, stream = _Handoff(), object()

        async def recreate():
            return await core._recreate_with_handoff(handoff, stream)

        assert asyncio.run(recreate()) is stream
        assert handoff.calls == [(stream,)]

    @pytest.mark.skipif(not _is_testing_build(), reason="needs a wheel built with --features testing")
    def test_finishes_with_no_stream_after_a_cancel(self):
        handoff = _Handoff()

        async def recreate():
            future = core._recreate_with_handoff(handoff, object(), pending=True)
            future.cancel()
            with pytest.raises(asyncio.CancelledError):
                await future

        asyncio.run(recreate())
        # The cancel drops the native future on a core thread, which ends the handoff.
        assert handoff.finished.wait(timeout=5)
        assert handoff.calls == [()]
