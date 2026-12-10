"""Exercise first-open retry options across Python stream entry points."""

import pytest

from tests.retry_helpers import Headers, RefusingEndpoint, open_in_mode
from zerobus import _zerobus_core as core
from zerobus.sdk import aio, sync
from zerobus.sdk.shared import StreamConfigurationOptions, TableProperties


@pytest.mark.parametrize("mode", ["sync", "aio"])
@pytest.mark.parametrize(
    ("recovery", "create_retries", "expected"),
    [(True, None, 3), (False, None, 1), (True, 0, 1), (False, 2, 3)],
    ids=["unset-recovery-on", "unset-recovery-off", "zero-overrides-recovery", "n-with-recovery-off"],
)
def test_regular_stream_first_open_attempts(mode, recovery, create_retries, expected):
    with RefusingEndpoint() as endpoint:
        sdk_class = sync.ZerobusSdk if mode == "sync" else aio.ZerobusSdk
        sdk = sdk_class(f"http://127.0.0.1:{endpoint.port}", "http://127.0.0.1:1")
        options = StreamConfigurationOptions(
            recovery=recovery,
            recovery_retries=2,
            create_retries=create_retries,
            recovery_backoff_ms=1,
            recovery_timeout_ms=5000,
        )
        with pytest.raises(core.ZerobusException):
            open_in_mode(
                mode,
                lambda: sdk.create_stream(
                    table_properties=TableProperties("c.s.t"), options=options, headers_provider=Headers()
                ),
            )
        assert endpoint.attempts == expected


@pytest.mark.parametrize("mode", ["sync", "aio"])
@pytest.mark.parametrize(
    ("recovery", "create_retries", "expected"),
    [(True, None, 3), (False, None, 1), (True, 0, 1), (False, 2, 3)],
    ids=["unset-recovery-on", "unset-recovery-off", "zero-overrides-recovery", "n-with-recovery-off"],
)
def test_arrow_stream_first_open_attempts(mode, recovery, create_retries, expected):
    pa = pytest.importorskip("pyarrow")
    from zerobus.sdk.shared.arrow import ArrowStreamConfigurationOptions

    with RefusingEndpoint() as endpoint:
        sdk_class = sync.ZerobusSdk if mode == "sync" else aio.ZerobusSdk
        sdk = sdk_class(f"http://127.0.0.1:{endpoint.port}", "http://127.0.0.1:1")
        options = ArrowStreamConfigurationOptions(
            recovery=recovery,
            recovery_retries=2,
            create_retries=create_retries,
            recovery_backoff_ms=1,
            recovery_timeout_ms=5000,
        )
        with pytest.raises(core.ZerobusException):
            open_in_mode(
                mode,
                lambda: sdk.create_arrow_stream_with_headers_provider(
                    "c.s.t", pa.schema([("value", pa.int64())]), Headers(), options
                ),
            )
        assert endpoint.attempts == expected


class _CountingHeaders(Headers):
    """Headers provider that counts the credential invalidations."""

    def __init__(self):
        self.invalidations = 0

    def invalidate(self):
        self.invalidations += 1


@pytest.mark.parametrize("mode", ["sync", "aio"])
@pytest.mark.parametrize(
    ("recovery", "create_retries", "expected"),
    [(True, None, 2), (True, 0, 1), (False, 3, 2)],
    ids=["unset-recovery-on", "zero-no-retry", "three-with-recovery-off"],
)
def test_auth_rejection_first_open_attempts(mode, recovery, create_retries, expected):
    """An auth rejection on the first open is retried once when a retry is available.

    The endpoint answers UNAUTHENTICATED (16), a non-retryable status, so only the
    one-time credential refresh can produce a second attempt. The retry, when it
    happens, spends one of the retries; with none left the open fails on the first
    attempt, and the credential is still invalidated once per rejection.
    """
    provider = _CountingHeaders()
    with RefusingEndpoint(grpc_status=16) as endpoint:
        sdk_class = sync.ZerobusSdk if mode == "sync" else aio.ZerobusSdk
        sdk = sdk_class(f"http://127.0.0.1:{endpoint.port}", "http://127.0.0.1:1")
        options = StreamConfigurationOptions(
            recovery=recovery,
            recovery_retries=2,
            create_retries=create_retries,
            recovery_backoff_ms=1,
            recovery_timeout_ms=5000,
        )
        with pytest.raises(core.NonRetriableException):
            open_in_mode(
                mode,
                lambda: sdk.create_stream(
                    table_properties=TableProperties("c.s.t"), options=options, headers_provider=provider
                ),
            )
        assert endpoint.attempts == expected
        # One invalidation per rejection: the refreshed credential is only retried once.
        assert provider.invalidations == expected


@pytest.mark.parametrize("mode", ["sync", "aio"])
@pytest.mark.parametrize(
    ("recovery", "create_retries", "expected"),
    [(True, None, 3), (False, None, 1), (True, 0, 1), (False, 2, 3)],
    ids=["unset-recovery-on", "unset-recovery-off", "zero-overrides-recovery", "n-with-recovery-off"],
)
def test_pat_stream_first_open_attempts(mode, recovery, create_retries, expected):
    from zerobus.sdk.shared.auth import PersonalAccessToken

    with RefusingEndpoint() as endpoint:
        sdk_class = sync.ZerobusSdk if mode == "sync" else aio.ZerobusSdk
        sdk = sdk_class(f"http://127.0.0.1:{endpoint.port}", "http://127.0.0.1:1")
        options = StreamConfigurationOptions(
            recovery=recovery,
            recovery_retries=2,
            create_retries=create_retries,
            recovery_backoff_ms=1,
            recovery_timeout_ms=5000,
        )
        with pytest.raises(core.ZerobusException):
            open_in_mode(
                mode,
                lambda: sdk.create_stream(
                    table_properties=TableProperties("c.s.t"),
                    options=options,
                    auth=PersonalAccessToken("dapi-unit-test-token"),
                ),
            )
        assert endpoint.attempts == expected
