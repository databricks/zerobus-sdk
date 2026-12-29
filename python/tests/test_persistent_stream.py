"""
Tests for the persistent (Eos) stream builder.

These tests need only the built extension (no external service or credentials). Successful
create and resume round trips are covered by the Rust core tests. The behavioral checks
use a local gRPC endpoint that rejects stream-open requests to count attempts.
"""

import asyncio
import gc
import inspect
import json
import re
import weakref

import pytest

from tests.retry_helpers import Headers as _Headers
from tests.retry_helpers import RefusingEndpoint as _RefusingEndpoint
from tests.retry_helpers import open_in_mode as _open
from zerobus import PersonalAccessToken
from zerobus import _zerobus_core as core
from zerobus.sdk import aio, sync

SDK_ARGS = ("https://localhost", "https://localhost")
PAT = "dapi-test-secret"


@pytest.fixture(params=["sync", "aio"])
def mode(request):
    return request.param


@pytest.fixture
def sdk(mode):
    return (sync if mode == "sync" else aio).ZerobusSdk(*SDK_ARGS)


class TestBuilderValidation:
    def test_build_requires_table(self, sdk, mode):
        builder = sdk.persistent_stream_builder().oauth("id", "secret").json()
        with pytest.raises(ValueError, match="table is required"):
            _open(mode, builder.build)

    def test_build_requires_auth(self, sdk, mode):
        builder = sdk.persistent_stream_builder().table("c.s.t").json()
        with pytest.raises(ValueError, match="authentication is required"):
            _open(mode, builder.build)

    def test_last_auth_setter_wins(self, sdk):
        # Same as the Rust builder: the later setter replaces the earlier one.
        builder = sdk.persistent_stream_builder().table("c.s.t").json()
        builder.oauth("id", "secret").headers_provider(_Headers())
        assert builder._client_id is None and builder._client_secret is None
        assert builder._headers_provider is not None
        builder._native_args()  # passes validation

        builder.personal_access_token(PAT)
        assert builder._headers_provider is None
        assert builder._personal_access_token == PAT
        builder._native_args()

        builder.oauth("id", "secret")
        assert builder._personal_access_token is None
        builder._native_args()

    @pytest.mark.parametrize("token", [PAT, PersonalAccessToken(PAT)])
    def test_personal_access_token_accepts_str_or_wrapper(self, sdk, token):
        builder = sdk.persistent_stream_builder().table("c.s.t").json()
        assert builder.personal_access_token(token) is builder
        assert builder._personal_access_token == PAT
        builder._native_args()

    @pytest.mark.parametrize("bad", ["", " ", None, 42])
    def test_personal_access_token_rejects_empty_or_non_string(self, sdk, bad):
        builder = sdk.persistent_stream_builder().table("c.s.t").json().oauth("id", "secret")
        with pytest.raises(ValueError, match="non-empty string"):
            builder.personal_access_token(bad)
        # A rejected token leaves the earlier auth setting in place.
        assert builder._client_id == "id"
        builder._native_args()

    @pytest.mark.parametrize("value", ["false", 0, 1, None])
    def test_recovery_rejects_non_bool(self, sdk, value):
        with pytest.raises(ValueError, match="recovery must be a bool"):
            sdk.persistent_stream_builder().recovery(value)

    def test_build_requires_format(self, sdk, mode):
        builder = sdk.persistent_stream_builder().table("c.s.t").oauth("id", "secret")
        with pytest.raises(ValueError, match="record format is required"):
            _open(mode, builder.build)

    def test_resume_requires_stream_id(self, sdk, mode):
        builder = sdk.persistent_stream_builder().table("c.s.t").oauth("id", "secret").json()
        for bad in ("", None):
            with pytest.raises(ValueError, match="stream_id"):
                _open(mode, lambda bad=bad: builder.resume(bad))

    def test_resume_requires_table(self, sdk, mode):
        builder = sdk.persistent_stream_builder().oauth("id", "secret").json()
        with pytest.raises(ValueError, match="table is required"):
            _open(mode, lambda: builder.resume("stream-1"))

    @pytest.mark.parametrize(
        "setter",
        [
            "recovery_timeout_ms",
            "recovery_backoff_ms",
            "recovery_retries",
            "create_retries",
            "server_lack_of_ack_timeout_ms",
            "flush_timeout_ms",
            "max_inflight_requests",
            "max_ingest_payload_bytes",
            "callback_max_wait_time_ms",
        ],
    )
    def test_numeric_setters_reject_negative(self, sdk, setter):
        with pytest.raises(ValueError, match=setter):
            getattr(sdk.persistent_stream_builder(), setter)(-1)

    def test_max_inflight_requests_must_be_at_least_one(self, sdk):
        # A budget of 0 gives the first ingest no permit, so ingestion would stall.
        with pytest.raises(ValueError, match="max_inflight_requests"):
            sdk.persistent_stream_builder().max_inflight_requests(0)
        assert sdk.persistent_stream_builder().max_inflight_requests(1) is not None

    def test_max_inflight_requests_accepts_large_values(self, sdk):
        # The setter only rejects non-positive values; stream creation applies
        # the native maximum.
        assert sdk.persistent_stream_builder().max_inflight_requests(10_000_001) is not None

    def test_numeric_setters_reject_values_beyond_native_range(self, sdk):
        with pytest.raises(ValueError, match="flush_timeout_ms"):
            sdk.persistent_stream_builder().flush_timeout_ms(2**70)
        with pytest.raises(ValueError, match="recovery_retries"):
            sdk.persistent_stream_builder().recovery_retries(2**32)
        with pytest.raises(ValueError, match="create_retries"):
            sdk.persistent_stream_builder().create_retries(2**32)

    def test_create_retries_round_trips_and_keeps_zero(self, sdk):
        builder = sdk.persistent_stream_builder().table("c.s.t").headers_provider(_Headers()).json()
        assert "create_retries" not in builder._settings
        assert builder.create_retries(0) is builder
        assert builder._settings["create_retries"] == 0
        builder.create_retries(2**32 - 1)
        assert builder._settings["create_retries"] == 2**32 - 1
        builder.create_retries(0)
        builder._native_args()  # the native settings object accepts the value

    @pytest.mark.parametrize("setter", ["create_retries", "offset_id_seed"])
    @pytest.mark.parametrize("bad", ["3", 1.5, True, False, None])
    def test_int_setters_reject_wrong_type(self, sdk, setter, bad):
        with pytest.raises(TypeError, match=f"{setter} must be an int"):
            getattr(sdk.persistent_stream_builder(), setter)(bad)

    def test_callback_max_wait_time_accepts_none(self, sdk):
        assert sdk.persistent_stream_builder().callback_max_wait_time_ms(None) is not None

    def test_setters_return_the_builder(self, sdk):
        builder = sdk.persistent_stream_builder()
        chained = (
            builder.table("c.s.t")
            .oauth("id", "secret")
            .json()
            .recovery(True)
            .recovery_timeout_ms(1)
            .recovery_backoff_ms(1)
            .recovery_retries(1)
            .server_lack_of_ack_timeout_ms(1)
            .flush_timeout_ms(1)
            .max_inflight_requests(1)
            .max_ingest_payload_bytes(1)
            .callback_max_wait_time_ms(1)
        )
        assert chained is builder


class _Ack(core.AckCallback):
    def on_ack(self, offset):
        pass


class TestValidConfiguration:
    """A complete configuration passes validation and reaches the network layer.

    The endpoint refuses connections, so the open fails with a Zerobus error. A
    ValueError, TypeError, or OverflowError here would mean the builder rejected or
    mis-forwarded a setting.
    """

    # Each auth setter runs build() and resume() against the refused port, so a token
    # that never reached the core would surface here as a different exception type.
    AUTH_SETTERS = {
        "headers_provider": lambda builder: builder.headers_provider(_Headers()),
        "personal_access_token": lambda builder: builder.personal_access_token(PAT),
    }

    @classmethod
    def _configured(cls, builder, auth):
        return (
            cls.AUTH_SETTERS[auth](builder.table("c.s.t"))
            .json()
            .recovery(False)
            .recovery_timeout_ms(1)
            .recovery_backoff_ms(1)
            .recovery_retries(0)
            .server_lack_of_ack_timeout_ms(1000)
            .flush_timeout_ms(1000)
            .max_inflight_requests(10)
            .max_ingest_payload_bytes(1000)
            .ack_callback(_Ack())
            .callback_max_wait_time_ms(None)
        )

    @pytest.mark.parametrize("auth", list(AUTH_SETTERS))
    @pytest.mark.parametrize("resume_id", [None, "stream-1"])
    def test_sync_reaches_network(self, auth, resume_id):
        builder = self._configured(
            sync.ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1").persistent_stream_builder(), auth
        )
        with pytest.raises(core.ZerobusException) as info:
            builder.build() if resume_id is None else builder.resume(resume_id)
        # The refused port raises the plain class; a rejected setting raises a subclass.
        assert type(info.value) is core.ZerobusException
        assert PAT not in str(info.value)

    @pytest.mark.parametrize("auth", list(AUTH_SETTERS))
    @pytest.mark.parametrize("resume_id", [None, "stream-1"])
    def test_async_reaches_network(self, auth, resume_id):
        builder = self._configured(
            aio.ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1").persistent_stream_builder(), auth
        )
        with pytest.raises(core.ZerobusException) as info:
            asyncio.run(builder.build() if resume_id is None else builder.resume(resume_id))
        assert type(info.value) is core.ZerobusException
        assert PAT not in str(info.value)

    def test_proto_descriptor_reaches_network(self):
        from tests import row_pb2

        builder = (
            sync.ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
            .persistent_stream_builder()
            .table("c.s.t")
            .headers_provider(_Headers())
            .compiled_proto(row_pb2.DESCRIPTOR.serialized_pb)
            .recovery(False)
            .recovery_retries(0)
            .recovery_timeout_ms(1)
        )
        with pytest.raises(core.ZerobusException):
            builder.build()


class TestCreateRetriesAttempts:
    """`create_retries` decides how many times a refused first open is attempted.

    Reconnects are not involved: the stream is never established. Expected count: with
    `create_retries` unset, `recovery_retries` + 1 attempts while `recovery` is enabled
    and a single attempt while it is disabled; an explicit `create_retries=n` always
    means n + 1 attempts.
    """

    @staticmethod
    def _first_open_attempts(mode, configure, resume):
        with _RefusingEndpoint() as endpoint:
            sdk_cls = sync if mode == "sync" else aio
            sdk = sdk_cls.ZerobusSdk(f"http://127.0.0.1:{endpoint.port}", "http://127.0.0.1:1")
            builder = configure(sdk.persistent_stream_builder().table("c.s.t").headers_provider(_Headers()).json())
            builder.recovery_backoff_ms(1).recovery_timeout_ms(5000)
            with pytest.raises(core.ZerobusException):
                _open(mode, lambda: builder.resume("stream-1") if resume else builder.build())
            return endpoint.attempts

    @pytest.mark.parametrize(
        ("configure", "expected"),
        [
            # recovery on, unset: the first open follows recovery_retries (1 + 2 retries).
            (lambda b: b.recovery(True).recovery_retries(2), 3),
            # recovery off, unset: no first-open retry (today's behavior).
            (lambda b: b.recovery(False).recovery_retries(2), 1),
            # create_retries=0: a refused first open fails after one attempt, even with
            # recovery on and retries available.
            (lambda b: b.recovery(True).recovery_retries(5).create_retries(0), 1),
            # create_retries=n with recovery off: n retries despite recovery=False.
            (lambda b: b.recovery(False).recovery_retries(0).create_retries(2), 3),
        ],
        ids=["unset-recovery-on", "unset-recovery-off", "zero-overrides-recovery", "n-with-recovery-off"],
    )
    @pytest.mark.parametrize("resume", [False, True], ids=["build", "resume"])
    def test_first_open_attempts(self, mode, configure, expected, resume):
        assert self._first_open_attempts(mode, configure, resume) == expected


class TestOffsetIdSeed:
    """`offset_id_seed` is forwarded only when set, and only `build()` may use it.

    An unset seed must not reach the core: the resume cases of TestValidConfiguration and
    TestCreateRetriesAttempts would then fail before connecting.
    """

    @pytest.mark.parametrize("seed", [0, 1, 100, 2**62])
    def test_setter_accepts_range_and_returns_builder(self, sdk, seed):
        builder = sdk.persistent_stream_builder().table("c.s.t").oauth("id", "secret").json()
        assert builder.offset_id_seed(seed) is builder
        assert builder._settings["offset_id_seed"] == seed
        builder._native_args()

    @pytest.mark.parametrize("bad", [-1, 2**62 + 1, 2**70])
    def test_setter_rejects_out_of_range(self, sdk, bad):
        with pytest.raises(ValueError, match=re.escape(f"offset_id_seed must be from 0 to 2^62, got {bad}")):
            sdk.persistent_stream_builder().offset_id_seed(bad)

    @pytest.mark.parametrize("seed", [0, 5])
    def test_resume_rejects_any_seed(self, mode, seed):
        # The Rust core rejects before connecting, so the refused port is never reached.
        sdk_cls = sync if mode == "sync" else aio
        sdk = sdk_cls.ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
        builder = sdk.persistent_stream_builder().table("c.s.t").oauth("id", "secret").json().offset_id_seed(seed)
        with pytest.raises(core.NonRetriableException, match="applies only to build"):
            _open(mode, lambda: builder.resume("stream-1"))

    def test_build_with_seed_reaches_network(self, mode):
        # A seeded create passes validation alongside every other setter and reaches the
        # network; the refused port fails the open with the plain class, not a subclass.
        sdk_cls = sync if mode == "sync" else aio
        sdk = sdk_cls.ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
        builder = TestValidConfiguration._configured(sdk.persistent_stream_builder(), "headers_provider")
        builder.offset_id_seed(100)
        with pytest.raises(core.ZerobusException) as info:
            _open(mode, builder.build)
        assert type(info.value) is core.ZerobusException


class TestNativeValidation:
    """Checks the native layer enforces the same rules if called directly."""

    def test_rejects_out_of_range_seed_before_connecting(self):
        props = core.TableProperties("c.s.t")
        settings = core.PersistentStreamSettings(client_id="id", client_secret="secret", offset_id_seed=2**62 + 1)
        sdk = core.sync.ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
        with pytest.raises(
            core.NonRetriableException, match=re.escape(f"offset_id_seed must be from 0 to 2^62, got {2**62 + 1}")
        ):
            sdk.open_persistent_stream(props, settings)

    def test_rejects_seed_outside_i64_without_panicking(self):
        with pytest.raises(OverflowError):
            core.PersistentStreamSettings(client_id="id", client_secret="secret", offset_id_seed=2**70)

    def test_avro_is_rejected(self):
        schema = json.dumps({"type": "record", "name": "R", "fields": [{"name": "a", "type": "string"}]})
        props = core.TableProperties("c.s.t", None, schema)
        settings = core.PersistentStreamSettings(client_id="id", client_secret="secret")
        with pytest.raises(ValueError, match="Avro"):
            core.sync.ZerobusSdk(*SDK_ARGS).open_persistent_stream(props, settings)

    def test_requires_exactly_one_auth_method(self):
        props = core.TableProperties("c.s.t")
        sdk = core.sync.ZerobusSdk(*SDK_ARGS)
        for settings in (
            core.PersistentStreamSettings(),
            core.PersistentStreamSettings(client_id="id"),
            core.PersistentStreamSettings(client_id="id", client_secret="s", headers_provider=_Headers()),
            core.PersistentStreamSettings(personal_access_token=PAT, client_id="id", client_secret="s"),
            core.PersistentStreamSettings(personal_access_token=PAT, headers_provider=_Headers()),
        ):
            with pytest.raises(ValueError, match="exactly one authentication method"):
                sdk.open_persistent_stream(props, settings)

    def test_settings_provider_cycle_is_collected(self):
        provider = _Headers()
        ref = weakref.ref(provider)
        provider.settings = core.PersistentStreamSettings(headers_provider=provider)
        del provider
        gc.collect()
        assert ref() is None

    def test_settings_ack_callback_cycle_is_collected(self):
        callback = _Ack()
        ref = weakref.ref(callback)
        callback.settings = core.PersistentStreamSettings(client_id="id", client_secret="secret", ack_callback=callback)
        del callback
        gc.collect()
        assert ref() is None

    def test_stream_options_ack_callback_cycle_is_collected(self):
        callback = _Ack()
        ref = weakref.ref(callback)
        callback.options = core.StreamConfigurationOptions(ack_callback=callback)
        del callback
        gc.collect()
        assert ref() is None


class TestPublicSurface:
    def test_exports(self, mode):
        module = sync if mode == "sync" else aio
        assert module.PersistentStreamBuilder.__name__ == "PersistentStreamBuilder"
        if mode == "sync":
            assert module.PersistentStream is core.sync.PersistentStream
        else:
            # The async stream is a Python wrapper over the native class.
            assert module.PersistentStream is not core.aio.PersistentStream

    def test_async_stream_methods_are_coroutine_functions(self):
        # The native methods return futures, which asyncio.create_task rejects.
        for name in ("ingest_record_offset", "ingest_records_offset", "wait_for_offset", "flush", "close"):
            assert inspect.iscoroutinefunction(getattr(aio.PersistentStream, name)), name

    def test_stream_exposes_resume_api(self, mode):
        cls = (sync if mode == "sync" else aio).PersistentStream
        for name in (
            "stream_id",
            "resume_watermark",
            "is_closed",
            "ingest_record_offset",
            "ingest_records_offset",
            "wait_for_offset",
            "flush",
            "close",
        ):
            assert hasattr(cls, name), name

    def test_stream_has_no_unsupported_methods(self, mode):
        cls = (sync if mode == "sync" else aio).PersistentStream
        for name in ("ingest_record", "ingest_record_nowait", "ingest_records_nowait", "get_unacked_records"):
            assert not hasattr(cls, name), name
