"""Tests for the synchronous unary client (``create_unary_client``).

The dispatch tests use a fake native ``_inner``. The other tests use the built
extension and, where a request must reach a server, a local endpoint that answers
every request with a gRPC error status (``RefusingEndpoint``); no credentials or
real server are needed. The success path and the server round trip are covered by
the Rust core tests.
"""

import base64
import gc
import threading
import weakref

import pytest

from tests.retry_helpers import Headers, RefusingEndpoint
from tests.test_federated_exchange import CountingSupplier, MockTokenEndpoint
from zerobus import (
    FederatedToken,
    NonRetriableException,
    OAuthCredentials,
    PersonalAccessToken,
    RecordType,
    UnaryClient,
    UnaryClientOptions,
    UnaryIngestResult,
    ZerobusException,
    ZerobusSdk,
)
from zerobus import _zerobus_core as core

GRPC_INVALID_ARGUMENT = 3
GRPC_UNAVAILABLE = 14
TABLE = "cat.sch.tbl"
SECRET = "client-secret-value"


class _FakeInner:
    """Records the keyword arguments the wrapper passed to the native create."""

    def __init__(self):
        self.calls = []

    def create_unary_client(self, table_name, options, **kwargs):
        self.calls.append((table_name, options, kwargs))
        return object()


def _sdk_with_fake():
    sdk = ZerobusSdk(host="https://example", unity_catalog_url="https://example")
    fake = _FakeInner()
    sdk._inner = fake
    return sdk, fake


def _client(port, options=None, auth=None):
    sdk = ZerobusSdk(f"http://127.0.0.1:{port}", "http://127.0.0.1:1")
    return sdk.create_unary_client(TABLE, auth or Headers(), options)


def _fast_retries(**overrides):
    return UnaryClientOptions(recovery_retries=2, recovery_backoff_ms=1, **overrides)


def test_options_defaults_match_rust_core():
    options = UnaryClientOptions()
    assert options.recovery is True
    assert options.recovery_retries == 4
    assert options.recovery_backoff_ms == 2000
    assert options.server_lack_of_ack_timeout_ms == 60000
    assert options.max_ingest_payload_bytes == 10 * 1024 * 1024 - 64 * 1024
    assert options.record_type == RecordType.UNSPECIFIED


@pytest.mark.parametrize("name", ["server_lack_of_ack_timeout_ms", "max_ingest_payload_bytes"])
@pytest.mark.parametrize("value", [0, -1])
def test_create_rejects_non_positive_limits(name, value):
    sdk = ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
    with pytest.raises(ValueError, match=name):
        sdk.create_unary_client(TABLE, Headers(), UnaryClientOptions(**{name: value}))


@pytest.mark.parametrize("name", ["recovery_retries", "recovery_backoff_ms"])
def test_create_rejects_negative_retry_settings(name):
    sdk = ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
    with pytest.raises(ValueError, match=name):
        sdk.create_unary_client(TABLE, Headers(), UnaryClientOptions(**{name: -1}))


INT_OPTIONS = ["recovery_retries", "recovery_backoff_ms", "server_lack_of_ack_timeout_ms", "max_ingest_payload_bytes"]


@pytest.mark.parametrize("name", INT_OPTIONS)
@pytest.mark.parametrize("value", [True, False])
def test_int_options_reject_bool(name, value):
    with pytest.raises(TypeError) as info:
        UnaryClientOptions(**{name: value})
    assert str(info.value) == f"{name} must be an int, not bool"
    options = UnaryClientOptions()
    with pytest.raises(TypeError) as info:
        setattr(options, name, value)
    assert str(info.value) == f"{name} must be an int, not bool"
    assert getattr(options, name) == getattr(UnaryClientOptions(), name)


@pytest.mark.parametrize("name", INT_OPTIONS)
@pytest.mark.parametrize("value", [2**63, -(2**63) - 1, 2**64])
def test_int_options_reject_values_outside_64_bits(name, value):
    with pytest.raises(ValueError) as info:
        UnaryClientOptions(**{name: value})
    assert str(info.value) == f"{name} is out of range"
    options = UnaryClientOptions()
    with pytest.raises(ValueError) as info:
        setattr(options, name, value)
    assert str(info.value) == f"{name} is out of range"
    assert getattr(options, name) == getattr(UnaryClientOptions(), name)


@pytest.mark.parametrize("name", INT_OPTIONS)
def test_int_option_setters_store_ints(name):
    options = UnaryClientOptions()
    setattr(options, name, 7)
    assert getattr(options, name) == 7
    with pytest.raises(TypeError, match=name):
        setattr(options, name, "7")


@pytest.mark.parametrize("retries", [0, 2**32 - 1])
def test_retry_bounds_are_accepted(retries):
    sdk = ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
    assert isinstance(
        sdk.create_unary_client(TABLE, Headers(), UnaryClientOptions(recovery_retries=retries)), UnaryClient
    )


def test_retry_above_u32_is_rejected():
    sdk = ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
    with pytest.raises(ValueError, match="recovery_retries"):
        sdk.create_unary_client(TABLE, Headers(), UnaryClientOptions(recovery_retries=2**32))


@pytest.mark.parametrize("record_type", [RecordType.UNSPECIFIED, RecordType.JSON])
def test_create_accepts_json_record_types(record_type):
    sdk = ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
    assert isinstance(
        sdk.create_unary_client(TABLE, Headers(), UnaryClientOptions(record_type=record_type)), UnaryClient
    )


@pytest.mark.parametrize("record_type", [RecordType.PROTO, RecordType.AVRO])
def test_create_rejects_non_json_record_types(record_type):
    sdk = ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
    with pytest.raises(ValueError, match="record_type"):
        sdk.create_unary_client(TABLE, Headers(), UnaryClientOptions(record_type=record_type))


def test_auth_oauth_dispatch():
    sdk, fake = _sdk_with_fake()
    options = UnaryClientOptions(recovery_retries=7)
    sdk.create_unary_client(TABLE, OAuthCredentials("id", SECRET), options)
    assert fake.calls == [(TABLE, options, {"client_id": "id", "client_secret": SECRET})]


def test_auth_pat_dispatch():
    sdk, fake = _sdk_with_fake()
    sdk.create_unary_client(TABLE, PersonalAccessToken("dapi-token"))
    assert fake.calls == [(TABLE, None, {"personal_access_token": "dapi-token"})]


def test_native_oauth_uses_client_credentials():
    token_endpoint = MockTokenEndpoint()
    try:
        with RefusingEndpoint(GRPC_INVALID_ARGUMENT) as endpoint:
            sdk = ZerobusSdk(f"http://127.0.0.1:{endpoint.port}", token_endpoint.url)
            client = sdk.create_unary_client(
                TABLE, OAuthCredentials("oauth-client", SECRET), UnaryClientOptions(recovery=False)
            )
            with pytest.raises(NonRetriableException):
                client.ingest_records([{"id": 1}])
            assert endpoint.attempts == 1
            assert len(token_endpoint.requests) == 1
            request = token_endpoint.requests[0]
            assert request["form"]["grant_type"] == "client_credentials"
            scheme, encoded = request["headers"]["authorization"].split(" ", 1)
            assert scheme.lower() == "basic"
            assert base64.b64decode(encoded).decode().split(":", 1)[0] == "oauth-client"
    finally:
        token_endpoint.close()


def test_native_pat_skips_token_endpoint():
    token_endpoint = MockTokenEndpoint()
    try:
        with RefusingEndpoint(GRPC_INVALID_ARGUMENT) as endpoint:
            sdk = ZerobusSdk(f"http://127.0.0.1:{endpoint.port}", token_endpoint.url)
            client = sdk.create_unary_client(
                TABLE, PersonalAccessToken("dapi-token"), UnaryClientOptions(recovery=False)
            )
            with pytest.raises(NonRetriableException):
                client.ingest_records([{"id": 1}])
            assert endpoint.attempts == 1
            assert token_endpoint.requests == []
    finally:
        token_endpoint.close()


def test_auth_federated_dispatch():
    sdk, fake = _sdk_with_fake()
    sdk.create_unary_client(TABLE, FederatedToken(lambda: "jwt", databricks_client_id="sp-1"))
    ((_, _, kwargs),) = fake.calls
    assert kwargs["databricks_client_id"] == "sp-1"
    assert isinstance(kwargs["idp_supplier"], core.IdpSupplier)


def test_native_federated_client_keeps_supplier_after_gc():
    token_endpoint = MockTokenEndpoint()
    try:
        with RefusingEndpoint(GRPC_UNAVAILABLE) as endpoint:
            sdk = ZerobusSdk(f"http://127.0.0.1:{endpoint.port}", token_endpoint.url)
            supplier = CountingSupplier("unary-gc")
            supplier_ref = weakref.ref(supplier)
            auth = FederatedToken(supplier)
            client = sdk.create_unary_client(TABLE, auth, _fast_retries())
            del auth, supplier
            gc.collect()

            with pytest.raises(ZerobusException) as info:
                client.ingest_records([{"id": 1}])
            assert not isinstance(info.value, NonRetriableException)
            assert endpoint.attempts == 3
            retained_supplier = supplier_ref()
            assert retained_supplier is not None
            assert retained_supplier.calls == 1
            assert len(token_endpoint.requests) == 1
    finally:
        token_endpoint.close()


def test_federated_client_owner_cycle_is_collected():
    class Owner:
        def get_token(self):
            return "jwt"

    owner = Owner()
    ref = weakref.ref(owner)
    sdk = ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
    owner.client = sdk.create_unary_client(TABLE, FederatedToken(owner.get_token))
    del owner
    gc.collect()
    assert ref() is None


def test_auth_headers_provider_dispatch():
    sdk, fake = _sdk_with_fake()
    provider = Headers()
    sdk.create_unary_client(TABLE, provider)
    assert fake.calls == [(TABLE, None, {"headers_provider": provider})]


@pytest.mark.parametrize("auth", [None, "token", ("id", "secret"), {"client_id": "id"}, object()])
def test_auth_of_another_type_raises_value_error(auth):
    sdk, fake = _sdk_with_fake()
    with pytest.raises(ValueError, match="auth"):
        sdk.create_unary_client(TABLE, auth)
    assert fake.calls == []


@pytest.mark.parametrize("bad", ["", " ", "\t\r\n", None, 123])
def test_create_rejects_empty_or_non_string_table_name(bad):
    sdk, fake = _sdk_with_fake()
    with pytest.raises(ValueError) as info:
        sdk.create_unary_client(bad, Headers())
    assert str(info.value) == "table_name must be a non-empty string"
    assert fake.calls == []


def test_native_create_needs_exactly_one_auth_mode():
    native = core.sync.ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
    with pytest.raises(ValueError, match="exactly one"):
        native.create_unary_client(TABLE)
    with pytest.raises(ValueError, match="exactly one"):
        native.create_unary_client(TABLE, personal_access_token="dapi-token", headers_provider=Headers())


@pytest.mark.parametrize("name", ["client_id", "client_secret"])
@pytest.mark.parametrize("bad", ["", " ", "\t\r\n", None, b"secret-bytes", 123])
def test_oauth_credentials_reject_empty_or_non_string_values(name, bad):
    values = {"client_id": "id", "client_secret": SECRET}
    values[name] = bad
    with pytest.raises(ValueError) as info:
        OAuthCredentials(**values)
    assert str(info.value) == f"{name} must be a non-empty string"


def test_oauth_credentials_keep_surrounding_whitespace():
    auth = OAuthCredentials(" id ", " secret\t")
    assert auth.client_id == " id "
    assert auth.client_secret == " secret\t"


def test_unary_options_repr_shows_record_type_name():
    assert "record_type=RecordType.UNSPECIFIED" in repr(UnaryClientOptions())
    assert "record_type=RecordType.JSON" in repr(UnaryClientOptions(record_type=RecordType.JSON))


def test_oauth_credentials_repr_hides_secret():
    text = repr(OAuthCredentials("my-client-id", SECRET))
    assert "my-client-id" in text
    assert SECRET not in text


def test_ingest_validation_errors_name_the_record_index():
    with RefusingEndpoint() as endpoint:
        client = _client(endpoint.port, UnaryClientOptions(recovery=False))
        with pytest.raises(NonRetriableException, match="record 1"):
            client.ingest_records(['{"id": 1}', "{not json"])
        with pytest.raises(NonRetriableException, match="record 0"):
            client.ingest_records(["[1, 2]"])
        with pytest.raises(NonRetriableException, match="record 0"):
            client.ingest_record("[1, 2]")
        assert endpoint.attempts == 0


def test_ingest_rejects_batch_over_payload_limit_before_sending():
    with RefusingEndpoint() as endpoint:
        client = _client(endpoint.port, UnaryClientOptions(max_ingest_payload_bytes=10))
        with pytest.raises(NonRetriableException, match="record 0"):
            client.ingest_records([{"id": 1, "name": "longer than ten bytes"}])
        assert endpoint.attempts == 0


def _counting(records, most):
    """Yield `records`, counting how many the caller pulls.

    Pulling more than `most` fails the test at once, so a regression that reads
    on past the limit can't hang it.
    """
    pulled = []

    def gen():
        while True:
            if len(pulled) == most:
                raise AssertionError(f"pulled more than {most} records")
            pulled.append(None)
            yield records

    return gen(), pulled


def test_ingest_stops_a_batch_at_the_first_record_over_the_limit():
    # The body is the records joined into a JSON array: 4, 7, 10, then 13 bytes.
    records, pulled = _counting("{}", most=4)
    with RefusingEndpoint() as endpoint:
        client = _client(endpoint.port, UnaryClientOptions(max_ingest_payload_bytes=10))
        with pytest.raises(NonRetriableException) as info:
            client.ingest_records(records)
        assert endpoint.attempts == 0
    assert len(pulled) == 4
    assert str(info.value) == (
        "Invalid argument: Ingest payload too large: 13 bytes (the records joined into a "
        "JSON array) after record 3 exceeds the configured limit of 10 bytes."
    )


def test_ingest_sends_a_batch_exactly_at_the_limit():
    with RefusingEndpoint(GRPC_INVALID_ARGUMENT) as endpoint:
        client = _client(endpoint.port, UnaryClientOptions(recovery=False, max_ingest_payload_bytes=10))
        with pytest.raises(NonRetriableException) as info:
            client.ingest_records(["{}", "{}", "{}"])
        assert endpoint.attempts == 1
    assert "too large" not in str(info.value)


def test_ingest_converts_values_like_json_streams():
    with RefusingEndpoint(GRPC_INVALID_ARGUMENT) as endpoint:
        client = _client(endpoint.port, UnaryClientOptions(recovery=False))
        # A dict and a JSON string both reach the server; the endpoint then rejects them.
        with pytest.raises(NonRetriableException):
            client.ingest_records([{"id": 1}, '{"id": 2}'])
        with pytest.raises(TypeError):
            client.ingest_record(object())
        with pytest.raises(TypeError):
            client.ingest_records({"id": 1})
        circular = {}
        circular["self"] = circular
        with pytest.raises(ValueError, match="Circular reference"):
            client.ingest_record(circular)
        assert endpoint.attempts == 1


def test_empty_batch_sends_nothing():
    with RefusingEndpoint() as endpoint:
        client = _client(endpoint.port)
        assert isinstance(client.ingest_records([]), UnaryIngestResult)
        assert endpoint.attempts == 0


def test_terminal_server_status_is_not_retried():
    with RefusingEndpoint(GRPC_INVALID_ARGUMENT) as endpoint:
        client = _client(endpoint.port, _fast_retries())
        with pytest.raises(NonRetriableException):
            client.ingest_record({"id": 1})
        assert endpoint.attempts == 1


def test_retryable_server_status_is_retried_up_to_recovery_retries():
    with RefusingEndpoint(GRPC_UNAVAILABLE) as endpoint:
        client = _client(endpoint.port, _fast_retries())
        with pytest.raises(ZerobusException) as info:
            client.ingest_records([{"id": 1}])
        assert not isinstance(info.value, NonRetriableException)
        assert endpoint.attempts == 3


def test_recovery_off_sends_once():
    with RefusingEndpoint(GRPC_UNAVAILABLE) as endpoint:
        client = _client(endpoint.port, _fast_retries(recovery=False))
        with pytest.raises(ZerobusException):
            client.ingest_records([{"id": 1}])
        assert endpoint.attempts == 1


def test_headers_provider_is_called_on_every_attempt():
    class CountingHeaders(Headers):
        calls = 0

        def get_headers(self):
            self.calls += 1
            return super().get_headers()

    provider = CountingHeaders()
    with RefusingEndpoint(GRPC_UNAVAILABLE) as endpoint:
        client = _client(endpoint.port, _fast_retries(), provider)
        with pytest.raises(ZerobusException):
            client.ingest_record({"id": 1})
        assert endpoint.attempts == 3
    assert provider.calls == 3


def test_headers_provider_error_is_not_retried():
    class FailingHeaders(Headers):
        calls = 0

        def get_headers(self):
            self.calls += 1
            raise RuntimeError("token refresh failed")

    provider = FailingHeaders()
    with RefusingEndpoint(GRPC_UNAVAILABLE) as endpoint:
        client = _client(endpoint.port, _fast_retries(), provider)
        with pytest.raises(NonRetriableException, match="HeadersProvider"):
            client.ingest_record({"id": 1})
        assert endpoint.attempts == 0
    assert provider.calls == 1


def test_one_client_serves_two_threads_in_parallel():
    barrier = threading.Barrier(2, timeout=10)
    broken = []

    class MeetingHeaders(core.HeadersProvider):
        # Both calls must be inside get_headers() at the same time to pass the
        # barrier, which proves the calls run in parallel.
        def get_headers(self):
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                broken.append(True)
                raise
            return [("authorization", "Bearer token")]

    errors = []

    with RefusingEndpoint(GRPC_INVALID_ARGUMENT) as endpoint:
        client = _client(endpoint.port, UnaryClientOptions(recovery=False), MeetingHeaders())

        def send():
            try:
                client.ingest_record({"id": 1})
            except Exception as e:  # collected and checked below
                errors.append(e)

        threads = [threading.Thread(target=send) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        assert not any(thread.is_alive() for thread in threads)
        assert broken == []
        assert len(errors) == 2
        assert all(isinstance(e, NonRetriableException) for e in errors)
        assert endpoint.attempts == 2
