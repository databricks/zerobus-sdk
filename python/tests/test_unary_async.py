"""Async unary tests using the existing local gRPC and token endpoints."""

import asyncio
import base64
import gc
import os
import threading
import weakref

import pytest

from tests.retry_helpers import Headers, RefusingEndpoint
from tests.test_federated_exchange import CountingSupplier, MockTokenEndpoint
from zerobus import FederatedToken, OAuthCredentials, PersonalAccessToken, RecordType
from zerobus import _zerobus_core as core
from zerobus.sdk.aio import (
    NonRetriableException,
    UnaryClient,
    UnaryClientOptions,
    UnaryIngestResult,
    ZerobusException,
    ZerobusSdk,
)

pytestmark = pytest.mark.asyncio
TABLE = "cat.sch.tbl"


class FakeInner:
    def __init__(self):
        self.calls = []

    async def create_unary_client(self, table_name, options, **kwargs):
        self.calls.append((table_name, options, kwargs))
        return object()


def sdk_with_fake():
    sdk = ZerobusSdk("https://example", "https://example")
    sdk._inner = FakeInner()
    return sdk


async def make_client(port, options=None, auth=None):
    sdk = ZerobusSdk(f"http://127.0.0.1:{port}", "http://127.0.0.1:1")
    return await sdk.create_unary_client(TABLE, auth or Headers(), options)


def fast_retries(**overrides):
    return UnaryClientOptions(recovery_retries=2, recovery_backoff_ms=1, **overrides)


@pytest.mark.parametrize(
    "auth, expected",
    [
        (OAuthCredentials("id", "secret"), {"client_id": "id", "client_secret": "secret"}),
        (PersonalAccessToken("token"), {"personal_access_token": "token"}),
    ],
)
async def test_auth_dispatch(auth, expected):
    sdk = sdk_with_fake()
    options = UnaryClientOptions(recovery_retries=7)
    client = await sdk.create_unary_client(TABLE, auth, options)
    assert isinstance(client, UnaryClient)
    assert sdk._inner.calls == [(TABLE, options, expected)]


async def test_headers_and_federated_dispatch():
    sdk = sdk_with_fake()
    provider = Headers()
    await sdk.create_unary_client(TABLE, provider)
    assert sdk._inner.calls[-1] == (TABLE, None, {"headers_provider": provider})
    auth = FederatedToken(lambda: "jwt", databricks_client_id="sp-1")
    await sdk.create_unary_client(TABLE, auth)
    first = sdk._inner.calls[-1][2]
    await sdk.create_unary_client(TABLE, auth)
    second = sdk._inner.calls[-1][2]
    assert first["databricks_client_id"] == "sp-1"
    assert isinstance(first["idp_supplier"], core.IdpSupplier)
    assert first["idp_supplier"] is not second["idp_supplier"]


@pytest.mark.parametrize("auth", [None, "token", ("id", "secret"), {}, object()])
async def test_wrong_auth_type(auth):
    sdk = sdk_with_fake()
    with pytest.raises(ValueError):
        await sdk.create_unary_client(TABLE, auth)
    assert sdk._inner.calls == []


# Option values, retry bounds and record_type rules are covered by the sync tests in
# test_unary.py; both creates share one native build path (prepare_unary_client in
# python/rust/src/unary.rs). These cases check only that the error reaches the await.
async def test_invalid_option_raises_at_await():
    with pytest.raises(ValueError, match="server_lack_of_ack_timeout_ms"):
        await make_client(1, UnaryClientOptions(server_lack_of_ack_timeout_ms=0))


async def test_non_json_record_type_raises_at_await():
    with pytest.raises(ValueError, match="record_type"):
        await make_client(1, UnaryClientOptions(record_type=RecordType.PROTO))


@pytest.mark.parametrize("bad", ["", " ", None])
async def test_create_rejects_empty_table_name(bad):
    sdk = sdk_with_fake()
    with pytest.raises(ValueError) as info:
        await sdk.create_unary_client(bad, Headers())
    assert str(info.value) == "table_name must be a non-empty string"
    assert sdk._inner.calls == []


async def test_native_create_maps_invalid_table_error():
    native = core.aio.ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
    with pytest.raises(NonRetriableException):
        await native.create_unary_client("", headers_provider=Headers())


async def test_native_auth_modes():
    # The sync test_native_create_needs_exactly_one_auth_mode covers the other cases.
    native = core.aio.ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
    with pytest.raises(ValueError):
        await native.create_unary_client(TABLE, personal_access_token="token", headers_provider=Headers())


async def test_record_validation_and_payload_limit_before_send():
    with RefusingEndpoint() as endpoint:
        client = await make_client(endpoint.port)
        with pytest.raises(NonRetriableException, match="record 1"):
            await client.ingest_records(['{"id": 1}', "{not json"])
        with pytest.raises(NonRetriableException, match="record 0"):
            await client.ingest_record("[1, 2]")
        client = await make_client(endpoint.port, UnaryClientOptions(max_ingest_payload_bytes=10))
        with pytest.raises(NonRetriableException, match="record 0"):
            await client.ingest_records([{"name": "longer than ten bytes"}])
        with pytest.raises(TypeError):
            await client.ingest_records({"id": 1})
        with pytest.raises(TypeError):
            await client.ingest_record(object())
        assert endpoint.attempts == 0


async def test_empty_batch():
    with RefusingEndpoint() as endpoint:
        client = await make_client(endpoint.port)
        assert isinstance(await client.ingest_records([]), UnaryIngestResult)
        assert endpoint.attempts == 0


# The attempt counts per status are covered by test_terminal_retryable_and_recovery_off.
@pytest.mark.parametrize("method, records", [("ingest_records", [{"id": 1}]), ("ingest_record", {"id": 1})])
async def test_ingest_works_with_create_task(method, records):
    with RefusingEndpoint(3) as endpoint:
        client = await make_client(endpoint.port, fast_retries())
        assert isinstance(client, UnaryClient)
        task = asyncio.create_task(getattr(client, method)(records))
        with pytest.raises(NonRetriableException):
            await task
        assert endpoint.attempts == 1


CIRCULAR = {}
CIRCULAR["self"] = CIRCULAR


@pytest.mark.parametrize(
    "method, records, exception",
    [
        ("ingest_records", {"id": 1}, TypeError),
        ("ingest_record", object(), TypeError),
        ("ingest_record", CIRCULAR, ValueError),
    ],
)
async def test_record_conversion_waits_until_coroutine_runs(method, records, exception):
    with RefusingEndpoint() as endpoint:
        client = await make_client(endpoint.port)
        pending = getattr(client, method)(records)
        assert endpoint.attempts == 0
        with pytest.raises(exception):
            await pending
        assert endpoint.attempts == 0


async def test_batch_conversion_errors_name_record_index_and_keep_cause():
    cases = [
        ([{"id": 1}, object()], TypeError, 1, "Object of type object is not JSON serializable"),
        (iter([{"id": 1}, {"id": 2}, object()]), TypeError, 2, "Object of type object is not JSON serializable"),
        ([{"id": 1}, CIRCULAR], ValueError, 1, "Circular reference detected"),
        (iter([{"id": 1}, CIRCULAR]), ValueError, 1, "Circular reference detected"),
    ]
    with RefusingEndpoint() as endpoint:
        client = await make_client(endpoint.port, UnaryClientOptions(recovery=False))
        for records, expected_type, index, detail in cases:
            with pytest.raises(expected_type) as info:
                await client.ingest_records(records)
            exc = info.value
            assert type(exc) is expected_type
            assert str(exc) == f"record {index}: {detail}"
            assert type(exc.__cause__) is expected_type
            assert str(exc.__cause__) == detail
        assert endpoint.attempts == 0


@pytest.mark.parametrize(
    "status, options, exception, attempts",
    [
        (3, fast_retries(), NonRetriableException, 1),
        (14, fast_retries(), ZerobusException, 3),
        (14, fast_retries(recovery=False), ZerobusException, 1),
    ],
)
async def test_terminal_retryable_and_recovery_off(status, options, exception, attempts):
    with RefusingEndpoint(status) as endpoint:
        client = await make_client(endpoint.port, options)
        with pytest.raises(exception) as info:
            await client.ingest_records([{"id": 1}])
        if status == 14:
            assert not isinstance(info.value, NonRetriableException)
        assert endpoint.attempts == attempts


async def test_headers_called_each_attempt():
    class CountingHeaders(Headers):
        calls = 0

        def get_headers(self):
            self.calls += 1
            return super().get_headers()

    provider = CountingHeaders()
    with RefusingEndpoint(14) as endpoint:
        client = await make_client(endpoint.port, fast_retries(), provider)
        with pytest.raises(ZerobusException):
            await client.ingest_record({"id": 1})
        assert endpoint.attempts == provider.calls == 3


async def test_headers_error_is_not_retried():
    class FailingHeaders(Headers):
        calls = 0

        def get_headers(self):
            self.calls += 1
            raise RuntimeError("token refresh failed")

    provider = FailingHeaders()
    with RefusingEndpoint(14) as endpoint:
        client = await make_client(endpoint.port, fast_retries(), provider)
        with pytest.raises(NonRetriableException, match="HeadersProvider"):
            await client.ingest_record({"id": 1})
        assert endpoint.attempts == 0
    assert provider.calls == 1


def _runtime_workers():
    # tokio sizes its worker pool from TOKIO_WORKER_THREADS, else from the CPUs
    # this process may use, not from all host CPUs. This checks the CPU affinity;
    # a cgroup CPU quota can lower the count further.
    if os.environ.get("TOKIO_WORKER_THREADS"):
        return int(os.environ["TOKIO_WORKER_THREADS"])
    if hasattr(os, "sched_getaffinity"):
        return len(os.sched_getaffinity(0))
    return os.cpu_count() or 1


@pytest.mark.skipif(_runtime_workers() < 2, reason="needs two runtime worker threads")
async def test_one_client_serves_two_tasks_in_parallel():
    barrier = threading.Barrier(2, timeout=10)
    broken = []

    class MeetingHeaders(Headers):
        # Async calls run get_headers() on the runtime's worker threads. Both
        # calls must be inside it at the same time to pass the barrier, which
        # proves the calls run in parallel.
        def get_headers(self):
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                broken.append(True)
                raise
            return super().get_headers()

    with RefusingEndpoint(3) as endpoint:
        client = await make_client(endpoint.port, UnaryClientOptions(recovery=False), MeetingHeaders())
        results = await asyncio.gather(
            client.ingest_record({"id": 1}), client.ingest_record({"id": 2}), return_exceptions=True
        )
        assert broken == []
        assert all(isinstance(r, NonRetriableException) for r in results)
        assert endpoint.attempts == 2


@pytest.mark.parametrize("async_supplier", [False, True])
@pytest.mark.parametrize("client_lifetime", ["retained", "wrapper_pending", "native_pending"])
@pytest.mark.parametrize("method, records", [("ingest_records", [{"id": 1}]), ("ingest_record", {"id": 1})])
async def test_native_federated_supplier_survives_gc(async_supplier, client_lifetime, method, records):
    class AsyncSupplier(CountingSupplier):
        async def __call__(self):
            return super().__call__()

    token_endpoint = MockTokenEndpoint()
    try:
        with RefusingEndpoint(14) as endpoint:
            sdk = ZerobusSdk(f"http://127.0.0.1:{endpoint.port}", token_endpoint.url)
            supplier = (AsyncSupplier if async_supplier else CountingSupplier)("unary-gc")
            supplier_ref = weakref.ref(supplier)
            auth = FederatedToken(supplier)
            client = await sdk.create_unary_client(TABLE, auth, fast_retries())
            assert isinstance(client, UnaryClient)
            assert isinstance(client._inner, core.aio.UnaryClient)
            del auth, supplier
            if client_lifetime != "retained":
                # The wrapper coroutine keeps the wrapper alive. The native future
                # must also keep the holder alive after the native client is dropped.
                caller = client if client_lifetime == "wrapper_pending" else client._inner
                pending = getattr(caller, method)(records)
                del caller, client
            gc.collect()
            assert supplier_ref() is not None
            with pytest.raises(ZerobusException) as info:
                if client_lifetime == "retained":
                    await getattr(client, method)(records)
                else:
                    await pending
            assert not isinstance(info.value, NonRetriableException)
            assert endpoint.attempts == 3
            if client_lifetime == "retained":
                assert supplier_ref().calls == 1
            assert len(token_endpoint.requests) == 1
    finally:
        token_endpoint.close()


async def test_federated_client_owner_cycle_is_collected():
    class Owner:
        def get_token(self):
            return "jwt"

    owner = Owner()
    ref = weakref.ref(owner)
    sdk = ZerobusSdk("http://127.0.0.1:1", "http://127.0.0.1:1")
    owner.client = await sdk.create_unary_client(TABLE, FederatedToken(owner.get_token))
    assert isinstance(owner.client, UnaryClient)
    assert isinstance(owner.client._inner, core.aio.UnaryClient)
    del owner
    # The async runtime may drop its reference to the create result off the GIL,
    # which defers the decref; poll with a bound until the cycle is collectable.
    for _ in range(500):
        await asyncio.sleep(0.01)
        gc.collect()
        if ref() is None:
            break
    assert ref() is None


async def test_native_oauth_uses_client_credentials():
    token_endpoint = MockTokenEndpoint()
    try:
        with RefusingEndpoint(3) as endpoint:
            sdk = ZerobusSdk(f"http://127.0.0.1:{endpoint.port}", token_endpoint.url)
            client = await sdk.create_unary_client(
                TABLE, OAuthCredentials("oauth-client", "client-secret-value"), UnaryClientOptions(recovery=False)
            )
            with pytest.raises(NonRetriableException):
                await client.ingest_records([{"id": 1}])
            assert endpoint.attempts == 1
            assert len(token_endpoint.requests) == 1
            request = token_endpoint.requests[0]
            assert request["form"]["grant_type"] == "client_credentials"
            scheme, encoded = request["headers"]["authorization"].split(" ", 1)
            assert scheme.lower() == "basic"
            assert base64.b64decode(encoded).decode().split(":", 1)[0] == "oauth-client"
    finally:
        token_endpoint.close()


async def test_native_pat_skips_token_endpoint():
    token_endpoint = MockTokenEndpoint()
    try:
        with RefusingEndpoint(3) as endpoint:
            sdk = ZerobusSdk(f"http://127.0.0.1:{endpoint.port}", token_endpoint.url)
            client = await sdk.create_unary_client(
                TABLE, PersonalAccessToken("dapi-token"), UnaryClientOptions(recovery=False)
            )
            with pytest.raises(NonRetriableException):
                await client.ingest_records([{"id": 1}])
            assert endpoint.attempts == 1
            assert token_endpoint.requests == []
    finally:
        token_endpoint.close()
