"""Exception mapping: ZerobusException vs NonRetriableException.

These tests hit native `map_error` without a live Zerobus server. Fatal Rust
errors (`is_retryable() == false`) must raise NonRetriableException; retryable
ones must raise the base ZerobusException, not the subclass.
"""

import asyncio
import unittest

from zerobus import (
    FederatedToken,
    HeadersProvider,
    NonRetriableException,
    PersonalAccessToken,
    StreamConfigurationOptions,
    TableProperties,
    ZerobusException,
)
from zerobus import _zerobus_core as core
from zerobus.sdk import ZerobusSdk as SyncSdk
from zerobus.sdk.aio import ZerobusSdk as AsyncSdk
from zerobus.sdk.aio import get_token as get_token_async
from zerobus.sdk.sync import get_token

HOST = "https://workspace.zerobus.cloud.databricks.com"
UC = "https://workspace.cloud.databricks.com"
# Connection refused without hanging on recovery retries.
LOCAL_REFUSED = "http://127.0.0.1:1"
NO_RECOVERY = StreamConfigurationOptions(recovery=False)
# A lone surrogate is decoded as U+FFFD (bytes EF BF BD), which the core rejects.
SURROGATE_PRODUCER_ID_MESSAGE = (
    "Invalid argument: producer_id contains the byte 0xef; "
    "only ASCII letters, digits and !#$%&'*+-.^_`|~/ are allowed."
)
NON_ASCII_APPLICATION_NAME_MESSAGE = (
    "Invalid argument: application_name contains the non-ASCII byte 0xc3; it must be ASCII "
    "when producer_id is set, because the server drops a non-ASCII user-agent."
)
SURROGATE_APPLICATION_NAME_MESSAGE = (
    "Invalid argument: application_name contains the non-ASCII byte 0xef; it must be ASCII "
    "when producer_id is set, because the server drops a non-ASCII user-agent."
)


def _sync_sdk():
    return SyncSdk(HOST, UC)


class DummyHeaders(HeadersProvider):
    def get_headers(self):
        return [("authorization", "Bearer test")]


class TestExceptionHierarchy(unittest.TestCase):
    def test_non_retriable_is_subclass(self):
        self.assertTrue(issubclass(NonRetriableException, ZerobusException))

    def test_bare_zerobus_exception_catches_non_retriable(self):
        try:
            raise NonRetriableException("fatal")
        except ZerobusException as e:
            self.assertIsInstance(e, NonRetriableException)
        else:
            self.fail("NonRetriableException must be caught by except ZerobusException")


class TestNonRetriableMapping(unittest.TestCase):
    def _assert_non_retriable(self, fn):
        with self.assertRaises(NonRetriableException) as ctx:
            fn()
        self.assertIsInstance(ctx.exception, ZerobusException)
        return ctx.exception

    def test_invalid_application_name_sync(self):
        self._assert_non_retriable(lambda: SyncSdk(HOST, UC, application_name="bad\nname"))

    def test_invalid_application_name_async(self):
        self._assert_non_retriable(lambda: AsyncSdk(HOST, UC, application_name="bad\nname"))

    def test_invalid_producer_id_sync(self):
        exc = self._assert_non_retriable(lambda: SyncSdk(HOST, UC, producer_id="team a"))
        self.assertIn("producer_id", str(exc))

    def test_invalid_producer_id_async(self):
        exc = self._assert_non_retriable(lambda: AsyncSdk(HOST, UC, producer_id="team a"))
        self.assertIn("producer_id", str(exc))

    def test_producer_id_with_non_ascii_application_name_sync(self):
        exc = self._assert_non_retriable(
            lambda: SyncSdk(HOST, UC, application_name="café/1.0", producer_id="orders-writer")
        )
        self.assertEqual(str(exc), NON_ASCII_APPLICATION_NAME_MESSAGE)

    def test_producer_id_with_non_ascii_application_name_async(self):
        exc = self._assert_non_retriable(
            lambda: AsyncSdk(HOST, UC, application_name="café/1.0", producer_id="orders-writer")
        )
        self.assertEqual(str(exc), NON_ASCII_APPLICATION_NAME_MESSAGE)

    def test_producer_id_with_lone_surrogate_sync(self):
        exc = self._assert_non_retriable(lambda: SyncSdk(HOST, UC, producer_id="team\udcff"))
        self.assertEqual(str(exc), SURROGATE_PRODUCER_ID_MESSAGE)

    def test_producer_id_with_lone_surrogate_async(self):
        exc = self._assert_non_retriable(lambda: AsyncSdk(HOST, UC, producer_id="team\udcff"))
        self.assertEqual(str(exc), SURROGATE_PRODUCER_ID_MESSAGE)

    def test_lone_surrogate_in_constructor_strings_is_replaced(self):
        for sdk_class in (SyncSdk, AsyncSdk):
            for args, kwargs in [
                ((HOST, "https://ws\udcff.example"), {}),
                ((HOST, UC), {"application_name": "my-app\udcff"}),
            ]:
                with self.subTest(sdk=sdk_class.__module__, args=args, kwargs=kwargs):
                    sdk_class(*args, **kwargs)

    def test_lone_surrogate_host_fails_at_stream_creation(self):
        host = "https://ws\udcff.zerobus.example"
        options = StreamConfigurationOptions(recovery=False, create_retries=0)
        table = TableProperties("catalog.schema.table")
        sdk = SyncSdk(host, UC)
        with self.assertRaises(NonRetriableException) as ctx:
            sdk.create_stream(table_properties=table, options=options, headers_provider=DummyHeaders())
        self.assertIn("ws\ufffd.zerobus.example", str(ctx.exception))

        async def run():
            sdk = AsyncSdk(host, UC)
            with self.assertRaises(NonRetriableException) as ctx:
                await sdk.create_stream(table_properties=table, options=options, headers_provider=DummyHeaders())
            self.assertIn("ws\ufffd.zerobus.example", str(ctx.exception))

        asyncio.run(run())

    def test_lone_surrogate_workspace_url_fails_at_token_fetch(self):
        sdk = SyncSdk(HOST, LOCAL_REFUSED + "\udcff")
        table = TableProperties("catalog.schema.table")
        with self.assertRaises(ZerobusException):
            sdk.create_stream("id", "secret", table, NO_RECOVERY)

        async def run():
            sdk = AsyncSdk(HOST, LOCAL_REFUSED + "\udcff")
            with self.assertRaises(ZerobusException):
                await sdk.create_stream("id", "secret", table, NO_RECOVERY)

        asyncio.run(run())

    def test_table_properties_replaces_each_surrogate(self):
        properties = TableProperties("c.s.\udcff\ud800\U0001f600")
        self.assertEqual(properties.table_name, "c.s.\ufffd\ufffd\U0001f600")
        self.assertIsNone(TableProperties("c.s.t", avro_schema=None).avro_schema)

        class StringSubclass(str):
            def encode(self, *args, **kwargs):
                raise AssertionError("subclass encode must not be called")

        self.assertEqual(TableProperties(StringSubclass("c.s.\udcff")).table_name, "c.s.\ufffd")

    def test_avro_schema_rejects_lone_surrogates(self):
        # The schema defines record values, so it is not read lossily.
        schema = '{"type": "record", "name": "r", "fields": [{"name": "s", "type": "string", "default": "a\udcffb"}]}'
        with self.assertRaises(ValueError) as ctx:
            TableProperties("c.s.t", avro_schema=schema)
        self.assertEqual(str(ctx.exception), "avro_schema must be valid UTF-8: it contains a lone surrogate")
        self.assertIsInstance(ctx.exception.__cause__, UnicodeEncodeError)

    def test_converted_arguments_still_reject_non_strings(self):
        for call in (
            lambda: TableProperties(1),
            lambda: TableProperties("c.s.t", avro_schema=1),
            lambda: SyncSdk(1, UC),
            lambda: AsyncSdk(HOST, UC, application_name=1),
            lambda: core.PersistentStreamSettings(client_id=1),
        ):
            with self.subTest(call=call), self.assertRaises(TypeError):
                call()
        core.PersistentStreamSettings(client_id=None, client_secret=None, personal_access_token=None)

    def test_lone_surrogates_in_persistent_settings(self):
        core.PersistentStreamSettings(client_id="id\udcff", client_secret="secret\udcff")
        core.PersistentStreamSettings(personal_access_token="token\udcff")

    def test_lone_surrogate_in_persistent_resume_id(self):
        table = TableProperties("catalog.schema.table")
        settings = core.PersistentStreamSettings(headers_provider=DummyHeaders(), recovery=False, create_retries=0)
        host = "https://ws\udcff.zerobus.example"
        sdk = core.sync.ZerobusSdk(host, UC)
        with self.assertRaises(ZerobusException):
            sdk.open_persistent_stream(table, settings, "stream\udcff")

        async def run():
            sdk = core.aio.ZerobusSdk(host, UC)
            with self.assertRaises(ZerobusException):
                await sdk.open_persistent_stream(table, settings, "stream\udcff")

        asyncio.run(run())

    def test_lone_surrogates_in_token_fetch_arguments(self):
        base = [LOCAL_REFUSED, "catalog.schema.table", "id", "secret", "workspace"]
        for index in range(len(base)):
            args = base.copy()
            args[index] += "\udcff"
            with self.subTest(mode="sync", argument=index), self.assertRaises(ZerobusException):
                get_token(*args)

        async def run():
            for index in range(len(base)):
                args = base.copy()
                args[index] += "\udcff"
                with self.subTest(mode="async", argument=index), self.assertRaises(ZerobusException):
                    await get_token_async(*args)

        asyncio.run(run())

    def test_lone_surrogates_in_stream_credentials(self):
        table = TableProperties("catalog.schema.table")
        sdk = SyncSdk(LOCAL_REFUSED, LOCAL_REFUSED)
        for client_id, secret in (("id\udcff", "secret"), ("id", "secret\udcff")):
            with self.subTest(mode="sync", client_id=client_id), self.assertRaises(ZerobusException):
                sdk.create_stream(client_id, secret, table, NO_RECOVERY)

        async def run():
            sdk = AsyncSdk(LOCAL_REFUSED, LOCAL_REFUSED)
            for client_id, secret in (("id\udcff", "secret"), ("id", "secret\udcff")):
                with self.subTest(mode="async", client_id=client_id), self.assertRaises(ZerobusException):
                    await sdk.create_stream(client_id, secret, table, NO_RECOVERY)

        asyncio.run(run())

    def test_lone_surrogates_in_unary_arguments(self):
        host = "https://ws\udcff.zerobus.example"
        inputs = (
            ("c.s.\udcff", {"headers_provider": DummyHeaders()}),
            ("c.s.t", {"client_id": "id\udcff", "client_secret": "secret"}),
            ("c.s.t", {"client_id": "id", "client_secret": "secret\udcff"}),
            ("c.s.t", {"personal_access_token": "token\udcff"}),
        )
        sdk = core.sync.ZerobusSdk(host, UC)
        for table, kwargs in inputs:
            with self.subTest(mode="sync", table=table, kwargs=kwargs), self.assertRaises(ZerobusException):
                sdk.create_unary_client(table, **kwargs)

        async def run():
            sdk = core.aio.ZerobusSdk(host, UC)
            for table, kwargs in inputs:
                with self.subTest(mode="async", table=table, kwargs=kwargs), self.assertRaises(ZerobusException):
                    await sdk.create_unary_client(table, **kwargs)

        asyncio.run(run())

    def test_lone_surrogate_in_pat_stream_token(self):
        table = TableProperties("catalog.schema.table")
        auth = PersonalAccessToken("token\udcff")
        sdk = SyncSdk(LOCAL_REFUSED, LOCAL_REFUSED)
        with self.subTest(mode="sync"), self.assertRaises(ZerobusException):
            sdk.create_stream(table_properties=table, auth=auth, options=NO_RECOVERY)

        async def run():
            sdk = AsyncSdk(LOCAL_REFUSED, LOCAL_REFUSED)
            with self.subTest(mode="async"), self.assertRaises(ZerobusException):
                await sdk.create_stream(table_properties=table, auth=auth, options=NO_RECOVERY)

        asyncio.run(run())

    def test_lone_surrogate_in_arrow_headers_provider_table(self):
        args = ("c.s.\udcff", b"not-ipc", DummyHeaders())
        with self.subTest(mode="sync"), self.assertRaises(ZerobusException):
            core.sync.ZerobusSdk(HOST, UC).create_arrow_stream_with_headers_provider(*args)

        async def run():
            sdk = core.aio.ZerobusSdk(HOST, UC)
            with self.subTest(mode="async"), self.assertRaises(ZerobusException):
                await sdk.create_arrow_stream_with_headers_provider(*args)

        asyncio.run(run())

    def test_json_str_record_with_lone_surrogate_raises_value_error(self):
        # The unary client sends nothing until a call, and the record is read first.
        # A batch names the record's zero-based index, for a list and any other iterable.
        record = '{"name": "caf\udce9"}'
        message = "JSON record must be valid UTF-8: it contains a lone surrogate"
        cases = (
            ("single", lambda client: client.ingest_record(record), message),
            ("list", lambda client: client.ingest_records([{"name": "ok"}, record]), "record 1: " + message),
            (
                "iterable",
                lambda client: client.ingest_records(iter([{"name": "ok"}, {}, record])),
                "record 2: " + message,
            ),
        )

        def check(error, expected):
            self.assertEqual(str(error), expected)
            self.assertIsInstance(error.__cause__, UnicodeEncodeError)

        client = core.sync.ZerobusSdk(HOST, UC).create_unary_client("c.s.t", headers_provider=DummyHeaders())
        for name, call, expected in cases:
            with self.subTest(mode="sync", call=name), self.assertRaises(ValueError) as ctx:
                call(client)
            check(ctx.exception, expected)

        async def run():
            sdk = core.aio.ZerobusSdk(HOST, UC)
            client = await sdk.create_unary_client("c.s.t", headers_provider=DummyHeaders())
            for name, call, expected in cases:
                with self.subTest(mode="async", call=name), self.assertRaises(ValueError) as ctx:
                    await call(client)
                check(ctx.exception, expected)

        asyncio.run(run())

    def test_lone_surrogates_in_arrow_arguments(self):
        sdk = core.sync.ZerobusSdk(HOST, UC)
        args = ("c.s.\udcff", b"not-ipc", "id\udcff", "secret\udcff")
        with self.assertRaises(ZerobusException):
            sdk.create_arrow_stream(*args)

        async def run():
            sdk = core.aio.ZerobusSdk(HOST, UC)
            with self.assertRaises(ZerobusException):
                await sdk.create_arrow_stream(*args)

        asyncio.run(run())

    def test_application_name_with_lone_surrogate_and_producer_id(self):
        for sdk_class in (SyncSdk, AsyncSdk):
            with self.subTest(sdk=sdk_class.__module__):
                exc = self._assert_non_retriable(
                    lambda: sdk_class(HOST, UC, application_name="my-app\udcff", producer_id="w")
                )
                self.assertEqual(str(exc), SURROGATE_APPLICATION_NAME_MESSAGE)

    def test_empty_table_name_on_create_stream(self):
        sdk = _sync_sdk()
        self._assert_non_retriable(lambda: sdk.create_stream("id", "secret", TableProperties(""), NO_RECOVERY))

    def test_invalid_table_name_on_create_stream(self):
        sdk = _sync_sdk()
        self._assert_non_retriable(
            lambda: sdk.create_stream("id", "secret", TableProperties("not-three-parts"), NO_RECOVERY)
        )

    def test_invalid_arrow_ipc_schema(self):
        sdk = core.sync.ZerobusSdk(HOST, UC)
        self._assert_non_retriable(lambda: sdk.create_arrow_stream("catalog.schema.table", b"not-ipc", "id", "secret"))

    def test_federated_non_string_callback_is_non_retriable(self):
        # A federated IdP callback that returns a non-string is caller misuse:
        # retrying cannot fix it, so it must be non-retriable. The supplier fails
        # during minting, before any network, so no live server is needed.
        sdk = _sync_sdk()
        self._assert_non_retriable(
            lambda: sdk.create_stream(
                table_properties=TableProperties("catalog.schema.table"),
                options=NO_RECOVERY,
                auth=FederatedToken(idp_token_supplier=lambda: 123),
            )
        )

    def test_federated_non_callable_supplier_is_non_retriable(self):
        # A supplier that is not callable at all (here a string) is a config
        # mistake a retry cannot fix, so it must be non-retriable rather than a
        # retryable token-fetch failure. It fails when minting is attempted,
        # before any network, so no live server is needed.
        sdk = _sync_sdk()
        self._assert_non_retriable(
            lambda: sdk.create_stream(
                table_properties=TableProperties("catalog.schema.table"),
                options=NO_RECOVERY,
                auth=FederatedToken(idp_token_supplier="not-callable"),
            )
        )

    def test_sync_sdk_rejects_async_supplier_under_running_loop(self):
        # Regression for the notebook hang: even with an asyncio loop already
        # running, the sync SDK must reject an async (awaitable) supplier as
        # non-retriable misuse rather than scheduling it on a loop its block_on
        # never drives (which would hang). Fails during minting, before network.
        async def supplier():
            return "tok"

        async def run():
            sdk = _sync_sdk()
            sdk.create_stream(
                table_properties=TableProperties("catalog.schema.table"),
                options=NO_RECOVERY,
                auth=FederatedToken(idp_token_supplier=supplier),
            )

        with self.assertRaises(NonRetriableException):
            asyncio.run(run())

    def test_rejected_async_supplier_closes_its_coroutine(self):
        # N4: when the sync SDK rejects an async callback, it has already called the
        # callback and holds the resulting coroutine. It must close() that coroutine
        # before returning the misuse error, or CPython emits a
        # "coroutine ... was never awaited" RuntimeWarning when the coroutine is
        # collected. This asserts no such warning is produced.
        import gc
        import warnings

        async def supplier():
            return "tok"

        async def run():
            sdk = _sync_sdk()
            sdk.create_stream(
                table_properties=TableProperties("catalog.schema.table"),
                options=NO_RECOVERY,
                auth=FederatedToken(idp_token_supplier=supplier),
            )

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            with self.assertRaises(NonRetriableException):
                asyncio.run(run())
            gc.collect()  # force collection of any un-awaited coroutine

        never_awaited = [w for w in caught if "never awaited" in str(w.message)]
        self.assertEqual(
            never_awaited,
            [],
            f"the rejected coroutine must be closed: {[str(w.message) for w in never_awaited]}",
        )

    def test_async_empty_table_name(self):
        sdk = AsyncSdk(HOST, UC)

        async def _create():
            await sdk.create_stream("id", "secret", TableProperties(""), NO_RECOVERY)

        with self.assertRaises(NonRetriableException) as ctx:
            asyncio.run(_create())
        self.assertIsInstance(ctx.exception, ZerobusException)


class TestRetriableMapping(unittest.TestCase):
    def test_connection_refused_is_base_zerobus_exception(self):
        sdk = SyncSdk(LOCAL_REFUSED, LOCAL_REFUSED)
        with self.assertRaises(ZerobusException) as ctx:
            sdk.create_stream(
                "id",
                "secret",
                TableProperties("catalog.schema.table"),
                NO_RECOVERY,
                headers_provider=DummyHeaders(),
            )
        self.assertNotIsInstance(ctx.exception, NonRetriableException)

    def test_oauth_token_fetch_network_error_is_base_zerobus_exception(self):
        sdk = SyncSdk(HOST, LOCAL_REFUSED)
        with self.assertRaises(ZerobusException) as ctx:
            sdk.create_stream("id", "secret", TableProperties("catalog.schema.table"), NO_RECOVERY)
        self.assertNotIsInstance(ctx.exception, NonRetriableException)

    def test_shared_federated_token_rebinds_across_event_loops(self):
        # N2 regression: reusing ONE FederatedToken across two asyncio.run() calls.
        # The native supplier handle must be rebuilt per create_stream, bound to
        # the CURRENT running loop — not memoized from the first loop, which is
        # closed by the time the second run executes (an async supplier driven on
        # a closed loop never runs / hangs). We assert the async supplier is
        # invoked in BOTH runs. UC points at a refused address so the exchange
        # fails fast after the supplier runs, and recovery is off (no retry hang).
        calls = []

        async def supplier():
            calls.append(1)
            return "entra-jwt"

        auth = FederatedToken(idp_token_supplier=supplier)

        async def run_once():
            sdk = AsyncSdk(HOST, LOCAL_REFUSED)
            with self.assertRaises(ZerobusException):
                await sdk.create_stream(
                    table_properties=TableProperties("catalog.schema.table"),
                    options=NO_RECOVERY,
                    auth=auth,
                )

        asyncio.run(run_once())
        asyncio.run(run_once())
        self.assertEqual(
            len(calls),
            2,
            "async supplier must run in BOTH event loops (native handle rebuilt per stream)",
        )

    def test_federated_callback_raises_is_base_zerobus_exception(self):
        # A federated IdP callback that raises is a transient token-fetch failure
        # (e.g. the external IdP was briefly unavailable): it must be retriable,
        # like an OAuth mint error, not a fatal NonRetriableException.
        def boom():
            raise RuntimeError("idp temporarily unavailable")

        sdk = _sync_sdk()
        with self.assertRaises(ZerobusException) as ctx:
            sdk.create_stream(
                table_properties=TableProperties("catalog.schema.table"),
                options=NO_RECOVERY,
                auth=FederatedToken(idp_token_supplier=boom),
            )
        self.assertNotIsInstance(ctx.exception, NonRetriableException)
