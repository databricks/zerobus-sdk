"""Regression tests for native binding signatures (issue #726).

Optional arguments must keep their ``None`` default. PyO3 0.23+ dropped the
implicit default for ``Option<T>`` arguments, so it only survives with an
explicit ``#[pyo3(signature = ...)]`` attribute. These tests need only the
built extension (no network, no credentials).
"""

import inspect
import unittest

from zerobus import _zerobus_core as core


class TestNativeBindingSignatures(unittest.TestCase):
    def _assert_optional(self, fn, param_name):
        params = inspect.signature(fn).parameters
        self.assertIn(param_name, params)
        self.assertIs(
            params[param_name].default,
            None,
            f"{fn.__qualname__} parameter '{param_name}' must default to None, " f"got {params[param_name].default!r}",
        )

    def _assert_connection_per_stream_optional(self, sdk_type):
        # Python 3.9 cannot derive a Signature from a PyO3 builtin type. Calling
        # the constructor verifies that the default and explicit forms bind.
        sdk_type("https://localhost", "https://localhost")
        sdk_type("https://localhost", "https://localhost", None, True)
        sdk_type("https://localhost", "https://localhost", None, False)

    def _assert_producer_id_keyword(self, sdk_type):
        # Python 3.9 cannot derive a Signature from a PyO3 builtin type. Calling
        # the constructor verifies that the keyword binds.
        sdk_type("https://localhost", "https://localhost", producer_id="team/app-1")

    def test_sync_wait_for_offset_timeout_optional(self):
        self._assert_optional(core.sync.ZerobusStream.wait_for_offset, "timeout_sec")

    def test_sync_wait_for_offset_accepts_offset_only(self):
        # The public wrapper calls self._inner.wait_for_offset(offset).
        sig = inspect.signature(core.sync.ZerobusStream.wait_for_offset)
        try:
            sig.bind(object(), 0)
        except TypeError as exc:
            self.fail(f"wait_for_offset(offset) is not bindable: {exc}")

    def test_sync_wait_for_ack_timeout_optional(self):
        self._assert_optional(core.sync.RecordAcknowledgment.wait_for_ack, "_timeout_sec")

    def test_sync_create_stream_options_optional(self):
        self._assert_optional(core.sync.ZerobusSdk.create_stream, "options")

    def test_sync_sdk_connection_per_stream_optional(self):
        self._assert_connection_per_stream_optional(core.sync.ZerobusSdk)

    def test_sync_sdk_producer_id_keyword(self):
        self._assert_producer_id_keyword(core.sync.ZerobusSdk)

    def test_sync_create_stream_with_headers_provider_options_optional(self):
        self._assert_optional(core.sync.ZerobusSdk.create_stream_with_headers_provider, "options")

    def test_sync_create_stream_pat_options_optional(self):
        self._assert_optional(core.sync.ZerobusSdk.create_stream_pat, "options")

    def test_sync_create_unary_client_options_optional(self):
        self._assert_optional(core.sync.ZerobusSdk.create_unary_client, "options")

    def test_async_create_unary_client_options_optional(self):
        self._assert_optional(core.aio.ZerobusSdk.create_unary_client, "options")

    def test_unary_client_options_keywords(self):
        # Python 3.9 cannot derive a Signature from a PyO3 builtin type. Calling
        # the constructor verifies that every documented keyword binds.
        options = core.UnaryClientOptions(
            recovery=False,
            recovery_retries=1,
            recovery_backoff_ms=2,
            server_lack_of_ack_timeout_ms=3,
            max_ingest_payload_bytes=4,
            record_type=core.RecordType.JSON,
        )
        self.assertEqual(options.max_ingest_payload_bytes, 4)
        # Keyword-only, so a new option can be added in any position.
        with self.assertRaises(TypeError):
            core.UnaryClientOptions(False)

    def test_async_create_stream_pat_options_optional(self):
        self._assert_optional(core.aio.ZerobusSdk.create_stream_pat, "options")

    def test_async_create_stream_options_optional(self):
        self._assert_optional(core.aio.ZerobusSdk.create_stream, "options")

    def test_async_sdk_connection_per_stream_optional(self):
        self._assert_connection_per_stream_optional(core.aio.ZerobusSdk)

    def test_async_sdk_producer_id_keyword(self):
        self._assert_producer_id_keyword(core.aio.ZerobusSdk)

    def test_async_create_stream_with_headers_provider_options_optional(self):
        self._assert_optional(core.aio.ZerobusSdk.create_stream_with_headers_provider, "options")

    def test_async_wait_for_offset_accepts_offset_only(self):
        sig = inspect.signature(core.aio.ZerobusStream.wait_for_offset)
        try:
            sig.bind(object(), 0)
        except TypeError as exc:
            self.fail(f"async wait_for_offset(offset) is not bindable: {exc}")


if __name__ == "__main__":
    unittest.main()
