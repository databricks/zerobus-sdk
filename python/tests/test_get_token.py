"""get_token against a local mock token endpoint."""

import asyncio
import json
import threading
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from zerobus import (
    HeadersProvider,
    NonRetriableException,
    StreamConfigurationOptions,
    TableProperties,
    ZerobusException,
    ZerobusSdk,
    get_token,
)
from zerobus.sdk import aio

SECRET_TOKEN = "secret-token-value"


class _TokenEndpoint(BaseHTTPRequestHandler):
    status = 200
    body = {"access_token": SECRET_TOKEN, "expires_in": 3600}

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        payload = json.dumps(type(self).body).encode()
        self.send_response(type(self).status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        pass


class TestGetToken(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), _TokenEndpoint)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.args = (f"http://127.0.0.1:{cls.server.server_address[1]}", "c.s.t", "id", "secret", "ws")

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        _TokenEndpoint.status = 200
        _TokenEndpoint.body = {"access_token": SECRET_TOKEN, "expires_in": 3600}

    def test_returns_token_and_expiry(self):
        before = datetime.now(timezone.utc)
        token = get_token(*self.args)
        after = datetime.now(timezone.utc)

        self.assertEqual(token.access_token, SECRET_TOKEN)
        self.assertEqual(token.expires_at.tzinfo, timezone.utc)
        hour, slack = timedelta(hours=1), timedelta(milliseconds=1)
        self.assertTrue(before + hour - slack <= token.expires_at <= after + hour)
        self.assertNotIn(SECRET_TOKEN, repr(token))

    def test_rejected_request_is_non_retriable(self):
        _TokenEndpoint.status = 401
        _TokenEndpoint.body = {"error": "invalid_client"}
        with self.assertRaises(NonRetriableException):
            get_token(*self.args)

    def test_async_returns_token(self):
        token = asyncio.run(aio.get_token(*self.args))
        self.assertEqual(token.access_token, SECRET_TOKEN)

    def test_works_from_a_headers_provider(self):
        # get_headers runs on an SDK runtime thread, where a nested block_on
        # would panic.
        args, results = self.args, []

        class TokenHeaders(HeadersProvider):
            def get_headers(self):
                try:
                    results.append(get_token(*args).access_token)
                except BaseException as e:  # a Rust panic is a BaseException
                    results.append(e)
                    raise
                return [("authorization", "Bearer " + results[-1])]

        refused = "http://127.0.0.1:1"
        sdk = ZerobusSdk(refused, refused)
        with self.assertRaises(ZerobusException):
            sdk.create_stream(
                "id",
                "secret",
                TableProperties("c.s.t"),
                StreamConfigurationOptions(recovery=False),
                headers_provider=TokenHeaders(),
            )
        self.assertTrue(results, "get_headers was not called")
        self.assertEqual(results, [SECRET_TOKEN] * len(results))


if __name__ == "__main__":
    unittest.main()
