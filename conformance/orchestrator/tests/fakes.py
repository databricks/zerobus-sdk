"""In-memory stand-ins for HarnessClient / MockAdminClient (same method names, no sockets)."""

import json

from zerobus_test_runner.clients import CreateResult, SdkFault, Unparsed
from zerobus_test_runner.errors import HarnessError


class FakeHarness:
    """Records calls and returns ``(payload, fault)`` like the real client.

    fail_on names a method that raises HarnessError (a harness/infra fault). sdk_fault_on
    names a method whose response carries an SdkFault (the SDK under test reported an error).
    """

    def __init__(
        self,
        *,
        fail_on: str = "",
        fail_code=None,
        sdk_fault_on: str = "",
        retryable: bool = False,
        message: str = "sdk error (fake)",
        unwired_create: str = "",
    ):
        self.calls: list = []
        self._fail_on = fail_on
        self._fail_code = fail_code
        self._sdk_fault_on = sdk_fault_on
        self._fault = SdkFault(message, retryable)
        self._unwired_create = unwired_create
        self._next_offset = 0

    def _check(self, name):
        if self._fail_on == name:
            code = self._fail_code.name if self._fail_code is not None else "UNAVAILABLE"
            raise HarnessError(f"harness.{name} failed: {code} (fake)", code=self._fail_code)

    def _fault_for(self, name):
        return self._fault if self._sdk_fault_on == name else None

    def _offset(self):
        off = self._next_offset
        self._next_offset += 1
        return off

    async def create_stream(self, **kw):
        self._check("create_stream")
        self.calls.append(("create_stream", kw))
        return CreateResult("stream-A", self._fault_for("create_stream"), self._unwired_create or None)

    async def ingest_record(self, stream_id, record_json="", *, record_bytes=None):
        self._check("ingest_record")
        # Record the decoded dict for the JSON path, or the raw bytes for the pre-encoded path.
        payload = record_bytes if record_bytes is not None else json.loads(record_json)
        self.calls.append(("ingest_record", stream_id, payload))
        return self._offset(), self._fault_for("ingest_record")

    async def ingest_records(self, stream_id, records_json=None, *, records_bytes=None):
        self._check("ingest_records")
        payload = records_bytes if records_bytes is not None else [json.loads(rj) for rj in (records_json or [])]
        self.calls.append(("ingest_records", stream_id, payload))
        # SDK batch ingest assigns the whole batch one offset, so advance once per call.
        return self._offset(), self._fault_for("ingest_records")

    async def await_write_completed(self, stream_id, offset):
        self._check("await_write_completed")
        self.calls.append(("await_write_completed", stream_id, offset))
        return self._fault_for("await_write_completed")

    async def flush(self, stream_id):
        self._check("flush")
        self.calls.append(("flush", stream_id))
        return self._fault_for("flush")

    async def close_stream(self, stream_id, timeout=None):
        self._check("close_stream")
        self.calls.append(("close_stream", stream_id))
        return self._fault_for("close_stream")

    async def shutdown(self):
        self.calls.append(("shutdown",))


class FakeMock:
    """Any MockAdmin query returns ``values[name]`` (callables get the kwargs)."""

    def __init__(self, **values):
        self.values = values
        self.calls: list = []

    async def captured_record_json(self, stream_id="", offset=0):
        """Like the real client: parse the canned bytes to JSON, an Unparsed sentinel on invalid
        JSON, or None when nothing was captured."""
        self.calls.append(("captured_record_json", {"stream_id": stream_id, "offset": offset}))
        raw = self.values.get("captured_record_bytes")
        if callable(raw):
            raw = raw(stream_id=stream_id, offset=offset)
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except ValueError:
            return Unparsed(raw)

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)

        async def call(**kw):
            self.calls.append((name, kw))
            if name in ("reset", "inject_stream_error"):
                return None
            if name not in self.values:
                raise KeyError(f"FakeMock has no canned value for {name}")
            v = self.values[name]
            return v(**kw) if callable(v) else v

        return call
