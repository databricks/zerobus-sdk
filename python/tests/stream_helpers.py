"""A local endpoint that opens streams and acknowledges records, for stream statistics tests.

``AckingEndpoint`` speaks cleartext HTTP/2 (h2c, prior knowledge) on the socket module, like
``RefusingEndpoint`` in ``retry_helpers``, but answers a stream open and acknowledges every
record request. It decodes only the protobuf fields it needs. It can hold acknowledgments
until the test releases them, and it can end a stream with a gRPC error status on its first
ingest request.
"""

import base64
import json
import socket
import threading

from tests.retry_helpers import (
    _CLIENT_PREFACE,
    _FLAG_ACK,
    _FLAG_END_HEADERS,
    _FLAG_END_STREAM,
    _TYPE_DATA,
    _TYPE_GOAWAY,
    _TYPE_HEADERS,
    _TYPE_PING,
    _TYPE_SETTINGS,
    _TYPE_WINDOW_UPDATE,
    _write_frame,
    _write_window_update,
)

_TYPE_RST_STREAM = 0x3
_ACCEPT_POLL_S = 0.1
_JOIN_TIMEOUT_S = 10.0

EPHEMERAL = "ephemeral"
PERSISTENT = "persistent"
ARROW = "arrow"

# Request oneof fields that carry records, and the response field that acknowledges them.
_INGEST_FIELDS = {EPHEMERAL: (2, 3), PERSISTENT: (3, 4)}
_ACK_FIELD = {EPHEMERAL: 2, PERSISTENT: 3}


def _varint(value):
    out = bytearray()
    value &= (1 << 64) - 1
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _field_varint(number, value):
    return _varint(number << 3) + _varint(value)


def _field_bytes(number, value):
    return _varint((number << 3) | 2) + _varint(len(value)) + value


def _read_varint(data, pos):
    shift, result = 0, 0
    while True:
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, pos
        shift += 7


def _fields(data):
    """Yield ``(number, value)`` for each field; length-delimited values are bytes."""
    pos = 0
    while pos < len(data):
        key, pos = _read_varint(data, pos)
        number, wire_type = key >> 3, key & 0x7
        if wire_type == 0:
            value, pos = _read_varint(data, pos)
        elif wire_type == 2:
            length, pos = _read_varint(data, pos)
            value = data[pos : pos + length]
            pos += length
        elif wire_type == 1:
            value, pos = data[pos : pos + 8], pos + 8
        elif wire_type == 5:
            value, pos = data[pos : pos + 4], pos + 4
        else:
            raise ValueError(f"unsupported wire type {wire_type}")
        yield number, value


def _hpack_literal(block, name, value):
    """Literal header field without indexing, new name, no Huffman coding."""
    block.append(0x00)
    for part in (name, value):
        _hpack_length(block, len(part))
        block.extend(part)


def _hpack_length(block, length):
    if length < 127:
        block.append(length)
        return
    block.append(127)
    length -= 127
    while length >= 128:
        block.append((length & 0x7F) | 0x80)
        length >>= 7
    block.append(length)


def _response_headers():
    block = bytearray([0x88])  # :status: 200 (static index 8)
    _hpack_literal(block, b"content-type", b"application/grpc")
    return bytes(block)


def _trailers(grpc_status, message=b"", retry_delay_s=None):
    block = bytearray()
    _hpack_literal(block, b"grpc-status", str(grpc_status).encode("ascii"))
    if message:
        _hpack_literal(block, b"grpc-message", message)
    if retry_delay_s is not None:
        retry_info = _field_bytes(1, _field_varint(1, retry_delay_s))
        detail = _field_bytes(1, b"type.googleapis.com/google.rpc.RetryInfo") + _field_bytes(2, retry_info)
        status = _field_varint(1, grpc_status) + _field_bytes(2, message) + _field_bytes(3, detail)
        _hpack_literal(block, b"grpc-status-details-bin", base64.b64encode(status).rstrip(b"="))
    return bytes(block)


def _grpc_message(payload):
    return b"\x00" + len(payload).to_bytes(4, "big") + payload


class AckingEndpoint:
    """Open streams and acknowledge every record request.

    ``kind`` is ``EPHEMERAL`` (JSON or protobuf streams), ``PERSISTENT`` or ``ARROW``; an
    Arrow stream is acknowledged per batch, with ``rows_per_batch`` rows each.
    ``hold_acks`` queues acknowledgments until ``release_acks()``. ``fail_streams`` ends that
    many streams, one after another, with ``fail_status`` on their first ingest request; the
    streams after them work normally.
    """

    def __init__(
        self,
        kind=EPHEMERAL,
        hold_acks=False,
        fail_streams=0,
        fail_status=14,
        fail_message=b"test endpoint failed the stream",
        retry_delay_s=None,
        rows_per_batch=1,
    ):
        self.kind = kind
        self.streams_opened = 0
        self._hold = hold_acks
        self._held = []
        self._fail_streams = fail_streams
        self._fail_trailers = _trailers(fail_status, fail_message, retry_delay_s)
        self._rows_per_batch = rows_per_batch
        self._lock = threading.Lock()
        self._closing = threading.Event()
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(50)
        self.port = self._listener.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self._connections = []
        self._handlers = []
        self._acceptor = threading.Thread(target=self._accept_loop, daemon=True)

    def __enter__(self):
        self._acceptor.start()
        return self

    def __exit__(self, *exc_info):
        self._closing.set()
        self._listener.close()
        self._acceptor.join(_JOIN_TIMEOUT_S)
        with self._lock:
            connections = list(self._connections)
            handlers = list(self._handlers)
        for conn in connections:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            conn.close()
        for handler in handlers:
            handler.join(_JOIN_TIMEOUT_S)

    def release_acks(self):
        """Send the held acknowledgments and stop holding new ones."""
        with self._lock:
            self._hold = False
            held, self._held = self._held, []
        for send in held:
            send()

    def _accept_loop(self):
        self._listener.settimeout(_ACCEPT_POLL_S)
        while not self._closing.is_set():
            try:
                conn, _ = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            conn.settimeout(None)
            handler = threading.Thread(target=self._serve, args=(conn,), daemon=True)
            with self._lock:
                self._connections.append(conn)
                self._handlers.append(handler)
            handler.start()

    def _serve(self, conn):
        reader = conn.makefile("rb")
        write_lock = threading.Lock()
        streams = {}

        def write(frame_type, flags, stream_id, payload):
            with write_lock:
                _write_frame(conn, frame_type, flags, stream_id, payload)

        try:
            if reader.read(len(_CLIENT_PREFACE)) != _CLIENT_PREFACE:
                return
            write(_TYPE_SETTINGS, 0, 0, b"")
            while True:
                header = reader.read(9)
                if len(header) != 9:
                    return
                length = int.from_bytes(header[0:3], "big")
                frame_type, flags = header[3], header[4]
                stream_id = int.from_bytes(header[5:9], "big") & 0x7FFFFFFF
                payload = reader.read(length)
                if len(payload) != length:
                    return
                if frame_type == _TYPE_SETTINGS and not flags & _FLAG_ACK:
                    write(_TYPE_SETTINGS, _FLAG_ACK, 0, b"")
                elif frame_type == _TYPE_PING and not flags & _FLAG_ACK:
                    write(_TYPE_PING, _FLAG_ACK, 0, payload)
                elif frame_type == _TYPE_HEADERS and stream_id & 1 and stream_id not in streams:
                    streams[stream_id] = self._open(write, stream_id)
                elif frame_type == _TYPE_DATA and stream_id in streams:
                    if length:
                        with write_lock:
                            _write_window_update(conn, length)
                            _write_frame(conn, _TYPE_WINDOW_UPDATE, 0, stream_id, length.to_bytes(4, "big"))
                    streams[stream_id].data(payload, bool(flags & _FLAG_END_STREAM))
                elif frame_type == _TYPE_RST_STREAM:
                    streams.pop(stream_id, None)
                elif frame_type == _TYPE_GOAWAY:
                    return
        except OSError:
            pass
        finally:
            try:
                reader.close()
                conn.close()
            except OSError:
                pass

    def _open(self, write, stream_id):
        with self._lock:
            self.streams_opened += 1
            fail = self._fail_streams > 0
            if fail:
                self._fail_streams -= 1
        write(_TYPE_HEADERS, _FLAG_END_HEADERS, stream_id, _response_headers())
        return _Stream(self, write, stream_id, fail)

    def _send_ack(self, send):
        with self._lock:
            if self._hold:
                self._held.append(send)
                return
        send()


class _Stream:
    def __init__(self, endpoint, write, stream_id, fail):
        self._endpoint = endpoint
        self._write = write
        self._id = stream_id
        self._fail = fail
        self._buffer = b""
        self._ended = False
        self._batches = 0
        self._ready = False

    def data(self, payload, end_stream):
        self._buffer += payload
        while len(self._buffer) >= 5 and not self._ended:
            length = int.from_bytes(self._buffer[1:5], "big")
            if len(self._buffer) < 5 + length:
                break
            message, self._buffer = self._buffer[5 : 5 + length], self._buffer[5 + length :]
            self._message(message)
        if end_stream and not self._ended:
            self._end(_trailers(0))

    def _end(self, trailers):
        self._ended = True
        self._write(_TYPE_HEADERS, _FLAG_END_STREAM | _FLAG_END_HEADERS, self._id, trailers)

    def _reply(self, payload):
        if not self._ended:
            self._write(_TYPE_DATA, 0, self._id, _grpc_message(payload))

    def _message(self, message):
        kind = self._endpoint.kind
        if kind == ARROW:
            self._arrow_message()
            return
        number, value = next(_fields(message))
        if number == 1:
            self._reply(_field_bytes(1, _field_bytes(1, b"test-stream")))
        elif number in _INGEST_FIELDS[kind]:
            if self._fail:
                self._end(self._endpoint._fail_trailers)
                return
            offset = dict(_fields(value)).get(1, 0)
            ack = _field_bytes(_ACK_FIELD[kind], _field_varint(1, offset))
            self._endpoint._send_ack(lambda: self._reply(ack))

    def _arrow_message(self):
        if not self._ready:
            self._ready = True
            self._reply(_field_bytes(1, json.dumps({"ack_up_to_offset": -1, "ack_up_to_records": 0}).encode()))
            return
        if self._fail:
            self._end(self._endpoint._fail_trailers)
            return
        offset = self._batches
        self._batches += 1
        records = self._batches * self._endpoint._rows_per_batch
        metadata = json.dumps({"ack_up_to_offset": offset, "ack_up_to_records": records}).encode()
        self._endpoint._send_ack(lambda: self._reply(_field_bytes(1, metadata)))
