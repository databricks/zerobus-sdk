"""Helpers for first-open retry tests against a local rejecting endpoint."""

import asyncio
import socket
import threading

from zerobus import _zerobus_core as core

# Client preface of a cleartext HTTP/2 connection with prior knowledge (h2c).
_CLIENT_PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"

_TYPE_DATA = 0x0
_TYPE_HEADERS = 0x1
_TYPE_SETTINGS = 0x4
_TYPE_PING = 0x6
_TYPE_GOAWAY = 0x7
_TYPE_WINDOW_UPDATE = 0x8

_FLAG_ACK = 0x1
_FLAG_END_STREAM = 0x1
_FLAG_END_HEADERS = 0x4

# Wake the acceptor this often so a close is noticed without a long join.
_ACCEPT_POLL_S = 0.1
# Bound every join so a stuck thread can never hang a test session.
_JOIN_TIMEOUT_S = 10.0

_GRPC_MESSAGE = b"test endpoint refuses stream opens"


class Headers(core.HeadersProvider):
    def get_headers(self):
        return [("authorization", "Bearer token")]


def open_in_mode(mode, op):
    """Run ``op``, awaiting it in async mode."""
    if mode == "sync":
        return op()
    return asyncio.run(op())


def _hpack_string(block, value):
    """Append a length-prefixed string; every length here is below 127, so one byte fits."""
    block.append(len(value))
    block.extend(value)


def _trailers_only_block(grpc_status):
    """HPACK block of a trailers-only gRPC response carrying ``grpc_status``.

    ``:status: 200`` is static index 8 and ``content-type`` has name index 31; the
    remaining headers are literals without indexing. Nothing is Huffman-coded.
    """
    block = bytearray()
    block.append(0x88)  # :status: 200 (static index 8)
    block.append(0x0F)  # literal without indexing, name index 31 (content-type)
    block.append(0x10)  # 31 - 15
    _hpack_string(block, b"application/grpc")
    block.append(0x00)  # literal without indexing, new name
    _hpack_string(block, b"grpc-status")
    _hpack_string(block, str(grpc_status).encode("ascii"))
    block.append(0x00)
    _hpack_string(block, b"grpc-message")
    _hpack_string(block, _GRPC_MESSAGE)
    return bytes(block)


def _write_frame(conn, frame_type, flags, stream_id, payload):
    header = len(payload).to_bytes(3, "big") + bytes((frame_type, flags))
    conn.sendall(header + (stream_id & 0x7FFFFFFF).to_bytes(4, "big") + payload)


def _write_window_update(conn, increment):
    _write_frame(conn, _TYPE_WINDOW_UPDATE, 0, 0, (increment & 0x7FFFFFFF).to_bytes(4, "big"))


class RefusingEndpoint:
    """Count and reject each stream-open request with a gRPC error status.

    A minimal cleartext HTTP/2 (h2c, prior knowledge) responder built on the socket
    module, ported from the Java SDK's ``CreateRetriesNativeTest.UnavailableServer``:
    it answers every client-initiated stream (odd id) with a trailers-only gRPC
    response carrying ``grpc-status``. It sends no DATA and applies only
    connection-level flow control, so each request costs one round trip. Counting
    requests rather than raw TCP connections avoids counting internal transport
    reconnections that can occur within a single stream-open attempt.
    """

    def __init__(self, grpc_status=14):
        """Bind the endpoint; ``grpc_status`` is the gRPC code every request gets (14 = UNAVAILABLE)."""
        self.attempts = 0
        self._lock = threading.Lock()
        self._trailers = _trailers_only_block(grpc_status)
        self._closing = threading.Event()
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(50)
        self.port = self._listener.getsockname()[1]
        self._connections = []
        self._handlers = []
        self._acceptor = threading.Thread(target=self._accept_loop, daemon=True)

    def __enter__(self):
        self._acceptor.start()
        return self

    def __exit__(self, *exc_info):
        self._closing.set()
        self._listener.close()
        self._join(self._acceptor)
        with self._lock:
            connections = list(self._connections)
            handlers = list(self._handlers)
        for conn in connections:
            # shutdown() wakes a handler blocked in a read; close() alone may not.
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            conn.close()
        for handler in handlers:
            self._join(handler)

    @staticmethod
    def _join(thread):
        thread.join(_JOIN_TIMEOUT_S)

    def _accept_loop(self):
        self._listener.settimeout(_ACCEPT_POLL_S)
        while not self._closing.is_set():
            try:
                conn, _ = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break  # the listener closed or failed; stop accepting
            conn.settimeout(None)  # handlers block until data arrives
            handler = threading.Thread(target=self._serve, args=(conn,), daemon=True)
            with self._lock:
                self._connections.append(conn)
                self._handlers.append(handler)
            handler.start()

    def _serve(self, conn):
        reader = conn.makefile("rb")
        try:
            if reader.read(len(_CLIENT_PREFACE)) != _CLIENT_PREFACE:
                return
            _write_frame(conn, _TYPE_SETTINGS, 0, 0, b"")
            while True:
                header = reader.read(9)
                if len(header) != 9:
                    return  # the client closed the connection
                length = int.from_bytes(header[0:3], "big")
                frame_type = header[3]
                flags = header[4]
                stream_id = int.from_bytes(header[5:9], "big") & 0x7FFFFFFF  # drop the reserved bit
                payload = reader.read(length)
                if len(payload) != length:
                    return
                if frame_type == _TYPE_SETTINGS and not flags & _FLAG_ACK:
                    _write_frame(conn, _TYPE_SETTINGS, _FLAG_ACK, 0, b"")
                elif frame_type == _TYPE_PING and not flags & _FLAG_ACK:
                    _write_frame(conn, _TYPE_PING, _FLAG_ACK, 0, payload)
                elif frame_type == _TYPE_HEADERS and stream_id & 1:
                    # Client-initiated streams are odd. Count before replying, so the
                    # count is final by the time the client sees the failure.
                    with self._lock:
                        self.attempts += 1
                    _write_frame(conn, _TYPE_HEADERS, _FLAG_END_STREAM | _FLAG_END_HEADERS, stream_id, self._trailers)
                elif frame_type == _TYPE_DATA and length > 0:
                    # Return connection-level credit for request bodies so the client
                    # never stalls on flow control.
                    _write_window_update(conn, length)
                elif frame_type == _TYPE_GOAWAY:
                    return
                # SETTINGS ACK, WINDOW_UPDATE, RST_STREAM, PRIORITY, and CONTINUATION
                # frames need no reply.
        except OSError:
            pass  # the client or __exit__ closed the connection
        finally:
            try:
                reader.close()
                conn.close()
            except OSError:
                pass
