# framing.py
"""
Length-prefixed framing over a TCP byte stream.

Wire format
-----------
    +---------------------------+---------------------------+
    | 4-byte unsigned length N  | N bytes of UTF-8 JSON     |
    +---------------------------+---------------------------+

The length is the number of payload bytes (not characters).
The receiver never assumes that one recv() call equals one message.
"""

from __future__ import annotations

import json
import struct

# 64 KiB: matches the appendix's suggested limit (1–65,536 bytes),
# far above the largest expected message (the final leaderboard for a
# 10-player room is under 4 KB), and prevents a malicious length field
# from causing unbounded memory allocation.
MAX_FRAME_BYTES = 64 * 1024

# Smallest valid JSON object is "{}" (2 bytes); shorter frames cannot be
# valid messages and are rejected before JSON parsing.
MIN_FRAME_BYTES = 2

# Network byte order (big-endian), unsigned 32-bit integer.
_HEADER = struct.Struct("!I")


class FramingError(Exception):
    """
    Raised when a frame is malformed: invalid length, invalid UTF-8,
    invalid JSON, or a non-object JSON payload.
    """


def _reject_constant(name: str):
    # RFC 8259 has no NaN/Infinity literals; reject them instead of
    # letting json.loads accept the Python extensions.
    raise ValueError(f"invalid JSON constant: {name}")


def _dump(obj: dict) -> bytes:
    """JSON-serialise a dict strictly (RFC 8259) and return its UTF-8 bytes."""
    try:
        text = json.dumps(obj, ensure_ascii=False, separators=(",", ":"),
                          allow_nan=False)
        return text.encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        # TypeError: unserialisable values; ValueError: NaN/Infinity or
        # circular references; UnicodeEncodeError: lone surrogates.
        raise FramingError(f"outgoing message is not serialisable: {exc}") from exc


def send_msg(sock, obj: dict) -> None:
    """
    Serialize *obj* as UTF-8 JSON and send it with a 4-byte length prefix.

    Uses sendall() so the whole frame is handed to the OS; it does not
    assume that a single send() call is enough.
    """
    if not isinstance(obj, dict):
        raise FramingError("outgoing message must be a dict")

    body = _dump(obj)

    if not (MIN_FRAME_BYTES <= len(body) <= MAX_FRAME_BYTES):
        raise FramingError(f"outgoing frame size out of range: {len(body)}")

    try:
        sock.sendall(_HEADER.pack(len(body)) + body)
    except ConnectionError as exc:
        # Connection-level send failures mean the connection is no longer
        # usable. Convert to ConnectionError so callers handle a single
        # "connection problem" type; the original ConnectionError is
        # preserved via `from exc`. Other OSError subclasses (e.g.
        # TimeoutError) propagate to the caller.
        raise ConnectionError(f"failed to send frame: {exc}") from exc


def _recv_exact(sock, n: int) -> bytes:
    """
    Read exactly *n* bytes from *sock*.

    Handles TCP fragmentation: recv() may return fewer bytes than requested.
    Raises ConnectionError if the peer closes before n bytes arrive.
    """
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("peer closed connection")
        buf.extend(chunk)
    return bytes(buf)


def recv_msg(sock) -> dict:
    """
    Read exactly one length-prefixed JSON frame and return it as a dict.

    Handles TCP coalescing: it reads only the advertised number of bytes,
    leaving any following frame in the socket buffer for the next call.
    """
    try:
        header = _recv_exact(sock, _HEADER.size)
    except ConnectionError as exc:
        raise ConnectionError("peer closed while reading frame header") from exc

    (length,) = _HEADER.unpack(header)
    if not (MIN_FRAME_BYTES <= length <= MAX_FRAME_BYTES):
        raise FramingError(f"invalid frame length: {length}")

    try:
        body = _recv_exact(sock, length)
    except ConnectionError as exc:
        raise ConnectionError("peer closed while reading frame body") from exc

    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise FramingError(f"frame is not valid UTF-8: {exc}") from exc

    try:
        msg = json.loads(text, parse_constant=_reject_constant)
    except json.JSONDecodeError as exc:
        raise FramingError(
            f"frame is not valid JSON: line {exc.lineno}, column {exc.colno}: {exc.msg}"
        ) from exc
    except ValueError as exc:
        raise FramingError(f"frame is not valid JSON: {exc}") from exc
    except RecursionError as exc:
        raise FramingError(f"frame is too deeply nested: {exc}") from exc

    if not isinstance(msg, dict):
        raise FramingError("frame payload must be a JSON object")

    return msg


class FrameDecoder:
    """Non-blocking incremental frame decoder used by server.py's selectors loop."""
    def __init__(self):
        self._buffer = bytearray()
        self.has_partial_frame = False

    def feed(self, chunk: bytes) -> list[dict]:
        self._buffer.extend(chunk)
        messages = []
        while True:
            if len(self._buffer) < _HEADER.size:
                break
            (length,) = _HEADER.unpack(self._buffer[:_HEADER.size])
            if not (MIN_FRAME_BYTES <= length <= MAX_FRAME_BYTES):
                raise FramingError(f"invalid frame length: {length}")
            total = _HEADER.size + length
            if len(self._buffer) < total:
                break
            body = bytes(self._buffer[_HEADER.size:total])
            del self._buffer[:total]
            try:
                msg = json.loads(body.decode("utf-8"), parse_constant=_reject_constant)
            except (UnicodeDecodeError, ValueError, RecursionError) as exc:
                # ValueError covers JSONDecodeError; RecursionError covers
                # deeply nested documents. Both become a per-connection
                # FramingError instead of escaping the server's event loop.
                raise FramingError(f"invalid frame payload: {exc}") from exc
            if not isinstance(msg, dict):
                raise FramingError("frame payload must be a JSON object")
            messages.append(msg)
        self.has_partial_frame = len(self._buffer) > 0
        return messages


def encode_msg(obj: dict) -> bytes:
    """Serialize a message with its 4-byte length prefix, for server.py's _emit."""
    if not isinstance(obj, dict):
        raise FramingError("outgoing message must be a dict")
    body = _dump(obj)
    if not (MIN_FRAME_BYTES <= len(body) <= MAX_FRAME_BYTES):
        raise FramingError(f"outgoing frame size out of range: {len(body)}")
    return _HEADER.pack(len(body)) + body