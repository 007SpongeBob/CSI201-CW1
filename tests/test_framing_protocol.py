import socket
import struct
import threading
import unittest

from framing import (FrameDecoder, FramingError, MAX_FRAME_BYTES,
                     encode_msg, recv_msg, send_msg)
import protocol as p
from application import CoreApplication
from tests.helpers import bank_fixture


class FramingTests(unittest.TestCase):
    def test_every_byte_fragment_and_multiple_frames(self):
        messages = [{"text": "中文消息"}, {"next": 2}]
        wire = b"".join(map(encode_msg, messages))
        parser, actual = FrameDecoder(), []
        for value in wire:
            actual.extend(parser.feed(bytes([value])))
        self.assertEqual(actual, messages)
        self.assertFalse(parser.has_partial_frame)
        self.assertEqual(FrameDecoder().feed(wire), messages)

    def test_unicode_length_is_bytes(self):
        frame = encode_msg({"text": "中文"})
        self.assertEqual(struct.unpack("!I", frame[:4])[0], len(frame[4:]))
        self.assertGreater(len(frame[4:]), len(frame[4:].decode("utf-8")))

    def test_invalid_frames(self):
        bodies = [b"\xff\xff", b"[]", b"null", b"{bad}", b'{"n":NaN}', b"[" * 2000]
        for body in bodies:
            with self.subTest(body=body[:16]), self.assertRaises(FramingError):
                FrameDecoder().feed(struct.pack("!I", len(body)) + body)
        for length in (0, 1, MAX_FRAME_BYTES + 1, 2**32 - 1):
            with self.subTest(length=length), self.assertRaises(FramingError):
                FrameDecoder().feed(struct.pack("!I", length))

    def test_encode_rejects_unserializable_values(self):
        for value in ([], {"x": object()}, {"x": float("nan")}, {"x": "\ud800"},
                      {"x": "x" * MAX_FRAME_BYTES}):
            with self.subTest(value=type(value)), self.assertRaises(FramingError):
                encode_msg(value)

    def test_exact_max_frame(self):
        # len('{"x":""}') == 8
        message = {"x": "x" * (MAX_FRAME_BYTES - 8)}
        self.assertEqual(FrameDecoder().feed(encode_msg(message)), [message])

    def test_blocking_helpers_fragment_and_coalescing(self):
        left, right = socket.socketpair()
        self.addCleanup(left.close)
        self.addCleanup(right.close)
        left.settimeout(2)
        right.settimeout(2)
        expected = [{"text": "中文"}, {"b": 2}]
        wire = b"".join(map(encode_msg, expected))
        def writer():
            for byte in wire:
                left.sendall(bytes([byte]))
        worker = threading.Thread(target=writer)
        worker.start()
        self.assertEqual([recv_msg(right), recv_msg(right)], expected)
        worker.join(2)
        send_msg(right, {"reply": True})
        self.assertEqual(recv_msg(left), {"reply": True})

    def test_eof_header_and_body(self):
        for data in (b"\x00", struct.pack("!I", 20) + b"{}"):
            left, right = socket.socketpair()
            try:
                left.sendall(data)
                left.close()
                with self.assertRaises(ConnectionError):
                    recv_msg(right)
            finally:
                right.close()


class ProtocolTests(unittest.TestCase):
    def login(self):
        return p.request(p.MessageType.LOGIN_REQUEST, "r1", user_id="u", display_name="Name")

    def test_all_request_types_validate(self):
        payloads = {
            p.MessageType.LOGIN_REQUEST: dict(user_id="u", display_name="Name"),
            p.MessageType.CREATE_ROOM_REQUEST: dict(quiz_id="quiz-0"),
            p.MessageType.JOIN_ROOM_REQUEST: dict(room_id="r"),
            p.MessageType.READY_REQUEST: dict(ready=True),
            p.MessageType.ANSWER_REQUEST: dict(question_id="q", choice="A"),
        }
        for kind in p.CLIENT_REQUESTS:
            with self.subTest(kind=kind):
                self.assertEqual(p.validate_request(p.request(kind, "r", **payloads.get(kind, {}))), kind)

    def test_bad_envelopes(self):
        for field, value in (("version", True), ("version", 2), ("type", []),
                             ("request_id", ""), ("request_id", []), ("payload", []),
                             ("session_id", 12)):
            msg = self.login()
            msg[field] = value
            with self.subTest(field=field, value=value), self.assertRaises(p.RequestError):
                p.validate_request(msg)
        for field in ("version", "type", "request_id", "payload"):
            msg = self.login()
            del msg[field]
            with self.subTest(missing=field), self.assertRaises(p.RequestError):
                p.validate_request(msg)
        # A missing session_id is legal at validation time; the server's
        # authentication layer rejects it as INVALID_SESSION.
        msg = self.login()
        del msg["session_id"]
        self.assertEqual(p.validate_request(msg), p.MessageType.LOGIN_REQUEST)

    def test_payload_checks_and_safe_helpers(self):
        app = CoreApplication(bank_fixture())
        login = p.request(p.MessageType.LOGIN_REQUEST, "login", user_id="u",
                          display_name="Name")
        sid = app.on_request(1, login, 0.0)[0].message["session_id"]

        # A display name that strips to empty is rejected by the session layer.
        bad_name = p.request(p.MessageType.LOGIN_REQUEST, "login2", user_id="u2",
                             display_name="\n")
        with self.assertRaises(p.RequestError):
            app.on_request(2, bad_name, 0.0)

        # ready must be a real JSON boolean (rooms layer).
        with self.assertRaises(p.RequestError):
            app.on_request(1, p.request(p.MessageType.READY_REQUEST, "ready",
                                        sid, ready=1), 0.0)

        # An answer outside an active quiz is rejected before dispatch;
        # choice validity itself is covered by the game unit tests.
        with self.assertRaises(p.RequestError):
            app.on_request(1, p.request(p.MessageType.ANSWER_REQUEST, "ans",
                                        sid, question_id="q", choice=[]), 0.0)

        for msg in (None, [], {}, {"payload": []}):
            self.assertEqual(p.payload_of(msg), {})
            self.assertFalse(p.is_client_request(msg))

    def test_categories_and_constructors(self):
        response = p.response(p.MessageType.LOGIN_RESPONSE, "r", "s")
        event = p.event(p.MessageType.QUESTION_EVENT, "e", room_id="r")
        error = p.error(None, None, p.ErrorCode.INVALID_MESSAGE, "bad")
        self.assertTrue(p.is_server_response(response))
        self.assertTrue(p.is_server_event(event))
        self.assertTrue(p.is_error(error))
        self.assertFalse(p.is_server_response(error))
        self.assertNotIn("session_id", event)
        self.assertNotIn("request_id", event)
        for constructor, args in ((p.request, (p.MessageType.QUESTION_EVENT, "r")),
                                  (p.response, (p.MessageType.LOGIN_REQUEST, "r", "s")),
                                  (p.event, ("QUESTION_EVENT", "e")),
                                  (p.error, (None, None, "BAD", "bad"))):
            with self.assertRaises(ValueError):
                constructor(*args)
