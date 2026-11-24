"""Real TCP tests. Room/timer doubles test transport routing, NOT game logic."""
import json
import os
from pathlib import Path
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

from application import CoreApplication, Delivery
from framing import encode_msg, recv_msg, send_msg
import protocol as p
from server import NetworkServer, Peer
from tests.helpers import bank_fixture

ROOT = Path(__file__).resolve().parents[1]


class RoutingTimerDouble(CoreApplication):
    """Only a test double: two named recipient groups and one timer per group."""
    def __init__(self, bank):
        super().__init__(bank)
        self.groups = {}
        self.due = None

    def on_request(self, connection_id, message, now):
        if message["type"] != p.MessageType.JOIN_ROOM_REQUEST:
            return super().on_request(connection_id, message, now)
        room = message["payload"]["room_id"]
        self.groups[connection_id] = room
        if len(self.groups) == 10:
            self.due = now + 0.05
        return [Delivery(connection_id, p.response(
            p.MessageType.JOIN_ROOM_RESPONSE, message["request_id"],
            self.session_id_for(connection_id), room_id=room))]

    def next_deadline(self):
        return self.due

    def on_tick(self, now):
        if self.due is None or now < self.due:
            return []
        self.due = None
        return [Delivery(cid, p.event(p.MessageType.QUESTION_EVENT, self.new_event_id(),
                                      room_id=room, text=f"test-only event for {room}"))
                for cid, room in self.groups.items()]

    def on_disconnect(self, connection_id, now):
        self.groups.pop(connection_id, None)
        return super().on_disconnect(connection_id, now)


class BurstDouble(CoreApplication):
    def on_request(self, connection_id, message, now):
        if message["type"] == p.MessageType.LIST_ROOMS_REQUEST:
            # One callback queues more than the output limit before any socket write.
            return [Delivery(connection_id,
                             p.event(p.MessageType.PLAYER_STATUS_EVENT, self.new_event_id(),
                                     room_id="test", test_padding="x" * 50000))
                    for _ in range(30)]
        return super().on_request(connection_id, message, now)


class FailingDouble(CoreApplication):
    def on_request(self, connection_id, message, now):
        if message["type"] == p.MessageType.LIST_ROOMS_REQUEST:
            raise RuntimeError("do not expose internal exception details")
        return super().on_request(connection_id, message, now)


class NetworkTests(unittest.TestCase):
    def start(self, app_type=CoreApplication):
        self.app = app_type(bank_fixture())
        self.server = NetworkServer("127.0.0.1", 0, self.app)
        self.errors = []
        self.ready = threading.Event()
        def run():
            try:
                self.server.serve_forever(lambda _: self.ready.set())
            except BaseException as exc:
                self.errors.append(exc)
        self.worker = threading.Thread(target=run, daemon=True)
        self.worker.start()
        self.assertTrue(self.ready.wait(2))
        self.addCleanup(self.stop)

    def stop(self):
        self.server.request_stop()
        self.worker.join(3)
        self.assertFalse(self.worker.is_alive(), "event loop did not stop")
        self.assertEqual(self.errors, [])

    def connect(self):
        sock = socket.create_connection(self.server.address, timeout=3)
        sock.settimeout(3)
        self.addCleanup(sock.close)
        return sock

    def login(self, sock, name):
        send_msg(sock, p.request(p.MessageType.LOGIN_REQUEST, "login", user_id=name, display_name=name))
        reply = recv_msg(sock)
        self.assertEqual(reply["type"], "LOGIN_RESPONSE")
        return reply["session_id"]

    def test_login_catalogue_logout_and_unintegrated_module(self):
        self.start()
        sock = self.connect()
        sid = self.login(sock, "Alice")
        send_msg(sock, p.request(p.MessageType.LIST_QUIZZES_REQUEST, "catalogue", sid))
        reply = recv_msg(sock)
        self.assertEqual(reply["request_id"], "catalogue")
        self.assertEqual([q["quiz_id"] for q in reply["payload"]["quizzes"]], ["quiz-0", "quiz-1"])
        for quiz in reply["payload"]["quizzes"]:
            self.assertEqual(set(quiz), {"quiz_id", "title", "description", "question_count"})
        send_msg(sock, p.request(p.MessageType.LIST_ROOMS_REQUEST, "rooms", sid))
        reply = recv_msg(sock)
        self.assertEqual(reply["type"], "LIST_ROOMS_RESPONSE")
        self.assertIsInstance(reply["payload"]["rooms"], list)
        send_msg(sock, p.request(p.MessageType.LOGOUT_REQUEST, "bye", sid))
        self.assertEqual(recv_msg(sock)["type"], "LOGOUT_RESPONSE")
        self.assertEqual(sock.recv(1), b"")
        replacement = self.connect()
        self.login(replacement, "Alice")  # identity released after connection close

    def test_duplicate_identity_and_connection_bound_session(self):
        self.start()
        a, b = self.connect(), self.connect()
        sid = self.login(a, "Alice")
        send_msg(b, p.request(p.MessageType.LOGIN_REQUEST, "duplicate", user_id="Alice", display_name="Other"))
        self.assertEqual(recv_msg(b)["payload"]["code"], "DUPLICATE_USER")
        send_msg(b, p.request(p.MessageType.LIST_QUIZZES_REQUEST, "stolen", sid))
        reply = recv_msg(b)
        self.assertEqual(reply["payload"]["code"], "INVALID_SESSION")
        self.assertIsNone(reply["session_id"])
        self.login(b, "Bob")

    def test_malformed_envelope_recovery_and_pipeline(self):
        self.start()
        sock = self.connect()
        sid = self.login(sock, "Alice")
        bad = p.request(p.MessageType.LIST_QUIZZES_REQUEST, "bad", sid)
        bad["payload"] = []
        sock.sendall(encode_msg(bad) + b"".join(encode_msg(p.request(
            p.MessageType.LIST_QUIZZES_REQUEST, str(i), sid)) for i in range(20)))
        self.assertEqual(recv_msg(sock)["payload"]["code"], "INVALID_MESSAGE")
        self.assertEqual([recv_msg(sock)["request_id"] for _ in range(20)], list(map(str, range(20))))

    def test_partial_client_and_bad_frame_do_not_block_others(self):
        self.start()
        partial, bad, good = self.connect(), self.connect(), self.connect()
        partial.sendall(struct.pack("!I", 100) + b"{")
        bad.sendall(struct.pack("!I", 0))
        self.assertEqual(recv_msg(bad)["payload"]["code"], "INVALID_MESSAGE")
        self.assertEqual(bad.recv(1), b"")
        self.login(good, "Working")
        # Abrupt EOF in an unfinished frame is also cleaned up.
        partial.close()
        sid = self.app.sessions.all_sessions()[0].session_id
        send_msg(good, p.request(p.MessageType.LIST_QUIZZES_REQUEST, "still-working", sid))
        self.assertEqual(recv_msg(good)["request_id"], "still-working")

    def test_ten_clients_two_group_timer_routing(self):
        self.start(RoutingTimerDouble)
        clients = []
        for i in range(10):
            sock = self.connect()
            sid = self.login(sock, f"u{i}")
            room = "group-A" if i < 5 else "group-B"
            send_msg(sock, p.request(p.MessageType.JOIN_ROOM_REQUEST, "join", sid, room_id=room))
            self.assertEqual(recv_msg(sock)["payload"]["room_id"], room)
            clients.append((sock, sid, room))
        ids = set()
        for sock, sid, room in clients:
            event = recv_msg(sock)
            self.assertEqual(event["type"], "QUESTION_EVENT")
            self.assertEqual(event["payload"]["room_id"], room)
            self.assertNotIn("session_id", event)
            ids.add(event["event_id"])
            send_msg(sock, p.request(p.MessageType.LIST_QUIZZES_REQUEST, "alive", sid))
            self.assertEqual(recv_msg(sock)["request_id"], "alive")
        self.assertEqual(len(ids), 10)

    def test_output_queue_limit_isolates_slow_recipient(self):
        self.start(BurstDouble)
        slow, good = self.connect(), self.connect()
        slow_sid = self.login(slow, "slow")
        good_sid = self.login(good, "good")
        send_msg(slow, p.request(p.MessageType.LIST_ROOMS_REQUEST, "burst", slow_sid))
        # The drop can race a partial write: the client sees the first byte
        # of a length prefix, or a clean EOF. Either way the peer must die.
        self.assertIn(slow.recv(1), (b"", b"\x00"))
        send_msg(good, p.request(p.MessageType.LIST_QUIZZES_REQUEST, "good", good_sid))
        self.assertEqual(recv_msg(good)["request_id"], "good")

    def test_business_exception_isolates_connection(self):
        self.start(FailingDouble)
        bad, good = self.connect(), self.connect()
        bad_sid, good_sid = self.login(bad, "bad"), self.login(good, "good")
        send_msg(bad, p.request(p.MessageType.LIST_ROOMS_REQUEST, "fail", bad_sid))
        error = recv_msg(bad)
        self.assertEqual(error["payload"]["code"], "INTERNAL_ERROR")
        self.assertNotIn("RuntimeError", str(error))
        self.assertEqual(bad.recv(1), b"")
        send_msg(good, p.request(p.MessageType.LIST_QUIZZES_REQUEST, "good", good_sid))
        self.assertEqual(recv_msg(good)["request_id"], "good")

    def test_partial_frame_timeout(self):
        with patch("server.FRAME_TIMEOUT", 0.05):
            self.start()
            sock = self.connect()
            sock.sendall(b"\x00")
            self.assertEqual(recv_msg(sock)["payload"]["code"], "INVALID_MESSAGE")
            self.assertEqual(sock.recv(1), b"")

    def test_probe_process_against_real_server(self):
        self.start()
        result = subprocess.run(
            [sys.executable, "tests/probe_client.py", "--server", self.server.address[0],
             "--port", str(self.server.address[1]), "--id", "probe", "--name", "Probe"],
            cwd=ROOT, capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("LOGIN_OK", result.stdout)
        self.assertIn("LOGOUT_OK", result.stdout)
        self.assertNotIn("session_id", result.stdout)


class PartialWriteTests(unittest.TestCase):
    def test_short_write_keeps_remaining_bytes(self):
        app = CoreApplication(bank_fixture())
        server = NetworkServer("127.0.0.1", 0, app)
        self.addCleanup(server.close)
        sock = Mock()
        sock.send.return_value = 3
        peer = Peer(999, sock)
        peer.outgoing.extend(b"12345678")
        server.peers[999] = peer
        with patch.object(server, "_interest"):
            server._write(peer)
        self.assertEqual(peer.outgoing, b"45678")
        sock.send.side_effect = BlockingIOError
        server._write(peer)
        self.assertEqual(peer.outgoing, b"45678")
        # Fake socket was never registered with the real selector.
        server.peers.pop(999)


class StartupTests(unittest.TestCase):
    def test_invalid_bank_no_ready_and_no_listener(self):
        with tempfile.TemporaryDirectory() as tmp:
            bank = Path(tmp) / "bad.json"
            bank.write_text("{}", encoding="utf-8")
            probe = socket.socket()
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
            probe.close()
            result = subprocess.run([sys.executable, "server.py", "--host", "127.0.0.1",
                                     "--port", str(port), "--questions", str(bank)],
                                    cwd=ROOT, capture_output=True, text=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn("SERVER_READY", result.stdout)
            self.assertIn("STARTUP_ERROR", result.stderr)
            with socket.socket() as check:
                check.settimeout(1)
                self.assertNotEqual(check.connect_ex(("127.0.0.1", port)), 0)

    @unittest.skipIf(os.name == "nt", "POSIX subprocess SIGINT test; run in official Linux Docker")
    def test_sigint_releases_listener_and_connections(self):
        with tempfile.TemporaryDirectory() as tmp:
            bank = Path(tmp) / "bank.json"
            bank.write_text(json.dumps(bank_fixture()), encoding="utf-8")
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                port = probe.getsockname()[1]
            proc = subprocess.Popen([sys.executable, "server.py", "--host", "127.0.0.1",
                                     "--port", str(port), "--questions", str(bank)], cwd=ROOT,
                                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                deadline = time.monotonic() + 5
                while True:
                    try:
                        connection = socket.create_connection(("127.0.0.1", port), timeout=0.2)
                        break
                    except OSError:
                        if proc.poll() is not None or time.monotonic() >= deadline:
                            self.fail("subprocess did not listen")
                        time.sleep(0.02)
                with connection:
                    connection.settimeout(3)
                    # Let the server's event loop accept() the connection: a
                    # connection still in the kernel backlog at exit is reset,
                    # while an accepted one receives a clean FIN.
                    time.sleep(0.2)
                    proc.send_signal(signal.SIGINT)
                    stdout, stderr = proc.communicate(timeout=5)
                    self.assertEqual(proc.returncode, 0, stderr)
                    self.assertIn("SERVER_READY", stdout)
                    self.assertEqual(connection.recv(1), b"")
                with socket.socket() as check:
                    check.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    check.bind(("127.0.0.1", port))
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate()
