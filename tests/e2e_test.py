"""Automated verification suite for the Networked Quiz Tournament (CW1).

Runs against the real server (subprocess) over raw TCP using the real
framing/protocol modules, plus in-process unit checks for game.py,
application.py and question_bank.py, plus an in-process CLI smoke test.

Usage
-----
    python3 -B tests/e2e_test.py       (from the folder that contains server.py)
or
    python3 -B e2e_test.py             (from inside tests/)

Python 3.12 standard library only. All artefacts (logs, temporary banks) are
created in this file's own folder and removed before exit.
"""
from __future__ import annotations

import io
import json
import os
import queue
import socket
import struct
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
if os.path.exists(os.path.join(HERE, "server.py")):
    ROOT_DIR = HERE
elif os.path.exists(os.path.join(os.path.dirname(HERE), "server.py")):
    ROOT_DIR = os.path.dirname(HERE)
else:
    raise SystemExit(
        "Cannot locate the quiz code folder: put e2e_test.py next to server.py "
        "or inside a tests/ subfolder of it."
    )
sys.path.insert(0, ROOT_DIR)

import client as client_mod            # noqa: E402
from framing import recv_msg, send_msg  # noqa: E402
import protocol as p                    # noqa: E402
from protocol import MessageType as M   # noqa: E402

BASE = HERE
SERVER_LOG = os.path.join(BASE, "server_e2e.log")
BANK = os.path.join(BASE, "test_bank.json")

failures: list[str] = []


def check(cond, label, extra=""):
    status = "ok  " if cond else "FAIL"
    print(f"[{status}] {label}" + (f"  -> {extra}" if extra and not cond else ""))
    if not cond:
        failures.append(label)


def free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class Conn:
    """One test client connection; a reader thread fills a message queue."""

    def __init__(self, port, name):
        self.name = name
        self.sock = None
        for _ in range(60):
            try:
                self.sock = socket.create_connection(("127.0.0.1", port), timeout=2)
                break
            except OSError:
                time.sleep(0.1)
        if self.sock is None:
            raise RuntimeError(f"{name}: cannot connect")
        self.sock.settimeout(None)
        self.inbox = queue.Queue()
        self.closed = None
        self.events = []
        self.seq = 0
        self.session_id = None
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        try:
            while True:
                self.inbox.put(recv_msg(self.sock))
        except BaseException as exc:
            self.closed = exc
            self.inbox.put(None)

    def send(self, kind, payload=None):
        self.seq += 1
        rid = f"{self.name}-{self.seq:04d}"
        send_msg(self.sock, p.request(kind, rid, self.session_id, **(payload or {})))
        return rid

    def send_raw(self, data):
        self.sock.sendall(data)

    def expect(self, kind, request_id=None, timeout=15.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                item = self.inbox.get(timeout=0.2)
            except queue.Empty:
                continue
            if item is None:
                raise AssertionError(
                    f"{self.name}: closed ({self.closed!r}) while waiting for {kind}")
            self.events.append(item)
            if item.get("type") == kind and (
                    request_id is None or item.get("request_id") == request_id):
                return item
        raise AssertionError(
            f"{self.name}: timeout waiting for {kind} (rid={request_id}); "
            f"recent types: {[m.get('type') for m in self.events[-12:]]}; "
            f"total {len(self.events)} msgs")

    def drain(self, quiet=0.5):
        """Consume everything the server has sent, waiting for a quiet period."""
        deadline = time.monotonic() + quiet
        while True:
            try:
                item = self.inbox.get(timeout=0.2)
            except queue.Empty:
                if time.monotonic() >= deadline:
                    return
                continue
            if item is None:
                raise AssertionError(f"{self.name}: closed while draining ({self.closed!r})")
            self.events.append(item)

    def latest(self, kind):
        return [e for e in self.events if e.get("type") == kind]

    def expect_closed(self, timeout=5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                item = self.inbox.get(timeout=0.2)
            except queue.Empty:
                continue
            if item is None:
                return self.closed
            self.events.append(item)
        raise AssertionError(f"{self.name}: connection did not close in time")

    def close(self):
        # shutdown() first: it interrupts a blocked recv and sends FIN even on
        # Linux, where close() alone does neither while a reader is blocked.
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


def drain_all(conns, quiet=0.5):
    """Drain several connections in parallel so checks stay within deadlines."""
    threads = [threading.Thread(target=conn.drain, args=(quiet,), daemon=True)
               for conn in conns]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()


def start_server(port, bank, log_path):
    logf = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-B", "server.py", "--host", "127.0.0.1", "--port", str(port),
         "--questions", bank],
        cwd=ROOT_DIR, stdout=logf, stderr=subprocess.STDOUT,
    )
    return proc, logf


def wait_ready(log_path, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if "SERVER_READY" in open(log_path, encoding="utf-8").read():
                return True
        except OSError:
            pass
        time.sleep(0.1)
    return False


def stop_server(proc, logf):
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
    logf.close()


# ---------------------------------------------------------------------------
# Flow 1: one room, two players, happy path plus negative cases
# ---------------------------------------------------------------------------

def run_flow(port):
    print("== flow 1: basic pair, negative cases, deadline ==")
    a = Conn(port, "a")
    b = Conn(port, "b")

    # ---- login ----
    rid = a.send(M.LOGIN_REQUEST, {"user_id": "alice", "display_name": "Alice"})
    resp = a.expect("LOGIN_RESPONSE", rid)
    a.session_id = resp["session_id"]
    check(resp["payload"]["user_id"] == "alice", "alice login")
    rid = b.send(M.LOGIN_REQUEST, {"user_id": "bob", "display_name": "Bob"})
    resp = b.expect("LOGIN_RESPONSE", rid)
    b.session_id = resp["session_id"]
    check(resp["payload"]["display_name"] == "Bob", "bob login")

    c = Conn(port, "c")
    rid = c.send(M.LOGIN_REQUEST, {"user_id": "alice", "display_name": "Carol"})
    err = c.expect("ERROR_RESPONSE", rid)
    check(err["payload"]["code"] == "DUPLICATE_USER", "duplicate user rejected",
          err["payload"]["code"])
    rid = c.send(M.LOGIN_REQUEST, {"user_id": "carol", "display_name": "Alice"})
    err = c.expect("ERROR_RESPONSE", rid)
    check(err["payload"]["code"] == "DUPLICATE_USER", "duplicate name rejected",
          err["payload"]["code"])
    rid = c.send(M.LOGIN_REQUEST, {"user_id": "carol", "display_name": "Carol"})
    c.session_id = c.expect("LOGIN_RESPONSE", rid)["session_id"]
    check(bool(c.session_id), "carol login")

    # ---- quiz catalogue ----
    rid = a.send(M.LIST_QUIZZES_REQUEST)
    resp = a.expect("LIST_QUIZZES_RESPONSE", rid)
    quizzes = {q["quiz_id"] for q in resp["payload"]["quizzes"]}
    check("geography" in quizzes, "quiz list contains geography")
    check(all("questions" not in q for q in resp["payload"]["quizzes"]),
          "catalogue hides questions")

    # ---- rooms ----
    rid = a.send(M.CREATE_ROOM_REQUEST, {"quiz_id": "geography"})
    resp = a.expect("CREATE_ROOM_RESPONSE", rid)
    room_id = resp["payload"]["room_id"]
    check(bool(room_id) and resp["payload"].get("players"), "room created")
    a.expect("PLAYER_STATUS_EVENT")

    rid = a.send(M.CREATE_ROOM_REQUEST, {"quiz_id": "geography"})
    err = a.expect("ERROR_RESPONSE", rid)
    check(err["payload"]["code"] == "ALREADY_IN_ROOM", "double create rejected",
          err["payload"]["code"])

    rid = c.send(M.CREATE_ROOM_REQUEST, {"quiz_id": "nope"})
    err = c.expect("ERROR_RESPONSE", rid)
    check(err["payload"]["code"] == "QUIZ_NOT_FOUND", "unknown quiz rejected",
          err["payload"]["code"])

    rid = b.send(M.LIST_ROOMS_REQUEST)
    resp = b.expect("LIST_ROOMS_RESPONSE", rid)
    check(any(r["room_id"] == room_id for r in resp["payload"]["rooms"]), "room listed")

    rid = b.send(M.JOIN_ROOM_REQUEST, {"room_id": room_id})
    resp = b.expect("JOIN_ROOM_RESPONSE", rid)
    check(resp["payload"]["room_id"] == room_id, "bob joined")
    a.expect("PLAYER_STATUS_EVENT")
    b.expect("PLAYER_STATUS_EVENT")

    rid = b.send(M.JOIN_ROOM_REQUEST, {"room_id": room_id})
    err = b.expect("ERROR_RESPONSE", rid)
    check(err["payload"]["code"] == "ALREADY_IN_ROOM", "double join rejected",
          err["payload"]["code"])

    rid = c.send(M.JOIN_ROOM_REQUEST, {"room_id": "NOPE00000000"})
    err = c.expect("ERROR_RESPONSE", rid)
    check(err["payload"]["code"] == "ROOM_NOT_FOUND", "unknown room rejected",
          err["payload"]["code"])

    # carol joins then leaves (membership churn)
    rid = c.send(M.JOIN_ROOM_REQUEST, {"room_id": room_id})
    c.expect("JOIN_ROOM_RESPONSE", rid)
    a.expect("PLAYER_STATUS_EVENT")
    b.expect("PLAYER_STATUS_EVENT")
    c.expect("PLAYER_STATUS_EVENT")
    rid = c.send(M.LEAVE_ROOM_REQUEST)
    c.expect("LEAVE_ROOM_RESPONSE", rid)
    a.expect("PLAYER_STATUS_EVENT")
    b.expect("PLAYER_STATUS_EVENT")

    # player list
    rid = a.send(M.PLAYER_LIST_REQUEST)
    resp = a.expect("PLAYER_LIST_RESPONSE", rid)
    users = {r["user_id"] for r in resp["payload"]["players"]}
    check(users == {"alice", "bob"}, "player list", str(users))

    # ---- readiness ----
    a.send(M.READY_REQUEST, {"ready": True})
    ev = a.expect("PLAYER_STATUS_EVENT")
    b.expect("PLAYER_STATUS_EVENT")
    players = {r["user_id"]: r for r in ev["payload"]["players"]}
    check(players["alice"]["ready"] is True, "alice ready broadcast")
    b.send(M.READY_REQUEST, {"ready": True})
    ev = a.expect("PLAYER_STATUS_EVENT")
    b.expect("PLAYER_STATUS_EVENT")
    players = {r["user_id"]: r for r in ev["payload"]["players"]}
    check(players["alice"]["ready"] and players["bob"]["ready"], "all ready broadcast")

    # ---- start ----
    rid = b.send(M.START_QUIZ_REQUEST)
    err = b.expect("ERROR_RESPONSE", rid)
    check(err["payload"]["code"] == "NOT_ROOM_HOST", "non-host start rejected",
          err["payload"]["code"])

    rid = a.send(M.START_QUIZ_REQUEST)
    a.expect("START_QUIZ_RESPONSE", rid)

    for conn in (a, b):
        ev = conn.expect("PLAYER_STATUS_EVENT")
        check(ev["payload"]["room_state"] == "RUNNING", f"{conn.name} sees RUNNING")
        qs = conn.expect("QUIZ_STARTED_EVENT")
        check(qs["payload"]["quiz_id"] == "geography", f"{conn.name} quiz started")
        q = conn.expect("QUESTION_EVENT")
        check(q["payload"]["question_id"] == "TQ001", f"{conn.name} question 1",
              q["payload"].get("question_id"))
        check(q["payload"]["options"] == {"A": "a1", "B": "b1", "C": "c1", "D": "d1"},
              f"{conn.name} q1 options")
        check("answer" not in q["payload"], f"{conn.name} no answer leak")

    # ---- q1: bob wrong, alice right -> closes ----
    rid = b.send(M.ANSWER_REQUEST, {"question_id": "TQ001", "choice": "B"})
    b.expect("ANSWER_RESPONSE", rid)
    rid = a.send(M.ANSWER_REQUEST, {"question_id": "TQ001", "choice": "A"})
    a.expect("ANSWER_RESPONSE", rid)
    ra = a.expect("QUESTION_RESULT_EVENT")
    check(ra["payload"]["correct_answer"] == "A" and ra["payload"]["your_answer"] == "A"
          and ra["payload"]["points_awarded"] == 10, "alice scored 10", str(ra["payload"]))
    rb = b.expect("QUESTION_RESULT_EVENT")
    check(rb["payload"]["your_answer"] == "B" and rb["payload"]["points_awarded"] == 0,
          "bob scored 0", str(rb["payload"]))
    a.expect("QUESTION_EVENT")
    b.expect("QUESTION_EVENT")

    # ---- leaderboard ----
    rid = a.send(M.LEADERBOARD_REQUEST)
    resp = a.expect("LEADERBOARD_RESPONSE", rid)
    lb = {r["user_id"]: r for r in resp["payload"]["leaderboard"]}
    check(lb["alice"]["score"] == 10 and lb["bob"]["score"] == 0, "leaderboard after q1",
          str(resp["payload"]))

    # ---- q2: duplicate + wrong-qid errors, then both answer ----
    rid = b.send(M.ANSWER_REQUEST, {"question_id": "TQ002", "choice": "A"})
    b.expect("ANSWER_RESPONSE", rid)
    rid = b.send(M.ANSWER_REQUEST, {"question_id": "TQ002", "choice": "A"})
    err = b.expect("ERROR_RESPONSE", rid)
    check(err["payload"]["code"] == "DUPLICATE_ANSWER", "duplicate answer rejected",
          err["payload"]["code"])
    rid = b.send(M.ANSWER_REQUEST, {"question_id": "TQ999", "choice": "A"})
    err = b.expect("ERROR_RESPONSE", rid)
    check(err["payload"]["code"] == "INVALID_ANSWER", "wrong question id rejected",
          err["payload"]["code"])
    rid = a.send(M.ANSWER_REQUEST, {"question_id": "TQ002", "choice": "B"})
    a.expect("ANSWER_RESPONSE", rid)
    a.expect("QUESTION_RESULT_EVENT")
    b.expect("QUESTION_RESULT_EVENT")
    a.expect("QUESTION_EVENT")
    b.expect("QUESTION_EVENT")

    # ---- q3: nobody answers; deadline closes it (20 s) ----
    t0 = time.monotonic()
    ra = a.expect("QUESTION_RESULT_EVENT", timeout=35)
    check(ra["payload"]["question_id"] == "TQ003", "q3 closed by deadline",
          ra["payload"].get("question_id"))
    check(ra["payload"]["your_answer"] is None, "q3 no answer recorded")
    rb = b.expect("QUESTION_RESULT_EVENT", timeout=35)
    check(rb["payload"]["points_awarded"] == 0, "q3 zero points")
    a.expect("QUESTION_EVENT")
    b.expect("QUESTION_EVENT")
    print(f"  (q3 deadline closed after {time.monotonic() - t0:.1f}s)")

    # ---- malformed frame from a fresh connection ----
    d = Conn(port, "d")
    d.send_raw(b"\xff\xff\xff\xff")
    err = d.expect("ERROR_RESPONSE")
    check(err["payload"]["code"] == "INVALID_MESSAGE", "malformed frame rejected",
          str(err.get("payload")))
    d.expect_closed()
    d.close()

    # regression: a deeply nested JSON frame must be rejected cleanly and the
    # server must stay alive (the C-accelerated parser handles deep nesting,
    # so this takes the protocol-validation path; the framing decoder also
    # converts any parser exception into a per-connection FramingError).
    e = Conn(port, "e")
    nested_body = (b'{"version":1,"type":"LIST_QUIZZES_REQUEST",'
                   b'"request_id":"r-nested","payload":'
                   + b"[" * 5000 + b"]" * 5000 + b"}")
    e.send_raw(struct.pack("!I", len(nested_body)) + nested_body)
    err = e.expect("ERROR_RESPONSE")
    check(err["payload"]["code"] == "INVALID_MESSAGE", "nested JSON rejected",
          str(err.get("payload")))
    e.close()

    # regression: invalid UTF-8 inside a frame must take the FramingError
    # path, close only this connection, and leave the server running.
    f = Conn(port, "f")
    utf8_bad = b'{"version":1,"type":"LIST_QUIZZES_REQUEST",' \
               b'"request_id":"r-utf8","payload":\xff\xfe\xff}'
    f.send_raw(struct.pack("!I", len(utf8_bad)) + utf8_bad)
    err = f.expect("ERROR_RESPONSE")
    check(err["payload"]["code"] == "INVALID_MESSAGE", "invalid UTF-8 frame rejected",
          str(err.get("payload")))
    f.expect_closed()
    f.close()

    rid = a.send(M.LIST_QUIZZES_REQUEST)
    resp = a.expect("LIST_QUIZZES_RESPONSE", rid)
    check(bool(resp["payload"]["quizzes"]), "server alive after hostile frames")

    # regression: a request missing the session_id key entirely must get a
    # clean INVALID_SESSION error; the server must not KeyError or disconnect.
    x = Conn(port, "x")
    send_msg(x.sock, {"version": 1, "type": "LIST_QUIZZES_REQUEST",
                      "request_id": "r-missing-sid", "payload": {}})
    err = x.expect("ERROR_RESPONSE", "r-missing-sid")
    check(err["payload"]["code"] == "INVALID_SESSION", "missing session_id key rejected",
          str(err.get("payload")))
    rid = x.send(M.LOGIN_REQUEST, {"user_id": "xman", "display_name": "Xman"})
    x.session_id = x.expect("LOGIN_RESPONSE", rid)["session_id"]
    check(bool(x.session_id), "connection usable after missing-key request")
    rid = x.send(M.LOGOUT_REQUEST)
    x.expect("LOGOUT_RESPONSE", rid)
    x.expect_closed()

    # ---- leaves during q4; host reassignment; room closes when empty ----
    rid = a.send(M.LEAVE_ROOM_REQUEST)
    resp = a.expect("LEAVE_ROOM_RESPONSE", rid)
    check(resp["payload"]["room_id"] == room_id, "alice left")
    ev = b.expect("PLAYER_STATUS_EVENT")
    rows = {r["user_id"]: r for r in ev["payload"]["players"]}
    check(set(rows) == {"bob"}, "bob alone after alice leaves", str(rows))
    check(rows["bob"].get("is_host") is True, "host reassigned to bob",
          str(rows.get("bob")))
    rid = b.send(M.LEAVE_ROOM_REQUEST)
    b.expect("LEAVE_ROOM_RESPONSE", rid)
    ev = b.expect("ROOM_CLOSED_EVENT")
    check(ev["payload"]["room_id"] == room_id, "room closed event to last leaver")

    # ---- server still healthy ----
    rid = a.send(M.LIST_QUIZZES_REQUEST)
    resp = a.expect("LIST_QUIZZES_RESPONSE", rid)
    check(bool(resp["payload"]["quizzes"]), "server alive after room teardown")

    # ---- logout: ack then server closes ----
    rid = a.send(M.LOGOUT_REQUEST)
    resp = a.expect("LOGOUT_RESPONSE", rid)
    check(resp["session_id"] == a.session_id, "logout ack")
    a.expect_closed()
    rid = b.send(M.LOGOUT_REQUEST)
    b.expect("LOGOUT_RESPONSE", rid)
    b.expect_closed()

    # regression: logging out while still in a room (as its last member)
    # must return LOGOUT_RESPONSE, not a session error (see defect record).
    rid = c.send(M.CREATE_ROOM_REQUEST, {"quiz_id": "geography"})
    c.expect("CREATE_ROOM_RESPONSE", rid)
    c.expect("PLAYER_STATUS_EVENT")
    rid = c.send(M.LOGOUT_REQUEST)
    resp = c.expect("LOGOUT_RESPONSE", rid)
    check(resp["session_id"] == c.session_id, "in-room logout ack")
    c.expect_closed()


# ---------------------------------------------------------------------------
# Flow 2: complete an entire quiz; finish, winner, FINISHED room state
# ---------------------------------------------------------------------------

def run_finish_flow(port):
    print("== flow 2: full quiz completion, winner, FINISHED state ==")
    e = Conn(port, "e")
    f = Conn(port, "f")
    rid = e.send(M.LOGIN_REQUEST, {"user_id": "eve", "display_name": "Eve"})
    e.session_id = e.expect("LOGIN_RESPONSE", rid)["session_id"]
    rid = f.send(M.LOGIN_REQUEST, {"user_id": "frank", "display_name": "Frank"})
    f.session_id = f.expect("LOGIN_RESPONSE", rid)["session_id"]

    rid = e.send(M.CREATE_ROOM_REQUEST, {"quiz_id": "geography"})
    room2 = e.expect("CREATE_ROOM_RESPONSE", rid)["payload"]["room_id"]
    e.expect("PLAYER_STATUS_EVENT")
    rid = f.send(M.JOIN_ROOM_REQUEST, {"room_id": room2})
    f.expect("JOIN_ROOM_RESPONSE", rid)
    e.expect("PLAYER_STATUS_EVENT")
    f.expect("PLAYER_STATUS_EVENT")
    e.send(M.READY_REQUEST, {"ready": True})
    e.expect("PLAYER_STATUS_EVENT")
    f.expect("PLAYER_STATUS_EVENT")
    f.send(M.READY_REQUEST, {"ready": True})
    e.expect("PLAYER_STATUS_EVENT")
    f.expect("PLAYER_STATUS_EVENT")

    rid = e.send(M.START_QUIZ_REQUEST)
    e.expect("START_QUIZ_RESPONSE", rid)
    e.expect("PLAYER_STATUS_EVENT")
    e.expect("QUIZ_STARTED_EVENT")
    e.expect("QUESTION_EVENT")
    f.expect("PLAYER_STATUS_EVENT")
    f.expect("QUIZ_STARTED_EVENT")
    f.expect("QUESTION_EVENT")

    answers = {"TQ001": "A", "TQ002": "B", "TQ003": "C", "TQ004": "D", "TQ005": "A"}
    for i, qid in enumerate(["TQ001", "TQ002", "TQ003", "TQ004", "TQ005"]):
        rid = e.send(M.ANSWER_REQUEST, {"question_id": qid, "choice": answers[qid]})
        e.expect("ANSWER_RESPONSE", rid)
        rid = f.send(M.ANSWER_REQUEST, {"question_id": qid, "choice": answers[qid]})
        f.expect("ANSWER_RESPONSE", rid)
        e.expect("QUESTION_RESULT_EVENT")
        f.expect("QUESTION_RESULT_EVENT")
        if i < 4:
            e.expect("QUESTION_EVENT")
            f.expect("QUESTION_EVENT")
        else:
            fe = e.expect("QUIZ_FINISHED_EVENT")
            check(fe["payload"]["winner"] == "Eve", "winner announced",
                  str(fe["payload"].get("winner")))
            lb = {r["user_id"]: r for r in fe["payload"]["final_leaderboard"]}
            check(lb["eve"]["score"] == 50 and lb["frank"]["score"] == 50,
                  "final scores 50/50",
                  f"{lb['eve'].get('score')}/{lb['frank'].get('score')}")
            ff = f.expect("QUIZ_FINISHED_EVENT")
            check(bool(ff["payload"]["final_leaderboard"]), "frank sees final leaderboard")

    ev = e.expect("PLAYER_STATUS_EVENT")
    check(ev["payload"]["room_state"] == "FINISHED", "room FINISHED after quiz",
          ev["payload"].get("room_state"))
    f.expect("PLAYER_STATUS_EVENT")

    rid = e.send(M.START_QUIZ_REQUEST)
    err = e.expect("ERROR_RESPONSE", rid)
    check(err["payload"]["code"] == "INVALID_REQUEST", "restart rejected",
          err["payload"]["code"])
    rid = e.send(M.ANSWER_REQUEST, {"question_id": "TQ005", "choice": "A"})
    err = e.expect("ERROR_RESPONSE", rid)
    check(err["payload"]["code"] == "INVALID_REQUEST", "answer after finish rejected",
          err["payload"]["code"])
    rid = e.send(M.LEADERBOARD_REQUEST)
    resp = e.expect("LEADERBOARD_RESPONSE", rid)
    lb = {r["user_id"]: r for r in resp["payload"]["leaderboard"]}
    check(lb["eve"]["score"] == 50 and lb["frank"]["score"] == 50,
          "final leaderboard queryable after finish", str(resp["payload"]))

    rid = e.send(M.LEAVE_ROOM_REQUEST)
    e.expect("LEAVE_ROOM_RESPONSE", rid)
    f.expect("PLAYER_STATUS_EVENT")
    rid = f.send(M.LEAVE_ROOM_REQUEST)
    f.expect("LEAVE_ROOM_RESPONSE", rid)
    f.expect("ROOM_CLOSED_EVENT")

    rid = e.send(M.LOGOUT_REQUEST)
    e.expect("LOGOUT_RESPONSE", rid)
    e.expect_closed()
    rid = f.send(M.LOGOUT_REQUEST)
    f.expect("LOGOUT_RESPONSE", rid)
    f.expect_closed()


# ---------------------------------------------------------------------------
# Flow 3: ten clients, two rooms, isolation, abrupt disconnect
# ---------------------------------------------------------------------------

def run_load_flow(port):
    print("== flow 3: 10 clients, 2 rooms, isolation, abrupt disconnect ==")
    clients = [Conn(port, f"w{i:02d}") for i in range(10)]
    for i, conn in enumerate(clients):
        rid = conn.send(M.LOGIN_REQUEST,
                        {"user_id": f"user{i:02d}", "display_name": f"User{i:02d}"})
        conn.session_id = conn.expect("LOGIN_RESPONSE", rid)["session_id"]
    check(all(c.session_id for c in clients), "10 clients logged in")

    room_a = clients[0:5]
    room_b = clients[5:10]
    rid = room_a[0].send(M.CREATE_ROOM_REQUEST, {"quiz_id": "geography"})
    room_a_id = room_a[0].expect("CREATE_ROOM_RESPONSE", rid)["payload"]["room_id"]
    rid = room_b[0].send(M.CREATE_ROOM_REQUEST, {"quiz_id": "geography"})
    room_b_id = room_b[0].expect("CREATE_ROOM_RESPONSE", rid)["payload"]["room_id"]
    check(room_a_id != room_b_id, "two distinct rooms", f"{room_a_id} vs {room_b_id}")
    for conn in room_a[1:]:
        rid = conn.send(M.JOIN_ROOM_REQUEST, {"room_id": room_a_id})
        conn.expect("JOIN_ROOM_RESPONSE", rid)
    for conn in room_b[1:]:
        rid = conn.send(M.JOIN_ROOM_REQUEST, {"room_id": room_b_id})
        conn.expect("JOIN_ROOM_RESPONSE", rid)
    drain_all(clients)

    for conn in room_a + room_b:
        conn.send(M.READY_REQUEST, {"ready": True})
    drain_all(clients)
    last_a = room_a[0].latest("PLAYER_STATUS_EVENT")[-1]["payload"]["players"]
    last_b = room_b[0].latest("PLAYER_STATUS_EVENT")[-1]["payload"]["players"]
    check(len(last_a) == 5 and all(r["ready"] for r in last_a), "room A: 5 ready")
    check(len(last_b) == 5 and all(r["ready"] for r in last_b), "room B: 5 ready")

    rid = room_a[0].send(M.START_QUIZ_REQUEST)
    room_a[0].expect("START_QUIZ_RESPONSE", rid)
    rid = room_b[0].send(M.START_QUIZ_REQUEST)
    room_b[0].expect("START_QUIZ_RESPONSE", rid)
    drain_all(clients)
    for conn in room_a + room_b:
        questions = conn.latest("QUESTION_EVENT")
        check(bool(questions), f"{conn.name} got a question")
        if questions:
            check(questions[-1]["payload"]["question_id"] == "TQ001",
                  f"{conn.name} q1 open", questions[-1]["payload"].get("question_id"))

    # isolation: no client may ever see an event from the other room
    for conn in room_a:
        cross = [e for e in conn.events
                 if e.get("payload", {}).get("room_id") == room_b_id]
        check(not cross, f"{conn.name} sees no room B events")
    for conn in room_b:
        cross = [e for e in conn.events
                 if e.get("payload", {}).get("room_id") == room_a_id]
        check(not cross, f"{conn.name} sees no room A events")

    # abrupt disconnect of w01 (room A member) without logout
    room_a[1].close()
    active = room_a[:1] + room_a[2:] + room_b
    drain_all(active)

    # room A continues: the remaining four answer TQ001 correctly
    room_a_open = (room_a[0], room_a[2], room_a[3], room_a[4])
    for conn in room_a_open:
        conn.send(M.ANSWER_REQUEST, {"question_id": "TQ001", "choice": "A"})
    for conn in room_a_open:
        conn.expect("ANSWER_RESPONSE")
    for conn in room_a_open:
        conn.expect("QUESTION_RESULT_EVENT")
    for conn in room_a_open:
        res = conn.latest("QUESTION_RESULT_EVENT")[-1]["payload"]
        check(res["points_awarded"] == 10, f"{conn.name} scored 10 in room A")

    # room B unaffected: its five players answer TQ001
    for conn in room_b:
        conn.send(M.ANSWER_REQUEST, {"question_id": "TQ001", "choice": "A"})
    for conn in room_b:
        conn.expect("ANSWER_RESPONSE")
    for conn in room_b:
        conn.expect("QUESTION_RESULT_EVENT")
    for conn in room_b:
        res = conn.latest("QUESTION_RESULT_EVENT")[-1]["payload"]
        check(res["points_awarded"] == 10, f"{conn.name} scored 10 in room B")

    rid = room_a[0].send(M.LEADERBOARD_REQUEST)
    lb = room_a[0].expect("LEADERBOARD_RESPONSE", rid)["payload"]["leaderboard"]
    check(len(lb) == 5 and sum(r["score"] for r in lb) == 40
          and lb[0]["score"] == 10,
          "room A leaderboard keeps disconnected player at 0", str(lb))
    rid = room_a[0].send(M.PLAYER_LIST_REQUEST)
    rows = room_a[0].expect("PLAYER_LIST_RESPONSE", rid)["payload"]["players"]
    check(len(rows) == 4, "room A has 4 players after disconnect", str(len(rows)))

    # teardown: leave + logout the nine remaining clients
    for conn in active:
        rid = conn.send(M.LEAVE_ROOM_REQUEST)
        conn.expect("LEAVE_ROOM_RESPONSE", rid)
    drain_all(active)
    for conn in active:
        rid = conn.send(M.LOGOUT_REQUEST)
        conn.expect("LOGOUT_RESPONSE", rid)
        conn.expect_closed()


# ---------------------------------------------------------------------------
# Unit checks (no server): application, game, question bank
# ---------------------------------------------------------------------------

def run_application_unit_checks():
    print("== unit: application late-answer regression (no sockets) ==")
    import time as time_mod
    import application as app_mod

    bank = {
        "schema_version": 1,
        "quizzes": [{
            "quiz_id": "unit", "title": "U", "description": "",
            "questions": [
                {"question_id": "UQ1", "text": "1?",
                 "options": {"A": "a", "B": "b", "C": "c", "D": "d"},
                 "answer": "A", "time_limit": 5, "points": 10},
                {"question_id": "UQ2", "text": "2?",
                 "options": {"A": "a", "B": "b", "C": "c", "D": "d"},
                 "answer": "B", "time_limit": 5, "points": 20},
            ],
        }],
    }
    app = app_mod.CoreApplication(bank)

    def req(conn, kind, rid, sid, **payload):
        return app.on_request(conn, p.request(kind, rid, sid, **payload),
                              time_mod.monotonic())

    d = req(1, M.LOGIN_REQUEST, "r-la", None, user_id="a", display_name="A")
    sid_a = d[0].message["session_id"]
    d = req(2, M.LOGIN_REQUEST, "r-lb", None, user_id="b", display_name="B")
    sid_b = d[0].message["session_id"]
    d = req(1, M.CREATE_ROOM_REQUEST, "r-cr", sid_a, quiz_id="unit")
    room_id = d[0].message["payload"]["room_id"]
    req(2, M.JOIN_ROOM_REQUEST, "r-jr", sid_b, room_id=room_id)
    req(1, M.READY_REQUEST, "r-ra", sid_a, ready=True)
    req(2, M.READY_REQUEST, "r-rb", sid_b, ready=True)
    d = req(1, M.START_QUIZ_REQUEST, "r-st", sid_a)
    types = [x.message["type"] for x in d]
    check("QUIZ_STARTED_EVENT" in types and "QUESTION_EVENT" in types,
          "app: quiz started events")

    # player a answers correctly; question stays open
    d = req(1, M.ANSWER_REQUEST, "r-aa", sid_a, question_id="UQ1", choice="A")
    check([x.message["type"] for x in d] == ["ANSWER_RESPONSE"], "app: first answer accepted")

    # player b answers AFTER the deadline; submit_answer closes the question,
    # and every close event must be delivered with the error, not lost.
    game = app.games[room_id]
    d = app.on_request(2, p.request(M.ANSWER_REQUEST, "r-ab", sid_b,
                                    question_id="UQ1", choice="B"),
                       game.deadline + 1.0)
    types = [x.message["type"] for x in d]
    check("ERROR_RESPONSE" in types, "app: late answer rejected")
    err = next(x.message for x in d if x.message["type"] == "ERROR_RESPONSE")
    check(err["payload"]["code"] == "QUESTION_CLOSED", "app: QUESTION_CLOSED code",
          err["payload"].get("code"))
    check(any(t == "QUESTION_RESULT_EVENT" for t in types),
          "app: close events delivered immediately")
    check(any(t == "QUESTION_EVENT" and x.message["payload"]["question_id"] == "UQ2"
              for t, x in zip(types, d)),
          "app: next question delivered with full time limit")
    check(game.finished is False, "app: game continues after q1 close")


def run_game_unit_checks():
    print("== unit: game timing/scoring with a fake clock ==")
    import game as game_mod

    def make_quiz():
        return {
            "quiz_id": "unit", "title": "Unit",
            "questions": [
                {"question_id": "UQ01", "text": "one?",
                 "options": {"A": "a", "B": "b", "C": "c", "D": "d"},
                 "answer": "A", "time_limit": 5, "points": 10},
                {"question_id": "UQ02", "text": "two?",
                 "options": {"A": "a", "B": "b", "C": "c", "D": "d"},
                 "answer": "B", "time_limit": 5, "points": 20},
            ],
        }

    state = {"t": 1000.0}
    game = game_mod.QuizGame("UNIT1", make_quiz(), {"alice": "Alice", "bob": "Bob"},
                             clock=lambda: state["t"])
    game.start()
    evs = game.take_events()
    kinds = [e["kind"] for e in evs]
    check("QUIZ_STARTED_EVENT" in kinds and "QUESTION_EVENT" in kinds, "start emits events")
    check("answer" not in evs[-1]["payload"], "open question hides answer")

    check(game.submit_answer("alice", "UQ01", "A")["accepted"], "alice accepted")
    check(game.submit_answer("bob", "UQ01", "C")["accepted"], "bob accepted")
    evs = game.take_events()
    results = [e for e in evs if e["kind"] == "QUESTION_RESULT_EVENT"]
    check(len(results) == 2, "two result events")
    by_user = {e["recipient_user_id"]: e["payload"] for e in results}
    check(by_user["alice"]["points_awarded"] == 10 and by_user["bob"]["points_awarded"] == 0,
          "per-user scoring", str(by_user))
    check(any(e["kind"] == "QUESTION_EVENT" and e["payload"]["question_id"] == "UQ02"
              for e in evs), "next question opened")

    check(game.submit_answer("alice", "UQ02", "A")["accepted"], "alice q2 accepted")
    r = game.submit_answer("alice", "UQ02", "B")
    check((not r["accepted"]) and r["code"] == "DUPLICATE_ANSWER", "duplicate rejected")

    # late answer closes the open question and opens the next one; the server
    # drains these events immediately (regression for the application fix).
    state["t"] += 5.5  # past UQ02's deadline, before any tick
    r = game.submit_answer("bob", "UQ02", "B", now=state["t"])
    check((not r["accepted"]) and r["code"] == "QUESTION_CLOSED", "late answer rejected")
    evs = game.take_events()
    check(any(e["kind"] == "QUESTION_RESULT_EVENT" for e in evs), "close events produced")
    check(game.finished and any(e["kind"] == "QUIZ_FINISHED_EVENT" for e in evs),
          "quiz finished with final event")

    # tick path: deadline expiry without answers
    state2 = {"t": 0.0}
    g2 = game_mod.QuizGame("UNIT2", make_quiz(), {"x": "X"}, clock=lambda: state2["t"])
    g2.start()
    g2.take_events()
    state2["t"] += 5.1
    check(g2.tick() is True, "tick closes expired question")
    check(any(e["kind"] == "QUESTION_RESULT_EVENT" for e in g2.take_events()),
          "tick emits result")

    # leaderboard ranking is deterministic; alice's UQ02 answer 'A' was wrong
    # (correct: B), so her final score is 10 from UQ01 alone.
    rows = game.leaderboard()
    check(rows[0]["user_id"] == "alice" and rows[0]["score"] == 10, "leaderboard order",
          str(rows))

    # regression: a departed player's answer must not close the question
    # while another player still present has not answered.
    state3 = {"t": 0.0}
    g3 = game_mod.QuizGame("UNIT3", make_quiz(), {"a": "A", "b": "B", "c": "C"},
                           clock=lambda: state3["t"])
    g3.start()
    g3.take_events()
    check(g3.submit_answer("a", "UQ01", "A")["accepted"], "g3 a answered")
    g3.remove_player("a")  # the answered player leaves
    check(g3.submit_answer("b", "UQ01", "A")["accepted"], "g3 b answered")
    check(g3.current_question["question_id"] == "UQ01",
          "question stays open while c has not answered")
    check(g3.submit_answer("c", "UQ01", "B")["accepted"], "g3 c answered")
    check(g3.current_question["question_id"] == "UQ02",
          "question closes when all remaining players answered")

    # regression: /score must not leak the current question's points before
    # it closes; scoring applies only at closure.
    state4 = {"t": 0.0}
    g4 = game_mod.QuizGame("UNIT4", make_quiz(), {"alice": "A", "bob": "B"},
                           clock=lambda: state4["t"])
    g4.start()
    g4.take_events()
    check(g4.submit_answer("alice", "UQ01", "A")["accepted"], "g4 alice answered first")
    rows = g4.leaderboard()
    check(all(r["score"] == 0 for r in rows),
          "no score visible before closure", str(rows))
    check(g4.submit_answer("bob", "UQ01", "C")["accepted"], "g4 bob answered")
    g4.take_events()
    rows = g4.leaderboard()
    check(rows[0]["user_id"] == "alice" and rows[0]["score"] == 10,
          "score applied after closure", str(rows))


def run_bank_unit_checks():
    print("== unit: question-bank validation matrix ==")
    import question_bank as qb

    def dump(name, obj):
        path = os.path.join(BASE, name)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(obj if isinstance(obj, str) else json.dumps(obj, ensure_ascii=False))
        return path

    def make_quiz(qid="quiz-1", questions=5, **extra):
        quiz = {"quiz_id": qid, "title": "Title", "description": "Desc",
                "questions": [], **extra}
        for i in range(questions):
            quiz["questions"].append({
                "question_id": f"{qid}-{i:03d}", "text": "Text?",
                "options": {"A": "a", "B": "b", "C": "c", "D": "d"},
                "answer": "A", "time_limit": 5, "points": 1})
        return quiz

    def expect_ok(name, obj, label):
        try:
            data = qb.load_question_bank(dump(name, obj))
            check(data is not None, label)
            return data
        except qb.QuestionBankError as exc:
            check(False, label, str(exc))
            return None
        finally:
            try:
                os.remove(os.path.join(BASE, name))
            except OSError:
                pass

    def expect_fail(name, obj, token, label):
        try:
            if obj is None:
                path = os.path.join(BASE, name)  # deliberately absent
            else:
                path = dump(name, obj)
            qb.load_question_bank(path)
            check(False, label, "accepted unexpectedly")
        except qb.QuestionBankError as exc:
            check(token.lower() in str(exc).lower(), label, str(exc))
        except Exception as exc:
            check(False, label, f"wrong exception {type(exc).__name__}: {exc}")
        finally:
            if obj is not None:
                try:
                    os.remove(os.path.join(BASE, name))
                except OSError:
                    pass

    # ---- valid: minimal file with extra members (forward compatibility) ----
    minimal = {
        "schema_version": 1,
        "extra_top": "allowed",
        "quizzes": [make_quiz("min-quiz", extra_quiz_field=1)],
    }
    data = expect_ok("bank_ok_min.json", minimal, "minimal valid bank with extra fields")
    if data is not None:
        check(data["extra_top"] == "allowed", "extra top-level member kept")

    # ---- valid: maximum boundaries ----
    big_question = {
        "question_id": "big-quiz-000", "text": "T" * 500,
        "options": {"A": "a" * 200, "B": "b", "C": "c", "D": "d"},
        "answer": "A", "time_limit": 60, "points": 1000}
    quiz50 = make_quiz("big-quiz", questions=50)
    quiz50["questions"][0] = big_question
    quiz50["title"] = "T" * 100
    quiz50["description"] = "D" * 300
    expect_ok("bank_ok_max.json",
              {"schema_version": 1, "quizzes": [quiz50] + [make_quiz(f"q{i:02d}") for i in range(19)]},
              "maximum boundaries: 20 quizzes, 50 questions, long strings")

    # ---- invalid files and schemas ----
    expect_fail("bank_missing.json", None, "cannot access", "missing file rejected")
    expect_fail("bank_empty.json", "", "empty", "empty file rejected")
    expect_fail("bank_badjson.json", "{not json", "invalid json", "malformed JSON rejected")
    with open(os.path.join(BASE, "bank_badutf8.json"), "wb") as fh:
        fh.write(b'\xff\xfe{"schema_version": 1}')
    try:
        try:
            qb.load_question_bank(os.path.join(BASE, "bank_badutf8.json"))
            check(False, "invalid UTF-8 rejected", "accepted unexpectedly")
        except qb.QuestionBankError as exc:
            check("utf-8" in str(exc).lower(), "invalid UTF-8 rejected", str(exc))
    finally:
        os.remove(os.path.join(BASE, "bank_badutf8.json"))

    expect_fail("bank_noversion.json", {"quizzes": [make_quiz()]}, "schema_version",
                "missing schema_version rejected")
    expect_fail("bank_badversion.json", {"schema_version": 2, "quizzes": [make_quiz()]},
                "schema_version", "schema_version != 1 rejected")
    expect_fail("bank_noquizzes.json", {"schema_version": 1}, "quizzes",
                "missing quizzes rejected")
    expect_fail("bank_0quizzes.json", {"schema_version": 1, "quizzes": []},
                "between 1 and 20", "empty quizzes rejected")
    expect_fail("bank_21quizzes.json",
                {"schema_version": 1, "quizzes": [make_quiz(f"q{i:02d}") for i in range(21)]},
                "between 1 and 20", "21 quizzes rejected")
    expect_fail("bank_dupquiz.json",
                {"schema_version": 1, "quizzes": [make_quiz("same"), make_quiz("same")]},
                "duplicate quiz_id", "duplicate quiz_id rejected")
    dup = {"schema_version": 1, "quizzes": [make_quiz("qa"), make_quiz("qb")]}
    dup["quizzes"][1]["questions"][0]["question_id"] = "qa-000"
    expect_fail("bank_dupqid.json", dup, "duplicate question_id",
                "duplicate question_id rejected")
    expect_fail("bank_4q.json", {"schema_version": 1, "quizzes": [make_quiz(questions=4)]},
                "between 5 and 50", "4-question quiz rejected")
    expect_fail("bank_51q.json", {"schema_version": 1, "quizzes": [make_quiz(questions=51)]},
                "between 5 and 50", "51-question quiz rejected")
    expect_fail("bank_badid.json", {"schema_version": 1, "quizzes": [make_quiz("bad id")]},
                "1-32 characters", "quiz_id with space rejected")
    bad_title = make_quiz()
    bad_title["title"] = "T" * 101
    expect_fail("bank_badtitle.json", {"schema_version": 1, "quizzes": [bad_title]},
                "between 1 and 100", "101-char title rejected")
    bad_desc = make_quiz()
    bad_desc["description"] = "D" * 301
    expect_fail("bank_baddesc.json", {"schema_version": 1, "quizzes": [bad_desc]},
                "between 0 and 300", "301-char description rejected")
    bad_text = make_quiz()
    bad_text["questions"][0]["text"] = "T" * 501
    expect_fail("bank_badtext.json", {"schema_version": 1, "quizzes": [bad_text]},
                "between 1 and 500", "501-char question text rejected")
    bad_ctrl = make_quiz()
    bad_ctrl["title"] = "bad\ttitle"
    expect_fail("bank_badctrl.json", {"schema_version": 1, "quizzes": [bad_ctrl]},
                "visible characters", "control character rejected")
    # Professor's clarification: strip surrounding spaces before length
    # checks; whitespace-only values are invalid; empty is valid only at 0.
    bad_sp = make_quiz()
    bad_sp["title"] = "   "
    expect_fail("bank_sp_title.json", {"schema_version": 1, "quizzes": [bad_sp]},
                "visible character", "spaces-only title rejected")
    bad_sp2 = make_quiz()
    bad_sp2["description"] = "   "
    expect_fail("bank_sp_desc.json", {"schema_version": 1, "quizzes": [bad_sp2]},
                "visible character", "spaces-only description rejected")
    bad_sp3 = make_quiz()
    bad_sp3["questions"][0]["options"]["A"] = " "
    expect_fail("bank_sp_opt.json", {"schema_version": 1, "quizzes": [bad_sp3]},
                "visible character", "spaces-only option rejected")
    ok_sp = make_quiz()
    ok_sp["title"] = "  T  "
    expect_ok("bank_sp_ok.json", {"schema_version": 1, "quizzes": [ok_sp]},
              "edge spaces stripped before length check")
    ok_sp2 = make_quiz()
    ok_sp2["title"] = " " + "T" * 100 + " "
    expect_ok("bank_sp_ok2.json", {"schema_version": 1, "quizzes": [ok_sp2]},
              "100-char title with edge spaces valid")
    ok_sp3 = make_quiz()
    ok_sp3["description"] = ""
    expect_ok("bank_sp_ok3.json", {"schema_version": 1, "quizzes": [ok_sp3]},
              "empty description still valid")
    bad_opt = make_quiz()
    del bad_opt["questions"][0]["options"]["D"]
    expect_fail("bank_badopt.json", {"schema_version": 1, "quizzes": [bad_opt]},
                "exactly the keys a, b, c and d", "option key missing rejected")
    bad_opt2 = make_quiz()
    bad_opt2["questions"][0]["options"]["E"] = "e"
    expect_fail("bank_badopt2.json", {"schema_version": 1, "quizzes": [bad_opt2]},
                "exactly the keys a, b, c and d", "extra option key rejected")
    bad_opt3 = make_quiz()
    bad_opt3["questions"][0]["options"]["A"] = "a" * 201
    expect_fail("bank_badopt3.json", {"schema_version": 1, "quizzes": [bad_opt3]},
                "between 1 and 200", "201-char option rejected")
    bad_ans = make_quiz()
    bad_ans["questions"][0]["answer"] = "E"
    expect_fail("bank_badans.json", {"schema_version": 1, "quizzes": [bad_ans]},
                "'a', 'b', 'c' or 'd'", "answer E rejected")
    bad_tl = make_quiz()
    bad_tl["questions"][0]["time_limit"] = 4
    expect_fail("bank_badtl.json", {"schema_version": 1, "quizzes": [bad_tl]},
                "between 5 and 60", "time_limit 4 rejected")
    bad_tl2 = make_quiz()
    bad_tl2["questions"][0]["time_limit"] = 61
    expect_fail("bank_badtl2.json", {"schema_version": 1, "quizzes": [bad_tl2]},
                "between 5 and 60", "time_limit 61 rejected")
    bad_pts = make_quiz()
    bad_pts["questions"][0]["points"] = 0
    expect_fail("bank_badpts.json", {"schema_version": 1, "quizzes": [bad_pts]},
                "between 1 and 1000", "points 0 rejected")
    bad_pts2 = make_quiz()
    bad_pts2["questions"][0]["points"] = True  # bool must fail the int check
    expect_fail("bank_badpts2.json", {"schema_version": 1, "quizzes": [bad_pts2]},
                "must be an integer", "boolean points rejected")
    expect_fail("bank_badtype.json", {"schema_version": "1", "quizzes": [make_quiz()]},
                "must be an integer", "string schema_version rejected")
    expect_fail("bank_badtype2.json", {"schema_version": 1, "quizzes": "nope"},
                "must be a json array", "non-array quizzes rejected")

    # ---- the server must refuse an invalid bank before listening ----
    bad_path = dump("bank_server_bad.json", {"schema_version": 2, "quizzes": [make_quiz()]})
    port = free_port()
    log_path = os.path.join(BASE, "server_badbank.log")
    proc, logf = start_server(port, bad_path, log_path)
    rc = proc.wait(timeout=20)
    logf.close()
    text = open(log_path, encoding="utf-8").read()
    check(rc != 0, "server: invalid bank non-zero exit", str(rc))
    check("STARTUP_ERROR" in text, "server: STARTUP_ERROR diagnostic printed")
    check("SERVER_READY" not in text, "server: never listened on invalid bank")
    os.remove(bad_path)
    os.remove(log_path)


# ---------------------------------------------------------------------------
# CLI client smoke test (in-process, real client.py against the real server)
# ---------------------------------------------------------------------------

def run_cli_unit_checks():
    print("== unit: cli answer styles (/answer <X> and bare letter) ==")
    import cli as cli_mod

    for text in ("A", "a", "B", "C", "D"):
        cmd = cli_mod.parse_command(text, question_id="Q1")
        check(cmd is not None and cmd.kind == M.ANSWER_REQUEST
              and cmd.payload == {"question_id": "Q1", "choice": text.upper()},
              f"bare letter '{text}' answers")
    cmd = cli_mod.parse_command("/answer B", question_id="Q1")
    check(cmd is not None and cmd.kind == M.ANSWER_REQUEST
          and cmd.payload == {"question_id": "Q1", "choice": "B"},
          "/answer B still works")
    try:
        cli_mod.parse_command("A", question_id=None)
        check(False, "bare letter without question rejected", "accepted unexpectedly")
    except cli_mod.CommandError as exc:
        check("No open question" in str(exc), "bare letter without question rejected",
              str(exc))
    for bad in ("/answer", "/answer E", "/answer AB", "/answer A B"):
        try:
            cli_mod.parse_command(bad, question_id="Q1")
            check(False, f"'{bad}' rejected", "accepted unexpectedly")
        except cli_mod.CommandError:
            check(True, f"'{bad}' rejected")
    cmd = cli_mod.parse_command("/create geography")
    check(cmd is not None and cmd.kind == M.CREATE_ROOM_REQUEST
          and cmd.payload == {"quiz_id": "geography"}, "/create unaffected")
    cmd = cli_mod.parse_command("/ready")
    check(cmd is not None and cmd.payload == {"ready": True}, "/ready unaffected")


def run_client_robustness_checks():
    print("== unit: client error-envelope robustness ==")
    import argparse
    import client as client_mod

    args = argparse.Namespace(server="127.0.0.1", port=1, id="u", name="U",
                              connect_timeout=5.0, request_timeout=10.0)
    out = io.StringIO()
    cli = client_mod.Client(args, output=out)
    cli.session_id = "s1"
    # ERROR_RESPONSE without the request_id key must not crash the client.
    try:
        cli.handle_message({"version": 1, "type": "ERROR_RESPONSE",
                            "payload": {"code": "X", "message": "m"}})
        check("Server error" in out.getvalue(), "client prints keyless error",
              out.getvalue())
    except Exception as exc:
        check(False, "client handles keyless ERROR_RESPONSE",
              f"{type(exc).__name__}: {exc}")
    # ERROR_RESPONSE with null request_id and null session_id must not be
    # treated as a session mismatch.
    try:
        cli.handle_message({"version": 1, "type": "ERROR_RESPONSE",
                            "request_id": None, "session_id": None,
                            "payload": {"code": "X", "message": "m"}})
        check(True, "client handles null-rid/null-sid error")
    except Exception as exc:
        check(False, "client handles null-rid/null-sid error",
              f"{type(exc).__name__}: {exc}")


def run_server_accept_checks():
    print("== unit: server accept-path robustness ==")
    import server as server_mod

    class _StubApp:
        def shutdown(self):
            pass

    srv = server_mod.NetworkServer("127.0.0.1", free_port(), _StubApp())
    try:
        class _BoomListener:
            def accept(self):
                raise ConnectionAbortedError("simulated pending-connection abort")

        real_listener = srv.listener
        srv.listener = _BoomListener()
        try:
            srv._accept()
            check(True, "accept abort tolerated")
        except Exception as exc:
            check(False, "accept abort tolerated", f"{type(exc).__name__}: {exc}")
        finally:
            srv.listener = real_listener
    finally:
        srv.close()


def run_cli_smoke(port, expect_quizzes):
    print("== CLI client smoke (in-process) ==")

    class SlowStdin:
        def __init__(self, lines, delay):
            self.lines = lines
            self.delay = delay
            self.index = 0

        def readline(self, _size=-1):
            if self.index >= len(self.lines):
                return ""
            time.sleep(self.delay)
            line = self.lines[self.index]
            self.index += 1
            return line

    old_argv = sys.argv
    old_stdin, old_stdout = sys.stdin, sys.stdout
    out = io.StringIO()
    sys.argv = ["client.py", "--server", "127.0.0.1", "--port", str(port),
                "--id", "cli01", "--name", "CliUser"]
    sys.stdin = SlowStdin(["/quizzes\n", "/rooms\n", "/quit\n"], 0.4)
    sys.stdout = out
    try:
        code = client_mod.main()
    finally:
        sys.argv, sys.stdin, sys.stdout = old_argv, old_stdin, old_stdout
    text = out.getvalue()
    print(text)
    check(code == 0, f"CLI exit code 0 (got {code})")
    check("Logged in as CliUser" in text, "CLI login message")
    check("Quizzes:" in text, "CLI quiz list rendered")
    for quiz_id in expect_quizzes:
        check(quiz_id in text, f"CLI lists quiz {quiz_id}")


def run_real_bank_smoke():
    print("== real question bank (questions.json) smoke ==")
    port2 = free_port()
    log_path = os.path.join(BASE, "server_real_bank.log")
    proc, logf = start_server(port2, os.path.join(ROOT_DIR, "questions.json"), log_path)
    try:
        ready = wait_ready(log_path)
        check(ready, "real bank server started")
        if ready:
            run_cli_smoke(port2, ["geography", "history", "natural-science",
                                  "literature-arts", "math-logic"])
    finally:
        stop_server(proc, logf)
    text = open(log_path, encoding="utf-8").read()
    if "Traceback" in text or "STARTUP_ERROR" in text:
        failures.append("real bank server log shows errors")
    os.remove(log_path)


def main():
    port = free_port()
    proc, logf = start_server(port, BANK, SERVER_LOG)
    try:
        ready = wait_ready(SERVER_LOG)
        check(ready, "server started (SERVER_READY)")
        if ready:
            run_flow(port)
            run_finish_flow(port)
            run_load_flow(port)
            run_application_unit_checks()
            run_game_unit_checks()
            run_bank_unit_checks()
            run_cli_unit_checks()
            run_client_robustness_checks()
            run_server_accept_checks()
            run_cli_smoke(port, ["geography"])
        run_real_bank_smoke()
    finally:
        stop_server(proc, logf)

    log_text = open(SERVER_LOG, encoding="utf-8").read()
    print("== server log (tail) ==")
    print(log_text[-2000:] if log_text else "(empty)")
    if "Traceback" in log_text or "STARTUP_ERROR" in log_text:
        failures.append("server log shows errors")
    os.remove(SERVER_LOG)
    print("== summary ==")
    if failures:
        print("FAILURES:", failures)
        return 1
    print("ALL E2E CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
