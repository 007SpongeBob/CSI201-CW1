"""Member 4 CLI client, Python 3.12 standard library and raw TCP sockets.

The main thread owns all mutable session/question/request state and output.
Two daemon readers post stdin lines and complete network messages to a bounded
queue. They never mutate game state or print. Only the main thread sends.
"""
from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass
import queue
import socket
import sys
import threading
import time

import protocol as p
from protocol import MessageType as M
from framing import FramingError, recv_msg, send_msg
from cli import CommandError, HELP, parse_command

EXPECTED = {m: M(m.value.removesuffix('_REQUEST') + '_RESPONSE')
            for m in p.CLIENT_REQUESTS if m != M.READY_REQUEST}


class ProtocolError(ValueError):
    """The peer sent an unusable protocol envelope or payload."""


def visible(value) -> str:
    """Render remote control characters literally, without terminal escapes."""
    text = str(value)
    return ''.join(c if c.isprintable() else f'\\u{ord(c):04x}' for c in text)


def require_text(data: dict, field: str) -> str:
    value = data.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ProtocolError(f"Missing/invalid {field}.")
    return value


def records(data: dict, field: str) -> list[dict]:
    value = data.get(field)
    if not isinstance(value, list) or any(not isinstance(row, dict) for row in value):
        raise ProtocolError(f"Missing/invalid {field} list.")
    return value


def validate_envelope(msg: dict) -> M:
    if type(msg.get('version')) is not int or msg['version'] != p.PROTOCOL_VERSION:
        raise ProtocolError("Unsupported protocol version.")
    if not isinstance(msg.get('payload'), dict):
        raise ProtocolError("payload must be an object.")
    try:
        kind = M(msg.get('type'))
    except (ValueError, TypeError) as exc:
        raise ProtocolError("Unknown message type.") from exc
    if kind in p.SERVER_EVENTS:
        require_text(msg, 'event_id')
        if 'request_id' in msg or 'session_id' in msg:
            raise ProtocolError("Events must not carry request/session IDs.")
    elif kind in p.SERVER_RESPONSES or kind == M.ERROR_RESPONSE:
        rid = msg.get('request_id')
        if rid is None and kind == M.ERROR_RESPONSE:
            pass
        elif not isinstance(rid, str) or not rid:
            raise ProtocolError("Invalid response request_id.")
        sid = msg.get('session_id')
        if not (isinstance(sid, str) and sid) and not (
                sid is None and kind == M.ERROR_RESPONSE):
            raise ProtocolError("Invalid response session_id.")
    else:
        raise ProtocolError("Received a client request from the server.")
    return kind


@dataclass
class Pending:
    kind: M
    payload: dict
    deadline: float


class Client:
    def __init__(self, args, *, output=None):
        self.args = args
        self.output = output if output is not None else sys.stdout
        self.inbox = queue.Queue(maxsize=256)
        self.sock = None
        self.reader = None
        self.session_id = None
        self.room_id = None
        self.question_id = None
        self.answer_state = None  # None, pending, accepted, uncertain
        self.pending: dict[str, Pending] = {}
        self.sequence = 0
        self.running = True
        self.quitting = False
        self.exit_code = 0
        self.seen_events = deque(maxlen=256)

    def say(self, text):
        print(text, file=self.output, flush=True)

    def close(self):
        sock, self.sock = self.sock, None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()

    def receive_loop(self, sock):
        try:
            while True:
                self.inbox.put(('message', recv_msg(sock)))
        except (OSError, FramingError, ValueError, RecursionError) as exc:
            self.inbox.put(('disconnected', type(exc).__name__))

    def input_loop(self):
        # Bounded reads also keep a pasted, newline-free input from growing memory.
        while True:
            line = sys.stdin.readline(4098)
            if not line:
                self.inbox.put(('eof', None))
                return
            if len(line) > 4096 and not line.endswith('\n'):
                while line and not line.endswith('\n'):
                    line = sys.stdin.readline(4098)
                self.inbox.put(('input_error', 'Command exceeds 4096 characters.'))
            else:
                self.inbox.put(('line', line.rstrip('\r\n')))

    def send(self, kind: M, payload: dict):
        if len(self.pending) >= 64:
            raise CommandError("Too many outstanding requests; wait for responses.")
        self.sequence += 1
        rid = f'req-{self.sequence:06d}'
        msg = p.request(kind, rid, self.session_id, **payload)
        sock = self.sock
        # recv_msg stays blocking so a fragmented frame is never abandoned on an
        # idle timeout. A stuck send is bounded separately by shutting down TCP.
        timed_out = threading.Event()

        def abort_send():
            timed_out.set()
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        timer = threading.Timer(self.args.connect_timeout, abort_send)
        timer.daemon = True
        timer.start()
        try:
            send_msg(sock, msg)
            if timed_out.is_set():
                raise TimeoutError("Send deadline exceeded.")
        finally:
            timer.cancel()
        self.pending[rid] = Pending(kind, dict(payload), time.monotonic() + self.args.request_timeout)
        return rid

    def reset_room(self):
        self.room_id = self.question_id = self.answer_state = None

    def show_players(self, rows):
        self.say('Players:')
        for row in rows:
            host = ' host' if row.get('is_host') is True else ''
            self.say(f"  {visible(row.get('user_id', '?'))} | "
                     f"{visible(row.get('display_name', '?'))} | "
                     f"ready={visible(row.get('ready', '?'))}{host}")

    def show_scores(self, rows, title='Leaderboard'):
        self.say(title + ' (server order):')
        for index, row in enumerate(rows, 1):
            self.say(f"  {index}. {visible(row.get('display_name', row.get('user_id', '?')))} "
                     f"[{visible(row.get('user_id', '?'))}] {visible(row.get('score', '?'))}")
        if not rows:
            self.say('  (empty)')

    def handle_message(self, msg):
        kind = validate_envelope(msg)
        data = msg['payload']
        if kind in p.SERVER_EVENTS:
            if msg['event_id'] in self.seen_events:
                return
            self.seen_events.append(msg['event_id'])
            self.handle_event(kind, data)
            return
        rid = msg.get('request_id')
        pending = self.pending.get(rid)
        if pending is None:
            if kind == M.ERROR_RESPONSE:
                self.say(f"Server error: {visible(data.get('code', '?'))}: "
                         f"{visible(data.get('message', ''))}")
            else:
                self.say('Warning: unmatched or expired response ignored.')
            return
        if (kind != M.ERROR_RESPONSE and self.session_id is not None
                and msg['session_id'] != self.session_id):
            raise ProtocolError('Response belongs to a different session.')
        if kind == M.ERROR_RESPONSE:
            del self.pending[rid]
            self.say(f"Error [{rid}] {visible(data.get('code', '?'))}: "
                     f"{visible(data.get('message', ''))}")
            if pending.kind == M.ANSWER_REQUEST and pending.payload['question_id'] == self.question_id:
                self.answer_state = ('accepted' if data.get('code') == 'DUPLICATE_ANSWER'
                                     else 'uncertain' if data.get('code') == 'QUESTION_CLOSED' else None)
            if pending.kind == M.LOGIN_REQUEST:
                self.running, self.exit_code = False, 1
            if pending.kind == M.LOGOUT_REQUEST:
                self.running = False
            return
        if EXPECTED.get(pending.kind) != kind:
            raise ProtocolError('Response type does not match its request.')
        # Apply state only to a correlated success; events may precede responses.
        if kind == M.LOGIN_RESPONSE:
            self.session_id = require_text(msg, 'session_id')
            self.say(f"Logged in as {visible(self.args.name)} ({visible(self.args.id)}). /help for commands.")
        elif kind == M.LIST_QUIZZES_RESPONSE:
            self.say('Quizzes:')
            for row in records(data, 'quizzes'):
                self.say(f"  {visible(row.get('quiz_id', '?'))} | {visible(row.get('title', '?'))} "
                         f"| questions={visible(row.get('question_count', '?'))}")
            if not data['quizzes']:
                self.say('  (empty)')
        elif kind == M.LIST_ROOMS_RESPONSE:
            self.say('Joinable rooms:')
            for row in records(data, 'rooms'):
                self.say(f"  {visible(row.get('room_id', '?'))} | quiz={visible(row.get('quiz_id', '?'))} "
                         f"| state={visible(row.get('room_state', '?'))}")
            if not data['rooms']:
                self.say('  (empty)')
        elif kind in (M.CREATE_ROOM_RESPONSE, M.JOIN_ROOM_RESPONSE):
            self.room_id = require_text(data, 'room_id')
            self.question_id = self.answer_state = None
            self.say(f"Entered room {visible(self.room_id)}.")
            if 'players' in data:
                self.show_players(records(data, 'players'))
        elif kind == M.PLAYER_LIST_RESPONSE:
            self.show_players(records(data, 'players'))
        elif kind == M.START_QUIZ_RESPONSE:
            self.say('Start request accepted. Waiting for server questions.')
        elif kind == M.ANSWER_RESPONSE:
            qid = pending.payload['question_id']
            if data.get('question_id') != qid:
                raise ProtocolError('Answer acknowledgement has the wrong question_id.')
            if self.question_id == qid:
                self.answer_state = 'accepted'
            self.say(f"Answer accepted for {visible(qid)}; score follows at question closure.")
        elif kind == M.LEADERBOARD_RESPONSE:
            self.show_scores(records(data, 'leaderboard'))
        elif kind == M.LEAVE_ROOM_RESPONSE:
            self.reset_room()
            self.say('Left room.')
        elif kind == M.LOGOUT_RESPONSE:
            self.say('Logged out.')
            self.running = False
        del self.pending[rid]

    def handle_event(self, kind: M, data: dict):
        room = require_text(data, 'room_id')
        if room != self.room_id:
            self.say('Warning: event for a different/previous room ignored.')
            return
        if kind == M.PLAYER_STATUS_EVENT:
            players = records(data, 'players')
            self.say(f"Room {visible(room)} membership/readiness updated.")
            self.show_players(players)
            # READY has no normal response in the supplied protocol. Its own
            # readiness appearing in the broadcast is the success confirmation.
            own = next((r for r in players if r.get('user_id') == self.args.id), None)
            if own is not None:
                for rid, pending in list(self.pending.items()):
                    if pending.kind == M.READY_REQUEST and own.get('ready') is pending.payload['ready']:
                        del self.pending[rid]
        elif kind == M.ROOM_CLOSED_EVENT:
            self.say('Room closed: ' + visible(data.get('reason', 'unspecified')))
            self.reset_room()
        elif kind == M.QUIZ_STARTED_EVENT:
            self.question_id = self.answer_state = None
            self.say(f"Quiz started: {visible(data.get('title', data.get('quiz_id', '?')))} "
                     f"({visible(data.get('total_questions', '?'))} questions).")
        elif kind == M.QUESTION_EVENT:
            qid = require_text(data, 'question_id')
            text = require_text(data, 'text')
            opts = data.get('options')
            if not isinstance(opts, dict) or set(opts) != set('ABCD') or any(
                    not isinstance(v, str) for v in opts.values()):
                raise ProtocolError('Question requires A/B/C/D string options.')
            if any(k in data for k in ('answer', 'correct_answer')):
                raise ProtocolError('Open question unexpectedly contains an answer.')
            self.question_id, self.answer_state = qid, None
            self.say(f"Question {visible(data.get('number', '?'))} [{visible(qid)}]: {visible(text)}")
            for letter in 'ABCD':
                self.say(f"  {letter}. {visible(opts[letter])}")
            self.say(f"Time limit: {visible(data.get('time_limit', '?'))} seconds (server authority); "
                     f"points: {visible(data.get('points', '?'))}. "
                     f"Answer with /answer A|B|C|D, or just type a letter.")
        elif kind == M.QUESTION_RESULT_EVENT:
            qid = require_text(data, 'question_id')
            self.say(f"Question closed [{visible(qid)}]: correct={visible(data.get('correct_answer', '?'))}, "
                     f"your answer={visible(data.get('your_answer'))}, "
                     f"points awarded={visible(data.get('points_awarded', '?'))}.")
            self.show_scores(records(data, 'leaderboard'))
            if self.question_id == qid:
                self.question_id = self.answer_state = None
        elif kind == M.QUIZ_FINISHED_EVENT:
            self.question_id = self.answer_state = None
            self.show_scores(records(data, 'final_leaderboard'), 'Final leaderboard')
            winner = data.get('winner')
            if isinstance(winner, dict):
                winner = winner.get('display_name', winner.get('user_id', '?'))
            self.say('Winner: ' + visible(winner))

    def command(self, line):
        command = parse_command(line, self.question_id)
        if command is None:
            return
        if command.kind is None:
            self.say(HELP)
            return
        transitions = (M.CREATE_ROOM_REQUEST, M.JOIN_ROOM_REQUEST, M.LEAVE_ROOM_REQUEST)
        if command.kind != M.LOGOUT_REQUEST and any(
                r.kind in transitions for r in self.pending.values()):
            raise CommandError('Wait for the current room transition to complete.')
        if command.kind == M.ANSWER_REQUEST and self.answer_state is not None:
            raise CommandError('Answer already pending/accepted or uncertain; no automatic retry.')
        if command.kind == M.READY_REQUEST and any(
                r.kind == M.READY_REQUEST for r in self.pending.values()):
            raise CommandError('Wait for the previous readiness update first.')
        rid = self.send(command.kind, command.payload)
        if command.kind == M.ANSWER_REQUEST:
            self.answer_state = 'pending'
        self.say(f"Sent {command.kind.value} [{rid}].")
        if command.kind == M.LOGOUT_REQUEST:
            self.quitting = True

    def expire_requests(self):
        for rid, pending in list(self.pending.items()):
            if time.monotonic() < pending.deadline:
                continue
            del self.pending[rid]
            self.say(f"Request timed out [{rid}] {pending.kind.value}; not retried.")
            if pending.kind == M.ANSWER_REQUEST and pending.payload['question_id'] == self.question_id:
                self.answer_state = 'uncertain'
            # A lost state-changing reply leaves room/session membership unclear.
            # Closing this connection lets the server's disconnect cleanup run.
            if pending.kind in (M.LOGIN_REQUEST, M.CREATE_ROOM_REQUEST,
                                M.JOIN_ROOM_REQUEST, M.LEAVE_ROOM_REQUEST):
                self.running, self.exit_code = False, 1
            elif pending.kind == M.LOGOUT_REQUEST:
                self.say('Closing locally after logout timeout.')
                self.running = False

    def run(self):
        try:
            self.sock = socket.create_connection((self.args.server, self.args.port),
                                                 timeout=self.args.connect_timeout)
            self.sock.settimeout(None)
            self.reader = threading.Thread(target=self.receive_loop, args=(self.sock,), daemon=True)
            self.reader.start()
            self.send(M.LOGIN_REQUEST, {'user_id': self.args.id, 'display_name': self.args.name})
            input_started = False
            while self.running:
                if self.session_id and not input_started:
                    threading.Thread(target=self.input_loop, daemon=True).start()
                    input_started = True
                try:
                    tag, value = self.inbox.get(timeout=0.05)
                except queue.Empty:
                    self.expire_requests()
                    continue
                if tag == 'message':
                    self.handle_message(value)
                elif tag == 'disconnected':
                    self.say(f"Server disconnected ({value}).")
                    self.running = False
                    self.exit_code = 0 if self.quitting else 1
                elif tag == 'input_error':
                    self.say('Input error: ' + value)
                elif not self.quitting:
                    try:
                        self.command('/quit' if tag == 'eof' else value)
                    except CommandError as exc:
                        self.say('Input error: ' + visible(exc))
                self.expire_requests()
        except KeyboardInterrupt:
            self.say('Interrupted; closing connection. Server disconnect cleanup applies.')
            self.exit_code = 130
        except (OSError, FramingError, ProtocolError) as exc:
            self.say(f"Connection/protocol error: {visible(exc)}")
            self.exit_code = 1
        finally:
            self.close()
            if self.reader:
                self.reader.join(timeout=0.5)
        return self.exit_code


def port_number(value):
    try:
        port = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError('port must be an integer') from exc
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError('port must be 1..65535')
    return port


def positive_timeout(value):
    try:
        number = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError('timeout must be a number') from exc
    if not 0 < number <= 300:
        raise argparse.ArgumentTypeError('timeout must be greater than 0 and at most 300')
    return number


def identity(value):
    if not value.strip() or len(value) > 256 or not value.isprintable():
        raise argparse.ArgumentTypeError('identity must be 1..256 printable characters, not blank')
    return value


def build_parser():
    parser = argparse.ArgumentParser(description='Networked Quiz Tournament CLI client')
    parser.add_argument('--server', required=True)
    parser.add_argument('--port', required=True, type=port_number)
    parser.add_argument('--id', required=True, type=identity)
    parser.add_argument('--name', required=True, type=identity)
    parser.add_argument('--connect-timeout', type=positive_timeout, default=5.0,
                        help='connect/send deadline in seconds (default 5)')
    parser.add_argument('--request-timeout', type=positive_timeout, default=10.0,
                        help='response deadline in seconds (default 10)')
    return parser


def main():
    return Client(build_parser().parse_args()).run()


if __name__ == '__main__':
    raise SystemExit(main())
