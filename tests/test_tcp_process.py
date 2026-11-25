"""Real TCP + real CLI subprocess against a scripted test peer, not server.py.

These tests verify the client, framing reuse and process termination only.
Full paired-server, ten-user and two-room acceptance remains a team task.
"""
import json
import os
from pathlib import Path
import queue
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
import unittest

import protocol as p
from protocol import MessageType as M
from framing import recv_msg, send_msg

ROOT = Path(__file__).resolve().parents[1]


def frame(msg):
    body = json.dumps(msg, ensure_ascii=False).encode('utf-8')
    return struct.pack('!I', len(body)) + body


class Peer:
    def __init__(self, scenario):
        self.listener = socket.socket()
        self.listener.bind(('127.0.0.1', 0))
        self.listener.listen(1)
        self.listener.settimeout(6)
        self.port = self.listener.getsockname()[1]
        self.errors = []
        self.thread = threading.Thread(target=self.run, args=(scenario,), daemon=True)
        self.thread.start()

    def run(self, scenario):
        try:
            with self.listener:
                sock, _ = self.listener.accept()
                with sock:
                    sock.settimeout(6)
                    scenario(sock)
        except BaseException as exc:
            self.errors.append(exc)

    def check(self):
        self.thread.join(7)
        if self.thread.is_alive():
            raise AssertionError('Test peer did not finish')
        if self.errors:
            raise self.errors[0]


class ProcessTests(unittest.TestCase):
    def launch(self, peer, *extra):
        env = dict(os.environ, PYTHONIOENCODING='utf-8', PYTHONUTF8='1')
        proc = subprocess.Popen([sys.executable, '-u', str(ROOT / 'client.py'),
                                 '--server', '127.0.0.1', '--port', str(peer.port),
                                 '--id', 'u1', '--name', 'Alice', *extra],
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, encoding='utf-8', env=env)
        self.addCleanup(self.cleanup, proc)
        return proc

    @staticmethod
    def cleanup(proc):
        if proc.poll() is None:
            proc.kill()
        proc.wait(3)
        for stream in (proc.stdin, proc.stdout):
            if stream:
                stream.close()

    def login(self, sock, *, fragmented=False):
        msg = recv_msg(sock)
        self.assertEqual(msg['type'], 'LOGIN_REQUEST')
        self.assertIsNone(msg['session_id'])
        self.assertEqual(msg['payload'], {'user_id': 'u1', 'display_name': 'Alice'})
        response = p.response(M.LOGIN_RESPONSE, msg['request_id'], 's1')
        if fragmented:
            raw = frame(response)
            for byte in raw:
                sock.sendall(bytes([byte]))
        else:
            send_msg(sock, response)

    def test_fragmented_login_and_coalesced_events_without_input(self):
        def scenario(sock):
            self.login(sock, fragmented=True)
            msg = recv_msg(sock)
            self.assertEqual(msg['type'], 'CREATE_ROOM_REQUEST')
            reply = p.response(M.CREATE_ROOM_RESPONSE, msg['request_id'], 's1', room_id='R1')
            started = p.event(M.QUIZ_STARTED_EVENT, 'e1', room_id='R1', title='网络', total_questions=1)
            question = p.event(M.QUESTION_EVENT, 'e2', room_id='R1', question_id='Q1', number=1,
                               text='选择?', options=dict(A='甲', B='乙', C='丙', D='丁'),
                               time_limit=5, points=100)
            sock.sendall(frame(reply) + frame(started) + frame(question))
            # Client is waiting for keyboard input here; send result regardless.
            time.sleep(0.1)
            result = p.event(M.QUESTION_RESULT_EVENT, 'e3', room_id='R1', question_id='Q1',
                             correct_answer='B', your_answer=None, points_awarded=0, leaderboard=[])
            finished = p.event(M.QUIZ_FINISHED_EVENT, 'e4', room_id='R1', final_leaderboard=[], winner=None)
            sock.sendall(frame(result) + frame(finished))
            time.sleep(0.1)
        peer = Peer(scenario)
        proc = self.launch(peer)
        proc.stdin.write('/create net\n')
        proc.stdin.flush()
        # stdin deliberately remains open and has no further newline.
        proc.wait(6)
        output = proc.stdout.read()
        self.assertIn('网络', output)
        self.assertIn('选择?', output)
        self.assertIn('Question closed [Q1]', output)
        self.assertIn('Final leaderboard', output)
        self.assertIn('Server disconnected', output)
        self.assertEqual(proc.returncode, 1)
        peer.check()

    def test_full_client_command_conversation(self):
        request_types = [M.LIST_QUIZZES_REQUEST, M.LIST_ROOMS_REQUEST, M.CREATE_ROOM_REQUEST,
                         M.PLAYER_LIST_REQUEST, M.READY_REQUEST, M.READY_REQUEST,
                         M.READY_REQUEST, M.START_QUIZ_REQUEST, M.ANSWER_REQUEST,
                         M.LEADERBOARD_REQUEST, M.LEAVE_ROOM_REQUEST, M.JOIN_ROOM_REQUEST,
                         M.LEAVE_ROOM_REQUEST, M.LOGOUT_REQUEST]
        commands = ['/quizzes', '/rooms', '/create net', '/players', '/ready', '/ready off',
                    '/unready', '/start', '/answer b', '/score', '/leave', '/join R1', '/leave', '/quit']
        def scenario(sock):
            self.login(sock)
            for index, kind in enumerate(request_types):
                msg = recv_msg(sock)
                self.assertEqual(msg['type'], kind.value)
                self.assertEqual(msg['session_id'], 's1')
                data = {}
                if kind == M.READY_REQUEST:
                    send_msg(sock, p.event(M.PLAYER_STATUS_EVENT, f'e{index}', room_id='R1',
                                          players=[dict(user_id='u1', display_name='Alice',
                                                        ready=msg['payload']['ready'])]))
                    continue
                if kind == M.LIST_QUIZZES_REQUEST:
                    data = {'quizzes': [dict(quiz_id='net', title='Network', question_count=5)]}
                elif kind == M.LIST_ROOMS_REQUEST:
                    data = {'rooms': []}
                elif kind in (M.CREATE_ROOM_REQUEST, M.JOIN_ROOM_REQUEST):
                    data = {'room_id': 'R1'}
                elif kind == M.PLAYER_LIST_REQUEST:
                    data = {'players': [dict(user_id='u1', display_name='Alice', ready=False)]}
                elif kind == M.ANSWER_REQUEST:
                    self.assertEqual(msg['payload'], {'question_id': 'Q1', 'choice': 'B'})
                    data = {'question_id': 'Q1'}
                elif kind == M.LEADERBOARD_REQUEST:
                    data = {'leaderboard': [dict(user_id='u1', score=100)]}
                reply_kind = M(kind.value.replace('_REQUEST', '_RESPONSE'))
                send_msg(sock, p.response(reply_kind, msg['request_id'], 's1', **data))
                if kind == M.START_QUIZ_REQUEST:
                    send_msg(sock, p.event(M.QUESTION_EVENT, 'q1', room_id='R1', question_id='Q1',
                                          number=1, text='TCP?', options=dict(A='a', B='b', C='c', D='d'),
                                          time_limit=5, points=100))
        peer = Peer(scenario)
        proc = self.launch(peer)
        lines = queue.Queue()
        captured = []
        def read_output():
            for line in proc.stdout:
                captured.append(line)
                lines.put(line)
        threading.Thread(target=read_output, daemon=True).start()
        def wait_for(token):
            deadline = time.monotonic() + 6
            while time.monotonic() < deadline:
                try:
                    if token in lines.get(timeout=0.1):
                        return
                except queue.Empty:
                    pass
            self.fail(f'No output containing {token!r}; {captured!r}')
        wait_for('Logged in')
        for index, cmd in enumerate(commands):
            proc.stdin.write(cmd + '\n')
            proc.stdin.flush()
            wait_for('Sent ')
            if index in (4, 5, 6):
                wait_for('ready=')
            elif cmd == '/start':
                wait_for('Question 1')
            elif cmd == '/quit':
                wait_for('Logged out')
            else:
                tokens = {'/quizzes': 'questions=5', '/rooms': '(empty)', '/create net': 'Entered room',
                          '/players': 'ready=False', '/answer b': 'Answer accepted', '/score': '[u1]',
                          '/leave': 'Left room', '/join R1': 'Entered room'}
                wait_for(tokens[cmd])
        proc.wait(6)
        self.assertEqual(proc.returncode, 0)
        peer.check()

    def test_duplicate_id_process_exits(self):
        def scenario(sock):
            msg = recv_msg(sock)
            send_msg(sock, p.error(msg['request_id'], None, p.ErrorCode.DUPLICATE_USER, 'Already active'))
        peer = Peer(scenario)
        proc = self.launch(peer)
        proc.wait(5)
        self.assertIn('DUPLICATE_USER', proc.stdout.read())
        self.assertEqual(proc.returncode, 1)
        peer.check()

    def test_eof_logs_out(self):
        def scenario(sock):
            self.login(sock)
            msg = recv_msg(sock)
            self.assertEqual(msg['type'], 'LOGOUT_REQUEST')
            send_msg(sock, p.response(M.LOGOUT_RESPONSE, msg['request_id'], 's1'))
        peer = Peer(scenario)
        proc = self.launch(peer)
        output, _ = proc.communicate('', timeout=5)
        self.assertEqual(proc.returncode, 0)
        self.assertIn('Logged out', output)
        peer.check()

    def test_no_login_reply_times_out(self):
        def scenario(sock):
            recv_msg(sock)
            self.assertEqual(sock.recv(1), b'')
        peer = Peer(scenario)
        proc = self.launch(peer, '--request-timeout', '0.2')
        proc.wait(5)
        self.assertIn('Request timed out', proc.stdout.read())
        self.assertEqual(proc.returncode, 1)
        peer.check()

    def test_malformed_frames_close_only_client(self):
        for raw in [struct.pack('!I', 0), struct.pack('!I', 65537),
                    struct.pack('!I', 2) + b'\xff\xff', struct.pack('!I', 2) + b'[]',
                    struct.pack('!I', 2) + b'xx', struct.pack('!I', 20) + b'{}']:
            with self.subTest(raw=repr(raw)):
                def scenario(sock):
                    recv_msg(sock)
                    sock.sendall(raw)
                peer = Peer(scenario)
                proc = self.launch(peer)
                proc.wait(5)
                self.assertEqual(proc.returncode, 1)
                self.assertIn('Server disconnected', proc.stdout.read())
                peer.check()

    @unittest.skipIf(os.name == 'nt', 'SIGINT subprocess injection is verified inside Linux Docker')
    def test_ctrl_c_with_stdin_still_open(self):
        logged = threading.Event()
        def scenario(sock):
            self.login(sock)
            logged.set()
            self.assertEqual(sock.recv(1), b'')
        peer = Peer(scenario)
        proc = self.launch(peer)
        self.assertTrue(logged.wait(5))
        time.sleep(0.1)
        proc.send_signal(signal.SIGINT)
        proc.wait(5)
        self.assertEqual(proc.returncode, 130)
        self.assertIn('Interrupted', proc.stdout.read())
        peer.check()

    def test_connection_refused(self):
        sock = socket.socket()
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
        sock.close()
        result = subprocess.run([sys.executable, str(ROOT / 'client.py'), '--server', '127.0.0.1',
                                 '--port', str(port), '--id', 'u1', '--name', 'Alice',
                                 '--connect-timeout', '0.5'], capture_output=True, text=True,
                                encoding='utf-8', timeout=5)
        self.assertEqual(result.returncode, 1)
        self.assertIn('Connection/protocol error', result.stdout)


if __name__ == '__main__':
    unittest.main()
