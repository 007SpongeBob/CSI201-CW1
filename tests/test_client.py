"""Client-state checks; no claim to implement the team's server rules."""
import io
import time
import threading
import unittest
from unittest.mock import patch

import protocol as p
from protocol import MessageType as M
from client import Client, Pending, ProtocolError, build_parser, validate_envelope, visible
from cli import CommandError


def make_client():
    args = build_parser().parse_args(['--server', '127.0.0.1', '--port', '5001',
                                      '--id', 'u1', '--name', 'Alice'])
    return Client(args, output=io.StringIO())


def question(qid='Q1', room='R1'):
    return dict(room_id=room, question_id=qid, number=1, text='Test?',
                options=dict(A='one', B='two', C='three', D='four'),
                time_limit=5, points=100)


class StateTests(unittest.TestCase):
    def setUp(self):
        self.c = make_client()
        self.c.session_id = 's1'
        self.c.room_id = 'R1'

    def pending(self, kind, payload=None, rid='r1'):
        self.c.pending[rid] = Pending(kind, payload or {}, time.monotonic() + 10)

    def test_login_uses_envelope_session(self):
        self.c.session_id = None
        self.pending(M.LOGIN_REQUEST)
        self.c.handle_message(p.response(M.LOGIN_RESPONSE, 'r1', 'assigned'))
        self.assertEqual(self.c.session_id, 'assigned')

    def test_duplicate_login_rejected(self):
        self.c.session_id = None
        self.pending(M.LOGIN_REQUEST)
        self.c.handle_message(p.error('r1', None, p.ErrorCode.DUPLICATE_USER, 'Active ID'))
        self.assertFalse(self.c.running)
        self.assertEqual(self.c.exit_code, 1)

    def test_uncorrelated_success_cannot_change_state(self):
        self.c.handle_message(p.response(M.CREATE_ROOM_RESPONSE, 'unknown', 's1', room_id='BAD'))
        self.assertEqual(self.c.room_id, 'R1')

    def test_wrong_response_kind(self):
        self.pending(M.CREATE_ROOM_REQUEST)
        with self.assertRaises(ProtocolError):
            self.c.handle_message(p.response(M.JOIN_ROOM_RESPONSE, 'r1', 's1', room_id='R2'))
        self.assertEqual(self.c.room_id, 'R1')

    def test_wrong_session(self):
        self.pending(M.LEAVE_ROOM_REQUEST)
        with self.assertRaises(ProtocolError):
            self.c.handle_message(p.response(M.LEAVE_ROOM_RESPONSE, 'r1', 'other'))

    def test_join_and_leave(self):
        self.pending(M.JOIN_ROOM_REQUEST)
        self.c.handle_message(p.response(M.JOIN_ROOM_RESPONSE, 'r1', 's1', room_id='R2'))
        self.assertEqual(self.c.room_id, 'R2')
        self.pending(M.LEAVE_ROOM_REQUEST)
        self.c.handle_message(p.response(M.LEAVE_ROOM_RESPONSE, 'r1', 's1'))
        self.assertIsNone(self.c.room_id)

    def test_ready_event_is_confirmation(self):
        self.pending(M.READY_REQUEST, {'ready': True})
        self.c.handle_message(p.event(M.PLAYER_STATUS_EVENT, 'e1', room_id='R1',
                                     players=[dict(user_id='u1', ready=False)]))
        self.assertIn('r1', self.c.pending)
        self.c.handle_message(p.event(M.PLAYER_STATUS_EVENT, 'e2', room_id='R1',
                                     players=[dict(user_id='u1', ready=True)]))
        self.assertNotIn('r1', self.c.pending)

    def test_second_ready_waits(self):
        self.pending(M.READY_REQUEST, {'ready': True})
        with self.assertRaises(CommandError):
            self.c.command('/ready off')

    def test_room_transition_is_serialized(self):
        self.pending(M.LEAVE_ROOM_REQUEST)
        with self.assertRaises(CommandError):
            self.c.command('/join R2')

    def test_general_server_errors_preserve_room(self):
        for code in (p.ErrorCode.NOT_ROOM_HOST, p.ErrorCode.PLAYERS_NOT_READY,
                     p.ErrorCode.ROOM_NOT_FOUND):
            self.pending(M.START_QUIZ_REQUEST)
            self.c.handle_message(p.error('r1', 's1', code, 'Rejected'))
            self.assertEqual(self.c.room_id, 'R1')
            self.assertTrue(self.c.running)

    def test_closed_or_duplicate_answer_error_is_not_retried(self):
        self.c.question_id = 'Q1'
        for code in (p.ErrorCode.QUESTION_CLOSED, p.ErrorCode.DUPLICATE_ANSWER):
            self.pending(M.ANSWER_REQUEST, {'question_id': 'Q1', 'choice': 'A'})
            self.c.handle_message(p.error('r1', 's1', code, 'Rejected'))
            with self.assertRaises(CommandError):
                self.c.command('/answer B')

    def test_question_and_duplicate_local_answer(self):
        self.c.handle_message(p.event(M.QUESTION_EVENT, 'e1', **question()))
        self.assertEqual(self.c.question_id, 'Q1')
        with patch.object(self.c, 'send', return_value='r2') as send:
            self.c.command('/answer b')
            send.assert_called_once_with(M.ANSWER_REQUEST, {'question_id': 'Q1', 'choice': 'B'})
            with self.assertRaises(CommandError):
                self.c.command('/answer A')

    def test_duplicate_event_does_not_reopen_answer(self):
        event = p.event(M.QUESTION_EVENT, 'e1', **question())
        self.c.handle_message(event)
        self.c.answer_state = 'accepted'
        self.c.handle_message(event)
        self.assertEqual(self.c.answer_state, 'accepted')

    def test_prior_question_ack_does_not_mark_new_answer(self):
        self.pending(M.ANSWER_REQUEST, {'question_id': 'Q1', 'choice': 'A'})
        self.c.handle_message(p.event(M.QUESTION_EVENT, 'e1', **question('Q2')))
        self.c.handle_message(p.response(M.ANSWER_RESPONSE, 'r1', 's1', question_id='Q1'))
        self.assertEqual(self.c.question_id, 'Q2')
        self.assertIsNone(self.c.answer_state)

    def test_wrong_question_ack(self):
        self.pending(M.ANSWER_REQUEST, {'question_id': 'Q1', 'choice': 'A'})
        with self.assertRaises(ProtocolError):
            self.c.handle_message(p.response(M.ANSWER_RESPONSE, 'r1', 's1', question_id='Q2'))

    def test_answer_error_allows_correction(self):
        self.c.question_id, self.c.answer_state = 'Q1', 'pending'
        self.pending(M.ANSWER_REQUEST, {'question_id': 'Q1', 'choice': 'A'})
        self.c.handle_message(p.error('r1', 's1', p.ErrorCode.INVALID_ANSWER, 'Invalid'))
        self.assertIsNone(self.c.answer_state)

    def test_answer_timeout_does_not_retry(self):
        self.c.question_id, self.c.answer_state = 'Q1', 'pending'
        self.c.pending['r1'] = Pending(M.ANSWER_REQUEST, {'question_id': 'Q1'}, 0)
        self.c.expire_requests()
        self.assertEqual(self.c.answer_state, 'uncertain')
        with self.assertRaises(CommandError):
            self.c.command('/answer A')

    def test_state_change_timeout_closes(self):
        self.c.pending['r1'] = Pending(M.JOIN_ROOM_REQUEST, {'room_id': 'R2'}, 0)
        self.c.expire_requests()
        self.assertFalse(self.c.running)
        self.assertEqual(self.c.exit_code, 1)

    def test_logout_timeout_exits(self):
        self.c.pending['r1'] = Pending(M.LOGOUT_REQUEST, {}, 0)
        self.c.expire_requests()
        self.assertFalse(self.c.running)

    def test_room_events_do_not_cross(self):
        self.c.handle_message(p.event(M.QUESTION_EVENT, 'e1', **question(room='R2')))
        self.assertIsNone(self.c.question_id)

    def test_result_finishes_only_current_question(self):
        self.c.question_id = 'Q2'
        data = dict(room_id='R1', question_id='Q1', correct_answer='B', your_answer=None,
                    points_awarded=0, leaderboard=[])
        self.c.handle_message(p.event(M.QUESTION_RESULT_EVENT, 'e1', **data))
        self.assertEqual(self.c.question_id, 'Q2')
        data['question_id'] = 'Q2'
        self.c.handle_message(p.event(M.QUESTION_RESULT_EVENT, 'e2', **data))
        self.assertIsNone(self.c.question_id)

    def test_final_order_preserved(self):
        rows = [dict(user_id='z', score=100), dict(user_id='a', score=100)]
        self.c.handle_message(p.event(M.QUIZ_FINISHED_EVENT, 'e1', room_id='R1',
                                     final_leaderboard=rows, winner={'user_id': 'z'}))
        text = self.c.output.getvalue()
        self.assertLess(text.index('[z]'), text.index('[a]'))

    def test_room_closed_resets(self):
        self.c.question_id = 'Q1'
        self.c.handle_message(p.event(M.ROOM_CLOSED_EVENT, 'e1', room_id='R1', reason='host left'))
        self.assertIsNone(self.c.room_id)
        self.assertIsNone(self.c.question_id)

    def test_early_answer_disclosure_rejected(self):
        data = question()
        data['correct_answer'] = 'A'
        with self.assertRaises(ProtocolError):
            self.c.handle_message(p.event(M.QUESTION_EVENT, 'e1', **data))
        self.assertNotIn('correct=', self.c.output.getvalue())

    def test_malformed_options_rejected(self):
        data = question()
        data['options'] = []
        with self.assertRaises(ProtocolError):
            self.c.handle_message(p.event(M.QUESTION_EVENT, 'e1', **data))

    def test_malformed_envelopes(self):
        valid = p.event(M.QUESTION_EVENT, 'e1', **question())
        for changes in [{'version': True}, {'version': 9}, {'type': []},
                        {'payload': []}, {'event_id': ''}, {'request_id': 'bad'}]:
            with self.subTest(changes=changes), self.assertRaises(ProtocolError):
                validate_envelope({**valid, **changes})

    def test_terminal_escape_sanitized(self):
        self.assertEqual(visible('\x1b[2J\n'), '\\u001b[2J\\u000a')

    def test_protocol_request_contains_team_fields(self):
        msg = p.request(M.LOGIN_REQUEST, 'r1', None, user_id='u1', display_name='Alice')
        self.assertIn('display_name', msg['payload'])
        self.assertNotIn('name', msg['payload'])

    def test_send_watchdog_bounds_blocking_send(self):
        closed = threading.Event()
        class StalledSocket:
            def shutdown(self, _how):
                closed.set()
        self.c.sock = StalledSocket()
        self.c.args.connect_timeout = 0.02
        def stalled_send(sock, msg):
            if not closed.wait(1):
                raise AssertionError('Send watchdog did not shut down the socket')
        with patch('client.send_msg', side_effect=stalled_send), self.assertRaises(TimeoutError):
            self.c.send(M.LIST_ROOMS_REQUEST, {})
        self.assertTrue(closed.is_set())
        self.assertFalse(self.c.pending)
