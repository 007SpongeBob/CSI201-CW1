import unittest
from cli import CommandError, parse_command
from client import build_parser, port_number, positive_timeout, identity
from protocol import MessageType as M


class CommandTests(unittest.TestCase):
    def test_all_commands(self):
        cases = [
            ('/help', None, {}), ('/quizzes', M.LIST_QUIZZES_REQUEST, {}),
            ('/rooms', M.LIST_ROOMS_REQUEST, {}),
            ('/create net', M.CREATE_ROOM_REQUEST, {'quiz_id': 'net'}),
            ('/join R1', M.JOIN_ROOM_REQUEST, {'room_id': 'R1'}),
            ('/players', M.PLAYER_LIST_REQUEST, {}),
            ('/ready', M.READY_REQUEST, {'ready': True}),
            ('/ready on', M.READY_REQUEST, {'ready': True}),
            ('/ready off', M.READY_REQUEST, {'ready': False}),
            ('/unready', M.READY_REQUEST, {'ready': False}),
            ('/start', M.START_QUIZ_REQUEST, {}),
            ('/answer b', M.ANSWER_REQUEST, {'question_id': 'Q1', 'choice': 'B'}),
            ('/score', M.LEADERBOARD_REQUEST, {}),
            ('/leave', M.LEAVE_ROOM_REQUEST, {}),
            ('/quit', M.LOGOUT_REQUEST, {}),
        ]
        for text, kind, payload in cases:
            with self.subTest(command=text):
                actual = parse_command(text, 'Q1')
                self.assertEqual((actual.kind, actual.payload), (kind, payload))

    def test_blank_is_no_op(self):
        self.assertIsNone(parse_command('   '))

    def test_invalid_commands(self):
        for text in ['/bad', 'help', '/help x', '/rooms x', '/create', '/join a b',
                     '/ready yes', '/ready on off', '/unready x', '/answer',
                     '/answer E', '/answer A B', '/join ""', '/create "broken',
                     '/quit now', 'x' * 4097]:
            with self.subTest(command=text[:40]), self.assertRaises(CommandError):
                parse_command(text, 'Q1')

    def test_answer_needs_question(self):
        with self.assertRaises(CommandError):
            parse_command('/answer A')

    def test_required_startup(self):
        args = build_parser().parse_args(['--server', '127.0.0.1', '--port', '5001',
                                          '--id', 'u1', '--name', 'Alice Zhang'])
        self.assertEqual((args.port, args.name), (5001, 'Alice Zhang'))

    def test_argument_boundaries(self):
        import argparse
        for value in ['0', '-1', '65536', 'abc']:
            with self.subTest(port=value), self.assertRaises(argparse.ArgumentTypeError):
                port_number(value)
        for value in ['0', '-1', 'nan', 'inf', '301']:
            with self.subTest(timeout=value), self.assertRaises(argparse.ArgumentTypeError):
                positive_timeout(value)
        for value in ['', '  ', '\x1b[31m', 'x' * 257]:
            with self.assertRaises(argparse.ArgumentTypeError):
                identity(value)
        self.assertEqual(port_number('65535'), 65535)
