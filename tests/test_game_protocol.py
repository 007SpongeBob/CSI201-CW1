"""Compatibility checks between the quiz engine and application protocol."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from game import QuizGame  # noqa: E402
from protocol import ErrorCode, MessageType, event  # noqa: E402


def make_quiz():
    return {
        "quiz_id": "q1",
        "title": "Quiz",
        "questions": [
            {
                "question_id": "x1",
                "text": "Question?",
                "options": {"A": "A", "B": "B", "C": "C", "D": "D"},
                "answer": "A",
                "time_limit": 5,
                "points": 10,
            }
        ],
    }


class ProtocolCompatibilityTests(unittest.TestCase):
    def test_every_game_event_can_be_wrapped_by_protocol(self):
        game = QuizGame("ROOM1", make_quiz(), {"u1": "Alice"})
        game.start()
        game.submit_answer("u1", "x1", "A")

        for number, game_event in enumerate(game.take_events(), 1):
            wire = event(
                MessageType(game_event["kind"]),
                f"evt-{number:06d}",
                **game_event["payload"],
            )
            self.assertEqual(wire["payload"]["room_id"], "ROOM1")

    def test_every_game_error_code_exists_in_protocol(self):
        expected = {
            "INVALID_SESSION",
            "QUESTION_CLOSED",
            "INVALID_ANSWER",
            "DUPLICATE_ANSWER",
        }
        self.assertEqual({ErrorCode(code).value for code in expected}, expected)

    def test_member2_session_objects_can_be_used_as_participants(self):
        participants = (
            SimpleNamespace(user_id="u1", display_name="Alice"),
            SimpleNamespace(user_id="u2", display_name="Bob"),
        )
        game = QuizGame("ROOM1", make_quiz(), participants)
        self.assertEqual(game.players, {"u1": "Alice", "u2": "Bob"})

    def test_result_events_are_personalised_for_member4_client(self):
        game = QuizGame("ROOM1", make_quiz(), {"u1": "Alice", "u2": "Bob"})
        game.start()
        game.take_events()
        game.submit_answer("u1", "x1", "A")
        game.submit_answer("u2", "x1", "B")
        results = [event for event in game.take_events()
                   if event["kind"] == "QUESTION_RESULT_EVENT"]

        self.assertEqual({event["recipient_user_id"] for event in results}, {"u1", "u2"})
        alice = next(event for event in results if event["recipient_user_id"] == "u1")
        self.assertEqual(alice["payload"]["your_answer"], "A")
        self.assertEqual(alice["payload"]["points_awarded"], 10)
        self.assertNotIn("results", alice["payload"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
