"""Unit tests for game.py. No sockets, no threads: a fake clock drives the deadlines."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from game import QuizGame  # noqa: E402


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


def make_quiz():
    return {
        "quiz_id": "network-basics",
        "title": "Networking Fundamentals",
        "questions": [
            {
                "question_id": "NET001",
                "text": "Which transport protocol provides reliable byte-stream delivery?",
                "options": {"A": "UDP", "B": "TCP", "C": "ARP", "D": "ICMP"},
                "answer": "B",
                "time_limit": 15,
                "points": 100,
            },
            {
                "question_id": "NET002",
                "text": "Which device forwards packets between IP networks?",
                "options": {"A": "Router", "B": "Hub", "C": "Repeater", "D": "Patch panel"},
                "answer": "A",
                "time_limit": 10,
                "points": 50,
            },
        ],
    }


def make_game(players=("u1", "u2")):
    clock = FakeClock()
    names = {user_id: user_id.upper() for user_id in players}
    game = QuizGame("ROOM1", make_quiz(), names, clock=clock)
    return game, clock


def kinds(events):
    return [event["kind"] for event in events]


class StartupTests(unittest.TestCase):
    def test_start_emits_intro_then_question_without_answer(self):
        game, _ = make_game()
        game.start()
        events = game.take_events()

        self.assertEqual(kinds(events), ["QUIZ_STARTED_EVENT", "QUESTION_EVENT"])
        question = events[1]["payload"]
        self.assertNotIn("answer", question)
        self.assertEqual(question["question_id"], "NET001")
        self.assertEqual(question["number"], 1)
        self.assertEqual(question["total_questions"], 2)
        self.assertEqual(question["room_id"], "ROOM1")
        self.assertEqual(question["points"], 100)

    def test_same_quiz_cannot_start_twice(self):
        game, _ = make_game()
        game.start()
        with self.assertRaises(RuntimeError):
            game.start()


class AnswerTests(unittest.TestCase):
    def test_correct_answer_scores_points(self):
        game, _ = make_game()
        game.start()
        game.take_events()

        response = game.submit_answer("u1", "NET001", "B")
        self.assertTrue(response["accepted"])
        game._close(123.0)  # scoring is finalised when the question closes
        self.assertEqual(game.scores["u1"], 100)

    def test_wrong_answer_scores_zero(self):
        game, _ = make_game()
        game.start()
        game.take_events()

        self.assertTrue(game.submit_answer("u1", "NET001", "A")["accepted"])
        self.assertEqual(game.scores.get("u1", 0), 0)

    def test_lowercase_choice_is_normalised(self):
        game, _ = make_game()
        game.start()
        game.take_events()

        self.assertTrue(game.submit_answer("u1", "NET001", "b")["accepted"])

    def test_duplicate_answer_is_rejected_and_does_not_double_score(self):
        game, _ = make_game()
        game.start()
        game.take_events()

        game.submit_answer("u1", "NET001", "B")
        second = game.submit_answer("u1", "NET001", "B")

        self.assertFalse(second["accepted"])
        self.assertEqual(second["code"], "DUPLICATE_ANSWER")
        game._close(123.0)
        self.assertEqual(game.scores["u1"], 100)

    def test_second_answer_with_different_choice_is_still_rejected(self):
        game, _ = make_game()
        game.start()
        game.take_events()

        game.submit_answer("u1", "NET001", "C")
        second = game.submit_answer("u1", "NET001", "B")

        self.assertEqual(second["code"], "DUPLICATE_ANSWER")
        self.assertEqual(game.scores.get("u1", 0), 0)

    def test_wrong_question_id_is_rejected(self):
        game, _ = make_game()
        game.start()
        game.take_events()

        response = game.submit_answer("u1", "NET002", "A")
        self.assertFalse(response["accepted"])
        self.assertEqual(response["code"], "INVALID_ANSWER")

    def test_invalid_choice_is_rejected(self):
        game, _ = make_game()
        game.start()
        game.take_events()

        self.assertEqual(game.submit_answer("u1", "NET001", "E")["code"], "INVALID_ANSWER")
        self.assertEqual(game.submit_answer("u1", "NET001", "BB")["code"], "INVALID_ANSWER")

    def test_non_member_cannot_answer(self):
        game, _ = make_game()
        game.start()
        game.take_events()

        self.assertEqual(game.submit_answer("u9", "NET001", "B")["code"], "INVALID_SESSION")

    def test_answer_after_finish_is_rejected(self):
        game, clock = make_game(players=("u1",))
        game.start()
        game.take_events()

        game.submit_answer("u1", "NET001", "B")
        clock.advance(10)
        game.tick()
        game.submit_answer("u1", "NET002", "A")

        response = game.submit_answer("u1", "NET002", "A")
        self.assertEqual(response["code"], "QUESTION_CLOSED")


class TimingTests(unittest.TestCase):
    def test_deadline_closes_question_with_no_answers(self):
        game, clock = make_game()
        game.start()
        game.take_events()

        self.assertIsNotNone(game.next_deadline())
        clock.advance(15)

        self.assertTrue(game.tick())
        events = game.take_events()
        self.assertEqual(
            kinds(events),
            ["QUESTION_RESULT_EVENT", "QUESTION_RESULT_EVENT", "QUESTION_EVENT"],
        )

        result_events = events[:2]
        self.assertEqual(
            {event["recipient_user_id"] for event in result_events},
            {"u1", "u2"},
        )
        self.assertTrue(
            all(event["payload"]["your_answer"] is None for event in result_events)
        )
        self.assertTrue(
            all(event["payload"]["correct_answer"] == "B" for event in result_events)
        )

    def test_answer_before_deadline_is_accepted(self):
        game, clock = make_game()
        game.start()
        game.take_events()

        clock.advance(14.999)
        self.assertTrue(game.submit_answer("u1", "NET001", "B")["accepted"])

    def test_answer_exactly_at_deadline_is_late(self):
        game, clock = make_game()
        game.start()
        game.take_events()

        clock.advance(15.0)
        response = game.submit_answer("u1", "NET001", "B")

        self.assertFalse(response["accepted"])
        self.assertEqual(response["code"], "QUESTION_CLOSED")
        self.assertEqual(game.scores.get("u1", 0), 0)

    def test_tick_does_nothing_before_deadline(self):
        game, clock = make_game()
        game.start()
        game.take_events()

        clock.advance(5)
        self.assertFalse(game.tick())
        self.assertEqual(kinds(game.take_events()), [])

    def test_all_players_answered_closes_question_early(self):
        game, clock = make_game()
        game.start()
        game.take_events()

        game.submit_answer("u1", "NET001", "B")
        game.submit_answer("u2", "NET001", "A")

        self.assertEqual(
            kinds(game.take_events()),
            ["QUESTION_RESULT_EVENT", "QUESTION_RESULT_EVENT", "QUESTION_EVENT"],
        )
        self.assertEqual(game.current_question["question_id"], "NET002")

    def test_second_question_uses_its_own_limit(self):
        game, clock = make_game(players=("u1",))
        game.start()
        game.submit_answer("u1", "NET001", "B")
        clock.advance(1)
        game.take_events()

        deadline_second = game.next_deadline()
        clock.advance(9)
        self.assertTrue(game.tick())
        self.assertEqual(game.next_deadline(), None)
        self.assertGreater(deadline_second, 0)


class LeaderboardTests(unittest.TestCase):
    def test_ranking_orders_by_score(self):
        game, clock = make_game(players=("u1", "u2"))
        game.start()
        game.take_events()

        game.submit_answer("u1", "NET001", "B")
        clock.advance(15)
        game.tick()
        game.take_events()

        game.submit_answer("u1", "NET002", "A")
        game.submit_answer("u2", "NET002", "B")
        game.take_events()

        board = game.leaderboard()
        self.assertEqual(board[0]["display_name"], "U1")
        self.assertEqual(board[0]["score"], 150)
        self.assertEqual(board[0]["rank"], 1)
        self.assertEqual(board[1]["score"], 0)
        self.assertEqual(board[1]["rank"], 2)

    def test_equal_score_is_broken_by_faster_total_time(self):
        game, clock = make_game()
        game.start()
        clock.advance(3)
        game.submit_answer("u1", "NET001", "B")
        clock.advance(1)
        game.submit_answer("u2", "NET001", "B")
        game.take_events()

        board = game.leaderboard()
        self.assertEqual([row["score"] for row in board], [100, 100])
        self.assertEqual(board[0]["display_name"], "U1")
        self.assertEqual(board[0]["response_ms"], 3000)

    def test_final_event_carries_ordered_leaderboard(self):
        game, _ = make_game(players=("u1",))
        game.start()
        game.take_events()

        game.submit_answer("u1", "NET001", "B")
        game.take_events()
        game.submit_answer("u1", "NET002", "A")
        events = game.take_events()

        self.assertEqual(events[-1]["kind"], "QUIZ_FINISHED_EVENT")
        final = events[-1]["payload"]
        self.assertEqual(final["winner"], "U1")
        self.assertEqual(final["final_leaderboard"][0]["score"], 150)
        self.assertTrue(game.finished)


class DisconnectTests(unittest.TestCase):
    def test_disconnected_player_keeps_score_and_does_not_block_close(self):
        game, _ = make_game()
        game.start()
        game.take_events()
        game.submit_answer("u1", "NET001", "B")
        game.remove_player("u2")

        events = game.take_events()
        self.assertEqual(events[0]["kind"], "QUESTION_RESULT_EVENT")
        self.assertEqual(events[0]["recipient_user_id"], "u1")
        self.assertEqual(events[0]["payload"]["your_answer"], "B")
        self.assertEqual(events[0]["payload"]["points_awarded"], 100)
        self.assertEqual(game.scores["u1"], 100)

    def test_all_players_leaving_finishes_the_quiz(self):
        game, _ = make_game()
        game.start()
        game.take_events()

        game.remove_player("u1")
        game.remove_player("u2")

        events = game.take_events()
        self.assertEqual(events[-1]["kind"], "QUIZ_FINISHED_EVENT")
        self.assertEqual(events[-1]["payload"]["reason"], "all_players_left")
        self.assertTrue(game.finished)

    def test_removing_unknown_player_is_ignored(self):
        game, _ = make_game()
        game.start()
        game.take_events()

        game.remove_player("ghost")
        self.assertEqual(game.take_events(), [])


class IsolationTests(unittest.TestCase):
    def test_two_rooms_do_not_share_state(self):
        room_a = QuizGame("A", make_quiz(), {"u1": "U1"}, clock=FakeClock())
        room_b = QuizGame("B", make_quiz(), {"u2": "U2"}, clock=FakeClock())
        room_a.start()
        room_b.start()
        room_a.take_events()
        room_b.take_events()

        room_a.submit_answer("u1", "NET001", "B")

        self.assertEqual(room_a.scores["u1"], 100)
        self.assertEqual(room_b.scores, {})
        self.assertEqual(room_b.take_events(), [])
        self.assertEqual(room_a.outbox[0]["payload"]["room_id"], "A")


if __name__ == "__main__":
    unittest.main(verbosity=2)
