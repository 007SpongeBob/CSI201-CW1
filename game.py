"""Quiz engine for one room: question flow, deadlines, scoring, leaderboard.

This module owns no sockets and no locks. The server's single state-owning
thread calls these methods between network operations and then delivers the
events they return. Never block in a method called from that thread.
"""

from __future__ import annotations

import time

CHOICES = ("A", "B", "C", "D")


def build_leaderboard(players, scores, response_time):
    """Return a deterministic ranking: score, answer time, display name, user ID."""
    rows = []
    for user_id, name in players.items():
        rows.append(
            {
                "user_id": user_id,
                "display_name": name,
                "score": scores.get(user_id, 0),
                "response_ms": int(response_time.get(user_id, 0.0) * 1000),
            }
        )
    rows.sort(
        key=lambda row: (
            -row["score"],
            row["response_ms"],
            row["display_name"],
            row["user_id"],
        )
    )
    for position, row in enumerate(rows, 1):
        row["rank"] = position
    return rows


class QuizGame:
    """One quiz running inside one room."""

    def __init__(self, room_id, quiz, players, clock=time.monotonic):
        self.room_id = room_id
        self.quiz = quiz
        self.clock = clock

        # Snapshot the roster from either a dict or an iterable of Session objects.
        if hasattr(players, "items"):
            self.players = dict(players)
        else:
            self.players = {
                player.user_id: player.display_name for player in players
            }
        self.active = set(self.players)

        self.scores = {}
        self.response_time = {}

        self.outbox = []
        self.index = -1
        self.current_question = None
        self.deadline = None
        self.opened_at = None
        self.closed = True
        self.finished = False

        self._answers = {}
        self._awarded = {}

    def _emit(self, kind, payload):
        """Queue a public event for the whole room."""
        event_payload = {"room_id": self.room_id, **payload}
        self.outbox.append({"kind": kind, "payload": event_payload})

    def _emit_to(self, kind, recipient_user_id, payload):
        """Queue an event whose payload is private to one user."""
        event_payload = {"room_id": self.room_id, **payload}
        self.outbox.append(
            {
                "kind": kind,
                "recipient_user_id": recipient_user_id,
                "payload": event_payload,
            }
        )

    def take_events(self):
        """Drain the outbox. The server calls this while holding the room lock."""
        events, self.outbox = self.outbox, []
        return events

    def start(self):
        """Start the quiz and open the first question."""
        if self.index >= 0:
            raise RuntimeError("quiz already started")
        self._emit(
            "QUIZ_STARTED_EVENT",
            {
                "quiz_id": self.quiz["quiz_id"],
                "title": self.quiz["title"],
                "total_questions": len(self.quiz["questions"]),
                "players": [
                    {"user_id": user_id, "display_name": name}
                    for user_id, name in self.players.items()
                ],
            },
        )
        self._open_next()

    def _open_next(self):
        self.index += 1
        if self.index >= len(self.quiz["questions"]):
            return self._finish("completed")

        question = self.quiz["questions"][self.index]
        self.current_question = question
        self.closed = False
        self._answers = {}
        self._awarded = {}
        self.opened_at = self.clock()
        self.deadline = self.opened_at + float(question["time_limit"])

        # The correct answer stays server-side until this question closes.
        self._emit(
            "QUESTION_EVENT",
            {
                "question_id": question["question_id"],
                "number": self.index + 1,
                "total_questions": len(self.quiz["questions"]),
                "text": question["text"],
                "options": dict(question["options"]),
                "time_limit": question["time_limit"],
                "points": question["points"],
            },
        )

    def _finish(self, reason):
        self.finished = True
        self.closed = True
        self.current_question = None
        self.deadline = None
        leaderboard = self.leaderboard()
        self._emit(
            "QUIZ_FINISHED_EVENT",
            {
                "quiz_id": self.quiz["quiz_id"],
                "final_leaderboard": leaderboard,
                "winner": leaderboard[0]["display_name"] if leaderboard and leaderboard[0]["score"] > 0 else None,
                "reason": reason,
            },
        )

    def submit_answer(self, user_id, question_id, choice, now=None):
        """Record at most one answer per player per question."""
        now = self.clock() if now is None else now

        if self.finished:
            return {"accepted": False, "code": "QUESTION_CLOSED", "message": "The quiz has ended."}
        if user_id not in self.active:
            return {"accepted": False, "code": "INVALID_SESSION", "message": "You are not in this room."}
        if self.current_question is None:
            return {"accepted": False, "code": "QUESTION_CLOSED", "message": "No question is open."}
        if question_id != self.current_question["question_id"]:
            return {"accepted": False, "code": "INVALID_ANSWER", "message": "This is not the open question."}
        if not isinstance(choice, str) or choice.upper() not in CHOICES:
            return {"accepted": False, "code": "INVALID_ANSWER", "message": "Answer must be A, B, C or D."}
        if self.closed or now >= self.deadline:
            self._close(now)
            return {"accepted": False, "code": "QUESTION_CLOSED", "message": "The question is closed."}
        if user_id in self._answers:
            return {"accepted": False, "code": "DUPLICATE_ANSWER", "message": "You already answered this question."}

        choice = choice.upper()
        self._answers[user_id] = (choice, now)
        # Scoring is deferred to _close() so /score cannot reveal which
        # players answered correctly while the question is still open.

        accepted = {"accepted": True, "code": None, "question_id": question_id, "choice": choice}

        if self._all_active_answered():
            self._close(now)

        return accepted

    def _all_active_answered(self):
        """True when every player still in the room has answered."""
        return all(user_id in self._answers for user_id in self.active)

    def _close(self, now):
        if self.closed:
            return
        self.closed = True
        question = self.current_question

        # Apply this question's points only now that it is closed. Departed
        # players' answers still count for the final ranking, matching the
        # documented "score is kept" rule.
        for user_id, (choice, answered_at) in self._answers.items():
            if choice == question["answer"]:
                points = int(question["points"])
                self.scores[user_id] = self.scores.get(user_id, 0) + points
                self._awarded[user_id] = points
                self.response_time[user_id] = self.response_time.get(user_id, 0.0) + (
                    answered_at - self.opened_at)

        leaderboard = self.leaderboard()
        for user_id in sorted(self.active):
            entry = self._answers.get(user_id)
            self._emit_to(
                "QUESTION_RESULT_EVENT",
                user_id,
                {
                    "question_id": question["question_id"],
                    "number": self.index + 1,
                    "correct_answer": question["answer"],
                    "your_answer": entry[0] if entry else None,
                    "points_awarded": self._awarded.get(user_id, 0),
                    "leaderboard": leaderboard,
                },
            )

        self.current_question = None
        self.deadline = None
        self._open_next()

    def next_deadline(self):
        """Return the earliest monotonic deadline, or None if no question is open."""
        if self.finished or self.closed:
            return None
        return self.deadline

    def tick(self, now=None):
        """Close the current question if its deadline has passed."""
        now = self.clock() if now is None else now
        if self.finished or self.closed or self.deadline is None:
            return False
        if now >= self.deadline:
            self._close(now)
            return True
        return False

    def remove_player(self, user_id, now=None):
        """Remove a disconnected player; their score is kept for the final ranking."""
        if user_id not in self.players or user_id not in self.active:
            return
        self.active.discard(user_id)
        if self.finished:
            return
        if not self.active:
            self._finish("all_players_left")
            return
        if not self.closed and self._all_active_answered():
            self._close(self.clock() if now is None else now)

    def leaderboard(self):
        return build_leaderboard(self.players, self.scores, self.response_time)