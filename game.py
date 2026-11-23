"""Quiz engine for one room: question flow, deadlines, scoring, leaderboard.

This module owns no sockets and no locks. The server holds the room lock,
calls the methods below, then drains the outbox and sends the events after
the lock is released. That keeps blocking sends out of the critical section.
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
    """One quiz running inside one room.

    Lifecycle: start() -> QUESTION_EVENT ... QUESTION_RESULT_EVENT ... -> QUIZ_FINISHED_EVENT.

    Immediate close: as soon as every active player has answered, the question
    closes without waiting for the deadline.
    Boundary rule: an answer is accepted only while now < deadline. An answer
    arriving at exactly the deadline is late.
    """

    def __init__(self, room_id, quiz, players, clock=time.monotonic):
        self.room_id = room_id
        self.quiz = quiz
        self.clock = clock

        # Snapshot the roster. Accept either the original user_id -> name
        # mapping or member 2's iterable of Session objects.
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

    # ---------------------------------------------------------------- events

    def _emit(self, kind, payload):
        # Events are kept protocol-ready: the server only needs to turn
        # ``kind`` into MessageType and add the event envelope/event_id.
        event_payload = {"room_id": self.room_id, **payload}
        self.outbox.append({"kind": kind, "payload": event_payload})

    def _emit_to(self, kind, recipient_user_id, payload):
        """Queue an event whose payload is private to one user.

        The application integration layer resolves recipient_user_id to the
        member-2 session/connection and then constructs the protocol event.
        """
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

    # ---------------------------------------------------------------- lifecycle

    def start(self):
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

        # The answer stays server-side until this question closes.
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

    # ---------------------------------------------------------------- answering

    def submit_answer(self, user_id, question_id, choice, now=None):
        """Record at most one answer per player per question.

        Returns an ANSWER_RESPONSE-style dict. Never raises on bad input.
        """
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

        if choice == self.current_question["answer"]:
            points = int(self.current_question["points"])
            self.scores[user_id] = self.scores.get(user_id, 0) + points
            self._awarded[user_id] = points
            self.response_time[user_id] = self.response_time.get(user_id, 0.0) + (now - self.opened_at)

        accepted = {"accepted": True, "code": None, "question_id": question_id, "choice": choice}

        if len(self._answers) >= len(self.active):
            self._close(now)

        return accepted

    def _close(self, now):
        if self.closed:
            return
        self.closed = True
        question = self.current_question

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

    # ---------------------------------------------------------------- scheduling

    def next_deadline(self):
        """The absolute monotonic time the scheduler should wake up for, or None."""
        if self.finished or self.closed:
            return None
        return self.deadline

    def tick(self, now=None):
        """Close the open question if its deadline has passed. Returns True if it closed."""
        now = self.clock() if now is None else now
        if self.finished or self.closed or self.deadline is None:
            return False
        if now >= self.deadline:
            self._close(now)
            return True
        return False

    # ---------------------------------------------------------------- membership

    def remove_player(self, user_id, now=None):
        """Called when a player disconnects. Their score is kept for the final ranking."""
        if user_id not in self.players or user_id not in self.active:
            return
        self.active.discard(user_id)
        if self.finished:
            return
        if not self.active:
            self._finish("all_players_left")
            return
        if not self.closed and len(self._answers) >= len(self.active):
            self._close(self.clock() if now is None else now)

    # ---------------------------------------------------------------- views

    def leaderboard(self):
        return build_leaderboard(self.players, self.scores, self.response_time)
