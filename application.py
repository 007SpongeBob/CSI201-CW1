"""Business boundary: no socket I/O. Extend CoreApplication for rooms/quizzes.

All callbacks execute on the server's one state-owning thread. Return Delivery
objects; only server.py writes sockets. Never block in a callback.
"""
from __future__ import annotations

from dataclasses import dataclass
from itertools import count
import secrets

import protocol as p


@dataclass(frozen=True)
class Delivery:
    connection_id: int
    message: dict
    close_after: bool = False


@dataclass(frozen=True)
class Session:
    connection_id: int
    session_id: str
    user_id: str
    display_name: str


class CoreApplication:
    """Working login/catalogue/logout core, NOT a complete tournament.

    Member 2 owns the eventual session/room rules. Member 3 supplies timers and
    game state. Override the hooks below, preserving authentication and cleanup.
    """

    def __init__(self, bank: dict):
        self.bank = bank
        self.sessions: dict[int, Session] = {}
        self._event_counter = count(1)

    def new_event_id(self) -> str:
        return f"evt-{next(self._event_counter):08d}"

    def session_id_for(self, connection_id: int) -> str | None:
        session = self.sessions.get(connection_id)
        return session.session_id if session else None

    def on_request(self, connection_id: int, message: dict, now: float) -> list[Delivery]:
        kind = p.MessageType(message[p.FIELD_TYPE])
        payload = message[p.FIELD_PAYLOAD]
        request_id = message[p.FIELD_REQUEST_ID]
        if kind == p.MessageType.LOGIN_REQUEST:
            if connection_id in self.sessions or message[p.FIELD_SESSION_ID] is not None:
                raise p.RequestError(p.ErrorCode.INVALID_SESSION, "login requires a new connection")
            user_id, name = payload[p.FIELD_USER_ID], payload[p.FIELD_DISPLAY_NAME]
            if any(s.user_id == user_id or s.display_name == name for s in self.sessions.values()):
                raise p.RequestError(p.ErrorCode.DUPLICATE_USER, "active ID or display name already exists")
            session = Session(connection_id, secrets.token_urlsafe(24), user_id, name)
            self.sessions[connection_id] = session
            return [Delivery(connection_id, p.response(
                p.MessageType.LOGIN_RESPONSE, request_id, session.session_id,
                user_id=user_id, display_name=name))]

        session = self.sessions.get(connection_id)
        if session is None or message[p.FIELD_SESSION_ID] != session.session_id:
            raise p.RequestError(p.ErrorCode.INVALID_SESSION, "session does not belong to this connection")
        if kind == p.MessageType.LIST_QUIZZES_REQUEST:
            public = [{p.FIELD_QUIZ_ID: q["quiz_id"], p.FIELD_TITLE: q["title"],
                       p.FIELD_DESCRIPTION: q["description"],
                       p.FIELD_QUESTION_COUNT: len(q["questions"])}
                      for q in self.bank["quizzes"]]
            return [Delivery(connection_id, p.response(
                p.MessageType.LIST_QUIZZES_RESPONSE, request_id, session.session_id,
                quizzes=public))]
        if kind == p.MessageType.LOGOUT_REQUEST:
            return [Delivery(connection_id, p.response(
                p.MessageType.LOGOUT_RESPONSE, request_id, session.session_id), close_after=True)]
        return self.handle_authenticated(session, message, now)

    def handle_authenticated(self, session: Session, message: dict, now: float) -> list[Delivery]:
        raise p.RequestError(p.ErrorCode.INVALID_REQUEST,
                             "room/quiz module is not integrated in this member-1 core")

    def on_disconnect(self, connection_id: int, now: float) -> list[Delivery]:
        """Override to clean rooms/games too; call super() and notify remaining users."""
        self.sessions.pop(connection_id, None)
        return []

    def next_deadline(self) -> float | None:
        """Earliest monotonic game deadline, or None. Must advance after on_tick."""
        return None

    def on_tick(self, now: float) -> list[Delivery]:
        """Close ALL questions due by now BEFORE accepting newly handled answers."""
        return []

    def shutdown(self) -> None:
        self.sessions.clear()


def create_application(bank: dict) -> CoreApplication:
    return CoreApplication(bank)
