"""Member 2's connection-bound user sessions, using Python 3.12's standard library.

The server creates one SessionManager and passes it to RoomManager. Pass a
distinct connection key (for example the accepted socket) to login(). Before
dispatching a logged-in request, call authenticate(connection_key, session_id).
The key is an opaque routing identifier. This module performs no socket I/O.

User IDs and display names are stripped of surrounding whitespace and are
case-sensitive. Both are unique among active sessions. User IDs allow 1-64
printable characters and display names allow 1-100 printable characters.

Session values are immutable snapshots. Obtain a fresh value with get() after
a room operation. RoomManager owns membership changes and coordinates logout,
disconnect and shutdown. Its operations share this manager's reentrant lock.
"""

from __future__ import annotations

from collections.abc import Hashable
from dataclasses import dataclass, replace
import secrets
from threading import RLock

from protocol import ErrorCode, FIELD_DISPLAY_NAME, FIELD_USER_ID


class RequestError(Exception):
    """A rejected business operation, convertible with protocol.error()."""

    def __init__(self, code: ErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True, slots=True)
class Session:
    session_id: str
    user_id: str
    display_name: str
    connection_key: Hashable
    room_id: str | None = None

    def public_identity(self) -> dict:
        """Identity fields that may be published to other players."""
        return {
            FIELD_USER_ID: self.user_id,
            FIELD_DISPLAY_NAME: self.display_name,
        }


def _identity_text(value: object, field: str, maximum: int) -> str:
    if not isinstance(value, str):
        raise RequestError(ErrorCode.INVALID_MESSAGE, f"{field} must be a string.")
    value = value.strip()
    if not 1 <= len(value) <= maximum or not value.isprintable():
        raise RequestError(
            ErrorCode.INVALID_MESSAGE,
            f"{field} must contain 1-{maximum} printable characters.",
        )
    return value


class SessionManager:
    """Maintain atomic indexes by session ID, user ID, name and connection."""

    def __init__(self) -> None:
        self.lock = RLock()
        self._sessions: dict[str, Session] = {}
        self._by_user: dict[str, str] = {}
        self._by_name: dict[str, str] = {}
        self._by_connection: dict[Hashable, str] = {}

    def login(
        self, connection_key: Hashable, user_id: str, display_name: str
    ) -> Session:
        user_id = _identity_text(user_id, FIELD_USER_ID, 64)
        display_name = _identity_text(display_name, FIELD_DISPLAY_NAME, 100)
        if connection_key is None:
            raise ValueError("connection_key must identify an accepted connection")
        hash(connection_key)

        with self.lock:
            if connection_key in self._by_connection:
                raise RequestError(
                    ErrorCode.INVALID_REQUEST, "This connection is already logged in."
                )
            if user_id in self._by_user:
                raise RequestError(ErrorCode.DUPLICATE_USER, "User ID is already online.")
            if display_name in self._by_name:
                raise RequestError(
                    ErrorCode.DUPLICATE_USER, "Display name is already online."
                )

            session_id = secrets.token_urlsafe(24)
            while session_id in self._sessions:
                session_id = secrets.token_urlsafe(24)
            session = Session(session_id, user_id, display_name, connection_key)
            self._sessions[session_id] = session
            self._by_user[user_id] = session_id
            self._by_name[display_name] = session_id
            self._by_connection[connection_key] = session_id
            return session

    def get(self, session_id: str) -> Session:
        with self.lock:
            if not isinstance(session_id, str) or session_id not in self._sessions:
                raise RequestError(ErrorCode.INVALID_SESSION, "Session is not active.")
            return self._sessions[session_id]

    def for_connection(self, connection_key: Hashable) -> Session | None:
        with self.lock:
            session_id = self._by_connection.get(connection_key)
            return self._sessions.get(session_id)

    def authenticate(self, connection_key: Hashable, session_id: str) -> Session:
        """Check that the supplied session belongs to this exact connection."""
        with self.lock:
            session = self.get(session_id)
            if session.connection_key != connection_key:
                raise RequestError(
                    ErrorCode.INVALID_SESSION, "Session belongs to another connection."
                )
            return session

    def all_sessions(self) -> tuple[Session, ...]:
        with self.lock:
            return tuple(self._sessions.values())

    def remove(self, session_id: str) -> Session | None:
        """Release an unbound session. Repeated removal is harmless.

        RoomManager.logout() and disconnect() remove membership first. Refuse
        removal of a room member so an accidental direct call leaves no
        dangling membership or prematurely reusable user ID.
        """
        with self.lock:
            if not isinstance(session_id, str):
                raise RequestError(ErrorCode.INVALID_SESSION, "Session ID must be a string.")
            session = self._sessions.get(session_id)
            if session is None:
                return None
            if session.room_id is not None:
                raise RequestError(
                    ErrorCode.INVALID_REQUEST, "Leave the room before removing the session."
                )
            del self._sessions[session_id]
            del self._by_user[session.user_id]
            del self._by_name[session.display_name]
            del self._by_connection[session.connection_key]
            return session

    def clear(self) -> None:
        """Release all sessions after RoomManager has cleared memberships."""
        with self.lock:
            if any(session.room_id is not None for session in self._sessions.values()):
                raise RequestError(
                    ErrorCode.INVALID_REQUEST, "Close rooms before clearing sessions."
                )
            self._sessions.clear()
            self._by_user.clear()
            self._by_name.clear()
            self._by_connection.clear()

    def _set_room(self, session_id: str, room_id: str | None) -> None:
        """Update RoomManager's membership index while sharing its lock."""
        with self.lock:
            session = self.get(session_id)
            self._sessions[session_id] = replace(session, room_id=room_id)

    def __len__(self) -> int:
        with self.lock:
            return len(self._sessions)
