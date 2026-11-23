"""Member 2's room lifecycle and integration interfaces.

Construction
------------
    sessions = SessionManager()
    rooms = RoomManager(sessions, validated_quiz_ids, server.next_event_id)

The question-bank owner supplies validated quiz IDs. RoomManager stores public
IDs and player identities. Game code owns question content, answers and scores.
All mutable session and room state uses sessions.lock. Network sends happen
after an operation returns. Public views are detached JSON-compatible copies.

Chosen game rules
-----------------
One active room per session. Default capacity is 10 and minimum start size is
2, configurable at construction. New members start unready. Existing members'
readiness is preserved on joins and departures. Every member, including the
host, must be ready, and only the host can start. Join and ready changes are
allowed in LOBBY. A departing host passes ownership to the earliest remaining
member, including during play. A running room continues with remaining players.
The final departure deletes a room. FINISHED rooms retain members until they
leave, and participants may create another room after leaving.

Server integration
------------------
Authenticate requests with sessions.authenticate(connection_key, session_id),
then map CREATE/JOIN/PLAYER_LIST/READY/START/LEAVE requests to the methods below.
Construct direct responses with protocol.response() and the incoming request
ID. READY succeeds through the returned PLAYER_STATUS_EVENT. Convert a
RequestError with protocol.error(request_id, session_id, exc.code, exc.message).
Readiness payloads must pass their actual value to set_ready(), without bool()
coercion. Required-field and envelope validation stays with the server.

RoomUpdate.events contains complete protocol messages and recipient session
IDs. Resolve each still-active recipient with sessions.get() and queue its
message on that connection. Send the request's direct response first. This
applies to join/start/leave/logout so clients observe a consistent sequence.
The server supplies event IDs and serializes delivery for each connection.

Game integration
----------------
start_quiz() atomically checks readiness and enters RUNNING. Pass its returned
GameStart to member 3. That module creates QUIZ_STARTED_EVENT, questions and
results. It calls get_participants() for current membership and finish_quiz()
after scoring the final question. Deliver every PlayerDeparture to game code,
which reconciles active answers/timers and releases game state on room_deleted.
Use close_room() to clean up if game initialization fails. Shutdown returns
room-close events and clears both room and session state.

The server coordinator must dispatch operations, returned game notifications
and outbound messages in order. A multi-threaded server can hold sessions.lock
while applying game changes and enqueueing messages, then release it before
socket I/O. This keeps disconnect/start notifications in transition order.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from enum import StrEnum
import uuid

from protocol import (
    ErrorCode,
    FIELD_PLAYERS,
    FIELD_QUIZ_ID,
    FIELD_READY,
    FIELD_REASON,
    FIELD_ROOM_ID,
    FIELD_ROOM_STATE,
    MessageType,
    event,
)
from sessions import RequestError, Session, SessionManager


class RoomState(StrEnum):
    LOBBY = "LOBBY"
    RUNNING = "RUNNING"
    FINISHED = "FINISHED"


@dataclass(frozen=True, slots=True)
class RoomEvent:
    recipients: tuple[str, ...]
    message: dict


@dataclass(frozen=True, slots=True)
class GameStart:
    room_id: str
    quiz_id: str
    participants: tuple[Session, ...]


@dataclass(frozen=True, slots=True)
class PlayerDeparture:
    room_id: str
    quiz_id: str
    session_id: str
    user_id: str
    previous_state: RoomState
    was_host: bool
    room_deleted: bool
    reason: str


@dataclass(frozen=True, slots=True)
class RoomUpdate:
    room_id: str
    room: dict | None
    events: tuple[RoomEvent, ...]
    game_start: GameStart | None = None
    departures: tuple[PlayerDeparture, ...] = ()


@dataclass(frozen=True, slots=True)
class _Room:
    room_id: str
    quiz_id: str
    host_session_id: str
    players: dict[str, bool]
    state: RoomState = RoomState.LOBBY


class RoomManager:
    """Own room membership, host selection, readiness and room state."""

    def __init__(
        self,
        sessions: SessionManager,
        quiz_ids: Iterable[str],
        event_id_factory: Callable[[], str],
        *,
        min_players: int = 2,
        max_players: int = 10,
    ) -> None:
        if type(min_players) is not int or type(max_players) is not int:
            raise ValueError("player limits must be integers")
        if not 1 <= min_players <= max_players:
            raise ValueError("require 1 <= min_players <= max_players")
        if isinstance(quiz_ids, str):
            raise ValueError("quiz_ids must be a collection of quiz IDs")
        self.quiz_ids = frozenset(quiz_ids)
        if not self.quiz_ids or any(
            not isinstance(quiz_id, str) or not quiz_id for quiz_id in self.quiz_ids
        ):
            raise ValueError("quiz_ids must contain validated nonempty strings")
        if not callable(event_id_factory):
            raise ValueError("event_id_factory must be callable")
        self.sessions = sessions
        self.min_players = min_players
        self.max_players = max_players
        self._event_id_factory = event_id_factory
        self._rooms: dict[str, _Room] = {}

    def _room(self, room_id: str) -> _Room:
        if not isinstance(room_id, str) or room_id not in self._rooms:
            raise RequestError(ErrorCode.ROOM_NOT_FOUND, "Room does not exist.")
        return self._rooms[room_id]

    def _member_room(self, session_id: str) -> tuple[Session, _Room]:
        session = self.sessions.get(session_id)
        if session.room_id is None:
            raise RequestError(ErrorCode.INVALID_REQUEST, "Join a room first.")
        return session, self._room(session.room_id)

    def _view(self, room: _Room) -> dict:
        players = []
        for session_id, ready in room.players.items():
            player = self.sessions.get(session_id).public_identity()
            player[FIELD_READY] = ready
            player["is_host"] = session_id == room.host_session_id
            players.append(player)
        return {
            FIELD_ROOM_ID: room.room_id,
            FIELD_QUIZ_ID: room.quiz_id,
            FIELD_ROOM_STATE: room.state.value,
            "host_user_id": self.sessions.get(room.host_session_id).user_id,
            "player_count": len(players),
            "min_players": self.min_players,
            "max_players": self.max_players,
            FIELD_PLAYERS: players,
        }

    def _event(
        self, message_type: MessageType, recipients: tuple[str, ...], **payload
    ) -> RoomEvent:
        event_id = self._event_id_factory()
        if not isinstance(event_id, str) or not event_id:
            raise ValueError("event_id_factory must return a nonempty string")
        return RoomEvent(recipients, event(message_type, event_id, **payload))

    def _updated(self, room: _Room, *, reason: str | None = None) -> RoomUpdate:
        view = self._view(room)
        payload = dict(view)
        if reason is not None:
            payload[FIELD_REASON] = reason
        notification = self._event(
            MessageType.PLAYER_STATUS_EVENT, tuple(room.players), **payload
        )
        return RoomUpdate(room.room_id, view, (notification,))

    def create_room(self, session_id: str, quiz_id: str) -> RoomUpdate:
        with self.sessions.lock:
            session = self.sessions.get(session_id)
            if session.room_id is not None:
                raise RequestError(ErrorCode.ALREADY_IN_ROOM, "Leave your current room first.")
            if not isinstance(quiz_id, str) or quiz_id not in self.quiz_ids:
                raise RequestError(ErrorCode.QUIZ_NOT_FOUND, "Quiz does not exist.")
            room_id = uuid.uuid4().hex[:12].upper()
            while room_id in self._rooms:
                room_id = uuid.uuid4().hex[:12].upper()
            room = _Room(room_id, quiz_id, session_id, {session_id: False})
            update = self._updated(room)
            self.sessions._set_room(session_id, room_id)
            self._rooms[room_id] = room
            return update

    def list_rooms(self, session_id: str) -> list[dict]:
        """Return joinable lobby rooms in creation order."""
        with self.sessions.lock:
            self.sessions.get(session_id)
            return [
                self._view(room)
                for room in self._rooms.values()
                if room.state == RoomState.LOBBY and len(room.players) < self.max_players
            ]

    def join_room(self, session_id: str, room_id: str) -> RoomUpdate:
        with self.sessions.lock:
            session = self.sessions.get(session_id)
            if session.room_id is not None:
                raise RequestError(ErrorCode.ALREADY_IN_ROOM, "Leave your current room first.")
            room = self._room(room_id)
            if room.state != RoomState.LOBBY:
                raise RequestError(ErrorCode.INVALID_REQUEST, "Room is no longer in the lobby.")
            if len(room.players) >= self.max_players:
                raise RequestError(ErrorCode.ROOM_FULL, "Room has reached its player limit.")
            room = replace(room, players={**room.players, session_id: False})
            update = self._updated(room)
            self.sessions._set_room(session_id, room.room_id)
            self._rooms[room.room_id] = room
            return update

    def get_room(self, room_id: str) -> dict:
        """Return a detached room view for trusted server/game code."""
        with self.sessions.lock:
            return self._view(self._room(room_id))

    def get_players(self, session_id: str) -> list[dict]:
        with self.sessions.lock:
            _, room = self._member_room(session_id)
            return self._view(room)[FIELD_PLAYERS]

    def get_participants(self, room_id: str) -> tuple[Session, ...]:
        """Current membership for game code, in join order."""
        with self.sessions.lock:
            room = self._room(room_id)
            return tuple(self.sessions.get(session_id) for session_id in room.players)

    def set_ready(self, session_id: str, ready: bool) -> RoomUpdate:
        if type(ready) is not bool:
            raise RequestError(ErrorCode.INVALID_MESSAGE, "ready must be a JSON boolean.")
        with self.sessions.lock:
            _, room = self._member_room(session_id)
            if room.state != RoomState.LOBBY:
                raise RequestError(ErrorCode.INVALID_REQUEST, "Readiness is fixed during play.")
            room = replace(room, players={**room.players, session_id: ready})
            update = self._updated(room)
            self._rooms[room.room_id] = room
            return update

    def start_quiz(self, session_id: str) -> RoomUpdate:
        """Atomically validate host/readiness and hand the room to game code."""
        with self.sessions.lock:
            _, room = self._member_room(session_id)
            if room.host_session_id != session_id:
                raise RequestError(ErrorCode.NOT_ROOM_HOST, "Only the host can start the quiz.")
            if room.state != RoomState.LOBBY:
                raise RequestError(ErrorCode.INVALID_REQUEST, "Quiz has already started.")
            if len(room.players) < self.min_players or not all(room.players.values()):
                raise RequestError(
                    ErrorCode.PLAYERS_NOT_READY,
                    f"At least {self.min_players} players must join and everyone must be ready.",
                )
            room = replace(room, state=RoomState.RUNNING)
            update = self._updated(room)
            start = GameStart(room.room_id, room.quiz_id, self.get_participants(room.room_id))
            self._rooms[room.room_id] = room
            return replace(update, game_start=start)

    def finish_quiz(self, room_id: str) -> RoomUpdate:
        """Called by game code after final scoring. Repeated finish is harmless."""
        with self.sessions.lock:
            room = self._room(room_id)
            if room.state == RoomState.FINISHED:
                return RoomUpdate(room_id, self._view(room), ())
            if room.state != RoomState.RUNNING:
                raise RequestError(ErrorCode.INVALID_REQUEST, "Quiz is not running.")
            room = replace(room, state=RoomState.FINISHED)
            update = self._updated(room)
            self._rooms[room_id] = room
            return update

    def _leave(self, session_id: str, reason: str) -> RoomUpdate:
        session, room = self._member_room(session_id)
        players = dict(room.players)
        del players[session_id]
        if players:
            host = room.host_session_id
            if host == session_id:
                host = next(iter(players))
            remaining = replace(room, players=players, host_session_id=host)
            update = self._updated(remaining, reason=reason)
        else:
            remaining = None
            notification = self._event(
                MessageType.ROOM_CLOSED_EVENT,
                (session_id,),
                **{FIELD_ROOM_ID: room.room_id, FIELD_REASON: "Room is empty."},
            )
            update = RoomUpdate(room.room_id, None, (notification,))

        departure = PlayerDeparture(
            room.room_id,
            room.quiz_id,
            session_id,
            session.user_id,
            room.state,
            room.host_session_id == session_id,
            not players,
            reason,
        )
        self.sessions._set_room(session_id, None)
        if remaining is None:
            del self._rooms[room.room_id]
        else:
            self._rooms[room.room_id] = remaining
        return replace(update, departures=(departure,))

    def leave_room(self, session_id: str) -> RoomUpdate:
        with self.sessions.lock:
            return self._leave(session_id, "left")

    def logout(self, session_id: str) -> RoomUpdate | None:
        """Remove room membership and every identity index in one operation."""
        with self.sessions.lock:
            session = self.sessions.get(session_id)
            update = None
            if session.room_id is not None:
                update = self._leave(session_id, "logout")
            self.sessions.remove(session_id)
            return update

    def disconnect(self, connection_key) -> RoomUpdate | None:
        """Clean up an unexpected disconnect. Safe to call repeatedly."""
        with self.sessions.lock:
            session = self.sessions.for_connection(connection_key)
            if session is None:
                return None
            update = None
            if session.room_id is not None:
                update = self._leave(session.session_id, "disconnect")
            self.sessions.remove(session.session_id)
            return update

    def _closed_update(self, room: _Room, reason: str) -> RoomUpdate:
        notification = self._event(
            MessageType.ROOM_CLOSED_EVENT,
            tuple(room.players),
            **{FIELD_ROOM_ID: room.room_id, FIELD_REASON: reason},
        )
        departures = tuple(
            PlayerDeparture(
                room.room_id,
                room.quiz_id,
                session_id,
                self.sessions.get(session_id).user_id,
                room.state,
                room.host_session_id == session_id,
                True,
                reason,
            )
            for session_id in room.players
        )
        return RoomUpdate(room.room_id, None, (notification,), departures=departures)

    def close_room(self, room_id: str, reason: str) -> RoomUpdate:
        """Administrative/game-failure cleanup; sessions stay logged in."""
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("room closure requires a reason")
        with self.sessions.lock:
            room = self._room(room_id)
            update = self._closed_update(room, reason)
            for session_id in room.players:
                self.sessions._set_room(session_id, None)
            del self._rooms[room_id]
            return update

    def shutdown(self) -> tuple[RoomUpdate, ...]:
        """Snapshot close notifications, then clear rooms and sessions.

        Save connection routes before calling if sending these notifications
        during shutdown. All sessions have been released when this returns.
        The caller also releases game state and closes sockets.
        """
        with self.sessions.lock:
            updates = tuple(
                self._closed_update(room, "Server shutdown.") for room in self._rooms.values()
            )
            for room in self._rooms.values():
                for session_id in room.players:
                    self.sessions._set_room(session_id, None)
            self._rooms.clear()
            self.sessions.clear()
            return updates

    def __len__(self) -> int:
        with self.sessions.lock:
            return len(self._rooms)
