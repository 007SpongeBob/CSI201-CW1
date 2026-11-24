"""Business boundary: no socket I/O. Extend CoreApplication for rooms/quizzes.

All callbacks execute on the server's one state-owning thread. Return Delivery
objects; only server.py writes sockets. Never block in a callback.
"""
from __future__ import annotations

from dataclasses import dataclass
from itertools import count
from sessions import SessionManager, RequestError, Session
from rooms import RoomManager, RoomUpdate
from game import QuizGame

import protocol as p


@dataclass(frozen=True)
class Delivery:
    connection_id: int
    message: dict
    close_after: bool = False


class CoreApplication:
    def __init__(self, bank: dict):
        self.bank = bank
        self.sessions = SessionManager()
        quiz_ids = {q["quiz_id"] for q in bank["quizzes"]}
        self.rooms = RoomManager(self.sessions, quiz_ids, self.new_event_id)
        self.games: dict[str, QuizGame] = {}
        self._final_boards: dict[str, list] = {}
        self._event_counter = count(1)

    def new_event_id(self) -> str:
        return f"evt-{next(self._event_counter):08d}"

    def session_id_for(self, connection_id: int) -> str | None:
        session = self.sessions.for_connection(connection_id)
        return session.session_id if session else None

    def on_request(self, connection_id: int, message: dict, now: float) -> list[Delivery]:
        kind = p.MessageType(message[p.FIELD_TYPE])
        payload = message[p.FIELD_PAYLOAD]
        request_id = message[p.FIELD_REQUEST_ID]

        sid = message.get(p.FIELD_SESSION_ID)

        if kind == p.MessageType.LOGIN_REQUEST:
            if sid is not None:
                raise p.RequestError(p.ErrorCode.INVALID_SESSION, "login requires a new connection")
            for field in (p.FIELD_USER_ID, p.FIELD_DISPLAY_NAME):
                if field not in payload:
                    raise p.RequestError(p.ErrorCode.INVALID_MESSAGE, f"Missing field: {field}")
            user_id, name = payload[p.FIELD_USER_ID], payload[p.FIELD_DISPLAY_NAME]
            try:
                session = self.sessions.login(connection_id, user_id, name)
            except RequestError as exc:
                raise p.RequestError(exc.code, str(exc))
            return [Delivery(connection_id, p.response(
                p.MessageType.LOGIN_RESPONSE, request_id, session.session_id,
                user_id=session.user_id, display_name=session.display_name))]

        try:
            session = self.sessions.authenticate(connection_id, sid)
        except RequestError as exc:
            raise p.RequestError(exc.code, str(exc))

        if kind == p.MessageType.LIST_QUIZZES_REQUEST:
            public = [{p.FIELD_QUIZ_ID: q["quiz_id"], p.FIELD_TITLE: q["title"],
                       p.FIELD_DESCRIPTION: q["description"],
                       p.FIELD_QUESTION_COUNT: len(q["questions"])}
                      for q in self.bank["quizzes"]]
            return [Delivery(connection_id, p.response(
                p.MessageType.LIST_QUIZZES_RESPONSE, request_id, session.session_id,
                quizzes=public))]

        if kind == p.MessageType.LOGOUT_REQUEST:
            update = self.rooms.logout(session.session_id)
            deliveries = []
            if update:
                deliveries.extend(self._room_update_to_deliveries(update, None, None, None))
            deliveries.append(Delivery(connection_id, p.response(
                p.MessageType.LOGOUT_RESPONSE, request_id, session.session_id), close_after=True))
            return deliveries

        return self.handle_authenticated(session, message, now)

    def handle_authenticated(self, session: Session, message: dict, now: float) -> list[Delivery]:
        kind = p.MessageType(message[p.FIELD_TYPE])
        payload = message[p.FIELD_PAYLOAD]
        request_id = message[p.FIELD_REQUEST_ID]

        try:
            required = {
                p.MessageType.CREATE_ROOM_REQUEST: ["quiz_id"],
                p.MessageType.JOIN_ROOM_REQUEST: ["room_id"],
                p.MessageType.READY_REQUEST: ["ready"],
                p.MessageType.ANSWER_REQUEST: ["question_id", "choice"],
            }.get(kind, [])
            for field in required:
                if field not in payload:
                    raise p.RequestError(p.ErrorCode.INVALID_MESSAGE, f"Missing field: {field}")

            if kind == p.MessageType.CREATE_ROOM_REQUEST:
                update = self.rooms.create_room(session.session_id, payload["quiz_id"])
                return self._room_update_to_deliveries(
                    update, session.connection_key, request_id, p.MessageType.CREATE_ROOM_RESPONSE)

            if kind == p.MessageType.JOIN_ROOM_REQUEST:
                update = self.rooms.join_room(session.session_id, payload["room_id"])
                return self._room_update_to_deliveries(
                    update, session.connection_key, request_id, p.MessageType.JOIN_ROOM_RESPONSE)

            if kind == p.MessageType.READY_REQUEST:
                update = self.rooms.set_ready(session.session_id, payload["ready"])
                return self._room_update_to_deliveries(update, None, None, None)

            if kind == p.MessageType.START_QUIZ_REQUEST:
                update = self.rooms.start_quiz(session.session_id)
                deliveries = [Delivery(session.connection_key, p.response(
                    p.MessageType.START_QUIZ_RESPONSE, request_id, session.session_id))]
                deliveries.extend(self._room_update_to_deliveries(update, None, None, None))
                if update.game_start:
                    quiz = next(q for q in self.bank["quizzes"] if q["quiz_id"] == update.game_start.quiz_id)
                    game = QuizGame(update.room_id, quiz, update.game_start.participants)
                    game.start()
                    self.games[update.room_id] = game
                    deliveries.extend(self._game_events_to_deliveries(game))
                return deliveries

            if kind == p.MessageType.ANSWER_REQUEST:
                game = self.games.get(session.room_id)
                if game is None:
                    raise p.RequestError(p.ErrorCode.INVALID_REQUEST, "No active quiz.")
                result = game.submit_answer(session.user_id, payload["question_id"], payload["choice"], now)
                if not result.get("accepted"):
                    # A late answer closes the question inside submit_answer();
                    # deliver those events immediately so the next question
                    # reaches players with its full time limit remaining.
                    deliveries = [Delivery(session.connection_key, p.error(
                        request_id, session.session_id,
                        p.ErrorCode(result["code"]), result["message"]))]
                    deliveries.extend(self._game_events_to_deliveries(game))
                    return deliveries
                deliveries = [Delivery(session.connection_key, p.response(
                    p.MessageType.ANSWER_RESPONSE, request_id, session.session_id,
                    question_id=payload["question_id"]))]
                deliveries.extend(self._game_events_to_deliveries(game))
                return deliveries

            if kind == p.MessageType.LEADERBOARD_REQUEST:
                return [Delivery(session.connection_key, p.response(
                    p.MessageType.LEADERBOARD_RESPONSE, request_id, session.session_id,
                    leaderboard=self._leaderboard_rows(session.room_id)))]

            if kind == p.MessageType.PLAYER_LIST_REQUEST:
                players = self.rooms.get_players(session.session_id)
                return [Delivery(session.connection_key, p.response(
                    p.MessageType.PLAYER_LIST_RESPONSE, request_id, session.session_id,
                    players=players))]

            if kind == p.MessageType.LIST_ROOMS_REQUEST:
                rooms = self.rooms.list_rooms(session.session_id)
                return [Delivery(session.connection_key, p.response(
                    p.MessageType.LIST_ROOMS_RESPONSE, request_id, session.session_id,
                    rooms=rooms))]

            if kind == p.MessageType.LEAVE_ROOM_REQUEST:
                update = self.rooms.leave_room(session.session_id)
                return self._room_update_to_deliveries(
                    update, session.connection_key, request_id, p.MessageType.LEAVE_ROOM_RESPONSE)

        except RequestError as exc:
            raise p.RequestError(exc.code, str(exc))

        raise p.RequestError(p.ErrorCode.INVALID_REQUEST, "Unsupported request type.")

    def _leaderboard_rows(self, room_id: str | None) -> list:
        """Live ranking during play; the saved snapshot after the quiz ends."""
        game = self.games.get(room_id)
        if game is not None:
            return game.leaderboard()
        rows = self._final_boards.get(room_id)
        if rows is None:
            raise p.RequestError(p.ErrorCode.INVALID_REQUEST, "No active quiz.")
        return rows

    def _room_update_to_deliveries(self, update: RoomUpdate, connection_id: int | None,
                                   request_id: str | None, response_type: p.MessageType | None) -> list[Delivery]:
        deliveries = []

        if response_type and request_id and connection_id is not None:
            resp_payload = {"room_id": update.room_id}
            if update.room:
                resp_payload.update(update.room)
            deliveries.append(Delivery(connection_id, p.response(
                response_type, request_id, self.session_id_for(connection_id), **resp_payload)))

        for evt in update.events:
            for sid in evt.recipients:
                try:
                    s = self.sessions.get(sid)
                except RequestError:
                    # The recipient may already be gone: logging out as the
                    # last room member removes the session before its
                    # ROOM_CLOSED_EVENT is delivered.
                    continue
                deliveries.append(Delivery(s.connection_key, evt.message))

        for dep in update.departures:
            game = self.games.get(dep.room_id)
            if game:
                game.remove_player(dep.user_id)
                if game.outbox:
                    deliveries.extend(self._game_events_to_deliveries(game))
                if dep.room_deleted:
                    self.games.pop(dep.room_id, None)
                    self._final_boards.pop(dep.room_id, None)

        return deliveries

    def _game_events_to_deliveries(self, game: QuizGame) -> list[Delivery]:
        deliveries = []
        for evt in game.take_events():
            kind = p.MessageType(evt["kind"])
            payload = evt["payload"]
            if "recipient_user_id" in evt:
                s = next((x for x in self.sessions.all_sessions() if x.user_id == evt["recipient_user_id"]), None)
                if s:
                    deliveries.append(Delivery(s.connection_key, p.event(kind, self.new_event_id(), **payload)))
            else:
                for s in self.sessions.all_sessions():
                    if s.room_id == game.room_id:
                        deliveries.append(Delivery(s.connection_key, p.event(kind, self.new_event_id(), **payload)))
        return deliveries

    def on_disconnect(self, connection_id: int, now: float) -> list[Delivery]:
        update = self.rooms.disconnect(connection_id)
        if update:
            return self._room_update_to_deliveries(update, None, None, None)
        return []

    def next_deadline(self) -> float | None:
        deadlines = []
        for game in self.games.values():
            deadline = game.next_deadline()
            if deadline is not None:
                deadlines.append(deadline)
        return min(deadlines) if deadlines else None

    def on_tick(self, now: float) -> list[Delivery]:
        deliveries = []
        for room_id, game in list(self.games.items()):
            if game.tick(now):
                deliveries.extend(self._game_events_to_deliveries(game))
            if game.finished:
                self._final_boards[room_id] = game.leaderboard()
                update = self.rooms.finish_quiz(room_id)
                deliveries.extend(self._room_update_to_deliveries(update, None, None, None))
                self.games.pop(room_id, None)
        return deliveries

    def shutdown(self) -> None:
        self.games.clear()
        self._final_boards.clear()
        self.rooms.shutdown()
        self.sessions.clear()


def create_application(bank: dict) -> CoreApplication:
    return CoreApplication(bank)
