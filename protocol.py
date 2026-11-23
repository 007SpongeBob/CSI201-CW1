# protocol.py
"""
Application-layer protocol catalogue for the Networked Quiz Tournament.

Design basis
------------
- The informative Appendix A ("Application Layer Protocol Reference").
- The coursework specification, which requires the protocol to:
  * distinguish normal responses, asynchronous events and errors;
  * support request/response matching;
  * never disclose correct answers before a question closes;
  * allow server-initiated updates.

Envelope
--------
Requests and responses:
    {
        "version": 1,
        "type": "<MESSAGE_TYPE>",
        "request_id": "<id>",
        "session_id": "<sid>" | null,
        "payload": { ... }
    }

Events:
    {
        "version": 1,
        "type": "<MESSAGE_TYPE>",
        "event_id": "evt-000001",
        "payload": { ... }
    }

Events carry no request_id and no session_id: they are not responses,
and the receiving connection identifies the session.

Message types and error codes are StrEnum members internally. On the wire
they are plain strings (`msg_type.value`, `code.value`), so the JSON format
is unchanged. Field names (`FIELD_*`) remain plain strings because they are
JSON keys used directly by both client and server.

This module only defines constants, enums and message-construction helpers.
It performs no I/O and imports no networking modules.
"""

from __future__ import annotations

from enum import StrEnum

# ---------------------------------------------------------------------------
# Protocol version
# ---------------------------------------------------------------------------

PROTOCOL_VERSION = 1

# ---------------------------------------------------------------------------
# Common envelope field names (JSON keys; remain plain strings)
# ---------------------------------------------------------------------------

FIELD_VERSION = "version"
FIELD_TYPE = "type"
FIELD_REQUEST_ID = "request_id"
FIELD_EVENT_ID = "event_id"
FIELD_SESSION_ID = "session_id"
FIELD_PAYLOAD = "payload"

# ---------------------------------------------------------------------------
# Payload field names (JSON keys; remain plain strings)
# ---------------------------------------------------------------------------

# Identity and session
FIELD_USER_ID = "user_id"
FIELD_DISPLAY_NAME = "display_name"

# Quiz metadata
FIELD_QUIZ_ID = "quiz_id"
FIELD_TITLE = "title"
FIELD_QUESTION_COUNT = "question_count"
FIELD_TOTAL_QUESTIONS = "total_questions"

# Room
FIELD_ROOM_ID = "room_id"
FIELD_ROOM_STATE = "room_state"
FIELD_PLAYERS = "players"
FIELD_READY = "ready"
FIELD_REASON = "reason"

# Question
FIELD_QUESTION_ID = "question_id"
FIELD_QUESTION_NUMBER = "number"
FIELD_TEXT = "text"
FIELD_OPTIONS = "options"
FIELD_TIME_LIMIT = "time_limit"
FIELD_POINTS = "points"
FIELD_CHOICE = "choice"

# Result and leaderboard
FIELD_CORRECT_ANSWER = "correct_answer"
FIELD_YOUR_ANSWER = "your_answer"
FIELD_POINTS_AWARDED = "points_awarded"
FIELD_LEADERBOARD = "leaderboard"
FIELD_FINAL_LEADERBOARD = "final_leaderboard"
FIELD_SCORE = "score"
FIELD_WINNER = "winner"

# Error
FIELD_CODE = "code"
FIELD_MESSAGE = "message"

# ---------------------------------------------------------------------------
# Message types
# ---------------------------------------------------------------------------

class MessageType(StrEnum):
    # Client -> server requests
    LOGIN_REQUEST = "LOGIN_REQUEST"
    LIST_QUIZZES_REQUEST = "LIST_QUIZZES_REQUEST"
    LIST_ROOMS_REQUEST = "LIST_ROOMS_REQUEST"
    CREATE_ROOM_REQUEST = "CREATE_ROOM_REQUEST"
    JOIN_ROOM_REQUEST = "JOIN_ROOM_REQUEST"
    PLAYER_LIST_REQUEST = "PLAYER_LIST_REQUEST"
    READY_REQUEST = "READY_REQUEST"
    START_QUIZ_REQUEST = "START_QUIZ_REQUEST"
    ANSWER_REQUEST = "ANSWER_REQUEST"
    LEADERBOARD_REQUEST = "LEADERBOARD_REQUEST"
    LEAVE_ROOM_REQUEST = "LEAVE_ROOM_REQUEST"
    LOGOUT_REQUEST = "LOGOUT_REQUEST"

    # Server -> client direct responses
    LOGIN_RESPONSE = "LOGIN_RESPONSE"
    LIST_QUIZZES_RESPONSE = "LIST_QUIZZES_RESPONSE"
    LIST_ROOMS_RESPONSE = "LIST_ROOMS_RESPONSE"
    CREATE_ROOM_RESPONSE = "CREATE_ROOM_RESPONSE"
    JOIN_ROOM_RESPONSE = "JOIN_ROOM_RESPONSE"
    PLAYER_LIST_RESPONSE = "PLAYER_LIST_RESPONSE"
    START_QUIZ_RESPONSE = "START_QUIZ_RESPONSE"
    ANSWER_RESPONSE = "ANSWER_RESPONSE"
    LEADERBOARD_RESPONSE = "LEADERBOARD_RESPONSE"
    LEAVE_ROOM_RESPONSE = "LEAVE_ROOM_RESPONSE"
    LOGOUT_RESPONSE = "LOGOUT_RESPONSE"
    ERROR_RESPONSE = "ERROR_RESPONSE"

    # Server -> client asynchronous events
    PLAYER_STATUS_EVENT = "PLAYER_STATUS_EVENT"
    ROOM_CLOSED_EVENT = "ROOM_CLOSED_EVENT"
    QUIZ_STARTED_EVENT = "QUIZ_STARTED_EVENT"
    QUESTION_EVENT = "QUESTION_EVENT"
    QUESTION_RESULT_EVENT = "QUESTION_RESULT_EVENT"
    QUIZ_FINISHED_EVENT = "QUIZ_FINISHED_EVENT"

# ---------------------------------------------------------------------------
# Message categories (ERROR_RESPONSE is separate, not a successful response)
# ---------------------------------------------------------------------------

CLIENT_REQUESTS = frozenset({
    MessageType.LOGIN_REQUEST,
    MessageType.LIST_QUIZZES_REQUEST,
    MessageType.LIST_ROOMS_REQUEST,
    MessageType.CREATE_ROOM_REQUEST,
    MessageType.JOIN_ROOM_REQUEST,
    MessageType.PLAYER_LIST_REQUEST,
    MessageType.READY_REQUEST,
    MessageType.START_QUIZ_REQUEST,
    MessageType.ANSWER_REQUEST,
    MessageType.LEADERBOARD_REQUEST,
    MessageType.LEAVE_ROOM_REQUEST,
    MessageType.LOGOUT_REQUEST,
})

SERVER_RESPONSES = frozenset({
    MessageType.LOGIN_RESPONSE,
    MessageType.LIST_QUIZZES_RESPONSE,
    MessageType.LIST_ROOMS_RESPONSE,
    MessageType.CREATE_ROOM_RESPONSE,
    MessageType.JOIN_ROOM_RESPONSE,
    MessageType.PLAYER_LIST_RESPONSE,
    MessageType.START_QUIZ_RESPONSE,
    MessageType.ANSWER_RESPONSE,
    MessageType.LEADERBOARD_RESPONSE,
    MessageType.LEAVE_ROOM_RESPONSE,
    MessageType.LOGOUT_RESPONSE,
    # ERROR_RESPONSE is intentionally excluded: it is an error, not a success.
})

SERVER_EVENTS = frozenset({
    MessageType.PLAYER_STATUS_EVENT,
    MessageType.ROOM_CLOSED_EVENT,
    MessageType.QUIZ_STARTED_EVENT,
    MessageType.QUESTION_EVENT,
    MessageType.QUESTION_RESULT_EVENT,
    MessageType.QUIZ_FINISHED_EVENT,
})

# Pre-computed string values for classification against incoming JSON.
_CLIENT_REQUEST_VALUES = frozenset(m.value for m in CLIENT_REQUESTS)
_SERVER_RESPONSE_VALUES = frozenset(m.value for m in SERVER_RESPONSES)
_SERVER_EVENT_VALUES = frozenset(m.value for m in SERVER_EVENTS)

# ---------------------------------------------------------------------------
# Error codes
# ---------------------------------------------------------------------------

class ErrorCode(StrEnum):
    INVALID_MESSAGE = "INVALID_MESSAGE"
    INVALID_SESSION = "INVALID_SESSION"
    DUPLICATE_USER = "DUPLICATE_USER"
    QUIZ_NOT_FOUND = "QUIZ_NOT_FOUND"
    ROOM_NOT_FOUND = "ROOM_NOT_FOUND"
    ROOM_FULL = "ROOM_FULL"
    ALREADY_IN_ROOM = "ALREADY_IN_ROOM"
    NOT_ROOM_HOST = "NOT_ROOM_HOST"
    PLAYERS_NOT_READY = "PLAYERS_NOT_READY"
    QUESTION_CLOSED = "QUESTION_CLOSED"
    DUPLICATE_ANSWER = "DUPLICATE_ANSWER"
    INVALID_ANSWER = "INVALID_ANSWER"
    INVALID_REQUEST = "INVALID_REQUEST"

# ERROR_CODES is provided for documentation and for tests that iterate over
# every defined error code. error() validates with isinstance(code, ErrorCode).
ERROR_CODES = frozenset(ErrorCode)

# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _require_member(msg_type, allowed: frozenset, kind: str) -> None:
    """Require a MessageType member that belongs to *allowed*."""
    if not isinstance(msg_type, MessageType):
        raise ValueError(
            f"{kind} must be a MessageType member, got {type(msg_type).__name__}"
        )
    if msg_type not in allowed:
        raise ValueError(f"not a {kind}: {msg_type!r}")

# ---------------------------------------------------------------------------
# Message construction helpers
# ---------------------------------------------------------------------------

def request(
    msg_type: MessageType,
    request_id: str,
    session_id: str | None = None,
    **payload,
) -> dict:
    """
    Build a client -> server request.

    session_id is None before login; after LOGIN_RESPONSE the client
    must include the assigned session_id in every request.
    """
    _require_member(msg_type, CLIENT_REQUESTS, "client request type")
    return {
        FIELD_VERSION: PROTOCOL_VERSION,
        FIELD_TYPE: msg_type.value,
        FIELD_REQUEST_ID: request_id,
        FIELD_SESSION_ID: session_id,
        FIELD_PAYLOAD: payload,
    }


def response(
    msg_type: MessageType,
    request_id: str,
    session_id: str,
    **payload,
) -> dict:
    """
    Build a server -> client direct response to a client request.

    session_id is required because response() is used only after a session
    exists. Failures before login use error() with session_id=None.
    """
    _require_member(msg_type, SERVER_RESPONSES, "server response type")
    return {
        FIELD_VERSION: PROTOCOL_VERSION,
        FIELD_TYPE: msg_type.value,
        FIELD_REQUEST_ID: request_id,
        FIELD_SESSION_ID: session_id,
        FIELD_PAYLOAD: payload,
    }


def event(msg_type: MessageType, event_id: str, **payload) -> dict:
    """
    Build a server -> client asynchronous event.

    Events are not responses: they carry no request_id and no session_id.
    The receiving connection identifies the session. event_id is generated
    by server.py and passed in; protocol.py only places it
    in the envelope. Room-scoped events include room_id in the payload.
    """
    _require_member(msg_type, SERVER_EVENTS, "server event type")
    return {
        FIELD_VERSION: PROTOCOL_VERSION,
        FIELD_TYPE: msg_type.value,
        FIELD_EVENT_ID: event_id,
        FIELD_PAYLOAD: payload,
    }


def error(
    request_id: str | None,
    session_id: str | None,
    code: ErrorCode,
    message: str,
) -> dict:
    """
    Build an ERROR_RESPONSE.

    request_id may be None if the incoming message could not be parsed
    far enough to read a request_id. session_id is None before login.
    """
    if not isinstance(code, ErrorCode):
        raise ValueError(f"code must be an ErrorCode, got {type(code).__name__}")
    return {
        FIELD_VERSION: PROTOCOL_VERSION,
        FIELD_TYPE: MessageType.ERROR_RESPONSE.value,
        FIELD_REQUEST_ID: request_id,
        FIELD_SESSION_ID: session_id,
        FIELD_PAYLOAD: {
            FIELD_CODE: code.value,
            FIELD_MESSAGE: message,
        },
    }

# ---------------------------------------------------------------------------
# Classification helpers
# ---------------------------------------------------------------------------

def _type_value(msg: dict) -> str | None:
    """Return msg['type'] if it is a string, otherwise None."""
    if not isinstance(msg, dict):
        return None
    value = msg.get(FIELD_TYPE)
    return value if isinstance(value, str) else None


def is_client_request(msg: dict) -> bool:
    return _type_value(msg) in _CLIENT_REQUEST_VALUES


def is_server_response(msg: dict) -> bool:
    return _type_value(msg) in _SERVER_RESPONSE_VALUES


def is_server_event(msg: dict) -> bool:
    return _type_value(msg) in _SERVER_EVENT_VALUES


def is_error(msg: dict) -> bool:
    return _type_value(msg) == MessageType.ERROR_RESPONSE.value


def payload_of(msg: dict) -> dict:
    """Return the payload object, or an empty dict if missing/malformed."""
    payload = msg.get(FIELD_PAYLOAD)
    return payload if isinstance(payload, dict) else {}