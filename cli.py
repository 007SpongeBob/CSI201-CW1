"""Local CLI parsing; no sockets, game rules or question-bank access."""
from __future__ import annotations

import shlex
from dataclasses import dataclass

from protocol import MessageType as M

HELP = """Commands:
  /help                      Show this help (local)
  /quizzes                   List quiz catalogue
  /rooms                     List joinable rooms
  /create <quiz_id>           Create and enter a room
  /join <room_id>             Join a room
  /players                   List room members and readiness
  /ready [on|off]             Set ready; default on
  /unready                   Set ready off
  /start                     Ask server to start (host permissions apply)
  /answer <A|B|C|D>           Answer the currently displayed question
  A|B|C|D                    Shorthand for /answer with that letter
  /score                     Display server's ordered leaderboard
  /leave                     Leave the current room
  /quit                      Log out and close; EOF and Ctrl+C also exit
The server decides readiness rules, deadlines, accepted answers and scores.
"""


class CommandError(ValueError):
    """A user-correctable command error."""


@dataclass(frozen=True)
class Command:
    kind: M | None
    payload: dict


def parse_command(line: str, question_id: str | None = None) -> Command | None:
    """Parse a local CLI line into a protocol request, or return None for empty input."""
    if len(line) > 4096:
        raise CommandError("Command exceeds 4096 characters.")
    try:
        parts = shlex.split(line)
    except ValueError as exc:
        raise CommandError(str(exc)) from exc
    if not parts:
        return None
    name, *args = parts
    no_args = {
        '/help': None, '/quizzes': M.LIST_QUIZZES_REQUEST,
        '/rooms': M.LIST_ROOMS_REQUEST, '/players': M.PLAYER_LIST_REQUEST,
        '/start': M.START_QUIZ_REQUEST, '/score': M.LEADERBOARD_REQUEST,
        '/leave': M.LEAVE_ROOM_REQUEST, '/quit': M.LOGOUT_REQUEST,
    }
    if name in no_args:
        if args:
            raise CommandError(f"Usage: {name}")
        return Command(no_args[name], {})
    if name in ('/create', '/join'):
        field = 'quiz_id' if name == '/create' else 'room_id'
        if len(args) != 1 or not args[0].strip():
            raise CommandError(f"Usage: {name} <{field}>")
        return Command(M.CREATE_ROOM_REQUEST if name == '/create'
                       else M.JOIN_ROOM_REQUEST, {field: args[0]})
    if name == '/ready':
        if len(args) > 1 or (args and args[0].lower() not in ('on', 'off')):
            raise CommandError("Usage: /ready [on|off]")
        return Command(M.READY_REQUEST, {'ready': not args or args[0].lower() == 'on'})
    if name == '/unready':
        if args:
            raise CommandError("Usage: /unready")
        return Command(M.READY_REQUEST, {'ready': False})
    # Answering: either "/answer <A|B|C|D>" or a bare letter A-D (any case).
    if name == '/answer' or (not args and name.upper() in ('A', 'B', 'C', 'D')):
        if name == '/answer' and (len(args) != 1 or args[0].upper() not in ('A', 'B', 'C', 'D')):
            raise CommandError("Usage: /answer <A|B|C|D>")
        if question_id is None:
            raise CommandError("No open question has been received.")
        choice = args[0].upper() if name == '/answer' else name.upper()
        return Command(M.ANSWER_REQUEST, {'question_id': question_id,
                                         'choice': choice})
    raise CommandError(f"Unknown command: {name}. Use /help.")