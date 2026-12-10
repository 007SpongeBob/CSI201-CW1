# question_bank.py
"""
The server must call load_question_bank() before opening its listening socket.
Clients must never load this file directly.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

MAX_FILE_BYTES = 1_048_576  # 1 MB
ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
OPTION_KEYS = {"A", "B", "C", "D"}


class QuestionBankError(ValueError):
    """Raised when the question-bank file is missing, unreadable, or invalid."""


def _fail(where: str, message: str) -> None:
    raise QuestionBankError(f"{where}: {message}")


def _reject_json_constant(token: str) -> None:
    _fail("question bank", f"invalid JSON constant {token}")


def _require_object(value: Any, where: str) -> dict:
    if not isinstance(value, dict):
        _fail(where, "must be a JSON object")
    return value


def _require_array(value: Any, where: str) -> list:
    if not isinstance(value, list):
        _fail(where, "must be a JSON array")
    return value


def _require_string(
        value: Any,
        where: str,
        minimum: int,
        maximum: int
) -> str:
    if not isinstance(value, str):
        _fail(where, "must be a string")
    # Clarification (Professor Cheng): strip surrounding spaces before the
    # length checks; a value made only of whitespace is invalid. An empty
    # value is allowed only for fields whose minimum length is 0.
    stripped = value.strip()
    if not stripped and (minimum >= 1 or value != ""):
        _fail(where, "must contain at least one visible character")
    if len(stripped) < minimum or len(stripped) > maximum:
        _fail(where, f"length must be between {minimum} and {maximum} characters")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in stripped):
        _fail(where, "must contain visible characters only (no control characters)")
    return value


def _require_integer(value: Any, where: str, minimum: int, maximum: int) -> int:
    # type(value) is int (not isinstance) to reject bool, a subclass of int.
    if type(value) is not int:
        _fail(where, "must be an integer")
    if not minimum <= value <= maximum:
        _fail(where, f"must be between {minimum} and {maximum}")
    return value


def _require_id(value: Any, where: str) -> str:
    if not isinstance(value, str) or not ID_PATTERN.fullmatch(value):
        _fail(where, "must be 1-32 characters using only letters, digits, '_' or '-'")
    return value


def validate_question_bank(data: Any) -> dict:
    """
    Validate the complete decoded question-bank object.

    Returns the original dictionary if valid. Additional object members are
    intentionally permitted, as required by the specification.
    """
    root = _require_object(data, "root")

    if "schema_version" not in root:
        _fail("schema_version", "required field is missing")
    _require_integer(root["schema_version"], "schema_version", 1, 1)

    if "quizzes" not in root:
        _fail("quizzes", "required field is missing")
    quizzes = _require_array(root["quizzes"], "quizzes")
    if not 1 <= len(quizzes) <= 20:
        _fail("quizzes", "must contain between 1 and 20 quiz objects")

    quiz_ids: set[str] = set()
    question_ids: set[str] = set()

    for quiz_index, quiz_value in enumerate(quizzes):
        quiz_where = f"quizzes[{quiz_index}]"
        quiz = _require_object(quiz_value, quiz_where)

        for field in ("quiz_id", "title", "description", "questions"):
            if field not in quiz:
                _fail(f"{quiz_where}.{field}", "required field is missing")

        quiz_id = _require_id(quiz["quiz_id"], f"{quiz_where}.quiz_id")
        if quiz_id in quiz_ids:
            _fail(f"{quiz_where}.quiz_id", f"duplicate quiz_id {quiz_id!r}")
        quiz_ids.add(quiz_id)

        _require_string(quiz["title"], f"{quiz_where}.title", 1, 100)
        _require_string(
            quiz["description"], f"{quiz_where}.description", 0, 300
        )

        questions = _require_array(quiz["questions"], f"{quiz_where}.questions")
        if not 5 <= len(questions) <= 50:
            _fail(
                f"{quiz_where}.questions",
                "must contain between 5 and 50 question objects",
            )

        for question_index, question_value in enumerate(questions):
            question_where = f"{quiz_where}.questions[{question_index}]"
            question = _require_object(question_value, question_where)

            required = (
                "question_id",
                "text",
                "options",
                "answer",
                "time_limit",
                "points",
            )
            for field in required:
                if field not in question:
                    _fail(f"{question_where}.{field}", "required field is missing")

            question_id = _require_id(
                question["question_id"], f"{question_where}.question_id"
            )
            if question_id in question_ids:
                _fail(
                    f"{question_where}.question_id",
                    f"duplicate question_id {question_id!r} in file",
                )
            question_ids.add(question_id)

            _require_string(
                question["text"], f"{question_where}.text", 1, 500
            )

            options = _require_object(question["options"], f"{question_where}.options")
            if set(options.keys()) != OPTION_KEYS:
                _fail(
                    f"{question_where}.options",
                    "must contain exactly the keys A, B, C and D",
                )
            for key in ("A", "B", "C", "D"):
                _require_string(
                    options[key],
                    f"{question_where}.options.{key}",
                    1,
                    200
                )

            answer = question["answer"]
            if not isinstance(answer, str) or answer not in OPTION_KEYS:
                _fail(
                    f"{question_where}.answer",
                    "must be exactly 'A', 'B', 'C' or 'D'",
                )

            _require_integer(question["time_limit"], f"{question_where}.time_limit", 5, 60)
            _require_integer(question["points"], f"{question_where}.points", 1, 1000)

    return root


def load_question_bank(path: str | Path) -> dict:
    """
    Read and fully validate a UTF-8 JSON question bank.

    Raises QuestionBankError with a useful diagnostic on every expected
    input failure. The caller must not start listening if this raises.
    """
    file_path = Path(path)

    try:
        size = file_path.stat().st_size
    except OSError as exc:
        raise QuestionBankError(
            f"cannot access question bank {str(file_path)!r}: {exc}"
        ) from exc

    if size == 0:
        _fail("question bank", "file is empty")
    if size > MAX_FILE_BYTES:
        _fail("question bank", f"file exceeds the 1 MB limit ({size} bytes)")

    try:
        raw = file_path.read_bytes()
    except OSError as exc:
        raise QuestionBankError(
            f"cannot read question bank {str(file_path)!r}: {exc}"
        ) from exc

    try:
        # utf-8-sig strips an optional leading byte-order mark that common
        # Windows editors add; invalid UTF-8 sequences are still rejected.
        decoded = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise QuestionBankError(
            f"question bank is not valid UTF-8: {exc}"
        ) from exc

    try:
       data = json.loads(decoded, parse_constant=_reject_json_constant)
    except json.JSONDecodeError as exc:
        raise QuestionBankError(
            f"invalid JSON at line {exc.lineno}, column {exc.colno}: {exc.msg}"
        ) from exc

    return validate_question_bank(data)
