"""Startup validation adapter. Member 5 may replace this with the same API.

No client imports this module. A failure rejects the entire bank.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

MAX_FILE_BYTES = 1_000_000  # Interpret the specification's 1 MB as decimal MB.
_IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,32}\Z")


class QuestionBankError(ValueError):
    pass


def _require(condition, location, message):
    if not condition:
        raise QuestionBankError(f"{location}: {message}")


def _text(obj, key, lo, hi, location):
    value = obj.get(key)
    _require(isinstance(value, str) and lo <= len(value) <= hi,
             f"{location}.{key}", f"expected string of length {lo}..{hi}")
    _require(value.isprintable() or value == "", f"{location}.{key}",
             "control characters are not allowed")
    _require(lo == 0 or bool(value.strip()), f"{location}.{key}", "must contain visible text")


def _integer(obj, key, lo, hi, location):
    value = obj.get(key)
    _require(type(value) is int and lo <= value <= hi,
             f"{location}.{key}", f"expected integer {lo}..{hi}")


def _identifier(obj, key, seen, location):
    value = obj.get(key)
    _require(isinstance(value, str) and _IDENTIFIER.fullmatch(value) is not None,
             f"{location}.{key}", "expected 1..32 ASCII letters, digits, _ or -")
    _require(value not in seen, f"{location}.{key}", "duplicate identifier")
    seen.add(value)


def _constant(value):
    raise ValueError("non-standard JSON constant")


def load_question_bank(path: str | Path) -> dict:
    try:
        with open(path, "rb") as stream:
            data = stream.read(MAX_FILE_BYTES + 1)
    except OSError as exc:
        raise QuestionBankError(f"cannot read question bank: {exc}") from exc
    _require(0 < len(data) <= MAX_FILE_BYTES, "file", "size must be 1..1,000,000 bytes")
    try:
        bank = json.loads(data.decode("utf-8"), parse_constant=_constant)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise QuestionBankError("file: expected valid UTF-8 JSON") from exc
    _require(isinstance(bank, dict), "file", "top level must be an object")
    _integer(bank, "schema_version", 1, 1, "file")
    quizzes = bank.get("quizzes")
    _require(isinstance(quizzes, list) and 1 <= len(quizzes) <= 20,
             "quizzes", "expected array of 1..20 quizzes")
    quiz_ids, question_ids = set(), set()
    for i, quiz in enumerate(quizzes):
        location = f"quizzes[{i}]"
        _require(isinstance(quiz, dict), location, "expected object")
        _identifier(quiz, "quiz_id", quiz_ids, location)
        _text(quiz, "title", 1, 100, location)
        _text(quiz, "description", 0, 300, location)
        questions = quiz.get("questions")
        _require(isinstance(questions, list) and 5 <= len(questions) <= 50,
                 location + ".questions", "expected array of 5..50 questions")
        for j, question in enumerate(questions):
            qloc = f"{location}.questions[{j}]"
            _require(isinstance(question, dict), qloc, "expected object")
            _identifier(question, "question_id", question_ids, qloc)
            _text(question, "text", 1, 500, qloc)
            options = question.get("options")
            _require(isinstance(options, dict) and set(options) == set("ABCD"),
                     qloc + ".options", "expected exactly A, B, C, D")
            for option in "ABCD":
                _text(options, option, 1, 200, qloc + ".options")
            _require(question.get("answer") in ("A", "B", "C", "D"),
                     qloc + ".answer", "expected A, B, C or D")
            _integer(question, "time_limit", 5, 60, qloc)
            _integer(question, "points", 1, 1000, qloc)
    return bank
