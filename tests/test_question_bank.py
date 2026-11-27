import json
from pathlib import Path
import tempfile
import unittest

from question_bank import load_question_bank, QuestionBankError, MAX_FILE_BYTES
from tests.helpers import bank_fixture


class BankTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "bank.json"

    def write(self, bank):
        self.path.write_text(json.dumps(bank, ensure_ascii=False), encoding="utf-8")

    def test_valid_bank_order_and_extra_fields(self):
        bank = bank_fixture()
        bank["future"] = {"anything": True}
        bank["quizzes"][0]["questions"][0]["future"] = 1
        self.write(bank)
        self.assertEqual(load_question_bank(self.path), bank)

    def test_rejects_non_json_constants_in_extra_fields(self):
        for value in (float("nan"), float("inf"), float("-inf")):
            with self.subTest(value=value):
                bank = bank_fixture()
                bank["future"] = value
                self.write(bank)
                with self.assertRaisesRegex(QuestionBankError, "invalid JSON constant"):
                    load_question_bank(self.path)

    def test_invalid_files(self):
        for data in (b"", b"\xff", b"{", b"[]", b"null", b" " * (MAX_FILE_BYTES + 1)):
            self.path.write_bytes(data)
            with self.subTest(data=data[:8]), self.assertRaises(QuestionBankError):
                load_question_bank(self.path)
        self.path.unlink()
        with self.assertRaises(QuestionBankError):
            load_question_bank(self.path)

    def test_invalid_schema_fields(self):
        cases = [
            ("root", "schema_version", True), ("root", "quizzes", []),
            ("quiz", "quiz_id", "invalid space"), ("quiz", "title", ""),
            ("quiz", "description", "x" * 301), ("quiz", "questions", []),
            ("question", "question_id", "?"), ("question", "text", "\n"),
            ("question", "options", dict(A="a", B="b", C="c", D="d", E="e")),
            ("question", "answer", "E"), ("question", "time_limit", True),
            ("question", "time_limit", 4), ("question", "time_limit", 61),
            ("question", "points", 0), ("question", "points", 1001),
        ]
        for target, key, value in cases:
            bank = bank_fixture()
            obj = {"root": bank, "quiz": bank["quizzes"][0],
                   "question": bank["quizzes"][0]["questions"][0]}[target]
            obj[key] = value
            self.write(bank)
            with self.subTest(target=target, key=key, value=value), self.assertRaises(QuestionBankError):
                load_question_bank(self.path)

    def test_missing_required_fields(self):
        for target, keys in (("root", ("schema_version", "quizzes")),
                             ("quiz", ("quiz_id", "title", "description", "questions")),
                             ("question", ("question_id", "text", "options", "answer", "time_limit", "points"))):
            for key in keys:
                bank = bank_fixture()
                obj = {"root": bank, "quiz": bank["quizzes"][0],
                       "question": bank["quizzes"][0]["questions"][0]}[target]
                del obj[key]
                self.write(bank)
                with self.subTest(target=target, key=key), self.assertRaises(QuestionBankError):
                    load_question_bank(self.path)

    def test_global_duplicate_ids(self):
        for duplicate_quiz in (True, False):
            bank = bank_fixture()
            if duplicate_quiz:
                bank["quizzes"][1]["quiz_id"] = bank["quizzes"][0]["quiz_id"]
            else:
                bank["quizzes"][1]["questions"][0]["question_id"] = "q-0-0"
            self.write(bank)
            with self.assertRaises(QuestionBankError):
                load_question_bank(self.path)
