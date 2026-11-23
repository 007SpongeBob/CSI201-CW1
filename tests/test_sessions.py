"""Session unit tests. Run with python -m unittest discover -s tests -v."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError
from threading import Barrier
import unittest

from protocol import ErrorCode, FIELD_DISPLAY_NAME, FIELD_USER_ID
from sessions import RequestError, SessionManager


class SessionTests(unittest.TestCase):
    def setUp(self):
        self.sessions = SessionManager()

    def assert_error(self, code, operation, *args):
        with self.assertRaises(RequestError) as caught:
            operation(*args)
        self.assertEqual(caught.exception.code, code)

    def test_login_indexes_connection_and_identity(self):
        session = self.sessions.login("connection-1", "u1", "Alice")
        self.assertEqual(self.sessions.get(session.session_id), session)
        self.assertEqual(self.sessions.for_connection("connection-1"), session)
        self.assertIsNone(session.room_id)
        self.assertEqual(len(self.sessions), 1)
        self.assertEqual(
            session.public_identity(), {FIELD_USER_ID: "u1", FIELD_DISPLAY_NAME: "Alice"}
        )

    def test_identity_normalization_and_unicode(self):
        session = self.sessions.login("c1", "  学号01  ", "  张同学  ")
        self.assertEqual(session.user_id, "学号01")
        self.assertEqual(session.display_name, "张同学")
        self.assert_error(
            ErrorCode.DUPLICATE_USER, self.sessions.login, "c2", "学号01", "另一位"
        )

    def test_ids_and_names_are_case_sensitive(self):
        self.sessions.login("c1", "alice", "Alice")
        self.sessions.login("c2", "ALICE", "ALICE")
        self.assertEqual(len(self.sessions), 2)

    def test_duplicate_active_user_id_is_rejected(self):
        original = self.sessions.login("c1", "u1", "Alice")
        self.assert_error(ErrorCode.DUPLICATE_USER, self.sessions.login, "c2", "u1", "Bob")
        self.assertEqual(self.sessions.get(original.session_id), original)
        self.assertIsNone(self.sessions.for_connection("c2"))

    def test_duplicate_active_name_is_rejected(self):
        self.sessions.login("c1", "u1", "Alice")
        self.assert_error(ErrorCode.DUPLICATE_USER, self.sessions.login, "c2", "u2", "Alice")
        self.assertEqual(len(self.sessions), 1)

    def test_a_connection_cannot_login_twice(self):
        self.sessions.login("c1", "u1", "Alice")
        self.assert_error(ErrorCode.INVALID_REQUEST, self.sessions.login, "c1", "u2", "Bob")

    def test_invalid_identity_fields_leave_no_state(self):
        invalid_ids = [None, True, 7, [], {}, "", "   ", "a\nb", "a\x00b", "x" * 65]
        for value in invalid_ids:
            with self.subTest(user_id=value):
                self.assert_error(
                    ErrorCode.INVALID_MESSAGE, self.sessions.login, "c1", value, "Alice"
                )
        invalid_names = [None, False, 4, [], "", "   ", "A\tB", "x" * 101]
        for value in invalid_names:
            with self.subTest(display_name=value):
                self.assert_error(
                    ErrorCode.INVALID_MESSAGE, self.sessions.login, "c1", "u1", value
                )
        self.assertEqual(len(self.sessions), 0)

    def test_identity_length_boundaries(self):
        session = self.sessions.login("c1", "u" * 64, "N" * 100)
        self.assertEqual(len(session.user_id), 64)
        self.assertEqual(len(session.display_name), 100)

    def test_connection_key_must_be_usable(self):
        with self.assertRaises(ValueError):
            self.sessions.login(None, "u1", "Alice")
        with self.assertRaises(TypeError):
            self.sessions.login([], "u1", "Alice")
        self.assertEqual(len(self.sessions), 0)

    def test_authentication_binds_session_to_connection(self):
        session = self.sessions.login("c1", "u1", "Alice")
        self.assertEqual(self.sessions.authenticate("c1", session.session_id), session)
        self.assert_error(
            ErrorCode.INVALID_SESSION, self.sessions.authenticate, "c2", session.session_id
        )

    def test_bad_session_ids_are_deterministic(self):
        for session_id in [None, [], {}, True, 12, "", "missing"]:
            with self.subTest(session_id=session_id):
                self.assert_error(ErrorCode.INVALID_SESSION, self.sessions.get, session_id)

    def test_session_snapshots_are_immutable(self):
        session = self.sessions.login("c1", "u1", "Alice")
        with self.assertRaises(FrozenInstanceError):
            session.room_id = "forged"
        public = session.public_identity()
        public[FIELD_USER_ID] = "changed"
        self.assertEqual(self.sessions.get(session.session_id).user_id, "u1")

    def test_removal_releases_every_identity_index(self):
        original = self.sessions.login("c1", "u1", "Alice")
        self.assertEqual(self.sessions.remove(original.session_id), original)
        self.assertIsNone(self.sessions.remove(original.session_id))
        self.assertIsNone(self.sessions.for_connection("c1"))
        replacement = self.sessions.login("c1", "u1", "Alice")
        self.assertNotEqual(original.session_id, replacement.session_id)
        self.assert_error(ErrorCode.INVALID_SESSION, self.sessions.get, original.session_id)

    def test_clear_releases_indexes(self):
        self.sessions.login("c1", "u1", "Alice")
        self.sessions.login("c2", "u2", "Bob")
        self.sessions.clear()
        self.assertEqual(self.sessions.all_sessions(), ())
        self.assertIsNone(self.sessions.for_connection("c1"))
        self.sessions.login("c1", "u1", "Alice")

    def test_duplicate_logins_are_atomic(self):
        barrier = Barrier(10)

        def login(index):
            barrier.wait(timeout=5)
            try:
                return self.sessions.login(f"c{index}", "shared", f"Player {index}")
            except RequestError as exc:
                return exc.code

        with ThreadPoolExecutor(max_workers=10) as executor:
            outcomes = list(executor.map(login, range(10)))
        self.assertEqual(outcomes.count(ErrorCode.DUPLICATE_USER), 9)
        self.assertEqual(len(self.sessions), 1)


if __name__ == "__main__":
    unittest.main()
