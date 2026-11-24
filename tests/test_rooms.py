"""Room lifecycle, integration-contract and concurrent-state tests."""

from concurrent.futures import ThreadPoolExecutor
from itertools import count
import json
from threading import Barrier
import unittest

import protocol
from protocol import ErrorCode, MessageType
from protocol import RequestError as RoomRequestError
from rooms import RoomManager, RoomState
from sessions import RequestError as SessionRequestError
from sessions import SessionManager


class RoomTests(unittest.TestCase):
    def setUp(self):
        self.sessions = SessionManager()
        self.event_numbers = count(1)
        self.rooms = RoomManager(
            self.sessions, ["quiz-a", "quiz-b"], self.next_event_id
        )
        self.host = self.login(1)
        self.guest = self.login(2)
        self.third = self.login(3)

    def next_event_id(self):
        return f"evt-{next(self.event_numbers):06d}"

    def login(self, index):
        return self.sessions.login(f"connection-{index}", f"user-{index}", f"Player {index}")

    def assert_error(self, code, operation, *args, error_type=RoomRequestError):
        with self.assertRaises(error_type) as caught:
            operation(*args)
        self.assertEqual(caught.exception.code, code)

    def pair_room(self):
        update = self.rooms.create_room(self.host.session_id, "quiz-a")
        self.rooms.join_room(self.guest.session_id, update.room_id)
        return update.room_id

    def ready_pair(self):
        room_id = self.pair_room()
        self.rooms.set_ready(self.host.session_id, True)
        self.rooms.set_ready(self.guest.session_id, True)
        return room_id

    def assert_membership_consistent(self):
        room_ids = {
            session.room_id for session in self.sessions.all_sessions()
            if session.room_id is not None
        }
        self.assertEqual(len(self.rooms), len(room_ids))
        for room_id in room_ids:
            view = self.rooms.get_room(room_id)
            participants = self.rooms.get_participants(room_id)
            self.assertEqual(view["player_count"], len(participants))
            self.assertEqual(
                [player["user_id"] for player in view["players"]],
                [session.user_id for session in participants],
            )
            self.assertTrue(all(session.room_id == room_id for session in participants))
            self.assertEqual(sum(player["is_host"] for player in view["players"]), 1)

    def test_create_assigns_host_and_unready_membership(self):
        created = self.rooms.create_room(self.host.session_id, "quiz-a")
        self.assertEqual(created.room["room_state"], "LOBBY")
        self.assertEqual(created.room["host_user_id"], self.host.user_id)
        self.assertFalse(created.room["players"][0]["ready"])
        self.assertEqual(self.sessions.get(self.host.session_id).room_id, created.room_id)
        self.assertEqual(created.events[0].recipients, (self.host.session_id,))
        self.assert_membership_consistent()

    def test_missing_quiz_does_not_create_room(self):
        for quiz_id in ["missing", None, [], {}, 1]:
            with self.subTest(quiz_id=quiz_id):
                self.assert_error(
                    ErrorCode.QUIZ_NOT_FOUND, self.rooms.create_room, self.host.session_id, quiz_id
                )
        self.assertEqual(len(self.rooms), 0)
        self.assertIsNone(self.sessions.get(self.host.session_id).room_id)

    def test_unknown_session_cannot_create_room(self):
        self.assert_error(
            ErrorCode.INVALID_SESSION, self.rooms.create_room, "missing", "quiz-a",
            error_type=SessionRequestError,
        )

    def test_member_cannot_create_or_join_another_room(self):
        first = self.rooms.create_room(self.host.session_id, "quiz-a")
        second = self.rooms.create_room(self.guest.session_id, "quiz-b")
        self.assert_error(
            ErrorCode.ALREADY_IN_ROOM, self.rooms.create_room, self.host.session_id, "quiz-b"
        )
        self.assert_error(
            ErrorCode.ALREADY_IN_ROOM, self.rooms.join_room, self.host.session_id, second.room_id
        )
        self.assert_error(
            ErrorCode.ALREADY_IN_ROOM, self.rooms.join_room, self.host.session_id, first.room_id
        )
        self.assert_membership_consistent()

    def test_join_and_player_list_follow_join_order(self):
        room_id = self.pair_room()
        joined = self.rooms.join_room(self.third.session_id, room_id)
        self.assertEqual(
            [player["user_id"] for player in self.rooms.get_players(self.guest.session_id)],
            [self.host.user_id, self.guest.user_id, self.third.user_id],
        )
        self.assertEqual(
            joined.events[0].recipients,
            (self.host.session_id, self.guest.session_id, self.third.session_id),
        )
        self.assert_membership_consistent()

    def test_join_missing_room_rejects_bad_types(self):
        for room_id in [None, [], {}, False, "", "missing"]:
            with self.subTest(room_id=room_id):
                self.assert_error(
                    ErrorCode.ROOM_NOT_FOUND, self.rooms.join_room, self.guest.session_id, room_id
                )
        self.assertIsNone(self.sessions.get(self.guest.session_id).room_id)

    def test_full_rooms_are_rejected_and_excluded_from_listing(self):
        self.rooms = RoomManager(
            self.sessions, ["quiz-a"], self.next_event_id, max_players=2
        )
        room_id = self.pair_room()
        self.assertEqual(self.rooms.list_rooms(self.third.session_id), [])
        self.assert_error(
            ErrorCode.ROOM_FULL, self.rooms.join_room, self.third.session_id, room_id
        )
        self.rooms.leave_room(self.guest.session_id)
        self.assertEqual(self.rooms.list_rooms(self.third.session_id)[0]["room_id"], room_id)

    def test_list_rooms_preserves_creation_order(self):
        first = self.rooms.create_room(self.host.session_id, "quiz-a")
        second = self.rooms.create_room(self.guest.session_id, "quiz-b")
        self.assertEqual(
            [room["room_id"] for room in self.rooms.list_rooms(self.third.session_id)],
            [first.room_id, second.room_id],
        )

    def test_ready_cancel_and_repeated_ready(self):
        self.pair_room()
        ready = self.rooms.set_ready(self.guest.session_id, True)
        repeated = self.rooms.set_ready(self.guest.session_id, True)
        self.assertEqual(ready.room, repeated.room)
        self.assertTrue(repeated.room["players"][1]["ready"])
        cancelled = self.rooms.set_ready(self.guest.session_id, False)
        self.assertFalse(cancelled.room["players"][1]["ready"])
        self.assertEqual(
            cancelled.events[0].message["type"], MessageType.PLAYER_STATUS_EVENT.value
        )

    def test_ready_requires_an_actual_boolean(self):
        room_id = self.pair_room()
        for ready in [None, 0, 1, "true", "false", [], {}]:
            with self.subTest(ready=ready):
                self.assert_error(
                    ErrorCode.INVALID_MESSAGE, self.rooms.set_ready, self.guest.session_id, ready
                )
        self.assertFalse(self.rooms.get_room(room_id)["players"][1]["ready"])

    def test_nonmember_operations_are_rejected(self):
        operations = [
            (self.rooms.get_players, (self.third.session_id,)),
            (self.rooms.set_ready, (self.third.session_id, True)),
            (self.rooms.start_quiz, (self.third.session_id,)),
            (self.rooms.leave_room, (self.third.session_id,)),
        ]
        for operation, args in operations:
            with self.subTest(operation=operation.__name__):
                self.assert_error(ErrorCode.INVALID_REQUEST, operation, *args)

    def test_only_host_can_start(self):
        self.ready_pair()
        self.assert_error(ErrorCode.NOT_ROOM_HOST, self.rooms.start_quiz, self.guest.session_id)

    def test_start_requires_minimum_players(self):
        self.rooms.create_room(self.host.session_id, "quiz-a")
        self.rooms.set_ready(self.host.session_id, True)
        self.assert_error(ErrorCode.PLAYERS_NOT_READY, self.rooms.start_quiz, self.host.session_id)

    def test_start_requires_everyone_including_host_ready(self):
        room_id = self.pair_room()
        self.rooms.set_ready(self.guest.session_id, True)
        self.assert_error(ErrorCode.PLAYERS_NOT_READY, self.rooms.start_quiz, self.host.session_id)
        self.rooms.set_ready(self.host.session_id, True)
        self.rooms.set_ready(self.guest.session_id, False)
        self.assert_error(ErrorCode.PLAYERS_NOT_READY, self.rooms.start_quiz, self.host.session_id)
        self.assertEqual(self.rooms.get_room(room_id)["room_state"], "LOBBY")

    def test_successful_start_hands_participants_to_game_module(self):
        room_id = self.ready_pair()
        started = self.rooms.start_quiz(self.host.session_id)
        self.assertEqual(started.room["room_state"], "RUNNING")
        self.assertEqual(started.game_start.room_id, room_id)
        self.assertEqual(started.game_start.quiz_id, "quiz-a")
        self.assertEqual(
            [session.user_id for session in started.game_start.participants],
            [self.host.user_id, self.guest.user_id],
        )
        self.assertEqual(self.rooms.list_rooms(self.third.session_id), [])
        self.assert_error(ErrorCode.INVALID_REQUEST, self.rooms.start_quiz, self.host.session_id)
        self.assert_error(
            ErrorCode.INVALID_REQUEST, self.rooms.join_room, self.third.session_id, room_id
        )
        self.assert_error(
            ErrorCode.INVALID_REQUEST, self.rooms.set_ready, self.guest.session_id, False
        )

    def test_join_preserves_existing_readiness_and_new_player_is_unready(self):
        room_id = self.ready_pair()
        self.rooms.join_room(self.third.session_id, room_id)
        self.assertEqual(
            [player["ready"] for player in self.rooms.get_room(room_id)["players"]],
            [True, True, False],
        )
        self.assert_error(ErrorCode.PLAYERS_NOT_READY, self.rooms.start_quiz, self.host.session_id)

    def test_host_departure_transfers_to_earliest_remaining_player(self):
        room_id = self.pair_room()
        self.rooms.join_room(self.third.session_id, room_id)
        update = self.rooms.leave_room(self.host.session_id)
        self.assertEqual(update.room["host_user_id"], self.guest.user_id)
        self.assertTrue(update.departures[0].was_host)
        self.assertFalse(update.departures[0].room_deleted)
        self.assertEqual(update.departures[0].previous_state, RoomState.LOBBY)
        self.assertEqual(update.events[0].recipients, (self.guest.session_id, self.third.session_id))
        self.assertIsNone(self.sessions.get(self.host.session_id).room_id)
        self.assert_membership_consistent()

    def test_guest_departure_preserves_host_and_readiness(self):
        room_id = self.ready_pair()
        update = self.rooms.leave_room(self.guest.session_id)
        self.assertEqual(update.room["host_user_id"], self.host.user_id)
        self.assertTrue(update.room["players"][0]["ready"])
        self.assertFalse(update.departures[0].was_host)
        self.assertEqual(self.rooms.get_room(room_id)["player_count"], 1)

    def test_last_departure_deletes_room_and_releases_membership(self):
        created = self.rooms.create_room(self.host.session_id, "quiz-a")
        left = self.rooms.leave_room(self.host.session_id)
        self.assertIsNone(left.room)
        self.assertTrue(left.departures[0].room_deleted)
        self.assertEqual(left.events[0].message["type"], "ROOM_CLOSED_EVENT")
        self.assert_error(ErrorCode.ROOM_NOT_FOUND, self.rooms.get_room, created.room_id)
        self.assertEqual(len(self.rooms), 0)
        self.rooms.create_room(self.host.session_id, "quiz-b")

    def test_running_host_disconnect_preserves_running_room(self):
        room_id = self.ready_pair()
        self.rooms.start_quiz(self.host.session_id)
        update = self.rooms.disconnect(self.host.connection_key)
        self.assertEqual(update.room["room_state"], "RUNNING")
        self.assertEqual(update.room["host_user_id"], self.guest.user_id)
        self.assertEqual(update.departures[0].previous_state, RoomState.RUNNING)
        self.assertEqual(update.departures[0].reason, "disconnect")
        self.assertEqual(len(self.rooms.get_participants(room_id)), 1)
        self.assertIsNone(self.sessions.for_connection(self.host.connection_key))
        self.assertIsNone(self.rooms.disconnect(self.host.connection_key))
        self.assert_membership_consistent()

    def test_last_running_disconnect_notifies_game_cleanup(self):
        room_id = self.ready_pair()
        self.rooms.start_quiz(self.host.session_id)
        self.rooms.disconnect(self.host.connection_key)
        update = self.rooms.disconnect(self.guest.connection_key)
        self.assertTrue(update.departures[0].room_deleted)
        self.assertEqual(update.departures[0].previous_state, RoomState.RUNNING)
        self.assert_error(ErrorCode.ROOM_NOT_FOUND, self.rooms.get_participants, room_id)

    def test_logout_releases_identity_and_old_session_cannot_act(self):
        room_id = self.pair_room()
        update = self.rooms.logout(self.host.session_id)
        self.assertEqual(update.departures[0].reason, "logout")
        replacement = self.sessions.login("new-connection", self.host.user_id, self.host.display_name)
        self.assertNotEqual(replacement.session_id, self.host.session_id)
        self.assert_error(
            ErrorCode.INVALID_SESSION, self.rooms.join_room, self.host.session_id, room_id,
            error_type=SessionRequestError,
        )
        self.assertIsNone(self.rooms.disconnect(self.host.connection_key))
        self.assertEqual(self.sessions.get(replacement.session_id), replacement)

    def test_disconnect_without_room_releases_session(self):
        self.assertIsNone(self.rooms.disconnect(self.third.connection_key))
        self.assertIsNone(self.sessions.for_connection(self.third.connection_key))
        self.assertIsNone(self.rooms.disconnect("never-connected"))

    def test_direct_session_removal_and_clear_cannot_strand_members(self):
        self.pair_room()
        self.assert_error(
            ErrorCode.INVALID_REQUEST, self.sessions.remove, self.host.session_id,
            error_type=SessionRequestError,
        )
        self.assert_error(
            ErrorCode.INVALID_REQUEST, self.sessions.clear, error_type=SessionRequestError
        )
        self.assert_membership_consistent()

    def test_finish_is_idempotent_and_members_can_leave_finished_room(self):
        room_id = self.ready_pair()
        self.rooms.start_quiz(self.host.session_id)
        finished = self.rooms.finish_quiz(room_id)
        self.assertEqual(finished.room["room_state"], "FINISHED")
        self.assertEqual(self.rooms.finish_quiz(room_id).events, ())
        self.assertEqual(self.rooms.list_rooms(self.third.session_id), [])
        self.assert_error(ErrorCode.INVALID_REQUEST, self.rooms.start_quiz, self.host.session_id)
        self.rooms.leave_room(self.host.session_id)
        self.rooms.leave_room(self.guest.session_id)
        self.assertEqual(len(self.rooms), 0)

    def test_lobby_cannot_be_finished(self):
        room_id = self.pair_room()
        self.assert_error(ErrorCode.INVALID_REQUEST, self.rooms.finish_quiz, room_id)

    def test_close_room_cleans_failed_game_start_and_keeps_sessions(self):
        room_id = self.ready_pair()
        self.rooms.start_quiz(self.host.session_id)
        closed = self.rooms.close_room(room_id, "Game initialization failed.")
        self.assertEqual(closed.events[0].recipients, (self.host.session_id, self.guest.session_id))
        self.assertEqual(len(closed.departures), 2)
        self.assertTrue(all(departure.room_deleted for departure in closed.departures))
        self.assertEqual(len(self.sessions), 3)
        self.assertIsNone(self.sessions.get(self.host.session_id).room_id)
        self.assertIsNone(self.sessions.get(self.guest.session_id).room_id)
        self.rooms.create_room(self.host.session_id, "quiz-b")
        self.assert_membership_consistent()

    def test_close_room_requires_reason(self):
        room_id = self.pair_room()
        for reason in [None, "", "   "]:
            with self.subTest(reason=reason):
                with self.assertRaises(ValueError):
                    self.rooms.close_room(room_id, reason)
        self.assert_membership_consistent()

    def test_shutdown_cleans_rooms_sessions_and_indexes(self):
        self.pair_room()
        self.rooms.create_room(self.third.session_id, "quiz-b")
        updates = self.rooms.shutdown()
        self.assertEqual(len(updates), 2)
        self.assertTrue(all(update.room is None for update in updates))
        self.assertEqual(len(self.rooms), 0)
        self.assertEqual(len(self.sessions), 0)
        self.assertEqual(self.rooms.shutdown(), ())
        self.sessions.login(self.host.connection_key, self.host.user_id, self.host.display_name)

    def test_views_and_returned_events_cannot_mutate_live_state(self):
        room_id = self.pair_room()
        view = self.rooms.get_room(room_id)
        view["players"][0]["user_id"] = "forged"
        view["players"].clear()
        listing = self.rooms.list_rooms(self.third.session_id)
        listing[0]["players"].clear()
        ready = self.rooms.set_ready(self.host.session_id, True)
        ready.events[0].message["payload"]["players"].clear()
        actual = self.rooms.get_room(room_id)
        self.assertEqual(actual["players"][0]["user_id"], self.host.user_id)
        self.assertTrue(actual["players"][0]["ready"])
        self.assertEqual(actual["player_count"], 2)

    def test_events_follow_supplied_protocol_and_hide_session_secrets(self):
        created = self.rooms.create_room(self.host.session_id, "quiz-a")
        joined = self.rooms.join_room(self.guest.session_id, created.room_id)
        ids = []
        for update in [created, joined]:
            for notification in update.events:
                message = json.loads(json.dumps(notification.message, ensure_ascii=False))
                self.assertTrue(protocol.is_server_event(message))
                self.assertEqual(message["version"], protocol.PROTOCOL_VERSION)
                self.assertNotIn("request_id", message)
                self.assertNotIn("session_id", message)
                self.assertEqual(message["payload"]["room_id"], created.room_id)
                serialized = json.dumps(message)
                self.assertNotIn(self.host.session_id, serialized)
                self.assertNotIn(self.host.connection_key, serialized)
                self.assertNotIn("correct_answer", serialized)
                ids.append(message["event_id"])
        self.assertEqual(len(ids), len(set(ids)))

    def test_business_errors_fit_protocol_error_response(self):
        with self.assertRaises(RoomRequestError) as caught:
            self.rooms.join_room(self.host.session_id, "missing")
        exc = caught.exception
        response = protocol.error("req-1", self.host.session_id, exc.code, exc.message)
        self.assertTrue(protocol.is_error(response))
        self.assertEqual(response["payload"]["code"], "ROOM_NOT_FOUND")
        self.assertEqual(response["request_id"], "req-1")

    def test_bad_event_factory_preserves_state_on_failed_join(self):
        room_id = self.pair_room()
        before = self.rooms.get_room(room_id)
        self.rooms._event_id_factory = lambda: None
        with self.assertRaises(ValueError):
            self.rooms.join_room(self.third.session_id, room_id)
        self.assertEqual(self.rooms.get_room(room_id), before)
        self.assertIsNone(self.sessions.get(self.third.session_id).room_id)
        self.assert_membership_consistent()

    def test_configuration_validation(self):
        for minimum, maximum in [(0, 10), (3, 2), (True, 10), (2, False), (2, 2.5)]:
            with self.subTest(minimum=minimum, maximum=maximum):
                with self.assertRaises(ValueError):
                    RoomManager(
                        self.sessions, ["quiz-a"], self.next_event_id,
                        min_players=minimum, max_players=maximum,
                    )
        for quiz_ids in [[], "quiz-a", [1], [""]]:
            with self.subTest(quiz_ids=quiz_ids):
                with self.assertRaises(ValueError):
                    RoomManager(self.sessions, quiz_ids, self.next_event_id)

    def test_ten_sessions_and_two_rooms_remain_isolated(self):
        players = [self.host, self.guest, self.third] + [self.login(i) for i in range(4, 11)]
        first = self.rooms.create_room(players[0].session_id, "quiz-a").room_id
        second = self.rooms.create_room(players[5].session_id, "quiz-b").room_id
        for player in players[1:5]:
            self.rooms.join_room(player.session_id, first)
        for player in players[6:]:
            self.rooms.join_room(player.session_id, second)
        for player in players:
            self.rooms.set_ready(player.session_id, True)
        self.rooms.start_quiz(players[0].session_id)
        self.rooms.start_quiz(players[5].session_id)
        before = self.rooms.get_room(second)
        departed = self.rooms.disconnect(players[0].connection_key)
        self.assertEqual(self.rooms.get_room(second), before)
        self.assertTrue(set(departed.events[0].recipients).isdisjoint(
            player.session_id for player in players[5:]
        ))
        self.assertEqual(len(self.sessions), 9)
        self.assertEqual(len(self.rooms), 2)
        self.assert_membership_consistent()

    def test_concurrent_join_respects_capacity(self):
        self.rooms = RoomManager(
            self.sessions, ["quiz-a"], self.next_event_id, max_players=3
        )
        room_id = self.rooms.create_room(self.host.session_id, "quiz-a").room_id
        contenders = [self.guest, self.third] + [self.login(i) for i in range(4, 11)]
        barrier = Barrier(len(contenders))

        def join(player):
            barrier.wait(timeout=5)
            try:
                return self.rooms.join_room(player.session_id, room_id)
            except RoomRequestError as exc:
                return exc.code

        with ThreadPoolExecutor(max_workers=len(contenders)) as executor:
            outcomes = list(executor.map(join, contenders))
        self.assertEqual(outcomes.count(ErrorCode.ROOM_FULL), len(contenders) - 2)
        self.assertEqual(self.rooms.get_room(room_id)["player_count"], 3)
        self.assert_membership_consistent()

    def test_concurrent_starts_produce_one_game_start(self):
        self.ready_pair()
        barrier = Barrier(2)

        def start(_):
            barrier.wait(timeout=5)
            try:
                return self.rooms.start_quiz(self.host.session_id)
            except RoomRequestError as exc:
                return exc.code

        with ThreadPoolExecutor(max_workers=2) as executor:
            outcomes = list(executor.map(start, range(2)))
        self.assertEqual(outcomes.count(ErrorCode.INVALID_REQUEST), 1)
        self.assertEqual(sum(getattr(result, "game_start", None) is not None for result in outcomes), 1)
        self.assert_membership_consistent()

    def test_start_and_disconnect_are_atomic(self):
        room_id = self.ready_pair()
        barrier = Barrier(2)

        def start():
            barrier.wait(timeout=5)
            try:
                return self.rooms.start_quiz(self.host.session_id)
            except RoomRequestError as exc:
                return exc.code

        def disconnect():
            barrier.wait(timeout=5)
            return self.rooms.disconnect(self.guest.connection_key)

        with ThreadPoolExecutor(max_workers=2) as executor:
            start_future = executor.submit(start)
            leave_future = executor.submit(disconnect)
            start_result = start_future.result(timeout=10)
            leave_result = leave_future.result(timeout=10)
        view = self.rooms.get_room(room_id)
        if start_result == ErrorCode.PLAYERS_NOT_READY:
            self.assertEqual(view["room_state"], "LOBBY")
            self.assertEqual(leave_result.departures[0].previous_state, RoomState.LOBBY)
        else:
            self.assertIsNotNone(start_result.game_start)
            self.assertEqual(view["room_state"], "RUNNING")
            self.assertEqual(leave_result.departures[0].previous_state, RoomState.RUNNING)
        self.assertEqual(view["player_count"], 1)
        self.assert_membership_consistent()

    def test_regular_member_disconnect_preserves_lobby_host_and_readiness(self):
        room_id = self.ready_pair()
        update = self.rooms.disconnect(self.guest.connection_key)
        self.assertEqual(update.room["host_user_id"], self.host.user_id)
        self.assertEqual(update.room["room_state"], "LOBBY")
        self.assertTrue(update.room["players"][0]["ready"])
        self.assertEqual(update.events[0].recipients, (self.host.session_id,))
        departure = update.departures[0]
        self.assertFalse(departure.was_host)
        self.assertFalse(departure.room_deleted)
        self.assertEqual(departure.session_id, self.guest.session_id)
        self.assertEqual(departure.previous_state, RoomState.LOBBY)
        self.assertIsNone(self.sessions.for_connection(self.guest.connection_key))
        self.assertEqual(self.rooms.get_room(room_id)["player_count"], 1)
        self.assert_membership_consistent()

    def test_regular_member_disconnect_during_play_retains_original_game_identity(self):
        room_id = self.ready_pair()
        started = self.rooms.start_quiz(self.host.session_id)
        update = self.rooms.disconnect(self.guest.connection_key)
        replacement = self.sessions.login(
            "guest-reconnected", self.guest.user_id, self.guest.display_name
        )
        self.assertEqual(update.room["host_user_id"], self.host.user_id)
        self.assertEqual(update.room["room_state"], "RUNNING")
        self.assertEqual(update.events[0].recipients, (self.host.session_id,))
        self.assertEqual(update.departures[0].previous_state, RoomState.RUNNING)
        self.assertFalse(update.departures[0].was_host)
        self.assertEqual(update.departures[0].session_id, self.guest.session_id)
        self.assertEqual(
            [session.session_id for session in started.game_start.participants],
            [self.host.session_id, self.guest.session_id],
        )
        self.assertNotEqual(replacement.session_id, self.guest.session_id)
        self.assertIsNone(replacement.room_id)
        self.assertEqual(
            [session.session_id for session in self.rooms.get_participants(room_id)],
            [self.host.session_id],
        )
        self.assert_membership_consistent()

    def test_regular_member_disconnect_preserves_finished_room(self):
        room_id = self.ready_pair()
        self.rooms.start_quiz(self.host.session_id)
        self.rooms.finish_quiz(room_id)
        update = self.rooms.disconnect(self.guest.connection_key)
        self.assertEqual(update.room["room_state"], "FINISHED")
        self.assertEqual(update.room["host_user_id"], self.host.user_id)
        self.assertEqual(update.departures[0].previous_state, RoomState.FINISHED)
        self.assertEqual(self.rooms.list_rooms(self.third.session_id), [])
        self.assert_membership_consistent()

    def test_membership_and_readiness_events_target_current_room_members(self):
        room_id = self.pair_room()
        operations = [
            (self.rooms.set_ready, (self.host.session_id, True)),
            (self.rooms.set_ready, (self.guest.session_id, True)),
            (self.rooms.set_ready, (self.guest.session_id, False)),
            (self.rooms.join_room, (self.third.session_id, room_id)),
            (self.rooms.leave_room, (self.host.session_id,)),
        ]
        for operation, args in operations:
            with self.subTest(operation=operation.__name__, args=args):
                update = operation(*args)
                current = self.rooms.get_room(room_id)
                participants = self.rooms.get_participants(room_id)
                self.assertEqual(update.room, current)
                self.assertEqual(len(update.events), 1)
                notification = update.events[0]
                self.assertEqual(notification.message["type"], "PLAYER_STATUS_EVENT")
                self.assertEqual(
                    notification.recipients,
                    tuple(session.session_id for session in participants),
                )
                self.assertEqual(notification.message["payload"]["players"], current["players"])
                self.assertEqual(
                    notification.message["payload"]["host_user_id"], current["host_user_id"]
                )
                self.assert_membership_consistent()

    def test_closed_room_members_can_join_another_room_without_stale_membership(self):
        first_room = self.pair_room()
        other_room = self.rooms.create_room(self.third.session_id, "quiz-b").room_id
        self.rooms.close_room(first_room, "Room closed by server.")
        self.rooms.join_room(self.host.session_id, other_room)
        self.rooms.join_room(self.guest.session_id, other_room)
        self.assertEqual(
            [session.user_id for session in self.rooms.get_participants(other_room)],
            [self.third.user_id, self.host.user_id, self.guest.user_id],
        )
        self.assertEqual(len(self.rooms), 1)
        self.assert_error(ErrorCode.ROOM_NOT_FOUND, self.rooms.get_room, first_room)
        self.assert_membership_consistent()

    def test_concurrent_disconnects_delete_room_and_release_all_identities(self):
        players = [self.host, self.guest, self.third] + [self.login(i) for i in range(4, 11)]
        room_id = self.rooms.create_room(self.host.session_id, "quiz-a").room_id
        for player in players[1:]:
            self.rooms.join_room(player.session_id, room_id)
        barrier = Barrier(len(players))

        def disconnect(player):
            barrier.wait(timeout=5)
            return self.rooms.disconnect(player.connection_key)

        with ThreadPoolExecutor(max_workers=len(players)) as executor:
            updates = list(executor.map(disconnect, players))
        self.assertEqual(sum(update.departures[0].room_deleted for update in updates), 1)
        self.assertEqual(len(self.rooms), 0)
        self.assertEqual(len(self.sessions), 0)
        for player in players:
            self.assertIsNone(self.sessions.for_connection(player.connection_key))
            self.sessions.login(player.connection_key, player.user_id, player.display_name)
        self.assertEqual(len(self.sessions), 10)
        self.assert_membership_consistent()


if __name__ == "__main__":
    unittest.main()
