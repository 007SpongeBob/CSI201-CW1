"""Small member-1 wire probe, NOT member 4's complete tournament client."""
import argparse
import socket

from framing import FramingError, recv_msg, send_msg
import protocol as p


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True)
    parser.add_argument("--port", required=True, type=int)
    parser.add_argument("--id", required=True)
    parser.add_argument("--name", required=True)
    args = parser.parse_args()
    try:
        with socket.create_connection((args.server, args.port), timeout=5) as sock:
            send_msg(sock, p.request(p.MessageType.LOGIN_REQUEST, "probe-1",
                                     user_id=args.id, display_name=args.name))
            reply = recv_msg(sock)
            if p.is_error(reply):
                print("LOGIN_ERROR:", reply["payload"]["message"])
                return 1
            if reply.get("type") != "LOGIN_RESPONSE":
                raise ValueError("unexpected login response")
            sid = reply["session_id"]
            print("LOGIN_OK")  # Do not print the session token.
            send_msg(sock, p.request(p.MessageType.LIST_QUIZZES_REQUEST, "probe-2", sid))
            reply = recv_msg(sock)
            if reply.get("type") != "LIST_QUIZZES_RESPONSE":
                raise ValueError("unexpected catalogue response")
            for quiz in reply["payload"]["quizzes"]:
                print(quiz["quiz_id"], "|", quiz["title"], "|", quiz["question_count"])
            send_msg(sock, p.request(p.MessageType.LOGOUT_REQUEST, "probe-3", sid))
            if recv_msg(sock).get("type") != "LOGOUT_RESPONSE":
                raise ValueError("unexpected logout response")
            print("LOGOUT_OK")
    except (OSError, ConnectionError, FramingError, KeyError, ValueError) as exc:
        print("PROBE_ERROR:", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
