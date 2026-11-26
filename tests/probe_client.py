"""Helper process for test_server's real-server probe (not part of the product).

Connects to the submitted server as an ordinary client, logs in and logs
out, and prints LOGIN_OK/LOGOUT_OK on success. The session_id is never
printed, so the test can assert it does not leak into client output.
"""
import argparse
import os
import socket
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from framing import recv_msg, send_msg
import protocol as p


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--id", required=True)
    parser.add_argument("--name", required=True)
    args = parser.parse_args()

    try:
        sock = socket.create_connection((args.server, args.port), timeout=5)
        sock.settimeout(5)
        with sock:
            send_msg(sock, p.request(p.MessageType.LOGIN_REQUEST, "probe-login",
                                     user_id=args.id, display_name=args.name))
            reply = recv_msg(sock)
            if reply["type"] != p.MessageType.LOGIN_RESPONSE.value:
                print("UNEXPECTED_LOGIN_REPLY", reply["type"], file=sys.stderr)
                return 1
            print("LOGIN_OK")

            send_msg(sock, p.request(p.MessageType.LOGOUT_REQUEST, "probe-logout",
                                     reply["session_id"]))
            reply = recv_msg(sock)
            if reply["type"] != p.MessageType.LOGOUT_RESPONSE.value:
                print("UNEXPECTED_LOGOUT_REPLY", reply["type"], file=sys.stderr)
                return 1
            print("LOGOUT_OK")
    except (ConnectionError, OSError) as exc:
        print("PROBE_FAILED", type(exc).__name__, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
