"""Non-blocking TCP runtime. Standard library only; business code does no I/O."""
from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass, field
import importlib
import logging
import math
import selectors
import signal
import socket
import sys
import time

from application import Delivery
from framing import FrameDecoder, FramingError, encode_msg
import protocol as p
from question_bank import QuestionBankError, load_question_bank

LOG = logging.getLogger("quiz.server")
MAX_CONNECTIONS = 128
MAX_PENDING_REQUESTS = 128
MAX_OUTGOING_BYTES = 1024 * 1024
FRAME_TIMEOUT = 10.0
WRITE_TIMEOUT = 10.0
CLOSE_TIMEOUT = 2.0


@dataclass
class Peer:
    connection_id: int
    sock: socket.socket
    decoder: FrameDecoder = field(default_factory=FrameDecoder)
    pending: deque = field(default_factory=deque)
    outgoing: bytearray = field(default_factory=bytearray)
    partial_since: float | None = None
    write_since: float | None = None
    close_since: float | None = None


class NetworkServer:
    def __init__(self, host: str, port: int, application):
        self.application = application
        self.selector = selectors.DefaultSelector()
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.listener.bind((host, port))
            self.listener.listen(128)
            self.listener.setblocking(False)
            self.selector.register(self.listener, selectors.EVENT_READ, None)
        except BaseException:
            self.listener.close()
            self.selector.close()
            raise
        self.address = self.listener.getsockname()
        self.peers: dict[int, Peer] = {}
        self._next_id = 1
        self._stop = False
        self._closed = False
        self._deliveries = deque()
        self._draining = False

    def request_stop(self):
        self._stop = True

    def _drop(self, peer: Peer):
        if self.peers.pop(peer.connection_id, None) is None:
            return
        try:
            self.selector.unregister(peer.sock)
        except (KeyError, ValueError):
            pass
        try:
            # A half-close delivers a FIN so the client observes a clean EOF
            # instead of a reset, including on Ctrl+C shutdown.
            peer.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        peer.sock.close()
        try:
            deliveries = self.application.on_disconnect(peer.connection_id, time.monotonic())
        except Exception as exc:
            # Do not dump messages, tokens or a traceback containing payloads.
            LOG.error("disconnect callback failed: %s", type(exc).__name__)
            deliveries = []
        if not self._stop:
            self._emit(deliveries)

    def _interest(self, peer: Peer):
        if peer.connection_id not in self.peers:
            return
        if peer.close_since is not None and not peer.outgoing:
            self._drop(peer)
            return
        flags = 0 if peer.close_since is not None else selectors.EVENT_READ
        if peer.outgoing:
            flags |= selectors.EVENT_WRITE
        self.selector.modify(peer.sock, flags, peer)

    def _emit(self, deliveries):
        """Queue first; avoid recursive broadcasts when a slow recipient drops."""
        self._deliveries.extend(deliveries)
        if self._draining:
            return
        self._draining = True
        try:
            while self._deliveries:
                item = self._deliveries.popleft()
                peer = self.peers.get(item.connection_id)
                if peer is None or peer.close_since is not None:
                    continue
                try:
                    frame = encode_msg(item.message)
                except FramingError:
                    LOG.error("invalid outgoing message for connection %s", peer.connection_id)
                    self._drop(peer)
                    continue
                if len(peer.outgoing) + len(frame) > MAX_OUTGOING_BYTES:
                    self._drop(peer)
                    continue
                now = time.monotonic()
                if not peer.outgoing:
                    peer.write_since = now
                peer.outgoing.extend(frame)
                if item.close_after:
                    peer.close_since = now
                    peer.pending.clear()
                self._interest(peer)
        finally:
            self._draining = False

    def _reject(self, peer, message, code, text, close=False):
        rid = message.get(p.FIELD_REQUEST_ID) if isinstance(message, dict) else None
        if not isinstance(rid, str) or not 1 <= len(rid) <= 64 or not rid.isprintable():
            rid = None
        # Use the session bound to this connection, never echo an attacker-supplied token.
        sid = self.application.session_id_for(peer.connection_id)
        self._emit([Delivery(peer.connection_id, p.error(rid, sid, code, text), close)])

    def _accept(self):
        # Bounded batch: a connection flood cannot monopolize the event loop.
        for _ in range(16):
            try:
                sock, _ = self.listener.accept()
            except OSError:
                # BlockingIOError: no pending connection. ConnectionAbortedError:
                # a client aborted before accept. EMFILE and friends: transient
                # resource exhaustion. None of these may kill the server.
                return
            if len(self.peers) >= MAX_CONNECTIONS:
                sock.close()
                continue
            sock.setblocking(False)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            peer = Peer(self._next_id, sock)
            self._next_id += 1
            self.peers[peer.connection_id] = peer
            try:
                self.selector.register(sock, selectors.EVENT_READ, peer)
            except OSError:
                self.peers.pop(peer.connection_id, None)
                sock.close()

    def _read(self, peer):
        try:
            chunk = peer.sock.recv(65536)
            if not chunk:
                self._drop(peer)
                return
            had_partial = peer.decoder.has_partial_frame
            messages = peer.decoder.feed(chunk)
            if len(peer.pending) + len(messages) > MAX_PENDING_REQUESTS:
                self._reject(peer, None, p.ErrorCode.INVALID_MESSAGE, "too many queued requests", True)
                return
            peer.pending.extend(messages)
            if peer.decoder.has_partial_frame:
                # More bytes do not extend an unfinished frame's absolute deadline.
                if not had_partial or messages:
                    peer.partial_since = time.monotonic()
            else:
                peer.partial_since = None
        except BlockingIOError:
            return
        except FramingError:
            self._reject(peer, None, p.ErrorCode.INVALID_MESSAGE, "malformed frame; closing connection", True)
        except OSError:
            self._drop(peer)

    def _write(self, peer):
        try:
            # Bounded chunk; send() may write less. Keep the remainder.
            sent = peer.sock.send(peer.outgoing[:65536])
            if not sent:
                self._drop(peer)
                return
            del peer.outgoing[:sent]
            peer.write_since = time.monotonic() if peer.outgoing else None
            self._interest(peer)
        except BlockingIOError:
            pass
        except OSError:
            self._drop(peer)

    def _tick(self):
        self._emit(self.application.on_tick(time.monotonic()))

    def _dispatch(self):
        # Round-robin: each peer gets a bounded batch before another peer runs.
        for peer in list(self.peers.values()):
            for _ in range(8):
                if (self._stop or peer.connection_id not in self.peers
                        or peer.close_since is not None or not peer.pending):
                    break
                msg = peer.pending.popleft()
                try:
                    p.validate_request(msg)
                    self._emit(self.application.on_request(peer.connection_id, msg, time.monotonic()))
                except p.RequestError as exc:
                    self._reject(peer, msg, exc.code, str(exc))
                except Exception as exc:
                    LOG.error("request callback failed: %s", type(exc).__name__)
                    self._reject(peer, msg, p.ErrorCode.INTERNAL_ERROR,
                                 "request failed; reconnect required", True)

    def _expire(self, now):
        for peer in list(self.peers.values()):
            if peer.close_since is not None:
                if now - peer.close_since >= CLOSE_TIMEOUT:
                    self._drop(peer)
            elif peer.partial_since is not None and now - peer.partial_since >= FRAME_TIMEOUT:
                self._reject(peer, None, p.ErrorCode.INVALID_MESSAGE, "incomplete frame timed out", True)
            elif peer.write_since is not None and now - peer.write_since >= WRITE_TIMEOUT:
                self._drop(peer)

    def serve_forever(self, ready=None):
        try:
            if ready:
                ready(self.address)
            while not self._stop:
                self._tick()
                self._expire(time.monotonic())
                self._dispatch()
                deadline = self.application.next_deadline()
                if deadline is not None and (not isinstance(deadline, (int, float))
                                             or not math.isfinite(deadline)):
                    raise ValueError("application deadline must be finite monotonic seconds")
                timeout = 0.1 if deadline is None else min(0.1, max(0.0, deadline - time.monotonic()))
                if any(peer.pending for peer in self.peers.values()):
                    timeout = 0
                for key, mask in self.selector.select(timeout):
                    if self._stop:
                        break
                    if key.data is None:
                        self._accept()
                        continue
                    peer = key.data
                    if peer.connection_id not in self.peers:
                        continue
                    if mask & selectors.EVENT_READ:
                        self._read(peer)
                    if (mask & selectors.EVENT_WRITE and peer.connection_id in self.peers
                            and peer.outgoing):
                        self._write(peer)
        finally:
            self.close()

    def close(self):
        if self._closed:
            return
        self._closed = True
        self._stop = True
        for peer in list(self.peers.values()):
            self._drop(peer)
        self.listener.close()
        self.selector.close()
        self.application.shutdown()


def _port(value):
    port = int(value)
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("port must be 1..65535")
    return port


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", required=True, type=_port)
    parser.add_argument("--questions", required=True)
    parser.add_argument("--application", default="application:create_application",
                        help="integration factory module:function accepting the validated bank")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
    try:
        bank = load_question_bank(args.questions)  # MUST precede socket creation.
        module, name = args.application.split(":", 1)
        app = getattr(importlib.import_module(module), name)(bank)
        for method in ("on_request", "on_disconnect", "on_tick", "next_deadline",
                       "session_id_for", "shutdown"):
            if not callable(getattr(app, method, None)):
                raise ValueError(f"application is missing {method}")
        server = NetworkServer(args.host, args.port, app)
    except (QuestionBankError, OSError, ValueError, ImportError, AttributeError) as exc:
        print(f"STARTUP_ERROR: {exc}", file=sys.stderr)
        return 1
    previous = signal.signal(signal.SIGINT, lambda *_: server.request_stop())
    try:
        server.serve_forever(
            lambda address: print("SERVER_READY", *address, flush=True))
        return 0
    except Exception as exc:
        LOG.error("server stopped: %s", type(exc).__name__)
        return 1
    finally:
        server.close()
        signal.signal(signal.SIGINT, previous)


if __name__ == "__main__":
    raise SystemExit(main())
