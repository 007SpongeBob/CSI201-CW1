# Networked Quiz Tournament - Submission README

Python 3.12 Standard Library only; the code needs no installation step.

The submission consists of ten modules (`server.py`, `application.py`,
`rooms.py`, `sessions.py`, `game.py`, `question_bank.py`, `protocol.py`,
`framing.py`, `client.py`, `cli.py`), the question bank `questions.json`
(five quizzes of ten questions), and the test suite in `tests/`.

## 1. Compulsory launch interface

From the task sheet, executed inside the official examiner container:

```sh
python3 server.py --host 0.0.0.0 --port 5000 --questions questions.json
python3 client.py --server 127.0.0.1 --port 5000 --id alice --name Alice
python3 client.py --server 127.0.0.1 --port 5000 --id bob --name Bob
```

The port is selected by the operator (1-65535); every example in this README
uses 5000 for consistency with the recorded evidence. The server validates the
complete question bank **before** it binds and listens, then prints:

```
SERVER_READY 0.0.0.0 5000
```

A missing, malformed or schema-invalid bank makes the server print a located
`STARTUP_ERROR` diagnostic and exit non-zero without listening.

Optional client bounds: `--connect-timeout 5` bounds connecting and each send,
`--request-timeout 10` bounds waiting for request completion (seconds, >0 to
300); `python3 client.py --help` prints the start-up interface without opening
a connection. Normal logout/EOF exits 0; connection, login or protocol
failures exit 1; invalid start-up arguments exit 2; Ctrl+C exits 130.

## 2. Reproducing inside the official image

Mount the extracted submission root at `/code` (the code sits in `/code/Codes`),
where `<SUBMISSION_ROOT>` is the absolute path of the directory that contains
`Codes` and `Documentation`.

Start the server:

```sh
docker run --rm -it --name csi201-quiz-server \
  --mount "type=bind,source=<SUBMISSION_ROOT>,target=/code" \
  --workdir /code/Codes --entrypoint python3 \
  csi201-cw1:latest server.py --host 0.0.0.0 --port 5000 --questions questions.json
```

In separate host terminals, while that container keeps running:

```sh
docker exec -it csi201-quiz-server python3 /code/Codes/client.py --server 127.0.0.1 --port 5000 --id alice --name Alice
docker exec -it csi201-quiz-server python3 /code/Codes/client.py --server 127.0.0.1 --port 5000 --id bob --name Bob
```

No published host port is needed: clients and server run inside one container.
The same image can also be started through the supplied Compose service, run
from the directory that contains the code (its entrypoint is `python`, the
same interpreter as `python3` here), for example
`docker compose run --rm --name csi201-quiz-server python server.py --host 0.0.0.0 --port 5000 --questions questions.json`.
Stop clients with `/quit` and the server with Ctrl+C, which closes all
established connections cleanly and releases the port.

## 3. CLI command summary

| Command | Meaning | Request |
|---|---|---|
| `/help` | Show commands locally | none |
| `/quizzes` | List quiz IDs, titles and question counts | LIST_QUIZZES_REQUEST |
| `/rooms` | List joinable rooms | LIST_ROOMS_REQUEST |
| `/create <quiz_id>` | Create and enter a quiz room | CREATE_ROOM_REQUEST |
| `/join <room_id>` | Join an existing room | JOIN_ROOM_REQUEST |
| `/players` | Show members and readiness | PLAYER_LIST_REQUEST |
| `/ready` or `/ready on` | Set ready | READY_REQUEST, ready=true |
| `/ready off` or `/unready` | Cancel readiness | READY_REQUEST, ready=false |
| `/start` | Ask the host to start the quiz | START_QUIZ_REQUEST |
| `A` / `B` / `C` / `D` | Answer the displayed question | ANSWER_REQUEST |
| `/answer <A|B|C|D>` | Same, explicit syntax | ANSWER_REQUEST |
| `/score` | Show the server's ordered ranking | LEADERBOARD_REQUEST |
| `/leave` | Leave the current room | LEAVE_ROOM_REQUEST |
| `/quit` | Log out and close | LOGOUT_REQUEST |

Commands are case-sensitive; answer letters and `on/off` accept either case.
Blank lines do nothing. Invalid commands are reported locally without sending
a request. Room permissions, readiness rules, deadlines, scoring and ranking
are decided by the server, never by the client.

## 4. Two-user walkthrough

1. Start the server, then log in Alice and Bob with distinct IDs.
2. Alice enters `/quizzes` and copies a returned quiz ID.
3. Alice enters `/create <quiz_id>` and copies the returned room ID.
4. Bob enters `/rooms`, then `/join <room_id>`.
5. Both use `/players` and `/ready`, then wait for the readiness broadcasts.
6. Alice (the host) enters `/start` once the server-side conditions are met.
7. Both clients receive questions automatically, even without pressing Enter.
   For each question, type the letter (for example `B`) or `/answer B`. The
   acceptance message confirms receipt only; it does not reveal correctness.
8. After each question, both clients receive the closure result and the
   running leaderboard. After the last question the server sends the final
   leaderboard; `/score` also requests the current ranking on demand.
9. `/leave`, then `/quit` ends a session cleanly.

## 5. Transport and behaviour summary

- Wire framing: 4-byte unsigned big-endian length prefix plus a UTF-8 JSON
  object, 2-65536 body bytes. Strict RFC 8259 JSON (no NaN/Infinity).
- The client never reads `questions.json`: quiz and question data arrive only
  through server messages, and correct answers appear only in the
  `QUESTION_RESULT_EVENT` after a question closes.
- Login takes the session ID from the response envelope; later requests carry
  it with a monotonically increasing per-connection request ID.
- Main thread owns state/output/sends; daemon readers post network messages
  and bounded stdin lines to a 256-entry queue, so waiting for input never
  blocks TCP reception.
- Events carry `event_id`, no request/session IDs; a 256-entry recent-event
  cache ignores duplicates and events from other rooms.
- The server is single-threaded and non-blocking (selectors), with monotonic
  deadlines, bounded per-connection output queues and per-connection isolation:
  malformed frames, slow readers or a failing request never affect other
  players.
- On startup the server validates the whole bank; on Ctrl+C it releases every
  connection and the listening port.

## 6. Reproducible checks

Inside the examiner container, from `/code/Codes`:

```sh
python3 -m unittest discover -s tests -v
python3 -B tests/e2e_test.py
python3 tests/run_client_checks.py --output ../Documentation/client_checks_official.log
```

`tests/e2e_test.py` is the paired acceptance suite: it drives the submitted
server over raw TCP with the submitted framing and protocol modules, runs the
submitted client in-process, and covers basic play, negative cases, deadline
timing, a full quiz with a winner, ten clients in two rooms with isolation,
per-module unit groups, a CLI smoke test and a real question-bank smoke test.
It ends with the line `ALL E2E CHECKS PASSED`.

All checks were executed inside the official examiner image
`csi201-cw1:latest` (Python 3.12.16) and passed on 22 November 2026.

## 7. Assumptions and known limitations

- Plain TCP on the course network: no encryption, durable authentication,
  reconnection, resuming or persistent history.
- Asynchronous output may interrupt a partially typed line in a basic
  terminal; the input is still read, but there is no readline-style redraw.
- The displayed time limit is informational: network transit consumes server
  time, and only the server decides whether an answer arrived before closure.
- No runtime log file is created by the client; the server logs errors only
  to stderr. Session tokens and raw protocol envelopes are not displayed.

## 8. Team submission and authorship

The submitted archive contains `Codes/` (the ten modules, `questions.json`,
`README.md` and `tests/`) and `Documentation/Development_Documentation.pdf`.
It contains no Dockerfile, Docker image, virtual environment, binary, package
cache or unrelated data. Members supplied their names/IDs, validated evidence
and contribution percentages totalling 100%. AI-assisted material was
reviewed and verified by every member, and AI use is acknowledged under the
coursework rules.
