"""PostgreSQL connection failures, end to end with real processes — M8-7-4 (ADR-016, ADR-017).

Everything here runs a real uvicorn process over a disposable PostgreSQL and breaks the
connection between them in a way a real network or database does. Earlier suites prove the
parts (the monitor and the gate in-process, a database outage through a `TestClient`, the
claim token at the adapter); none shows a *process* lose its database and what the database
holds afterwards. What is shown, and how the fault is made:

    A  idle server, connection cut / silently frozen (a TCP proxy in the test process)
       -> the lock monitor notices -> every request refused -> exit 75 -> lock free ->
       a new server starts.
    B  a turn in flight (AI call held), connection cut -> fail-closed while the request is
       still running -> the answer is never stored as COMPLETED -> the stranded turn is
       recovered by the next start and the same turn_id completes.
    C  the connection dies *inside* a transaction (a trigger makes the database end the
       session mid-statement) at five points of the claim and of the completion
       -> nothing is half-committed, no message is duplicated, claims stay consistent.
    D  the PostgreSQL server itself restarts (needs `DASK_TEST_PG_DATA`, see below)
       -> the old server's lock is gone and it stops serving, the new one starts, and a
       request that was in flight in the old one cannot disturb the new one's answer.

D needs to restart the disposable cluster, so it runs only when `DASK_TEST_PG_DATA` names
that cluster's data directory (and `DASK_TEST_PG_CTL`, optionally, the command that reaches its
pg_ctl when the suite runs as another user than the cluster — `scripts/ci/start_test_postgres.sh`
sets both); it refuses unless that directory's postmaster is the very
server `DASK_TEST_DATABASE_URL` points at, and never an operating port (5432/5433). Without
it D is skipped. Everything else needs only `DASK_TEST_DATABASE_URL`.

The fault is never injected into the application code; the parent patches nothing.
"""

from __future__ import annotations

import contextlib
import os
import shlex
import socket
import subprocess
import threading
import time
from pathlib import Path

import httpx
import pytest

from tests_app.conftest import TEST_ADMIN_HEADER
from tests_app.pg_support import OPERATING_PORTS, requires_postgres
from tests_app.test_m2_e2e import headers, pdftotext  # noqa: F401
from tests_app.test_postgres_api_integration import (
    TcpProxy,
    admin,  # noqa: F401 - module fixtures shared with the integration tests
    connections_of_service,
    count,
    pg,  # noqa: F401
)
from tests_app.test_postgres_crash_recovery import CHILD_PASSWORD
from tests_app.test_postgres_crash_recovery_e2e import (  # noqa: F401
    Gate,
    Live,
    asynchronously,
    launch,
    lock_is_free,
    role_rows,
)
from tests_app.test_postgres_instance_lock import (
    instance_lock_holder_pid,
    terminate_lock_backend,
    turn_row,
    wait_for,
)
from tests_app.test_postgres_restart_persistence import dump
from tests_app.turns import new_turn_id

LOCK_EXIT = 75
# (check interval, check timeout, loss grace) in seconds — the production values are 5/5/10.
FAST = (0.2, 1.0, 3.0)


# ------------------------------------------------------------------ fault tools


class FreezableProxy(TcpProxy):
    """A proxy whose link can stall silently: bytes are swallowed, no socket is closed.

    That is the failure no query can report and no error is raised for — a hung network
    path or a database that stopped answering. (`TcpProxy.stop()` is the other kind: the
    peer closes.)
    """

    def __init__(self, target_host: str, target_port: int) -> None:
        super().__init__(target_host, target_port)
        self.frozen = threading.Event()

    def _pump(self, source, sink) -> None:  # type: ignore[override]
        try:
            while data := source.recv(65536):
                if not self.frozen.is_set():
                    sink.sendall(data)
        except OSError:
            pass
        finally:
            for sock in (source, sink):
                with contextlib.suppress(OSError):
                    sock.shutdown(socket.SHUT_RDWR)


class HealthTrace:
    """What a client polling /health sees, in order: a status code, or None if nothing answered."""

    def __init__(self, live: Live) -> None:
        self.live = live
        self.seen: list[int | None] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            self.seen.append(self.live.health())
            time.sleep(0.03)

    def __enter__(self) -> "HealthTrace":
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._thread.join(timeout=5)
        self.seen.append(self.live.health())  # one sample after the block: the poller may have missed the end

    def fail_closed(self) -> bool:
        """200s first, then never a 200 again: a server that stopped serving does not resume."""
        statuses = self.seen
        if 200 not in statuses:
            return False
        last_ok = max(i for i, s in enumerate(statuses) if s == 200)
        return all(s != 200 for s in statuses[last_ok + 1:]) and (
            any(s != 200 for s in statuses[last_ok + 1:])
        )


def wait_exit(live: Live, timeout: float = 60) -> int:
    try:
        return live.process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        raise AssertionError("the server did not stop after losing its database") from None


def invariants(pg, cid: str) -> None:
    """What must hold for the stored conversation whatever happened to the connection."""
    from sqlalchemy import text

    with pg.connect() as connection:
        turns = connection.execute(
            text("SELECT turn_id, user_message_id, status, claim_token FROM turns WHERE conversation_id = :c"),
            {"c": cid},
        ).all()
        messages = connection.execute(
            text("SELECT message_id, role, reply_to FROM messages WHERE conversation_id = :c"), {"c": cid}
        ).all()
    users = [m for m in messages if m.role == "USER"]
    answers = [m for m in messages if m.role == "ASSISTANT"]
    assert len({m.message_id for m in messages}) == len(messages)
    assert len(users) == len(turns), "one USER message per turn, no more and no fewer"
    for turn in turns:
        replies = [m for m in answers if m.reply_to == turn.user_message_id]
        holds_claim = turn.claim_token is not None
        assert (turn.status == "PROCESSING") == holds_claim, "a claim exists exactly while PROCESSING"
        assert len(replies) == (1 if turn.status == "COMPLETED" else 0), (
            f"turn {turn.turn_id} is {turn.status} with {len(replies)} answers"
        )
    assert len(answers) == sum(1 for t in turns if t.status == "COMPLETED")


# -------------------------------------------- A: an idle server loses its database


@requires_postgres
@pytest.mark.parametrize("fault", ["cut", "freeze"])
def test_an_idle_server_that_loses_its_database_stops_serving_and_a_new_one_starts(
    pdftotext, pg, launch, fault: str
) -> None:
    proxy = FreezableProxy(pg.url.host, pg.url.port)
    proxy.start()
    try:
        server = launch(pg, db_port=proxy.port, lock_timing=FAST).wait_serving()
        holder = instance_lock_holder_pid(pg)
        assert holder is not None, "the server must hold the instance lock"
        server.register_document()
        cid = server.new_conversation()
        done = server.chat(cid, new_turn_id())
        assert done.status_code == 200, done.text
        before = dump(pg, cid)

        with HealthTrace(server) as trace:
            time.sleep(0.3)
            started = time.monotonic()
            if fault == "cut":
                proxy.stop()  # every connection closes, the port refuses
            else:
                proxy.frozen.set()  # nothing closes, nothing is answered
            code = wait_exit(server, timeout=30)
            took = time.monotonic() - started
        log = server.stderr()

        assert code == LOCK_EXIT, (code, log[-1500:])
        assert took < 15, f"the loss took {took:.1f}s to end the process"
        assert "instance lock lost" in log
        assert CHILD_PASSWORD not in log
        # Fail-closed in the order a client sees it: served, then refused, never served again.
        assert trace.fail_closed(), trace.seen
        assert server.health() is None, "an exited server must not answer"

        # Its lock went with its session; nothing of the stored conversation was touched.
        assert lock_is_free(pg)
        assert dump(pg, cid) == before
        assert wait_for(lambda: connections_of_service(pg) == 0, timeout=15)
    finally:
        proxy.frozen.clear()
        proxy.stop()

    # The database is "back" (it never left; the path did): a new server starts and serves.
    again = launch(pg).wait_serving()
    assert instance_lock_holder_pid(pg) not in (None, holder)
    assert again.health() == 200
    detail = again.http.get(f"/api/v1/conversations/{cid}", headers=headers())
    assert detail.status_code == 200, "the new server must serve the conversation the old one stored"
    invariants(pg, cid)


# ------------------------------------------ B: the connection dies during a turn


@requires_postgres
def test_a_server_that_loses_its_database_during_a_turn_refuses_requests_and_never_stores_an_answer(
    pdftotext, pg, launch
) -> None:
    held = Gate(launch.gate.directory.parent / "gate-old")
    proxy = TcpProxy(pg.url.host, pg.url.port)
    proxy.start()
    try:
        held.hold()
        server = launch(pg, gate=held, db_port=proxy.port, lock_timing=FAST).wait_serving()
        server.register_document()
        cid = server.new_conversation()
        turn = new_turn_id()
        request, outcome = asynchronously(lambda: server.chat(cid, turn))
        assert held.wait_reached(), server.stderr()
        status, token = turn_row(pg, cid, turn)
        assert status == "PROCESSING" and token
        assert [role for role, _ in role_rows(pg, cid)] == ["USER"]

        proxy.stop()  # the database path is cut while the AI is still thinking

        # Fail-closed while the request is still running: new work is refused on every route.
        assert wait_for(lambda: server.health() == 500, timeout=15), "the server kept serving"
        assert server.process.poll() is None, "the process must let the running request finish first"
        refused = server.chat(cid, new_turn_id())
        assert refused.status_code == 500 and refused.json()["error"]["code"] == "INTERNAL_ERROR"
        assert server.http.get("/api/v1/conversations", headers=headers()).status_code == 500
        assert CHILD_PASSWORD not in refused.text

        # The AI now answers — to a store that cannot be reached. The answer must not appear.
        held.release()
        request.join(timeout=60)
        response = outcome.get("response")
        # The client is told 500 — whole, not a connection cut (F-1: the process used to exit
        # while this response was still being written).
        assert response is not None, outcome
        assert response.status_code == 500 and response.json()["error"]["code"] == "INTERNAL_ERROR"
        assert wait_exit(server, timeout=30) == LOCK_EXIT, server.stderr()[-1500:]
    finally:
        proxy.stop()

    # What the database holds: the question, a PROCESSING turn under its original claim.
    assert lock_is_free(pg)
    assert turn_row(pg, cid, turn) == ("PROCESSING", token), "a lost connection must not rewrite the turn"
    assert [role for role, _ in role_rows(pg, cid)] == ["USER"]
    assert count(pg, "citation_snapshots") == 0
    assert count(pg, "turns", "status = 'COMPLETED'") == 0

    # The database is back: the next server fails the stranded turn before it serves ...
    fresh = launch(pg).wait_serving()
    assert turn_row(pg, cid, turn) == ("FAILED", None)
    assert [role for role, _ in role_rows(pg, cid)] == ["USER"]
    # ... and the same turn_id with the same query completes, once, on the stored question.
    fresh.register_document()
    retry = fresh.chat(cid, turn)
    assert retry.status_code == 200, retry.text
    assert retry.json()["result_type"] == "GROUNDED_ANSWER" and retry.json()["citations"]
    assert turn_row(pg, cid, turn) == ("COMPLETED", None)
    assert [role for role, _ in role_rows(pg, cid)] == ["USER", "ASSISTANT"]
    assert count(pg, "citation_snapshots") == len(retry.json()["citations"])
    invariants(pg, cid)


# ------------------------------------- C: the connection dies inside a transaction

KILL_FUNCTION = (
    "CREATE FUNCTION kill_app_session() RETURNS trigger LANGUAGE plpgsql AS $$"
    " BEGIN"
    "   IF current_setting('application_name') = 'dask-conversations' THEN"
    "     PERFORM pg_terminate_backend(pg_backend_pid());"
    "     PERFORM pg_sleep(30);"  # the session ends here; the statement never completes
    "   END IF;"
    "   RETURN NEW;"
    " END $$"
)

# (label, table, event, WHEN-condition, whether the USER message and the turn must exist afterwards)
INJECTION_POINTS = [
    ("claim: the USER message", "messages", "INSERT", "NEW.role = 'USER'", False),
    ("claim: the turn row", "turns", "INSERT", None, False),
    ("completion: the ASSISTANT message", "messages", "INSERT", "NEW.role = 'ASSISTANT'", True),
    ("completion: the citation snapshots", "citation_snapshots", "INSERT", None, True),
    ("completion: the turn becomes COMPLETED", "turns", "UPDATE", "NEW.status = 'COMPLETED'", True),
]


@requires_postgres
@pytest.mark.parametrize("point", INJECTION_POINTS, ids=[p[0] for p in INJECTION_POINTS])
def test_a_connection_that_dies_inside_a_transaction_commits_nothing_and_duplicates_nothing(
    pdftotext, pg, launch, point
) -> None:
    from sqlalchemy import text

    label, table, event, condition, question_survives = point
    server = launch(pg).wait_serving()
    server.register_document()
    cid = server.new_conversation()
    holder = instance_lock_holder_pid(pg)
    turn = new_turn_id()

    when = f" WHEN ({condition})" if condition else ""
    with pg.begin() as connection:
        connection.execute(text(KILL_FUNCTION))
        connection.execute(
            text(
                f"CREATE TRIGGER kill_app_session BEFORE {event} ON {table}"
                f" FOR EACH ROW{when} EXECUTE FUNCTION kill_app_session()"
            )
        )
    removed = False
    try:
        failed = server.chat(cid, turn)
        assert failed.status_code == 500 and failed.json()["error"]["code"] == "INTERNAL_ERROR", failed.text
        assert CHILD_PASSWORD not in failed.text and "pg_terminate" not in failed.text

        # Nothing of the interrupted transaction is visible — all or nothing.
        assert count(pg, "messages", "conversation_id = :c AND role = 'ASSISTANT'", c=cid) == 0
        assert count(pg, "citation_snapshots") == 0
        assert count(pg, "turns", "status = 'COMPLETED'") == 0
        users = count(pg, "messages", "conversation_id = :c AND role = 'USER'", c=cid)
        turns = count(pg, "turns", "conversation_id = :c", c=cid)
        if question_survives:
            # The claim had committed; the failed completion released it (FAILED, no claim).
            assert (users, turns) == (1, 1)
            assert turn_row(pg, cid, turn) == ("FAILED", None)
        else:
            assert (users, turns) == (0, 0), "a half-made claim must leave no trace"
        invariants(pg, cid)
        # The server itself is alive and still the lock owner: only the pooled session died.
        assert server.health() == 200 and instance_lock_holder_pid(pg) == holder

        with pg.begin() as connection:
            connection.execute(text("DROP TRIGGER kill_app_session ON " + table))
            connection.execute(text("DROP FUNCTION kill_app_session()"))
        removed = True

        # The same turn_id and query: the stored question is reused (never doubled) or, if
        # none was stored, created now; either way exactly one exchange results.
        retry = server.chat(cid, turn)
        assert retry.status_code == 200, retry.text
        assert [role for role, _ in role_rows(pg, cid)] == ["USER", "ASSISTANT"]
        assert turn_row(pg, cid, turn) == ("COMPLETED", None)
        assert count(pg, "citation_snapshots") == len(retry.json()["citations"]) >= 1
        replay = server.chat(cid, turn)
        assert replay.status_code == 200 and replay.json() == retry.json()
        assert len(role_rows(pg, cid)) == 2
        invariants(pg, cid)
    finally:
        if not removed:
            with pg.begin() as connection:
                connection.execute(text("DROP TRIGGER IF EXISTS kill_app_session ON " + table))
                connection.execute(text("DROP FUNCTION IF EXISTS kill_app_session()"))


# ----------------------------------------- D: the PostgreSQL server itself restarts


def cluster(pg):
    """The disposable cluster's controls, after proving it is the one the URL points at."""
    data = os.environ.get("DASK_TEST_PG_DATA", "").strip()
    if not data:
        pytest.skip("DASK_TEST_PG_DATA is not set (the name of the disposable cluster's data directory)")
    data_dir = Path(data)
    port = int(data_dir.joinpath("postmaster.pid").read_text().splitlines()[3])
    assert port == (pg.url.port or 5432), "DASK_TEST_PG_DATA is not the cluster of DASK_TEST_DATABASE_URL"
    assert port not in OPERATING_PORTS, "refusing to restart an operating PostgreSQL service"
    # PostgreSQL refuses to run as root. Where the suite does (a CI container) the cluster belongs
    # to another user, and `DASK_TEST_PG_CTL` is the whole command prefix that reaches its pg_ctl,
    # e.g. "/usr/sbin/runuser -u pgtest -- /usr/lib/postgresql/14/bin/pg_ctl".
    prefix = shlex.split(os.environ.get("DASK_TEST_PG_CTL", ""))
    if not prefix:
        candidates = sorted(Path("/usr/lib/postgresql").glob("*/bin/pg_ctl"))
        assert candidates, "pg_ctl was not found"
        prefix = [str(candidates[-1])]

    def restart() -> None:
        subprocess.run(
            [*prefix, "-D", str(data_dir), "-m", "fast", "-w", "-l", str(data_dir.parent / "restart.log"),
             "restart"],
            check=True, capture_output=True, timeout=120, env={"PATH": "/usr/bin:/bin"},
        )

        def up() -> bool:
            try:
                with pg.connect() as connection:
                    connection.exec_driver_sql("SELECT 1")
                return True
            except Exception:
                return False

        assert wait_for(up, timeout=60), "PostgreSQL did not come back"

    return restart


@requires_postgres
def test_a_postgresql_restart_releases_the_lock_stops_the_old_server_and_a_new_one_takes_over(
    pdftotext, pg, launch
) -> None:
    restart = cluster(pg)
    server = launch(pg, lock_timing=FAST).wait_serving()
    server.register_document()
    cid = server.new_conversation()
    turn = new_turn_id()
    answer = server.chat(cid, turn)
    assert answer.status_code == 200, answer.text
    assert instance_lock_holder_pid(pg) is not None
    stored = dump(pg, cid)

    with HealthTrace(server) as trace:
        time.sleep(0.2)
        restart()
        code = wait_exit(server, timeout=60)
    assert code == LOCK_EXIT, (code, server.stderr()[-1500:])
    assert trace.fail_closed(), trace.seen
    assert instance_lock_holder_pid(pg) is None, "a restarted PostgreSQL still shows the old lock"

    # Durability across the database restart, and a clean take-over.
    fresh = launch(pg).wait_serving()
    assert dump(pg, cid) == stored
    fresh.register_document()
    replay = fresh.chat(cid, turn)
    assert replay.status_code == 200 and replay.json() == answer.json()
    invariants(pg, cid)


@requires_postgres
def test_the_old_server_does_not_trust_a_lock_the_restart_took_and_cannot_disturb_the_new_one(
    pdftotext, pg, launch
) -> None:
    restart = cluster(pg)
    old_gate = Gate(launch.gate.directory.parent / "gate-old")
    new_gate = Gate(launch.gate.directory.parent / "gate-new")
    old_gate.hold()
    old = launch(pg, gate=old_gate, lock_timing=(0.2, 1.0, 60.0)).wait_serving()
    old.register_document()
    cid = old.new_conversation()
    turn = new_turn_id()
    in_flight, outcome = asynchronously(lambda: old.chat(cid, turn))
    assert old_gate.wait_reached()
    status, old_token = turn_row(pg, cid, turn)
    assert status == "PROCESSING" and old_token

    restart()  # PostgreSQL restarts: every session ends, the advisory lock is gone
    assert instance_lock_holder_pid(pg) is None, "the lock must not survive the restart"
    assert turn_row(pg, cid, turn) == ("PROCESSING", old_token), "the claim is committed data and survives"

    # The old process is alive (its request is still running) but no longer serves anything.
    assert wait_for(lambda: old.health() == 500, timeout=20), "the old server kept trusting its lock"
    assert old.process.poll() is None
    assert old.chat(cid, new_turn_id()).status_code == 500
    assert old.http.post("/api/v1/conversations", headers=headers()).status_code == 500

    # A new server starts while the old process is still draining, and recovers the turn.
    new_gate.hold()
    new = launch(pg, gate=new_gate).wait_serving()
    assert old.process.poll() is None and new.process.poll() is None, "both processes are alive now"
    assert turn_row(pg, cid, turn) == ("FAILED", None)
    new.register_document()
    # The retry is held open in the new server's AI call: the turn is PROCESSING again,
    # under the NEW claim, when the old request's late answer arrives. Only the claim
    # token can refuse that answer (a COMPLETED turn would be refused by the state machine).
    retry, retried = asynchronously(lambda: new.chat(cid, turn))
    assert new_gate.wait_reached()
    status, new_token = turn_row(pg, cid, turn)
    assert status == "PROCESSING" and new_token not in (None, old_token)

    # Two processes, one serving: the old one refuses everything, the new one is alive.
    assert old.health() == 500 and new.health() == 200
    assert old.chat(cid, turn).status_code == 500
    assert turn_row(pg, cid, turn) == ("PROCESSING", new_token)
    contested = dump(pg, cid)

    # The old request finally gets its AI answer. Its claim died with the restart: not stored.
    old_gate.release()
    in_flight.join(timeout=60)
    late = outcome.get("response")
    # The dead claim's answer is refused (TurnClaimLost, an exception nothing maps) and the
    # client is told 500 in full, although the process exits the moment this request ends (F-1).
    assert late is not None, outcome
    assert late.status_code == 500 and late.json()["error"]["code"] == "INTERNAL_ERROR", late.text
    assert dump(pg, cid) == contested, "the old server changed a turn that the new server holds"
    assert turn_row(pg, cid, turn) == ("PROCESSING", new_token)
    assert wait_exit(old, timeout=60) == LOCK_EXIT

    # The new server's own request is undisturbed and completes once.
    new_gate.release()
    retry.join(timeout=60)
    assert retried["response"].status_code == 200, retried
    assert turn_row(pg, cid, turn) == ("COMPLETED", None)
    assert [role for role, _ in role_rows(pg, cid)] == ["USER", "ASSISTANT"]
    assert new.health() == 200 and instance_lock_holder_pid(pg) is not None
    invariants(pg, cid)


# ----------------------- F-1: the response of the request that outlives the lock, and the bounds


@requires_postgres
def test_the_last_request_of_a_server_that_lost_its_lock_is_answered_in_full_before_it_exits(
    pdftotext, pg, launch
) -> None:
    """F-1. The late answer of a dead claim ends in an exception nothing maps (TurnClaimLost).

    That path used to release the in-flight count before the 500 was built, so the process
    could exit mid-response (7 of 20 runs: "peer closed connection without sending complete
    message body"). Same scenario as the PostgreSQL-restart test, with the lock ended from
    the server side instead, so it needs no control of the cluster.
    """
    old_gate = Gate(launch.gate.directory.parent / "gate-old")
    new_gate = Gate(launch.gate.directory.parent / "gate-new")
    old_gate.hold()
    old = launch(pg, gate=old_gate, lock_timing=(0.2, 1.0, 60.0)).wait_serving()
    old.register_document()
    cid, turn = old.new_conversation(), new_turn_id()
    in_flight, outcome = asynchronously(lambda: old.chat(cid, turn))
    assert old_gate.wait_reached()
    status, old_token = turn_row(pg, cid, turn)
    assert status == "PROCESSING" and old_token

    terminate_lock_backend(pg)  # the server ends the lock session: the old process loses its lock
    assert wait_for(lambda: old.health() == 500, timeout=20), "the old server kept serving"
    new_gate.hold()
    new = launch(pg, gate=new_gate).wait_serving()  # takes the lock, recovers the turn
    new.register_document()
    retry, retried = asynchronously(lambda: new.chat(cid, turn))
    assert new_gate.wait_reached()
    status, new_token = turn_row(pg, cid, turn)
    assert status == "PROCESSING" and new_token not in (None, old_token)

    old_gate.release()  # the old attempt's answer arrives; its claim is dead
    in_flight.join(timeout=60)
    late = outcome.get("response")
    assert late is not None, f"the response was cut: {outcome}"
    assert late.status_code == 500 and late.json()["error"]["code"] == "INTERNAL_ERROR", late.text
    assert wait_exit(old, timeout=30) == LOCK_EXIT
    assert turn_row(pg, cid, turn) == ("PROCESSING", new_token), "the dead claim touched the live turn"

    new_gate.release()
    retry.join(timeout=60)
    assert retried["response"].status_code == 200
    assert [role for role, _ in role_rows(pg, cid)] == ["USER", "ASSISTANT"]
    invariants(pg, cid)


@requires_postgres
def test_a_request_that_never_ends_cannot_keep_a_server_without_its_lock_alive(
    pdftotext, pg, launch
) -> None:
    grace = 1.5
    held = Gate(launch.gate.directory.parent / "gate-forever")
    proxy = TcpProxy(pg.url.host, pg.url.port)
    proxy.start()
    try:
        held.hold()  # never released: the AI call does not return
        server = launch(pg, gate=held, db_port=proxy.port, lock_timing=(0.2, 1.0, grace)).wait_serving()
        server.register_document()
        cid, turn = server.new_conversation(), new_turn_id()
        request, outcome = asynchronously(lambda: server.chat(cid, turn))
        assert held.wait_reached()
        status, token = turn_row(pg, cid, turn)
        assert status == "PROCESSING" and token

        proxy.stop()
        assert wait_for(lambda: server.health() == 500, timeout=15)
        closed_at = time.monotonic()
        # While it waits for the request: alive, but nothing new is taken.
        assert server.process.poll() is None
        assert server.chat(cid, new_turn_id()).status_code == 500
        assert server.http.get("/api/v1/conversations", headers=headers()).status_code == 500

        code = wait_exit(server, timeout=grace + 15)
        waited = time.monotonic() - closed_at
        assert code == LOCK_EXIT, server.stderr()[-1500:]
        # Neither earlier than the request allowed nor later than the grace period (plus slack
        # for the polling above): the bound holds although the request never finished.
        assert waited < grace + 5, f"the process outlived the grace period: {waited:.1f}s"
        request.join(timeout=30)
        assert "response" not in outcome, "a request that never finished cannot have been answered"
    finally:
        proxy.stop()
    assert lock_is_free(pg)
    assert turn_row(pg, cid, turn) == ("PROCESSING", token)


@requires_postgres
def test_a_client_that_has_gone_does_not_keep_a_server_without_its_lock_alive(
    pdftotext, pg, launch
) -> None:
    held = Gate(launch.gate.directory.parent / "gate-gone")
    proxy = TcpProxy(pg.url.host, pg.url.port)
    proxy.start()
    try:
        held.hold()
        server = launch(pg, gate=held, db_port=proxy.port, lock_timing=(0.2, 1.0, 60.0)).wait_serving()
        server.register_document()
        cid, turn = server.new_conversation(), new_turn_id()
        # The client gives up and closes its connection while the AI is still thinking.
        with pytest.raises(httpx.TransportError):
            httpx.post(
                f"http://127.0.0.1:{server.port}/api/v1/chat",
                headers={**TEST_ADMIN_HEADER, **headers()},
                json={"conversation_id": cid, "turn_id": turn, "query": "dormitory curfew"},
                timeout=0.7,
            )
        assert held.wait_reached()

        proxy.stop()
        assert wait_for(lambda: server.health() == 500, timeout=15)
        assert server.process.poll() is None, "the request is still running in the server"
        # The grace period is a minute; the request ends when the AI does, client or not.
        released_at = time.monotonic()
        held.release()
        assert wait_exit(server, timeout=20) == LOCK_EXIT, server.stderr()[-1500:]
        assert time.monotonic() - released_at < 15
    finally:
        proxy.stop()
    assert lock_is_free(pg)
