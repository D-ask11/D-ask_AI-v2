"""Crash recovery, end to end with real processes — M8-7-2 (ADR-017).

What the earlier suites already prove, and are therefore not repeated here:

    test_postgres_instance_lock.py   the lock, the recovery SQL, ordering, rollback and the
                                     claim-token checks — in one process, against the adapter;
    test_postgres_crash_recovery.py  a server that kills *itself* inside the AI call, a refused
                                     second instance after a SIGKILL, SIGTERM, a lost lock;
    test_postgres_restart_persistence.py
                                     a restart after a *completed* turn (SIGTERM, SIGKILL).

What none of them does, and this file does: a real uvicorn process whose AI call is held
open, a turn observed as PROCESSING **in the database**, that process killed **from outside**
(SIGKILL), and a second real process on the same database that has to put things right and
then serve the same `turn_id` again — all over HTTP, nothing patched in the parent.

    A  SIGKILL while a turn is PROCESSING -> next start recovers it -> same turn_id/query
       completes normally.
    B  a second server on a locked database never listens; it starts once the first has
       stopped *gracefully* (the SIGKILL release is `test_postgres_crash_recovery`).
    C  recovery is idempotent across real restarts: nothing is rewritten the second time.
    D  a claim that died with the killed process cannot complete, fail or release the turn
       that the new process claimed — and cannot disturb it afterwards either.
    E  a start-up recovery that *fails inside the database* (a row lock nobody releases, a
       trigger that raises) stops the server before it listens; nothing is half-recovered,
       no lock or connection is left behind, and the same database recovers on the next start.

Needs `DASK_TEST_DATABASE_URL` (a disposable `*_test` database on a throwaway cluster).
Child processes connect to that database only; nothing here touches the operating (5433) or
the Docker (5432) PostgreSQL service — `pg_support.assert_disposable_target` refuses both.
"""

from __future__ import annotations

import json
import signal
import socket
import subprocess
import sys
import textwrap
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest

from tests_app.conftest import TEST_ADMIN_HEADER
from tests_app.pg_support import requires_postgres
from tests_app.test_m2_e2e import CURFEW, headers, pdftotext  # noqa: F401
from tests_app.test_postgres_api_integration import (
    admin,  # noqa: F401 - module fixtures shared with the integration tests
    connections_of_service,
    pg,  # noqa: F401
    url_with_password,
)
from tests_app.test_postgres_crash_recovery import CHILD_PASSWORD, free_port
from tests_app.test_postgres_instance_lock import (
    instance_lock_holder_pid,
    turn_row,
    wait_for,
)
from tests_app.test_postgres_restart_persistence import dump
from tests_app.turns import new_turn_id

ROOT = Path(__file__).resolve().parents[1]
QUESTION = "dormitory curfew"
T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)

# A real uvicorn process over the real application. Its two fakes are the external boundaries
# the whole suite fakes (the embedding model, the LLM). The LLM is *held open* while the file
# `<gate>/hold` exists: it appends a line to `<gate>/calls`, touches `<gate>/reached`, and
# waits until the test removes `hold`. A kill during that wait is a kill mid-request.
SERVER = textwrap.dedent(
    """
    import json, os, sys, time
    config = json.loads(sys.argv[1])
    sys.path[:0] = [config["root"], config["src"]]
    import uvicorn
    from dask.api import app as app_module
    from dask.api.app import create_openai_app
    from dask.composition_root import wiring
    from tests_app.test_api_v1 import HashEmbedding, ScriptedLLM
    from tests_app.test_m2_e2e import e2e_settings

    gate = config["gate"]

    class HeldLLM(ScriptedLLM):
        def generate(self, prompt):
            with open(os.path.join(gate, "calls"), "a") as handle:
                handle.write("call\\n")
            if os.path.exists(os.path.join(gate, "hold")):
                open(os.path.join(gate, "reached"), "w").close()
                deadline = time.monotonic() + 120
                while os.path.exists(os.path.join(gate, "hold")) and time.monotonic() < deadline:
                    time.sleep(0.02)
            return super().generate(prompt)

    wiring.build_embedding = lambda settings: HashEmbedding()
    app_module.build_openai_llm = lambda settings: HeldLLM()
    if config.get("lock_timing"):  # (interval, check timeout, loss grace) in seconds
        interval, check_timeout, grace = config["lock_timing"]
        wiring.INSTANCE_LOCK_CHECK_INTERVAL_SECONDS = interval
        wiring.INSTANCE_LOCK_CHECK_TIMEOUT_SECONDS = check_timeout
        wiring.INSTANCE_LOCK_LOSS_GRACE_SECONDS = grace
    settings = e2e_settings(
        conversation_store="postgres",
        database_url=config["url"],
        database_lock_timeout_ms=config["lock_timeout_ms"],
        **({"log_level": config["log_level"]} if config.get("log_level") else {}),
    )
    uvicorn.run(lambda: create_openai_app(settings), factory=True, host="127.0.0.1",
                port=config["port"], log_level="warning")
    """
)


def child_url(pg_engine, *, db_port: int | None = None, db_user: str | None = None) -> str:
    """The URL a server process connects with: the test database, the child password, optionally
    another port (a proxy) or another role."""
    url = pg_engine.url.set(password=CHILD_PASSWORD)
    if db_port is not None:
        url = url.set(port=db_port)
    if db_user is not None:
        url = url.set(username=db_user)
    return url.render_as_string(hide_password=False)


class Gate:
    """The files through which the test talks to the AI inside a server process."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        directory.mkdir(parents=True, exist_ok=True)

    def hold(self) -> None:
        (self.directory / "reached").unlink(missing_ok=True)
        (self.directory / "hold").touch()

    def release(self) -> None:
        (self.directory / "hold").unlink(missing_ok=True)

    def wait_reached(self, timeout: float = 60) -> bool:
        return wait_for(lambda: (self.directory / "reached").exists(), timeout=timeout)

    @property
    def calls(self) -> int:
        path = self.directory / "calls"
        return len(path.read_text().splitlines()) if path.exists() else 0


class Live:
    """One uvicorn process on the test database. Always stopped, whatever the test does."""

    def __init__(
        self,
        pg_engine,
        gate: Gate,
        *,
        lock_timeout_ms: int = 5000,
        db_port: int | None = None,
        db_user: str | None = None,
        log_level: str | None = None,
        lock_timing: tuple[float, float, float] | None = None,
    ) -> None:
        self.gate = gate
        self.port = free_port()
        config = {
            "url": child_url(pg_engine, db_port=db_port, db_user=db_user),
            "log_level": log_level,
            "lock_timing": lock_timing,
            "root": str(ROOT),
            "src": str(ROOT / "src"),
            "port": self.port,
            "gate": str(gate.directory),
            "lock_timeout_ms": lock_timeout_ms,
        }
        self.process = subprocess.Popen(
            [sys.executable, "-I", "-c", SERVER, json.dumps(config)],
            cwd=ROOT,
            env={"PATH": "/usr/bin:/bin"},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.http = httpx.Client(
            base_url=f"http://127.0.0.1:{self.port}", timeout=30, headers=TEST_ADMIN_HEADER
        )

    # -- life cycle
    def health(self) -> int | None:
        try:
            return httpx.get(f"http://127.0.0.1:{self.port}/health", timeout=1).status_code
        except httpx.TransportError:
            return None

    def wait_serving(self, timeout: float = 90) -> "Live":
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise AssertionError(f"the server exited ({self.process.returncode}): {self.stderr()}")
            if self.health() == 200:
                return self
            time.sleep(0.1)
        raise AssertionError("the server never became healthy")

    def wait_refused(self, timeout: float = 90) -> int:
        """Wait for the process to end on its own; it must never have answered anyone.

        Polled both on the HTTP level and on a bare TCP connect, so "never accepted a
        request" does not rest on /health alone.
        """
        deadline = time.monotonic() + timeout
        while self.process.poll() is None:
            assert time.monotonic() < deadline, "the refused server is still running"
            assert self.health() is None, "a refused server answered /health"
            with socket.socket() as probe:
                probe.settimeout(0.2)
                assert probe.connect_ex(("127.0.0.1", self.port)) != 0, "a refused server accepted a connection"
            time.sleep(0.05)
        return self.process.returncode

    def stop(self, sig: int) -> int:
        self.process.send_signal(sig)
        try:
            return self.process.wait(timeout=60)
        finally:
            self.close()

    def stderr(self) -> str:
        return "<still running>" if self.process.poll() is None else self.process.stderr.read()

    def close(self) -> None:
        self.http.close()
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=30)
        for stream in (self.process.stdout, self.process.stderr):
            if stream is not None:
                stream.close()

    # -- the product surface, over HTTP only
    def register_document(self) -> None:
        response = self.http.post(
            "/api/v1/documents",
            data={"title": CURFEW["title"]},
            files={"file": (CURFEW["source_name"], CURFEW["content"], "application/pdf")},
        )
        assert response.status_code == 201, response.text

    def new_conversation(self) -> str:
        response = self.http.post("/api/v1/conversations", headers=headers())
        assert response.status_code == 201, response.text
        return response.json()["conversation_id"]

    def chat(self, cid: str, turn: str, query: str = QUESTION) -> httpx.Response:
        return self.http.post(
            "/api/v1/chat", headers=headers(), json={"conversation_id": cid, "turn_id": turn, "query": query}
        )


@pytest.fixture
def launch(tmp_path):
    started: list[Live] = []
    gate = Gate(tmp_path / "gate")

    def start(pg_engine, *, gate: Gate | None = None, **options) -> Live:
        live = Live(pg_engine, gate or start.gate, **options)
        started.append(live)
        return live

    start.gate = gate
    yield start
    for live in started:
        live.close()


# --------------------------------------------------------------------- helpers


def asynchronously(call) -> tuple[threading.Thread, dict]:
    """Run `call` in a thread; the outcome is a response or the transport error that ended it."""
    outcome: dict = {}

    def run() -> None:
        try:
            outcome["response"] = call()
        except httpx.TransportError as error:
            outcome["error"] = error

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, outcome


def lock_is_free(pg) -> bool:
    return wait_for(lambda: instance_lock_holder_pid(pg) is None, timeout=15)


def role_rows(pg, cid: str) -> list[tuple[str, str]]:
    from sqlalchemy import text

    with pg.connect() as connection:
        return [
            tuple(row)
            for row in connection.execute(
                text("SELECT role, message_id FROM messages WHERE conversation_id = :c ORDER BY sequence"),
                {"c": cid},
            )
        ]


def kill_while_processing(pg, launch) -> dict:
    """A real server, a turn held open inside the AI, the turn seen as PROCESSING, then SIGKILL.

    Returns what the dead process left behind, read from the database — never assumed.
    """
    gate: Gate = launch.gate
    gate.hold()
    first = launch(pg).wait_serving()
    first.register_document()
    cid = first.new_conversation()
    turn = new_turn_id()
    thread, outcome = asynchronously(lambda: first.chat(cid, turn))

    assert gate.wait_reached(), f"the AI call was never reached: {first.stderr()}"
    status, token = turn_row(pg, cid, turn)
    assert status == "PROCESSING" and token, "the turn must be PROCESSING under a claim while the AI runs"
    assert [role for role, _ in role_rows(pg, cid)] == ["USER"]
    holder = instance_lock_holder_pid(pg)
    assert holder is not None
    left = dump(pg, cid)

    assert first.stop(signal.SIGKILL) == -signal.SIGKILL  # no shutdown code ran at all
    thread.join(timeout=30)
    assert "response" not in outcome, "the killed server must not have answered"
    assert "error" in outcome, "the in-flight request must end in a transport error"
    assert lock_is_free(pg), "the killed server kept the instance lock"
    assert dump(pg, cid) == left, "a kill must not change anything by itself"
    return {"cid": cid, "turn": turn, "token": token, "left": left, "user_message_id": role_rows(pg, cid)[0][1]}


# ----------------------------------------------------- A: SIGKILL while PROCESSING


@requires_postgres
def test_a_server_killed_while_a_turn_is_processing_is_recovered_and_the_same_turn_completes(
    pdftotext, pg, launch
) -> None:
    crashed = kill_while_processing(pg, launch)
    cid, turn = crashed["cid"], crashed["turn"]
    gate: Gate = launch.gate
    assert gate.calls == 1

    # The state the dead process left: PROCESSING with a claim, one USER message, no answer.
    assert turn_row(pg, cid, turn) == ("PROCESSING", crashed["token"])
    assert [role for role, _ in role_rows(pg, cid)] == ["USER"]

    # A new process on the same database. Its listening socket exists only after recovery.
    gate.release()
    second = launch(pg).wait_serving()
    assert turn_row(pg, cid, turn) == ("FAILED", None), "recovery must precede the first request"
    after_recovery = dump(pg, cid)
    # Only turns.status/claim_token changed; the USER message is kept, no ASSISTANT exists.
    assert after_recovery["messages"] == crashed["left"]["messages"]
    assert after_recovery["conversations"] == crashed["left"]["conversations"]
    assert after_recovery["citation_snapshots"] == []
    assert [role for role, _ in role_rows(pg, cid)] == ["USER"]
    assert gate.calls == 1, "recovery must not run the AI"

    # Same turn_id, same query: processed normally, once, with the original USER message.
    second.register_document()  # the document registry is in-process
    retry = second.chat(cid, turn)
    assert retry.status_code == 200, retry.text
    assert retry.json()["result_type"] == "GROUNDED_ANSWER" and retry.json()["citations"]
    assert turn_row(pg, cid, turn) == ("COMPLETED", None)
    rows = role_rows(pg, cid)
    assert [role for role, _ in rows] == ["USER", "ASSISTANT"]
    assert rows[0][1] == crashed["user_message_id"], "the retry must reuse the stored question"
    assert gate.calls == 2, "exactly one more AI execution for the retry"

    # A replay is the stored answer and runs nothing.
    replay = second.chat(cid, turn)
    assert replay.status_code == 200 and replay.json() == retry.json()
    assert gate.calls == 2 and role_rows(pg, cid) == rows


# --------------------------------------------- B: a second server is kept out


@requires_postgres
def test_a_second_server_never_listens_while_the_first_holds_the_lock_and_starts_after_it_stops(
    pdftotext, pg, launch
) -> None:
    first = launch(pg).wait_serving()
    holder = instance_lock_holder_pid(pg)
    assert holder is not None
    first.register_document()
    cid = first.new_conversation()
    live_turn = new_turn_id()
    launch.gate.hold()  # a turn of the *first* instance in flight: it is not an orphan
    thread, outcome = asynchronously(lambda: first.chat(cid, live_turn))
    assert launch.gate.wait_reached()
    status, token = turn_row(pg, cid, live_turn)
    assert status == "PROCESSING" and token
    before = dump(pg, cid)

    second = launch(pg)
    code = second.wait_refused()
    assert code != 0, "a refused instance must not look like a clean exit to the supervisor"
    log = second.stderr()
    assert "another process holds the conversation-store instance lock" in log
    assert CHILD_PASSWORD not in log
    # The first instance is untouched: same lock holder, same claim, still serving.
    assert instance_lock_holder_pid(pg) == holder
    assert turn_row(pg, cid, live_turn) == ("PROCESSING", token), "a refused start must not recover a live turn"
    assert dump(pg, cid) == before
    assert first.health() == 200

    # The first instance finishes its turn, then stops *gracefully*; only then may a new one start.
    launch.gate.release()
    thread.join(timeout=60)
    assert outcome["response"].status_code == 200
    assert first.stop(signal.SIGTERM) in (0, -signal.SIGTERM)
    assert lock_is_free(pg)
    assert wait_for(lambda: connections_of_service(pg) == 0)

    third = launch(pg).wait_serving()
    assert instance_lock_holder_pid(pg) is not None and instance_lock_holder_pid(pg) != holder
    assert turn_row(pg, cid, live_turn) == ("COMPLETED", None)
    assert third.health() == 200


# ------------------------------------------------------ C: recovery is idempotent


@requires_postgres
def test_recovery_does_not_touch_an_already_recovered_turn_on_later_restarts(
    pdftotext, pg, launch
) -> None:
    crashed = kill_while_processing(pg, launch)
    cid, turn = crashed["cid"], crashed["turn"]
    launch.gate.release()

    recovered = launch(pg).wait_serving()
    assert turn_row(pg, cid, turn) == ("FAILED", None)
    stable = dump(pg, cid)

    # Restart twice more: once gracefully, once by SIGKILL. Nothing may be rewritten.
    assert recovered.stop(signal.SIGTERM) in (0, -signal.SIGTERM)
    assert lock_is_free(pg)
    assert dump(pg, cid) == stable, "a normal stop rewrote a recovered turn"

    again = launch(pg).wait_serving()
    assert dump(pg, cid) == stable, "the second start-up changed an already recovered turn"
    assert again.stop(signal.SIGKILL) == -signal.SIGKILL
    assert lock_is_free(pg)

    launch(pg).wait_serving()
    assert dump(pg, cid) == stable, "the third start-up changed an already recovered turn"
    assert [role for role, _ in role_rows(pg, cid)] == ["USER"]


# ----------------------------------------------------------- D: a stale claim


@requires_postgres
def test_a_claim_that_died_with_the_killed_process_cannot_touch_the_turn_the_next_one_claimed(
    pdftotext, pg, launch
) -> None:
    from dask.conversation.errors import TurnClaimLost
    from dask.conversation.models import AssistantResult, Message, MessageRole, ResultType
    from dask.infrastructure.persistence.postgres_conversations import (
        PostgresConversationRepository,
        create_conversation_engine,
    )

    crashed = kill_while_processing(pg, launch)
    cid, turn, old = crashed["cid"], crashed["turn"], crashed["token"]
    gate: Gate = launch.gate

    # The new process recovers the turn and, on the retry, claims it again — held open in the AI.
    gate.release()
    second = launch(pg).wait_serving()
    second.register_document()
    gate.hold()
    thread, outcome = asynchronously(lambda: second.chat(cid, turn))
    assert gate.wait_reached()
    status, new = turn_row(pg, cid, turn)
    assert status == "PROCESSING" and new and new != old, "the retry must hold a fresh claim"
    live = dump(pg, cid)

    # The dead attempt's claim, presented late (what a lingering attempt would do).
    engine = create_conversation_engine(url_with_password(pg, CHILD_PASSWORD), pool_size=2, max_overflow=0)
    try:
        repo = PostgresConversationRepository(engine)
        late = Message(
            "a-stale", MessageRole.ASSISTANT, "늦은 답변", T0,
            reply_to=crashed["user_message_id"], result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE),
        )
        with pytest.raises(TurnClaimLost):
            repo.complete_turn(cid, turn, late, old)
        repo.fail_turn(cid, turn, old)  # a stale release changes nothing
        assert turn_row(pg, cid, turn) == ("PROCESSING", new), "a stale claim changed the live turn"
        assert dump(pg, cid) == live
        assert [role for role, _ in role_rows(pg, cid)] == ["USER"]

        # The live attempt is not disturbed: it completes, and stores exactly one answer.
        gate.release()
        thread.join(timeout=60)
        response = outcome["response"]
        assert response.status_code == 200, response.text
        assert turn_row(pg, cid, turn) == ("COMPLETED", None)
        rows = role_rows(pg, cid)
        assert [role for role, _ in rows] == ["USER", "ASSISTANT"]
        stored = dump(pg, cid)

        # Even after completion the old claim can neither store a second answer nor undo this one.
        with pytest.raises(TurnClaimLost):
            repo.complete_turn(cid, turn, late, old)
        repo.fail_turn(cid, turn, old)
        assert dump(pg, cid) == stored
    finally:
        engine.dispose()
    replay = second.chat(cid, turn)
    assert replay.status_code == 200 and replay.json() == response.json()


# --------------------------------- E: a failing start-up recovery refuses to start

TRIGGER_FAULT = [
    "CREATE FUNCTION fail_recovery() RETURNS trigger LANGUAGE plpgsql AS"
    " $$ BEGIN RAISE EXCEPTION 'injected recovery fault' USING ERRCODE = 'XX000'; END $$",
    "CREATE TRIGGER fail_recovery BEFORE UPDATE ON turns FOR EACH ROW EXECUTE FUNCTION fail_recovery()",
]
TRIGGER_CLEANUP = ["DROP TRIGGER IF EXISTS fail_recovery ON turns", "DROP FUNCTION IF EXISTS fail_recovery()"]


@requires_postgres
@pytest.mark.parametrize("fault", ["row-lock-held", "update-raises"])
def test_a_start_up_recovery_that_fails_in_the_database_stops_the_server_before_it_listens(
    pdftotext, pg, launch, fault: str
) -> None:
    from sqlalchemy import text

    crashed = kill_while_processing(pg, launch)
    cid, turn, token = crashed["cid"], crashed["turn"], crashed["token"]
    launch.gate.release()
    before = dump(pg, cid)

    blocker = None
    if fault == "row-lock-held":
        # A session that holds the conversation row and never lets go: the recovery
        # transaction waits for it and is cut off by the engine's lock_timeout.
        blocker = pg.connect()
        blocker.execute(text("BEGIN"))
        blocker.execute(text("SELECT 1 FROM conversations WHERE conversation_id = :c FOR UPDATE"), {"c": cid})
    else:
        with pg.begin() as connection:
            for statement in TRIGGER_FAULT:
                connection.execute(text(statement))
    try:
        refused = launch(pg, lock_timeout_ms=700)
        code = refused.wait_refused()
        log = refused.stderr()
    finally:
        if blocker is not None:
            blocker.rollback()
            blocker.close()
        else:
            with pg.begin() as connection:
                for statement in TRIGGER_CLEANUP:
                    connection.execute(text(statement))

    assert code != 0, "a server whose recovery failed must not exit cleanly"
    assert CHILD_PASSWORD not in log and token not in log, "the failure must not leak a credential or a claim"
    # Nothing was half-recovered, and no lock or connection outlived the refused start.
    assert turn_row(pg, cid, turn) == ("PROCESSING", token)
    assert dump(pg, cid) == before
    assert lock_is_free(pg)
    assert wait_for(lambda: connections_of_service(pg) == 0)

    # With the fault gone, the same database starts and recovers.
    healthy = launch(pg).wait_serving()
    assert turn_row(pg, cid, turn) == ("FAILED", None)
    assert healthy.health() == 200
