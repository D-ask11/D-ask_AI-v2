"""Single-instance lock, start-up recovery and fail-closed behaviour — ADR-017 (R2′), M8-6.

Three layers, each tested where it can actually fail:

    InstanceLock / InstanceLockMonitor   a real advisory lock on a real connection; loss
                                         is produced the way it happens — the server
                                         ends the backend (`pg_terminate_backend`)
    recover_orphaned_turns               real rows, real transactions, real lock waits
    the assembly                         `create_openai_app` over the disposable database:
                                         what runs in which order, and what a refusal
                                         leaves behind

Processes that really die, listen and exit are in `test_postgres_crash_recovery.py`.

Needs `DASK_TEST_DATABASE_URL` (a disposable `*_test` database); the pure-Python parts
(the gate, the middleware, the unit file) run without it.
"""

from __future__ import annotations

import re
import threading
import time
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from dask.api.app import create_openai_app
from dask.api.serving import ServingGateMiddleware
from dask.composition_root import Settings, wiring
from dask.composition_root.serving_gate import ServingGate
from dask.composition_root.wiring import build_conversation_store
from dask.conversation.errors import TurnClaimLost
from dask.conversation.models import (
    AssistantResult,
    ClaimOutcome,
    Conversation,
    Message,
    MessageRole,
    ResultType,
    TurnStatus,
)
from dask.errors import FailedComponent, SystemFailure
from tests_app import pg_support
from tests_app.pg_support import requires_postgres
from tests_app.test_conversation_concurrency import WAIT, Gate, Worker
from tests_app.test_postgres_api_integration import (
    admin,  # noqa: F401 - module fixtures shared with the integration tests
    assert_error_code,
    chat,
    connections_of_service,
    make_settings,
    pg,  # noqa: F401
    ready,
    running,
)
from tests_app.test_api_v1 import ScriptedLLM
from tests_app.test_m2_e2e import (  # noqa: F401
    pdftotext,
    providers,
    start_conversation,
)
from tests_app.turns import new_turn_id

ROOT = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 10, 14, 9, 0, tzinfo=timezone.utc)
PASSWORD = "pw-SECRET-4711"

sa = pytest.importorskip("sqlalchemy")
pytest.importorskip("psycopg")
from sqlalchemy import text  # noqa: E402

from dask.infrastructure.persistence import postgres_conversations as pgc  # noqa: E402
from dask.infrastructure.persistence import postgres_recovery as recovery  # noqa: E402
from dask.infrastructure.persistence.postgres_conversations import (  # noqa: E402
    PostgresConversationRepository,
    create_conversation_engine,
)
from dask.infrastructure.persistence.postgres_instance_lock import (  # noqa: E402
    INSTANCE_LOCK_KEYS,
    InstanceLock,
    InstanceLockMonitor,
    InstanceLockUnavailable,
    instance_lock_holder_pid,
)
from dask.infrastructure.persistence.postgres_recovery import recover_orphaned_turns  # noqa: E402

# ------------------------------------------------------------------ plumbing


@pytest.fixture
def app_engine(pg) -> Iterator[object]:
    """An engine like the service's, on its own pool (the admin engine is the test's)."""
    engine = create_conversation_engine(
        pg.url.render_as_string(hide_password=False), pool_size=3, max_overflow=0, lock_timeout_ms=1000
    )
    yield engine
    engine.dispose()


@pytest.fixture
def lock_free(pg) -> Iterator[None]:
    """No lock session may outlive a test: the next one could not start."""
    assert instance_lock_holder_pid(pg) is None, "a previous test leaked the instance lock"
    yield
    deadline = time.monotonic() + 5
    while instance_lock_holder_pid(pg) is not None and time.monotonic() < deadline:
        time.sleep(0.05)
    assert instance_lock_holder_pid(pg) is None, "this test leaked the instance lock"


def q(mid: str, content: str = "질문") -> Message:
    return Message(mid, MessageRole.USER, content, T0)


def strand(engine, cid: str, turn: str, token: str, *, mid: str | None = None) -> None:
    """A conversation whose `turn` is PROCESSING under `token` — what a dead process leaves."""
    repo = PostgresConversationRepository(engine)
    if repo.get(cid) is None:
        repo.create(Conversation(cid, "owner-1", T0))
    claim = repo.begin_turn(cid, turn, q(mid or f"m-{turn}"), token)
    assert claim is not None and claim.outcome is ClaimOutcome.STARTED


def turn_row(engine, cid: str, turn: str) -> tuple[str, str | None]:
    with engine.connect() as connection:
        return tuple(
            connection.execute(
                text("SELECT status, claim_token FROM turns WHERE conversation_id = :c AND turn_id = :t"),
                {"c": cid, "t": turn},
            ).one()
        )


def role_counts(engine, cid: str) -> dict[str, int]:
    with engine.connect() as connection:
        rows = connection.execute(
            text("SELECT role, count(*) FROM messages WHERE conversation_id = :c GROUP BY role"),
            {"c": cid},
        ).all()
    return {role: n for role, n in rows}


def terminate_lock_backend(engine) -> None:
    """End the lock session from the server side — what a failover or an admin does."""
    with engine.begin() as connection:
        connection.execute(
            text(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE application_name = 'dask-instance-lock'"
            )
        )


def wait_for(predicate, timeout: float = WAIT, interval: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


# ======================================================== 1. the lock itself


@requires_postgres
def test_the_lock_is_exclusive_and_the_second_holder_is_refused_without_waiting(
    pg, app_engine, lock_free
) -> None:
    held = InstanceLock.acquire(app_engine)
    try:
        assert held.verify() is True
        assert instance_lock_holder_pid(pg) is not None
        started = time.monotonic()
        with pytest.raises(InstanceLockUnavailable, match="another process holds"):
            InstanceLock.acquire(app_engine)
        assert time.monotonic() - started < 3, "pg_try_advisory_lock must never queue"
    finally:
        held.release()
    # Released by closing the session; the next instance can start.
    assert wait_for(lambda: instance_lock_holder_pid(pg) is None)
    again = InstanceLock.acquire(app_engine)
    again.release()


@requires_postgres
def test_release_is_idempotent_and_a_released_lock_is_not_held(pg, app_engine, lock_free) -> None:
    held = InstanceLock.acquire(app_engine)
    held.release()
    held.release()
    assert held.released and held.verify() is False


@requires_postgres
def test_the_lock_uses_a_dedicated_connection_outside_the_pool(pg, app_engine, lock_free) -> None:
    held = InstanceLock.acquire(app_engine)
    try:
        assert app_engine.pool.checkedout() == 0, "the lock connection must not be a pooled one"
        with pg.connect() as connection:
            names = [
                row[0]
                for row in connection.execute(
                    text("SELECT application_name FROM pg_stat_activity WHERE application_name LIKE 'dask-%'")
                )
            ]
        assert names.count("dask-instance-lock") == 1
        # Pool churn cannot touch it: dispose every pooled connection, the lock is still held.
        app_engine.dispose()
        assert held.verify() is True
    finally:
        held.release()


@requires_postgres
def test_the_lock_is_scoped_to_the_database_it_was_taken_in(pg, app_engine, lock_free) -> None:
    held = InstanceLock.acquire(app_engine)
    try:
        with pg.connect() as connection:
            row = connection.execute(
                text(
                    "SELECT database = (SELECT oid FROM pg_database WHERE datname = current_database()),"
                    " classid::bigint, objid::bigint, objsubid FROM pg_locks WHERE locktype = 'advisory'"
                )
            ).one()
        assert row[0] is True and (row[1], row[2]) == INSTANCE_LOCK_KEYS and row[3] == 2
    finally:
        held.release()


@requires_postgres
def test_a_backend_ended_by_the_server_is_a_lost_lock_not_a_silent_one(pg, app_engine, lock_free) -> None:
    held = InstanceLock.acquire(app_engine)
    try:
        terminate_lock_backend(pg)
        with pytest.raises(Exception):  # the driver's own error: the lock cannot be shown held
            assert held.verify()
        # And the server really did drop it: nothing quietly re-took it on a new session.
        assert wait_for(lambda: instance_lock_holder_pid(pg) is None)
        # Releasing a dead connection must not raise.
        held.release()
    finally:
        held.release()


@requires_postgres
def test_verify_is_false_when_the_session_is_alive_but_no_longer_holds_the_lock(
    pg, app_engine, lock_free
) -> None:
    # The case a bare `SELECT 1` heartbeat would call healthy: the connection answers, the
    # lock is gone (here: released from inside the session; in production: a pooler that
    # moved the statements to another server session).
    held = InstanceLock.acquire(app_engine)
    try:
        with held._connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_unlock(%s, %s)", INSTANCE_LOCK_KEYS)
            assert cursor.fetchone()[0] is True
        assert held.verify() is False
        assert instance_lock_holder_pid(pg) is None
    finally:
        held.release()


@requires_postgres
def test_verify_is_false_when_another_session_holds_the_same_key(pg, app_engine, lock_free) -> None:
    # `pid = pg_backend_pid()` is what makes ownership personal: a lock on the key exists,
    # it just is not this connection's.
    mine = InstanceLock.acquire(app_engine)
    try:
        with mine._connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_unlock(%s, %s)", INSTANCE_LOCK_KEYS)
        usurper = InstanceLock.acquire(app_engine)
        try:
            assert instance_lock_holder_pid(pg) is not None
            assert usurper.verify() is True and mine.verify() is False
        finally:
            usurper.release()
    finally:
        mine.release()


@requires_postgres
def test_a_session_that_silently_lost_the_lock_is_reported_by_the_monitor(
    pg, app_engine, lock_free
) -> None:
    held = InstanceLock.acquire(app_engine)
    lost = Lost()
    monitor = InstanceLockMonitor(held, interval_seconds=0.05, check_timeout_seconds=2, on_lost=lost)
    monitor.start()
    try:
        with held._connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_unlock(%s, %s)", INSTANCE_LOCK_KEYS)
        assert lost.event.wait(WAIT)
        assert lost.reasons == ["lock_not_held"]
    finally:
        monitor.stop()
        held.release()


@requires_postgres
def test_a_grant_that_cannot_be_attributed_to_this_session_is_refused_and_released(
    pg, app_engine, lock_free, monkeypatch
) -> None:
    # What a transaction-mode pooler looks like to this code: the statement that took the
    # lock and the statement that asks about it are not provably one session.
    monkeypatch.setattr(InstanceLock, "verify", lambda self: False)
    with pytest.raises(InstanceLockUnavailable, match="pooler"):
        InstanceLock.acquire(app_engine)
    monkeypatch.undo()
    assert wait_for(lambda: instance_lock_holder_pid(pg) is None), "the half-taken lock was kept"


@requires_postgres
def test_lock_failures_name_the_failure_class_never_the_host_user_or_password(pg, lock_free) -> None:
    unreachable = create_conversation_engine(
        "postgresql+psycopg://svc-user:" + PASSWORD + "@127.0.0.1:9/dask_test"
    )
    try:
        with pytest.raises(InstanceLockUnavailable) as caught:
            InstanceLock.acquire(unreachable, connect_timeout_seconds=1)
    finally:
        unreachable.dispose()
    message = caught.value.message
    assert caught.value.component is FailedComponent.DATABASE
    assert PASSWORD not in message and "svc-user" not in message and "127.0.0.1" not in message
    assert caught.value.__cause__ is None and caught.value.__suppress_context__ is True


# ============================================================ 2. the monitor


class Lost:
    def __init__(self) -> None:
        self.reasons: list[str] = []
        self.event = threading.Event()

    def __call__(self, reason: str) -> None:
        self.reasons.append(reason)
        self.event.set()


@requires_postgres
def test_a_healthy_lock_is_rechecked_and_never_reported_lost(pg, app_engine, lock_free) -> None:
    held = InstanceLock.acquire(app_engine)
    lost = Lost()
    monitor = InstanceLockMonitor(held, interval_seconds=0.05, check_timeout_seconds=2, on_lost=lost)
    first = monitor.last_verified
    monitor.start()
    try:
        assert wait_for(lambda: monitor.last_verified > first), "the monitor never verified the lock"
        time.sleep(0.3)
        assert not lost.event.is_set()
    finally:
        monitor.stop()
        held.release()


@requires_postgres
def test_the_monitor_reports_a_server_side_loss_exactly_once(pg, app_engine, lock_free) -> None:
    held = InstanceLock.acquire(app_engine)
    lost = Lost()
    monitor = InstanceLockMonitor(held, interval_seconds=0.05, check_timeout_seconds=2, on_lost=lost)
    monitor.start()
    try:
        terminate_lock_backend(pg)
        assert lost.event.wait(WAIT), "the lost lock was never noticed"
        time.sleep(0.3)
        assert len(lost.reasons) == 1 and lost.reasons[0].startswith("check_failed")
        # The reason names a class and SQLSTATE, nothing that identifies the server.
        assert "127.0.0.1" not in lost.reasons[0] and "postgres" not in lost.reasons[0]
    finally:
        monitor.stop()
        held.release()


@requires_postgres
def test_a_lock_the_backend_no_longer_holds_is_loss(pg, app_engine, lock_free, monkeypatch) -> None:
    held = InstanceLock.acquire(app_engine)
    lost = Lost()
    monitor = InstanceLockMonitor(held, interval_seconds=0.05, check_timeout_seconds=2, on_lost=lost)
    monkeypatch.setattr(held, "verify", lambda: False)
    monitor.start()
    try:
        assert lost.event.wait(WAIT)
        assert lost.reasons == ["lock_not_held"]
    finally:
        monitor.stop()
        monkeypatch.undo()
        held.release()


@requires_postgres
def test_a_check_that_never_returns_is_loss_and_does_not_hang_the_monitor(
    pg, app_engine, lock_free, monkeypatch
) -> None:
    # A socket that went silent: the query blocks and no error ever arrives.
    held = InstanceLock.acquire(app_engine)
    stuck = threading.Event()
    lost = Lost()
    monitor = InstanceLockMonitor(held, interval_seconds=0.05, check_timeout_seconds=0.2, on_lost=lost)
    monkeypatch.setattr(held, "verify", lambda: stuck.wait(30))
    monitor.start()
    try:
        assert lost.event.wait(5)
        assert lost.reasons == ["check_timed_out"]
    finally:
        stuck.set()
        monitor.stop()
        monkeypatch.undo()
        held.release()


@requires_postgres
def test_stopping_the_monitor_makes_the_expected_disconnect_silent(pg, app_engine, lock_free) -> None:
    held = InstanceLock.acquire(app_engine)
    lost = Lost()
    monitor = InstanceLockMonitor(held, interval_seconds=0.05, check_timeout_seconds=2, on_lost=lost)
    monitor.start()
    monitor.stop()
    held.release()
    time.sleep(0.3)
    assert not lost.event.is_set(), "an orderly shutdown is not a lost lock"


def test_a_monitor_refuses_nonsense_intervals() -> None:
    with pytest.raises(ValueError):
        InstanceLockMonitor(object(), interval_seconds=0, check_timeout_seconds=1, on_lost=print)
    with pytest.raises(ValueError):
        InstanceLockMonitor(object(), interval_seconds=1, check_timeout_seconds=0, on_lost=print)


# ========================================================== 3. the recovery


@requires_postgres
def test_recovery_fails_every_processing_turn_and_touches_nothing_else(pg, app_engine) -> None:
    pg_support.truncate(pg)
    repo = PostgresConversationRepository(app_engine)
    strand(app_engine, "c1", "t1", "tok-1")
    strand(app_engine, "c2", "t2", "tok-2")
    # A completed exchange and a failed turn in the same conversations must stay as they are.
    strand(app_engine, "c1", "t-done", "tok-d", mid="m-done")
    repo.complete_turn(
        "c1", "t-done",
        Message("a-done", MessageRole.ASSISTANT, "답변", T0, reply_to="m-done",
                result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)),
        "tok-d",
    )
    strand(app_engine, "c2", "t-failed", "tok-f", mid="m-failed")
    repo.fail_turn("c2", "t-failed", "tok-f")
    before_messages = {c: role_counts(pg, c) for c in ("c1", "c2")}
    done_row, failed_row = turn_row(pg, "c1", "t-done"), turn_row(pg, "c2", "t-failed")

    report = recover_orphaned_turns(app_engine)

    assert report.turns == 2 and report.conversation_ids == ("c1", "c2")
    assert turn_row(pg, "c1", "t1") == ("FAILED", None)
    assert turn_row(pg, "c2", "t2") == ("FAILED", None)
    assert turn_row(pg, "c1", "t-done") == done_row == ("COMPLETED", None)
    assert turn_row(pg, "c2", "t-failed") == failed_row == ("FAILED", None)
    # The USER messages stay and no ASSISTANT message was invented.
    assert {c: role_counts(pg, c) for c in ("c1", "c2")} == before_messages
    # The stored state is a valid conversation to the domain (rehydrates, invariants hold).
    assert [t.status for t in repo.get("c1").turns] == [TurnStatus.FAILED, TurnStatus.COMPLETED]


@requires_postgres
def test_recovery_is_idempotent(pg, app_engine) -> None:
    pg_support.truncate(pg)
    strand(app_engine, "c1", "t1", "tok-1")
    assert recover_orphaned_turns(app_engine).turns == 1
    again = recover_orphaned_turns(app_engine)
    assert (again.turns, again.conversation_ids) == (0, ())
    assert turn_row(pg, "c1", "t1") == ("FAILED", None)


@requires_postgres
def test_recovery_on_a_database_with_nothing_to_recover_changes_nothing(pg, app_engine) -> None:
    pg_support.truncate(pg)
    assert recover_orphaned_turns(app_engine).turns == 0


@requires_postgres
def test_a_recovered_turn_is_retried_with_its_own_question_and_the_old_claim_is_dead(
    pg, app_engine
) -> None:
    pg_support.truncate(pg)
    repo = PostgresConversationRepository(app_engine)
    strand(app_engine, "c1", "t1", "tok-old")
    recover_orphaned_turns(app_engine)

    # The attempt that "died" turns out to be alive: it cannot complete, and stores nothing.
    answer = Message("a1", MessageRole.ASSISTANT, "늦은 답변", T0, reply_to="m-t1",
                     result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE))
    with pytest.raises(TurnClaimLost):
        repo.complete_turn("c1", "t1", answer, "tok-old")
    assert role_counts(pg, "c1") == {"USER": 1}
    assert turn_row(pg, "c1", "t1") == ("FAILED", None)

    # The retry reuses the stored question: no second USER message.
    claim = repo.begin_turn("c1", "t1", q("m-retry", "질문"), "tok-new")
    assert claim.outcome is ClaimOutcome.RESUMED and claim.user_message.message_id == "m-t1"
    assert role_counts(pg, "c1") == {"USER": 1}

    # The old attempt's late release must not clear the new attempt's claim, and its
    # late completion is still refused while the new claim is live.
    repo.fail_turn("c1", "t1", "tok-old")
    assert turn_row(pg, "c1", "t1") == ("PROCESSING", "tok-new")
    with pytest.raises(TurnClaimLost):
        repo.complete_turn("c1", "t1", answer, "tok-old")
    repo.complete_turn(
        "c1", "t1",
        Message("a2", MessageRole.ASSISTANT, "답변", T0, reply_to="m-t1",
                result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)),
        "tok-new",
    )
    assert role_counts(pg, "c1") == {"USER": 1, "ASSISTANT": 1}
    assert turn_row(pg, "c1", "t1") == ("COMPLETED", None)


@requires_postgres
def test_a_recovery_that_cannot_lock_fails_loudly_and_changes_nothing(pg, app_engine) -> None:
    pg_support.truncate(pg)
    strand(app_engine, "c1", "t1", "tok-1")
    strand(app_engine, "c2", "t2", "tok-2")
    blocker = pg.connect()
    try:
        blocker.execute(text("BEGIN"))
        # A stuck session holds the *second* conversation's row; recovery meets it after the
        # first, so a half-applied recovery would show up as c1 already FAILED.
        blocker.execute(text("SELECT 1 FROM conversations WHERE conversation_id = 'c2' FOR UPDATE"))
        with pytest.raises(SystemFailure) as caught:
            recover_orphaned_turns(app_engine)
    finally:
        blocker.rollback()
        blocker.close()
    assert caught.value.component is FailedComponent.DATABASE
    assert "55P03" in caught.value.message, "the lock_timeout is what bounds start-up"
    assert "tok-1" not in caught.value.message and "c1" not in caught.value.message
    assert turn_row(pg, "c1", "t1") == ("PROCESSING", "tok-1")
    assert turn_row(pg, "c2", "t2") == ("PROCESSING", "tok-2")


# ============================================================ 4. the assembly


@requires_postgres
def test_start_up_runs_in_the_order_the_safety_argument_needs(
    pdftotext, providers, pg, lock_free, monkeypatch
) -> None:
    order: list[str] = []

    def spy(owner, name, label):
        original = getattr(owner, name)

        def wrapper(*args, **kwargs):
            order.append(label)
            return original(*args, **kwargs)

        monkeypatch.setattr(owner, name, wrapper)

    spy(pgc, "verify_database_environment", "marker")
    spy(pgc, "verify_schema_revision", "schema")
    spy(InstanceLock, "acquire", "lock")
    spy(recovery, "recover_orphaned_turns", "recover")
    spy(wiring, "build_stack", "stack")

    with running(make_settings("postgres", pg)):
        pass
    # The marker and the schema prove it is the right database *before* anything locks or
    # changes it; recovery follows the lock directly; nothing is loaded or served before.
    assert order == ["marker", "schema", "lock", "recover", "stack"]


def test_the_default_store_takes_no_lock_and_has_no_gate() -> None:
    store = build_conversation_store(Settings())
    assert (store.backend, store.gate) == ("memory", None)


class BlockingLLM(ScriptedLLM):
    """Holds the first generation open so a request is demonstrably in flight."""

    def __init__(self) -> None:
        super().__init__()
        self.gate = Gate()

    def generate(self, prompt: str) -> str:
        result = super().generate(prompt)
        if "contextualized_query" not in result:
            self.gate.hit()
        return result


@requires_postgres
def test_a_second_instance_is_refused_before_it_loads_anything_and_touches_no_turn(
    pdftotext, providers, pg, lock_free, monkeypatch
) -> None:
    llm = providers["llm"] = BlockingLLM()
    with running(make_settings("postgres", pg)) as first:
        ready(first)
        cid = start_conversation(first)
        turn = new_turn_id()
        request = Worker("request", lambda: chat(first, cid, turn_id=turn)).start()
        llm.gate.wait_reached()  # the claim is committed and the AI call is under way
        status, token = turn_row(pg, cid, turn)
        assert status == "PROCESSING" and token

        loaded = []
        monkeypatch.setattr(wiring, "build_stack", lambda *a, **k: loaded.append("stack"))
        with pytest.raises(InstanceLockUnavailable):
            create_openai_app(make_settings("postgres", pg))
        assert loaded == [], "a refused instance must stop before the model load"
        # The live instance's turn is exactly as it was: same status, same claim.
        assert turn_row(pg, cid, turn) == ("PROCESSING", token)
        assert connections_of_service(pg) >= 1  # the first instance's pool is untouched

        llm.gate.release.set()
        request.join()
        assert request.error is None and request.result.status_code == 200
    assert turn_row(pg, cid, turn) == ("COMPLETED", None)


@requires_postgres
def test_a_start_up_recovery_failure_stops_start_up_and_leaves_no_lock_or_connection(
    pdftotext, providers, pg, lock_free, monkeypatch
) -> None:
    def broken(engine):
        raise SystemFailure(FailedComponent.DATABASE, "conversation store error: OperationalError (SQLSTATE 08006)")

    monkeypatch.setattr(recovery, "recover_orphaned_turns", broken)
    with pytest.raises(SystemFailure):
        create_openai_app(make_settings("postgres", pg))
    assert instance_lock_holder_pid(pg) is None
    assert connections_of_service(pg) == 0


@requires_postgres
def test_an_unmarked_database_is_neither_locked_nor_recovered(
    pdftotext, providers, pg, lock_free
) -> None:
    strand(pg, "c-guard", "t-guard", "tok-guard")
    pg_support.mark_database(pg, None)
    try:
        with pytest.raises(SystemFailure, match="marker"):
            create_openai_app(make_settings("postgres", pg))
    finally:
        pg_support.mark_database(pg, "test")
    assert turn_row(pg, "c-guard", "t-guard") == ("PROCESSING", "tok-guard")
    assert instance_lock_holder_pid(pg) is None


@requires_postgres
def test_a_database_with_an_unsupported_schema_revision_is_neither_locked_nor_recovered(
    pdftotext, providers, pg, lock_free
) -> None:
    strand(pg, "c-guard", "t-guard", "tok-guard")
    with pg.begin() as connection:
        connection.execute(text("UPDATE alembic_version SET version_num = '0000'"))
    try:
        with pytest.raises(SystemFailure, match="revision"):
            create_openai_app(make_settings("postgres", pg))
    finally:
        with pg.begin() as connection:
            connection.execute(
                text("UPDATE alembic_version SET version_num = :v"), {"v": pg_support.head_revision()}
            )
    assert turn_row(pg, "c-guard", "t-guard") == ("PROCESSING", "tok-guard")
    assert instance_lock_holder_pid(pg) is None


@requires_postgres
def test_shutdown_releases_the_instance_lock_after_the_pool(
    pdftotext, providers, pg, lock_free, monkeypatch
) -> None:
    from sqlalchemy.engine import Engine

    order: list[str] = []
    dispose, release = Engine.dispose, InstanceLock.release
    monkeypatch.setattr(Engine, "dispose", lambda self, *a, **k: (order.append("dispose"), dispose(self, *a, **k))[1])
    monkeypatch.setattr(InstanceLock, "release", lambda self: (order.append("release"), release(self))[1])
    with running(make_settings("postgres", pg)) as client:
        ready(client)
        assert instance_lock_holder_pid(pg) is not None
        order.clear()
    assert order == ["dispose", "release"]
    assert instance_lock_holder_pid(pg) is None and connections_of_service(pg) == 0


# ======================================================= 5. fail-closed at loss


@pytest.fixture
def fast_monitor(monkeypatch):
    """Quick detection, and a recorder instead of a process exit."""
    ended: list[tuple[int, float]] = []
    exited = threading.Event()
    monkeypatch.setattr(wiring, "INSTANCE_LOCK_CHECK_INTERVAL_SECONDS", 0.05)
    monkeypatch.setattr(wiring, "INSTANCE_LOCK_CHECK_TIMEOUT_SECONDS", 2.0)
    monkeypatch.setattr(wiring, "INSTANCE_LOCK_LOSS_GRACE_SECONDS", 5.0)

    def record(code: int) -> None:
        ended.append((code, time.monotonic()))
        exited.set()

    monkeypatch.setattr(wiring, "_terminate_process", record)
    return ended, exited


@requires_postgres
def test_a_lost_lock_refuses_every_request_and_ends_the_process_with_a_restartable_exit(
    pdftotext, providers, pg, lock_free, fast_monitor
) -> None:
    ended, exited = fast_monitor
    with running(make_settings("postgres", pg)) as client:
        ready(client)
        cid = start_conversation(client)
        assert chat(client, cid).status_code == 200
        assert client.get("/health").status_code == 200

        terminate_lock_backend(pg)
        assert exited.wait(WAIT), "the process was never told to end"

        # /health alone failing is not the whole answer: the work routes refuse too.
        assert_error_code(client.get("/health"), 500, "INTERNAL_ERROR")
        assert_error_code(chat(client, cid), 500, "INTERNAL_ERROR")
        listing = client.get("/api/v1/conversations", headers={"X-Owner-Id": "someone"})
        assert listing.status_code == 500
    assert [code for code, _ in ended] == [wiring.LOCK_LOST_EXIT_CODE] == [75]
    # A refusal says nothing about the database.
    assert "lock" not in client.get("/health").text.lower()


@requires_postgres
def test_requests_already_running_when_the_lock_is_lost_may_finish_before_the_process_ends(
    pdftotext, providers, pg, lock_free, fast_monitor
) -> None:
    ended, exited = fast_monitor
    llm = providers["llm"] = BlockingLLM()
    with running(make_settings("postgres", pg)) as client:
        ready(client)
        cid = start_conversation(client)
        turn = new_turn_id()
        request = Worker("request", lambda: chat(client, cid, turn_id=turn)).start()
        llm.gate.wait_reached()

        terminate_lock_backend(pg)
        assert wait_for(lambda: client.get("/health").status_code == 500), "the gate never closed"
        # New work is refused, the running request is still counted, and the process stays up.
        assert not exited.wait(0.5), "the process ended while a request was still running"

        llm.gate.release.set()
        request.join()
        assert request.error is None and request.result.status_code == 200
        assert exited.wait(WAIT), "the process did not end once the last request finished"
    assert ended[0][0] == 75
    assert turn_row(pg, cid, turn) == ("COMPLETED", None)


@requires_postgres
def test_a_process_that_lost_its_lock_cannot_corrupt_a_turn_the_next_instance_recovered(
    pg, app_engine
) -> None:
    # The safety net behind the lock: even if two instances overlap for a moment (a lock
    # lost and not yet noticed), the claim token alone keeps an answer from being stored
    # twice. This is the case ADR-017 §10 accepts as "wasted AI execution, no corruption".
    pg_support.truncate(pg)
    repo = PostgresConversationRepository(app_engine)
    strand(app_engine, "c1", "t1", "tok-first-instance")
    recover_orphaned_turns(app_engine)  # the second instance starts and recovers
    claim = repo.begin_turn("c1", "t1", q("m-x"), "tok-second-instance")
    result = AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)
    with pytest.raises(TurnClaimLost):  # the first instance finally answers
        repo.complete_turn("c1", "t1", Message("a-late", MessageRole.ASSISTANT, "x", T0,
                                               reply_to=claim.user_message.message_id, result=result),
                           "tok-first-instance")
    repo.complete_turn("c1", "t1", Message("a-ok", MessageRole.ASSISTANT, "y", T0,
                                           reply_to=claim.user_message.message_id, result=result),
                       "tok-second-instance")
    assert role_counts(pg, "c1") == {"USER": 1, "ASSISTANT": 1}


# =========================================================== 6. the gate itself


def test_the_gate_counts_requests_and_a_closed_gate_never_reopens() -> None:
    gate = ServingGate()
    assert gate.is_open and gate.try_enter() and gate.try_enter() and gate.in_flight == 2
    gate.close()
    assert not gate.is_open and gate.try_enter() is False and gate.in_flight == 2
    gate.close()  # idempotent
    assert gate.wait_drained(0.05) is False
    gate.leave()
    gate.leave()
    assert gate.wait_drained(0.05) is True and gate.in_flight == 0
    assert gate.try_enter() is False


def test_waiting_for_the_drain_returns_as_soon_as_the_last_request_leaves() -> None:
    gate = ServingGate()
    gate.try_enter()
    gate.close()
    threading.Timer(0.1, gate.leave).start()
    started = time.monotonic()
    assert gate.wait_drained(10) is True
    assert time.monotonic() - started < 3


def _probe_app(gate: ServingGate) -> TestClient:
    app = FastAPI()

    @app.get("/ping")
    def ping() -> dict:
        return {"in_flight": gate.in_flight}

    app.add_middleware(ServingGateMiddleware, gate=gate)
    return TestClient(app, raise_server_exceptions=False)


def test_the_middleware_serves_while_open_and_refuses_with_the_existing_error_when_closed() -> None:
    gate = ServingGate()
    client = _probe_app(gate)
    assert client.get("/ping").json() == {"in_flight": 1}
    assert gate.in_flight == 0, "a finished request must be counted out"
    gate.close()
    refused = client.get("/ping")
    # No new status code or error code: the contract's own retryable server failure.
    assert refused.status_code == 500 and refused.json()["error"]["code"] == "INTERNAL_ERROR"
    assert gate.in_flight == 0


def test_a_request_that_raises_is_still_counted_out() -> None:
    gate = ServingGate()
    app = FastAPI()

    @app.get("/boom")
    def boom() -> None:
        raise RuntimeError("boom")

    app.add_middleware(ServingGateMiddleware, gate=gate)
    assert TestClient(app, raise_server_exceptions=False).get("/boom").status_code == 500
    assert gate.in_flight == 0


# ============================================== 7. the unit file the exit code meets


UNIT = (ROOT / "deploy" / "systemd" / "dask.service.in").read_text(encoding="utf-8")


def _directive(name: str) -> list[str]:
    return re.findall(rf"^{name}=(.*)$", UNIT, flags=re.MULTILINE)


def test_the_lock_lost_exit_is_a_failure_the_unit_restarts_on() -> None:
    code = wiring.LOCK_LOST_EXIT_CODE
    assert code not in (0,) and 0 < code < 256
    assert _directive("Restart") == ["on-failure"]
    # No directive may reclassify the code as success or forbid the restart.
    for name in ("SuccessExitStatus", "RestartPreventExitStatus", "RestartForceExitStatus"):
        assert _directive(name) == [], f"{name} would change what exit {code} means"
    # Graceful SIGTERM shutdown would *not* be restarted by on-failure — which is why a
    # lost lock exits non-zero itself instead of asking uvicorn to stop.
    assert _directive("KillSignal") == ["SIGTERM"]
    assert int(_directive("RestartSec")[0].rstrip("s")) >= 1
