"""`PostgresConversationRepository` against a real PostgreSQL — M8-4, ADR-016.

What `test_conversation_repository_contract.py` cannot show: behaviour that only
exists because the store is a shared, transactional, out-of-process database.

    * real concurrency (threads on separate pooled connections) — one winner per
      `turn_id`, dense `sequence`, one completion, one delete;
    * the per-conversation row lock — a write queues behind a held lock, a delete
      is ordered against turn writes, other conversations do not contend;
    * rollback — an error anywhere inside a turn operation publishes nothing,
      including a connection killed mid-transaction;
    * delete and retry — cascade, no resurrection, identity reusable;
    * failure reporting — a `SystemFailure(DATABASE)` that leaks neither user
      content nor the connection URL;
    * what the lock protocol does not cover (a writer that bypasses it).

Schedules that matter are forced, not hoped for: a test connection holds the row
lock, and the test waits until PostgreSQL itself reports the worker blocked
(`pg_stat_activity`). No test sleeps for a fixed time to "let a race happen".

Needs `DASK_TEST_DATABASE_URL` (a disposable `*_test` database); skipped without.
"""

from __future__ import annotations

import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator
from datetime import datetime, timezone

import pytest

from dask.conversation.errors import TurnClaimLost
from dask.conversation.models import (
    AssistantResult,
    ClaimOutcome,
    Conversation,
    Message,
    MessageRole,
    ResultSource,
    ResultType,
    TurnStatus,
)
from dask.errors import FailedComponent, SystemFailure
from tests_app import pg_support

sa = pytest.importorskip("sqlalchemy")
pytest.importorskip("psycopg")
from sqlalchemy import text  # noqa: E402

from dask.infrastructure.persistence import postgres_conversations as pgc  # noqa: E402
from dask.infrastructure.persistence.postgres_conversations import (  # noqa: E402
    PostgresConversationRepository,
    create_conversation_engine,
)

pytestmark = pg_support.requires_postgres

T0 = datetime(2026, 10, 14, 9, 0, tzinfo=timezone.utc)
WAIT = 10.0  # a ceiling, not a delay: every wait returns as soon as its condition holds
SOURCE = ResultSource("제목", "n.pdf", "PDF", None, 1, "근거")
GROUNDED = AssistantResult(ResultType.GROUNDED_ANSWER, (SOURCE,))
INSUFFICIENT = AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)


# ----------------------------------------------------------------- fixtures


@pytest.fixture(scope="module")
def engine() -> Iterator[object]:
    yield from pg_support.migrated_engine()


@pytest.fixture
def repo(engine) -> PostgresConversationRepository:
    pg_support.truncate(engine)
    return PostgresConversationRepository(engine)


def q(mid: str, content: str = "질문") -> Message:
    return Message(mid, MessageRole.USER, content, T0)


def a(mid: str, reply_to: str, result: AssistantResult = GROUNDED) -> Message:
    return Message(mid, MessageRole.ASSISTANT, "답변", T0, reply_to=reply_to, result=result)


def make(repo, cid: str = "c1", owner: str = "o1") -> None:
    repo.create(Conversation(cid, owner, T0))


def counts(engine) -> dict[str, int]:
    with engine.connect() as connection:
        return {
            table: connection.execute(text(f"SELECT count(*) FROM {table}")).scalar_one()
            for table in ("conversations", "messages", "turns", "citation_snapshots")
        }


class Worker:
    """Run `fn` on a thread; keep its result or exception."""

    def __init__(self, fn: Callable[[], object]) -> None:
        self.result: object = None
        self.error: BaseException | None = None

        def run() -> None:
            try:
                self.result = fn()
            except BaseException as exc:  # noqa: BLE001 — reported by the test
                self.error = exc

        self._thread = threading.Thread(target=run, daemon=True)
        self._thread.start()

    @property
    def running(self) -> bool:
        return self._thread.is_alive()

    def join(self) -> object:
        self._thread.join(WAIT)
        assert not self._thread.is_alive(), "worker did not finish"
        if self.error is not None:
            raise self.error
        return self.result


def run_all(fns: list[Callable[[], object]]) -> list[Worker]:
    """Start every fn behind a barrier so they reach the store together."""
    barrier = threading.Barrier(len(fns))

    def gated(fn: Callable[[], object]) -> Callable[[], object]:
        def run() -> object:
            barrier.wait(WAIT)
            return fn()

        return run

    workers = [Worker(gated(fn)) for fn in fns]
    for worker in workers:
        worker._thread.join(WAIT)
    return workers


def blocked_on_lock(engine) -> int:
    with engine.connect() as connection:
        return connection.execute(
            text(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                " AND wait_event_type = 'Lock'"
            )
        ).scalar_one()


def wait_until(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + WAIT
    while not condition():
        assert time.monotonic() < deadline, "condition not reached"
        time.sleep(0.01)


class LockHolder:
    """A separate connection that holds a conversation's row lock until released."""

    def __init__(self, engine, conversation_id: str) -> None:
        self._connection = engine.connect()
        self._transaction = self._connection.begin()
        self._connection.execute(
            text("SELECT 1 FROM conversations WHERE conversation_id = :c FOR UPDATE"),
            {"c": conversation_id},
        )

    @property
    def connection(self):
        return self._connection

    def release(self, *, commit: bool = True) -> None:
        (self._transaction.commit if commit else self._transaction.rollback)()
        self._connection.close()


# -------------------------------------------------------------- concurrency


def test_many_claims_of_one_turn_id_start_exactly_once(repo, engine) -> None:
    make(repo)
    n = 16
    workers = run_all(
        [lambda i=i: repo.begin_turn("c1", "t1", q(f"u{i}"), f"k{i}") for i in range(n)]
    )
    claims = [w.join() for w in workers]
    assert Counter(c.outcome for c in claims) == {
        ClaimOutcome.STARTED: 1, ClaimOutcome.IN_PROGRESS: n - 1}
    started = next(c for c in claims if c.outcome is ClaimOutcome.STARTED)
    stored = repo.get("c1")
    assert [m.message_id for m in stored.messages] == [started.user_message.message_id]
    assert stored.turn("t1").claim_token == f"k{started.user_message.message_id[1:]}"
    assert counts(engine)["messages"] == 1
    # every loser was told which question holds the turn — the winner's
    assert {c.user_message.message_id for c in claims} == {started.user_message.message_id}


def test_concurrent_distinct_turns_get_dense_unique_sequences(repo) -> None:
    make(repo)
    n = 12
    workers = run_all(
        [lambda i=i: repo.begin_turn("c1", f"t{i}", q(f"u{i}", f"질문 {i}"), f"k{i}")
         for i in range(n)]
    )
    claims = [w.join() for w in workers]
    assert all(c.outcome is ClaimOutcome.STARTED for c in claims)
    assert sorted(c.user_message.sequence for c in claims) == list(range(1, n + 1))
    stored = repo.get("c1")  # `Conversation(...)` re-validates 1..n and the turn bindings
    assert len(stored.turns) == n
    by_turn = {t.turn_id: t.user_message_id for t in stored.turns}
    assert by_turn == {f"t{i}": f"u{i}" for i in range(n)}


def test_concurrent_completion_of_one_turn_stores_one_answer(repo, engine) -> None:
    make(repo)
    repo.begin_turn("c1", "t1", q("u1"), "k1")
    n = 8
    workers = run_all(
        [lambda i=i: repo.complete_turn("c1", "t1", a(f"a{i}", "u1"), "k1") for i in range(n)]
    )
    outcomes = []
    for worker in workers:
        worker._thread.join(WAIT)
        outcomes.append(worker.error or worker.result)
    stored = [o for o in outcomes if isinstance(o, Message)]
    assert len(stored) == 1
    assert all(isinstance(o, TurnClaimLost) for o in outcomes if o not in stored)
    assert counts(engine)["messages"] == 2
    assert repo.get("c1").turn("t1").status is TurnStatus.COMPLETED


def test_racing_resumes_of_a_failed_turn_resume_exactly_once(repo) -> None:
    make(repo)
    repo.begin_turn("c1", "t1", q("u1"), "k0")
    repo.fail_turn("c1", "t1", "k0")
    n = 8
    claims = [
        w.join()
        for w in run_all([lambda i=i: repo.begin_turn("c1", "t1", q("x"), f"k{i}") for i in range(n)])
    ]
    assert Counter(c.outcome for c in claims) == {
        ClaimOutcome.RESUMED: 1, ClaimOutcome.IN_PROGRESS: n - 1}
    assert len(repo.get("c1").messages) == 1


def test_readers_never_observe_a_half_published_turn(repo) -> None:
    make(repo)
    done = threading.Event()
    errors: list[BaseException] = []

    def read() -> None:
        try:
            while not done.is_set():
                repo.get("c1")  # raises SystemFailure on a state the domain refuses
                repo.list_by_owner("o1")
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    readers = [threading.Thread(target=read, daemon=True) for _ in range(3)]
    for reader in readers:
        reader.start()
    try:
        for i in range(40):
            assert repo.begin_turn("c1", f"t{i}", q(f"u{i}"), f"k{i}").may_execute
            repo.complete_turn("c1", f"t{i}", a(f"a{i}", f"u{i}"), f"k{i}")
    finally:
        done.set()
        for reader in readers:
            reader.join(WAIT)
    assert errors == []
    assert len(repo.get("c1").messages) == 80


# ------------------------------------------------------------ the row lock


def test_a_turn_write_queues_behind_a_held_lock_and_then_proceeds(repo, engine) -> None:
    make(repo)
    holder = LockHolder(engine, "c1")
    worker = Worker(lambda: repo.begin_turn("c1", "t1", q("u1"), "k1"))
    wait_until(lambda: blocked_on_lock(engine) == 1)
    assert worker.running
    holder.release()
    assert worker.join().outcome is ClaimOutcome.STARTED


def test_other_conversations_do_not_contend_for_the_lock(repo, engine) -> None:
    make(repo, "c1")
    make(repo, "c2")
    holder = LockHolder(engine, "c1")
    try:
        claim = Worker(lambda: repo.begin_turn("c2", "t1", q("u1"), "k1")).join()
        assert claim.outcome is ClaimOutcome.STARTED
        assert blocked_on_lock(engine) == 0
    finally:
        holder.release()


def test_a_turn_write_ordered_after_a_delete_stores_nothing(repo, engine) -> None:
    make(repo)
    holder = LockHolder(engine, "c1")
    worker = Worker(lambda: repo.begin_turn("c1", "t1", q("u1"), "k1"))
    wait_until(lambda: blocked_on_lock(engine) == 1)
    holder.connection.execute(text("DELETE FROM conversations WHERE conversation_id = 'c1'"))
    holder.release()
    assert worker.join() is None  # the conversation was deleted under it
    assert counts(engine) == {"conversations": 0, "messages": 0, "turns": 0, "citation_snapshots": 0}
    assert repo.get("c1") is None


def test_delete_and_completion_are_totally_ordered(repo, engine) -> None:
    make(repo)
    repo.begin_turn("c1", "t1", q("u1"), "k1")
    holder = LockHolder(engine, "c1")
    completing = Worker(lambda: repo.complete_turn("c1", "t1", a("a1", "u1"), "k1"))
    wait_until(lambda: blocked_on_lock(engine) == 1)
    deleting = Worker(lambda: repo.delete("c1"))
    wait_until(lambda: blocked_on_lock(engine) == 2)
    holder.release()
    answer, deleted = completing.join(), deleting.join()
    assert deleted is True
    # Whichever ran first, the result is one of two serial histories, and never
    # an orphan answer, snapshot or turn.
    assert answer is None or isinstance(answer, Message)
    assert counts(engine) == {"conversations": 0, "messages": 0, "turns": 0, "citation_snapshots": 0}


def test_simultaneous_deletes_have_exactly_one_winner(repo, engine) -> None:
    make(repo)
    repo.begin_turn("c1", "t1", q("u1"), "k1")
    repo.complete_turn("c1", "t1", a("a1", "u1"), "k1")
    results = [w.join() for w in run_all([lambda: repo.delete("c1") for _ in range(8)])]
    assert Counter(results) == {True: 1, False: 7}
    assert counts(engine) == {"conversations": 0, "messages": 0, "turns": 0, "citation_snapshots": 0}


# ------------------------------------------------------------------ rollback


class Injected(RuntimeError):
    pass


def test_a_failure_while_completing_publishes_nothing(repo, engine, monkeypatch) -> None:
    make(repo)
    repo.begin_turn("c1", "t1", q("u1"), "k1")
    before = repo.get("c1")

    def boom(*_args, **_kwargs):
        raise Injected

    # The answer and its citation snapshots are already written when the turn
    # update fails: all of it must roll back.
    monkeypatch.setattr(PostgresConversationRepository, "_update_turn", staticmethod(boom))
    with pytest.raises(Injected):
        repo.complete_turn("c1", "t1", a("a1", "u1"), "k1")
    monkeypatch.undo()
    assert repo.get("c1") == before
    assert counts(engine)["citation_snapshots"] == 0
    # the lock was released with the rollback, and the same attempt can finish
    assert repo.complete_turn("c1", "t1", a("a1", "u1"), "k1").sequence == 2


def test_a_failure_while_claiming_leaves_no_orphan_question(repo, engine, monkeypatch) -> None:
    make(repo)

    def boom(*_args, **_kwargs):
        raise Injected

    monkeypatch.setattr(PostgresConversationRepository, "_insert_turn", staticmethod(boom))
    with pytest.raises(Injected):
        repo.begin_turn("c1", "t1", q("u1"), "k1")
    monkeypatch.undo()
    assert counts(engine)["messages"] == 0
    assert repo.begin_turn("c1", "t1", q("u1"), "k1").outcome is ClaimOutcome.STARTED


def test_a_failure_while_creating_leaves_no_conversation(repo, engine, monkeypatch) -> None:
    def boom(*_args, **_kwargs):
        raise Injected

    monkeypatch.setattr(PostgresConversationRepository, "_apply", staticmethod(boom))
    with pytest.raises(Injected):
        repo.create(Conversation("c1", "o1", T0))
    monkeypatch.undo()
    assert repo.get("c1") is None and counts(engine)["conversations"] == 0


def test_a_database_integrity_error_mid_completion_rolls_back(repo, engine) -> None:
    make(repo, "c1")
    make(repo, "c2")
    repo.begin_turn("c1", "t1", q("shared-id"), "k1")
    repo.begin_turn("c2", "t1", q("u2"), "k2")
    before = repo.get("c2")
    # `messages.message_id` is a global key: this answer collides with c1's
    # question only inside PostgreSQL, after the domain accepted it.
    with pytest.raises(SystemFailure) as caught:
        repo.complete_turn("c2", "t1", a("shared-id", "u2"), "k2")
    assert caught.value.component is FailedComponent.DATABASE
    assert repo.get("c2") == before
    assert counts(engine)["messages"] == 2


def test_a_connection_killed_mid_completion_publishes_nothing_and_frees_the_lock(
    repo, engine, monkeypatch
) -> None:
    make(repo)
    repo.begin_turn("c1", "t1", q("u1"), "k1")
    original = PostgresConversationRepository._update_turn

    def kill_own_backend(connection, *args, **kwargs):
        connection.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))
        return original(connection, *args, **kwargs)

    monkeypatch.setattr(
        PostgresConversationRepository, "_update_turn", staticmethod(kill_own_backend))
    with pytest.raises(SystemFailure) as caught:
        repo.complete_turn("c1", "t1", a("a1", "u1"), "k1")
    monkeypatch.undo()
    assert caught.value.component is FailedComponent.DATABASE
    assert blocked_on_lock(engine) == 0
    stored = repo.get("c1")  # the pool replaced the dead connection
    assert [m.message_id for m in stored.messages] == ["u1"]
    # The claim survived the crash: nothing released it. This is the Crash
    # Recovery risk (ADR-016 §6.1): a retry is IN_PROGRESS until the holder of
    # "k1" fails the turn — the adapter does not invent a recovery.
    retry = repo.begin_turn("c1", "t1", q("u1"), "k2")
    assert retry.outcome is ClaimOutcome.IN_PROGRESS
    assert stored.turn("t1").status is TurnStatus.PROCESSING


# ------------------------------------------------------- delete and retry


def test_delete_cascades_to_every_table(repo, engine) -> None:
    make(repo, "c1")
    make(repo, "c2")
    for cid in ("c1", "c2"):
        repo.begin_turn(cid, "t1", q(f"u-{cid}"), "k1")
        repo.complete_turn(cid, "t1", a(f"a-{cid}", f"u-{cid}"), "k1")
    assert counts(engine) == {"conversations": 2, "messages": 4, "turns": 2, "citation_snapshots": 2}
    assert repo.delete("c1") is True
    assert counts(engine) == {"conversations": 1, "messages": 2, "turns": 1, "citation_snapshots": 1}
    assert repo.get("c2").messages[1].result == GROUNDED  # the other one is untouched


def test_retry_after_delete_and_recreate_starts_fresh(repo) -> None:
    make(repo)
    repo.begin_turn("c1", "t1", q("u1", "예전 질문"), "k1")
    repo.complete_turn("c1", "t1", a("a1", "u1"), "k1")
    repo.delete("c1")
    assert repo.begin_turn("c1", "t1", q("u2", "새 질문"), "k2") is None  # no resurrection
    make(repo)
    claim = repo.begin_turn("c1", "t1", q("u3", "새 질문"), "k3")
    assert claim.outcome is ClaimOutcome.STARTED and claim.user_message.sequence == 1


def test_retry_of_a_failed_turn_after_the_claim_was_released(repo) -> None:
    make(repo)
    repo.begin_turn("c1", "t1", q("u1"), "k1")
    repo.fail_turn("c1", "t1", "k1")
    claim = repo.begin_turn("c1", "t1", q("ignored"), "k2")
    assert claim.outcome is ClaimOutcome.RESUMED
    repo.complete_turn("c1", "t1", a("a1", "u1"), "k2")
    assert repo.begin_turn("c1", "t1", q("ignored"), "k3").outcome is ClaimOutcome.COMPLETED


def test_a_new_repository_on_the_same_database_sees_everything(repo, engine) -> None:
    make(repo)
    repo.begin_turn("c1", "t1", q("u1"), "k1")
    repo.complete_turn("c1", "t1", a("a1", "u1"), "k1")
    repo.begin_turn("c1", "t2", q("u2"), "k2")
    reopened = PostgresConversationRepository(engine)
    assert reopened.get("c1") == repo.get("c1")
    assert reopened.begin_turn("c1", "t1", q("x"), "k9").outcome is ClaimOutcome.COMPLETED
    assert reopened.begin_turn("c1", "t2", q("u2"), "k9").outcome is ClaimOutcome.IN_PROGRESS


# ------------------------------------------------------- failure reporting


def test_a_failure_names_the_error_class_but_not_the_content(repo) -> None:
    make(repo)
    secret = "SECRET-질문-내용"
    with pytest.raises(SystemFailure) as caught:
        repo.begin_turn("c1", "t1", q("u1", f"{secret}\x00"), "k1")  # NUL cannot be stored
    assert caught.value.component is FailedComponent.DATABASE
    assert secret not in str(caught.value) and secret not in caught.value.message
    assert "DataError" in caught.value.message
    # NFR-S05: the driver exception is not chained. Its text carries the SQL and
    # the bound values, and `dask.api.errors` logs a SystemFailure with exc_info.
    assert caught.value.__cause__ is None and caught.value.__suppress_context__


@pytest.mark.parametrize("fmt", ["text", "json"])
def test_the_logged_failure_does_not_contain_the_content(repo, fmt: str) -> None:
    """Reproduces the API handler's `_logger.error(..., exc_info=exc)` under both formats."""
    import io
    import logging

    from dask.log import configure_logging

    make(repo)
    secret = "SECRET-질문-내용"
    root = logging.getLogger()
    saved_handlers, saved_level = list(root.handlers), root.level
    try:
        configure_logging(fmt=fmt)
        stream = io.StringIO()
        root.handlers[0].setStream(stream)
        with pytest.raises(SystemFailure) as caught:
            repo.begin_turn("c1", "t1", q("u1", f"{secret}\x00"), "k1")
        logging.getLogger("dask.api.errors").error("system failure", exc_info=caught.value)
        logged = stream.getvalue()
    finally:
        root.handlers[:] = saved_handlers
        root.setLevel(saved_level)
    assert "DataError" in logged
    assert secret not in logged


def test_an_unreachable_database_is_a_system_failure_without_the_url() -> None:
    dead = create_conversation_engine(
        "postgresql+psycopg://user:hunter2-password@127.0.0.1:1/x_test",
        connect_args={"connect_timeout": 2},
    )
    try:
        dead_repo = PostgresConversationRepository(dead)
        for call in (lambda: dead_repo.get("c1"), lambda: dead_repo.delete("c1"),
                     lambda: dead_repo.begin_turn("c1", "t", q("u"), "k")):
            with pytest.raises(SystemFailure) as caught:
                call()
            assert caught.value.component is FailedComponent.DATABASE
            assert "hunter2" not in str(caught.value) and "127.0.0.1" not in str(caught.value)
    finally:
        dead.dispose()


def test_a_lone_surrogate_is_a_system_failure_not_a_crash(repo, engine) -> None:
    make(repo)
    with pytest.raises(SystemFailure):
        repo.begin_turn("c1", "t1", q("u1", "깨진\ud800문자"), "k1")
    assert counts(engine)["messages"] == 0


# --------------------------------------------- what the lock does not cover


def test_a_writer_that_bypasses_the_lock_is_detected_not_overwritten(
    repo, engine, monkeypatch
) -> None:
    """The row lock is a protocol, not a database guarantee (turns can be updated directly).

    `_update_turn` is guarded by the state it read, so a bypassing writer that
    changed the claim between the read and the write makes the operation fail
    and roll back rather than overwrite silently.
    """
    make(repo)
    repo.begin_turn("c1", "t1", q("u1"), "k1")
    original = PostgresConversationRepository._hydrate

    def hydrate_then_tamper(connection, headers):
        result = original(connection, headers)
        with engine.begin() as other:  # no conversation lock taken
            other.execute(text("UPDATE turns SET claim_token = 'stolen' WHERE turn_id = 't1'"))
        return result

    monkeypatch.setattr(PostgresConversationRepository, "_hydrate", staticmethod(hydrate_then_tamper))
    with pytest.raises(SystemFailure):
        repo.complete_turn("c1", "t1", a("a1", "u1"), "k1")
    monkeypatch.undo()
    stored = repo.get("c1")
    assert [m.message_id for m in stored.messages] == ["u1"]
    assert stored.turn("t1").claim_token == "stolen"


def test_the_module_exports_only_the_adapter_the_engine_factory_and_the_startup_check() -> None:
    # M8-5 adds the start-up checks the Composition Root runs: the schema check and
    # the database's environment marker (and the setting name the marker uses).
    assert sorted(pgc.__all__) == [
        "DATABASE_ENVIRONMENT_SETTING",
        "EXPECTED_SCHEMA_REVISION",
        "PostgresConversationRepository",
        "create_conversation_engine",
        "verify_database_environment",
        "verify_schema_revision",
    ]
