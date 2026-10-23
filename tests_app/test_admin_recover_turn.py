"""The operator tool that releases one stranded turn — ADR-017 R1, M8-6.

What the tool must never do is act on a turn whose request might still be running, and
nothing in the database can say that: the AI call runs between transactions, on no
connection. So safety here is not a property of the SQL; it is the instance lock. The
tests are organised around that:

    * a dry run changes nothing and takes nothing;
    * `--execute` is refused while *any* D-ask instance runs — including the race that
      matters, a live request mid-AI-call — and then the request still completes;
    * it works only when the lock is the tool's, and then changes one turn;
    * every fact the operator confirmed is a condition of the UPDATE;
    * the audit record and the output carry identifiers and outcomes, never content,
      a claim token or a credential.

Needs `DASK_TEST_DATABASE_URL`; the subprocess tests run `python -m dask.admin.recover_turn`.
"""

from __future__ import annotations

import json
import logging
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from dask.admin import recover_turn
from tests_app import pg_support
from tests_app.pg_support import requires_postgres
from tests_app.test_m2_e2e import (  # noqa: F401
    headers,
    pdftotext,
    providers,
    start_conversation,
)
from tests_app.test_postgres_api_integration import (
    PASSWORD,
    TcpProxy,
    admin,  # noqa: F401 - module fixtures shared with the integration tests
    chat,
    pg,  # noqa: F401
    ready,
    running,
    served,
    url_with_password,
    make_settings,
)
from tests_app.test_postgres_crash_recovery import crash_a_server_mid_request
from tests_app.test_postgres_instance_lock import (
    BlockingLLM,
    Worker,
    lock_free,  # noqa: F401
    q,
    role_counts,
    strand,
    terminate_lock_backend,
    turn_row,
)
from tests_app.turns import new_turn_id

pytest.importorskip("sqlalchemy")
pytest.importorskip("psycopg")
from sqlalchemy import text  # noqa: E402

from dask.infrastructure.persistence.postgres_conversations import (  # noqa: E402
    PostgresConversationRepository,
    create_conversation_engine,
)
from dask.infrastructure.persistence.postgres_instance_lock import (  # noqa: E402
    InstanceLock,
    InstanceLockUnavailable,
    instance_lock_holder_pid,
)
from dask.infrastructure.persistence.postgres_recovery import (  # noqa: E402
    ReleaseOutcome,
    inspect_turn,
    recover_orphaned_turns,
    release_stranded_turn,
)

ROOT = Path(__file__).resolve().parents[1]
FINGERPRINT = re.compile(r"^[0-9a-f]{12}$")
SENTINEL_TOKEN = "claim-SENTINEL-7d41c9"
SENTINEL_QUESTION = "dormitory curfew SENTINEL-QUESTION-5e02"


@pytest.fixture(autouse=True)
def keep_logging_configuration():
    """The tool configures logging the way a process does; a test must not leak that."""
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)


def environ(pg, *, password: str = PASSWORD, port: int | None = None, **extra) -> dict[str, str]:
    base = {
        "DASK_ENVIRONMENT": "test",
        "DASK_CONVERSATION_STORE": "postgres",
        "DASK_DATABASE_URL": url_with_password(pg, password, port=port),
        "DASK_LOG_LEVEL": "INFO",
    }
    return {**base, **extra}


def run(capsys, pg, *argv: str, **env) -> tuple[int, dict | None, str]:
    """Call the tool in-process: (exit status, the JSON report if any, stderr)."""
    capsys.readouterr()
    code = recover_turn.main(list(argv), environ(pg, **env))
    captured = capsys.readouterr()
    report = json.loads(captured.out) if captured.out.strip() else None
    return code, report, captured.err


def target(cid: str = "c1", turn: str = "t1") -> list[str]:
    return ["--conversation-id", cid, "--turn-id", turn]


def fingerprint_of(capsys, pg, cid: str = "c1", turn: str = "t1") -> str:
    code, report, _ = run(capsys, pg, *target(cid, turn))
    assert code == 0 and FINGERPRINT.match(report["claim_fingerprint"])
    return report["claim_fingerprint"]


@pytest.fixture
def stranded(pg):
    pg_support.truncate(pg)
    strand(pg, "c1", "t1", SENTINEL_TOKEN)
    strand(pg, "c2", "t2", "claim-other-2")  # a bystander the tool must never touch
    return pg


# ------------------------------------------------------------------ the dry run


@requires_postgres
def test_a_dry_run_reports_the_turn_and_changes_and_takes_nothing(capsys, stranded, lock_free) -> None:
    code, report, err = run(capsys, stranded, *target())
    assert code == 0 and report["outcome"] == "DRY_RUN" and report["mode"] == "dry-run"
    assert (report["status"], report["has_claim"]) == ("PROCESSING", True)
    assert FINGERPRINT.match(report["claim_fingerprint"])
    assert (report["user_message_count"], report["assistant_message_count"]) == (1, 0)
    assert report["instance_lock_held_by_pid"] is None
    assert "--execute --expect-claim-fingerprint " + report["claim_fingerprint"] in report["next"]
    # Nothing changed, and the lock was never taken (a probe that took it would block a start).
    assert turn_row(stranded, "c1", "t1") == ("PROCESSING", SENTINEL_TOKEN)
    assert turn_row(stranded, "c2", "t2") == ("PROCESSING", "claim-other-2")
    assert instance_lock_holder_pid(stranded) is None
    # The token itself is never shown — only its fingerprint.
    assert SENTINEL_TOKEN not in json.dumps(report) and SENTINEL_TOKEN not in err


@requires_postgres
def test_the_fingerprint_identifies_the_claim_and_is_stable(capsys, stranded) -> None:
    first = fingerprint_of(capsys, stranded)
    assert first == fingerprint_of(capsys, stranded)
    assert first != fingerprint_of(capsys, stranded, "c2", "t2")


@requires_postgres
def test_a_dry_run_says_when_a_service_instance_is_running(
    capsys, pg, pdftotext, providers, lock_free
) -> None:
    pg_support.truncate(pg)
    with running(make_settings("postgres", pg)):
        # Claimed while the instance runs: it is the instance's turn, not an orphan.
        strand(pg, "c1", "t1", SENTINEL_TOKEN)
        code, report, _ = run(capsys, pg, *target())
    assert code == 0 and isinstance(report["instance_lock_held_by_pid"], int)
    assert turn_row(pg, "c1", "t1") == ("PROCESSING", SENTINEL_TOKEN)


# ----------------------------------------------------- refusing to act unproven


@requires_postgres
def test_execute_without_the_fingerprint_is_refused_before_anything_is_read(capsys, stranded, lock_free) -> None:
    code, report, _ = run(capsys, stranded, *target(), "--execute")
    assert code == recover_turn.EXIT_REFUSED and report["outcome"] == "REFUSED"
    assert turn_row(stranded, "c1", "t1") == ("PROCESSING", SENTINEL_TOKEN)
    assert instance_lock_holder_pid(stranded) is None


@requires_postgres
def test_execute_is_refused_while_a_request_is_running_and_the_request_still_completes(
    capsys, stranded, pdftotext, providers, lock_free
) -> None:
    llm = providers["llm"] = BlockingLLM()
    with running(make_settings("postgres", stranded)) as client:
        ready(client)
        cid = start_conversation(client)
        turn = new_turn_id()
        request = Worker("request", lambda: chat(client, cid, turn_id=turn)).start()
        llm.gate.wait_reached()  # claim committed, AI call under way: a *live* PROCESSING turn
        status, token = turn_row(stranded, cid, turn)
        assert status == "PROCESSING"

        fingerprint = fingerprint_of(capsys, stranded, cid, turn)
        code, report, err = run(
            capsys, stranded, *target(cid, turn), "--execute", "--expect-claim-fingerprint", fingerprint
        )
        assert code == recover_turn.EXIT_REFUSED and report["outcome"] == "REFUSED"
        assert "no force option" in report["reason"]
        assert turn_row(stranded, cid, turn) == ("PROCESSING", token), "a live turn must not be touched"

        llm.gate.release.set()
        request.join()
        assert request.error is None and request.result.status_code == 200
    assert turn_row(stranded, cid, turn) == ("COMPLETED", None)
    assert role_counts(stranded, cid) == {"USER": 1, "ASSISTANT": 1}


@requires_postgres
def test_execute_is_refused_by_a_running_instance_even_if_it_looks_idle(
    capsys, pg, pdftotext, providers, lock_free
) -> None:
    # "Idle" cannot be told from "slow" by anyone but the instance itself, so the tool
    # does not try: holding the lock is the only proof it accepts.
    pg_support.truncate(pg)
    with running(make_settings("postgres", pg)):
        strand(pg, "c1", "t1", SENTINEL_TOKEN)
        fingerprint = fingerprint_of(capsys, pg)
        code, report, _ = run(capsys, pg, *target(), "--execute", "--expect-claim-fingerprint", fingerprint)
        assert code == recover_turn.EXIT_REFUSED and report["outcome"] == "REFUSED"
        assert turn_row(pg, "c1", "t1") == ("PROCESSING", SENTINEL_TOKEN)


# ------------------------------------------------------------------ the release


@requires_postgres
def test_execute_fails_exactly_the_confirmed_turn_and_nothing_else(capsys, stranded, lock_free) -> None:
    fingerprint = fingerprint_of(capsys, stranded)
    messages_before = {c: role_counts(stranded, c) for c in ("c1", "c2")}

    code, report, _ = run(capsys, stranded, *target(), "--execute", "--expect-claim-fingerprint", fingerprint)

    assert code == 0 and report["outcome"] == "RELEASED" and report["mode"] == "execute"
    assert turn_row(stranded, "c1", "t1") == ("FAILED", None)
    assert turn_row(stranded, "c2", "t2") == ("PROCESSING", "claim-other-2")
    assert {c: role_counts(stranded, c) for c in ("c1", "c2")} == messages_before
    assert instance_lock_holder_pid(stranded) is None, "the tool must not keep the lock after it finishes"


@requires_postgres
def test_a_wrong_fingerprint_changes_nothing(capsys, stranded, lock_free) -> None:
    code, report, _ = run(capsys, stranded, *target(), "--execute", "--expect-claim-fingerprint", "0" * 12)
    assert code == recover_turn.EXIT_REFUSED and report["outcome"] == "CLAIM_CHANGED"
    assert turn_row(stranded, "c1", "t1") == ("PROCESSING", SENTINEL_TOKEN)


@requires_postgres
@pytest.mark.parametrize("final", ["COMPLETED", "FAILED"])
def test_a_turn_that_is_not_processing_is_never_changed(capsys, pg, lock_free, final) -> None:
    from dask.conversation.models import AssistantResult, Message, MessageRole, ResultType

    pg_support.truncate(pg)
    strand(pg, "c1", "t1", "tok-1")
    repo = PostgresConversationRepository(pg)
    if final == "COMPLETED":
        repo.complete_turn(
            "c1", "t1",
            Message("a1", MessageRole.ASSISTANT, "답변", q("x").created_at, reply_to="m-t1",
                    result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)),
            "tok-1",
        )
    else:
        repo.fail_turn("c1", "t1", "tok-1")
    before = turn_row(pg, "c1", "t1")
    messages = role_counts(pg, "c1")

    for extra in ([], ["--execute", "--expect-claim-fingerprint", "0" * 12]):
        code, report, _ = run(capsys, pg, *target(), *extra)
        assert code == recover_turn.EXIT_NOTHING and report["outcome"] == "NOTHING_TO_RECOVER"
        assert report["status"] == final
    assert turn_row(pg, "c1", "t1") == before == (final, None)
    assert role_counts(pg, "c1") == messages


@requires_postgres
def test_an_unknown_target_is_reported_not_created_or_guessed(capsys, stranded, lock_free) -> None:
    for cid, turn in (("c1", "no-such-turn"), ("no-such-conversation", "t1")):
        code, report, _ = run(capsys, stranded, *target(cid, turn), "--execute",
                              "--expect-claim-fingerprint", "0" * 12)
        assert code == recover_turn.EXIT_NOTHING and report["found"] is False
    assert turn_row(stranded, "c1", "t1") == ("PROCESSING", SENTINEL_TOKEN)


# ---------------------------------------------- races between look and release


@requires_postgres
def test_a_claim_that_changed_since_the_dry_run_is_not_released(capsys, stranded, lock_free) -> None:
    stale = fingerprint_of(capsys, stranded)
    # While the operator deliberated, the turn was recovered and re-claimed by a new attempt.
    engine = create_conversation_engine(stranded.url.render_as_string(hide_password=False))
    try:
        recover_orphaned_turns(engine)
        PostgresConversationRepository(engine).begin_turn("c1", "t1", q("m-retry"), "claim-new-attempt")
    finally:
        engine.dispose()
    code, report, _ = run(capsys, stranded, *target(), "--execute", "--expect-claim-fingerprint", stale)
    assert code == recover_turn.EXIT_REFUSED and report["outcome"] == "CLAIM_CHANGED"
    assert turn_row(stranded, "c1", "t1") == ("PROCESSING", "claim-new-attempt")


@requires_postgres
def test_a_turn_that_completed_since_the_dry_run_is_left_alone(capsys, stranded, lock_free) -> None:
    from dask.conversation.models import AssistantResult, Message, MessageRole, ResultType

    stale = fingerprint_of(capsys, stranded)
    PostgresConversationRepository(stranded).complete_turn(
        "c1", "t1",
        Message("a1", MessageRole.ASSISTANT, "답변", q("x").created_at, reply_to="m-t1",
                result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)),
        SENTINEL_TOKEN,
    )
    code, report, _ = run(capsys, stranded, *target(), "--execute", "--expect-claim-fingerprint", stale)
    assert code == recover_turn.EXIT_NOTHING and report["outcome"] == "NOTHING_TO_RECOVER"
    assert turn_row(stranded, "c1", "t1") == ("COMPLETED", None)


@requires_postgres
def test_the_update_is_conditional_on_every_fact_the_operator_confirmed(stranded, lock_free) -> None:
    engine = create_conversation_engine(stranded.url.render_as_string(hide_password=False))
    lock = InstanceLock.acquire(engine)
    try:
        fingerprint = inspect_turn(engine, "c1", "t1").claim_fingerprint
        # Right turn, wrong fingerprint: not touched.
        assert release_stranded_turn(engine, lock, "c1", "t1", expected_fingerprint="f" * 12) is ReleaseOutcome.CLAIM_CHANGED
        # The fingerprint of *another* turn's claim does not authorise this one.
        other = inspect_turn(engine, "c2", "t2").claim_fingerprint
        assert release_stranded_turn(engine, lock, "c1", "t1", expected_fingerprint=other) is ReleaseOutcome.CLAIM_CHANGED
        assert turn_row(stranded, "c1", "t1") == ("PROCESSING", SENTINEL_TOKEN)
        assert release_stranded_turn(engine, lock, "c1", "t1", expected_fingerprint=fingerprint) is ReleaseOutcome.RELEASED
        # A second release finds nothing PROCESSING.
        assert release_stranded_turn(engine, lock, "c1", "t1", expected_fingerprint=fingerprint) is ReleaseOutcome.NOT_PROCESSING
        assert turn_row(stranded, "c2", "t2") == ("PROCESSING", "claim-other-2")
    finally:
        lock.release()
        engine.dispose()


@requires_postgres
def test_the_release_refuses_to_run_without_a_lock_it_can_prove(stranded, lock_free) -> None:
    engine = create_conversation_engine(stranded.url.render_as_string(hide_password=False))
    try:
        fingerprint = inspect_turn(engine, "c1", "t1").claim_fingerprint
        released = InstanceLock.acquire(engine)
        released.release()
        with pytest.raises(InstanceLockUnavailable):
            release_stranded_turn(engine, released, "c1", "t1", expected_fingerprint=fingerprint)

        lost = InstanceLock.acquire(engine)
        try:
            terminate_lock_backend(stranded)  # lost between acquiring and acting
            with pytest.raises(InstanceLockUnavailable):
                release_stranded_turn(engine, lost, "c1", "t1", expected_fingerprint=fingerprint)
        finally:
            lost.release()
        assert turn_row(stranded, "c1", "t1") == ("PROCESSING", SENTINEL_TOKEN)
    finally:
        engine.dispose()


# ----------------------------------------------------------- the whole journey


@requires_postgres
def test_after_the_release_the_same_turn_id_is_retried_and_answered_once(
    capsys, pdftotext, providers, pg, lock_free
) -> None:
    ids = crash_a_server_mid_request(pg)  # a real stranded turn: real token, real question
    cid, turn = ids["conversation_id"], ids["turn_id"]
    assert turn_row(pg, cid, turn)[0] == "PROCESSING"

    fingerprint = fingerprint_of(capsys, pg, cid, turn)
    code, report, _ = run(capsys, pg, *target(cid, turn), "--execute", "--expect-claim-fingerprint", fingerprint)
    assert code == 0 and report["outcome"] == "RELEASED"
    assert turn_row(pg, cid, turn) == ("FAILED", None)

    with served("postgres", pg) as client:
        ready(client)
        retry = chat(client, cid, "dormitory curfew", turn_id=turn)
        assert retry.status_code == 200, retry.text
    assert role_counts(pg, cid) == {"USER": 1, "ASSISTANT": 1}


@requires_postgres
def test_the_tool_recovers_after_a_database_outage_and_changes_nothing_during_it(
    capsys, stranded, lock_free
) -> None:
    fingerprint = fingerprint_of(capsys, stranded)
    proxy = TcpProxy(stranded.url.host, stranded.url.port)
    proxy.start()
    proxy.stop()  # the database is unreachable
    code, report, err = run(
        capsys, stranded, *target(), "--execute", "--expect-claim-fingerprint", fingerprint,
        port=proxy.port, password="outage-secret-91",
    )
    assert code == recover_turn.EXIT_ERROR and report is None
    assert "outage-secret-91" not in err and "127.0.0.1" not in err.split("error:")[-1]
    assert turn_row(stranded, "c1", "t1") == ("PROCESSING", SENTINEL_TOKEN)

    proxy.start()  # and back
    try:
        code, report, _ = run(
            capsys, stranded, *target(), "--execute", "--expect-claim-fingerprint", fingerprint, port=proxy.port
        )
    finally:
        proxy.stop()
    assert code == 0 and report["outcome"] == "RELEASED"
    assert turn_row(stranded, "c1", "t1") == ("FAILED", None)


# --------------------------------------------- configuration and safeguards (G1–G3)


@requires_postgres
def test_the_tool_has_the_services_safeguards_marker_environment_and_schema(capsys, stranded, lock_free) -> None:
    fingerprint = fingerprint_of(capsys, stranded)
    args = [*target(), "--execute", "--expect-claim-fingerprint", fingerprint]

    # G2: a database that does not declare itself non-operating is refused untouched.
    pg_support.mark_database(stranded, None)
    try:
        code, _, err = run(capsys, stranded, *args)
        assert code == recover_turn.EXIT_ERROR and "marker" in err
    finally:
        pg_support.mark_database(stranded, "test")

    # G3: an unsupported schema revision is refused untouched.
    with stranded.begin() as connection:
        connection.execute(text("UPDATE alembic_version SET version_num = '0000'"))
    try:
        code, _, err = run(capsys, stranded, *args)
        assert code == recover_turn.EXIT_ERROR and "revision" in err
    finally:
        with stranded.begin() as connection:
            connection.execute(
                text("UPDATE alembic_version SET version_num = :v"), {"v": pg_support.head_revision()}
            )

    # G1/G2: the environment rules are the service's own. Production is admitted since M11-5-10,
    # but only with the `production` marker: this test database is marked `test`, so it is refused
    # (G3), and an environment outside the allow-list is refused before any connection.
    code, _, err = run(capsys, stranded, *args, DASK_ENVIRONMENT="production",
                       DASK_ADMIN_BEARER_SECRET="A" * 43, DASK_CORS_ALLOW_ORIGINS="https://example.org")
    assert code == recover_turn.EXIT_ERROR and "marker does not match" in err
    code, _, err = run(capsys, stranded, *args, DASK_ENVIRONMENT="staging")
    assert code == recover_turn.EXIT_ERROR and "allow-listed environment" in err

    assert turn_row(stranded, "c1", "t1") == ("PROCESSING", SENTINEL_TOKEN)


def test_the_tool_needs_the_postgres_store_to_be_configured(capsys) -> None:
    code = recover_turn.main(target(), {"DASK_ENVIRONMENT": "test"})
    assert code == recover_turn.EXIT_ERROR
    assert "DASK_CONVERSATION_STORE=postgres" in capsys.readouterr().err


def test_the_tool_takes_the_database_url_only_from_the_environment() -> None:
    with pytest.raises(SystemExit) as caught:
        recover_turn.main([*target(), "--database-url", "postgresql+psycopg://u:p@h/db"], {})
    assert caught.value.code == 2


def test_both_ids_are_required() -> None:
    with pytest.raises(SystemExit) as caught:
        recover_turn.main(["--conversation-id", "c1"], {})
    assert caught.value.code == 2


# -------------------------------------------------------------- audit and output


@requires_postgres
def test_the_audit_record_and_output_carry_identifiers_and_outcomes_only(pg, lock_free) -> None:
    pg_support.truncate(pg)
    repo = PostgresConversationRepository(pg)
    from dask.conversation.models import Conversation

    repo.create(Conversation("c-audit", "owner-audit", q("x").created_at))
    repo.begin_turn("c-audit", "t-audit", q("m-audit", SENTINEL_QUESTION), SENTINEL_TOKEN)

    env = {
        "PATH": "/usr/bin:/bin",
        "PYTHONPATH": str(ROOT / "src"),
        **environ(pg, password="audit-secret-33"),
    }

    def tool(*argv: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-m", "dask.admin.recover_turn", *argv],
            cwd=ROOT, env=env, capture_output=True, text=True, timeout=120,
        )

    dry = tool(*target("c-audit", "t-audit"))
    assert dry.returncode == 0, dry.stderr
    fingerprint = json.loads(dry.stdout)["claim_fingerprint"]
    refused = tool(*target("c-audit", "t-audit"), "--execute")
    done = tool(*target("c-audit", "t-audit"), "--execute", "--expect-claim-fingerprint", fingerprint)
    assert (refused.returncode, done.returncode) == (recover_turn.EXIT_REFUSED, 0), (refused.stderr, done.stderr)

    everything = "".join(run_.stdout + run_.stderr for run_ in (dry, refused, done))
    for secret in (SENTINEL_TOKEN, SENTINEL_QUESTION, "audit-secret-33", "postgresql+psycopg", "127.0.0.1"):
        assert secret not in everything, f"{secret!r} leaked into the tool's output"

    audit = [
        json.loads(line)
        for line in (dry.stderr + refused.stderr + done.stderr).splitlines()
        if line.startswith("{") and '"dask.admin.recover_turn"' in line
    ]
    assert [(r["mode"], r["outcome"]) for r in audit] == [
        ("dry-run", "DRY_RUN"), ("execute", "REFUSED"), ("execute", "RELEASED"),
    ]
    for record in audit:
        assert record["conversation_id"] == "c-audit" and record["turn_id"] == "t-audit"
        assert record["operator"]
        assert set(record) <= {
            "timestamp", "level", "logger", "message", "request_id", "conversation_id", "turn_id",
            "mode", "operator", "outcome", "reason",
        }
