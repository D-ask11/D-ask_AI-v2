"""The R1 operator procedure as an operator runs it — M8-7-3 (ADR-017 §10.5).

`test_admin_recover_turn.py` calls `recover_turn.main()` inside the test process, against
a `TestClient` or hand-made rows. It proves the tool's decisions. It cannot show what an
operator meets: a **separate CLI process** with a real exit status, next to a **real
uvicorn process** that really holds the instance lock, and a service that really is
stopped (killed) while a turn is PROCESSING. That is what is added here, and only that:

    B  the whole procedure: service killed with two turns in flight -> lock free -> dry run
       -> execute with the printed fingerprint -> exactly one turn changed -> restart:
       start-up recovery fails the other one by itself -> the released turn is answered.
    C  the CLI against a *running* service: refused (exit 4), nothing changed, the request
       in flight still completes.
    D  a fingerprint from before the service was restarted and re-claimed the turn: refused
       (exit 4), nothing changed, a bystander turn untouched.
    E  wrong targets and a repeated run, with the real exit statuses.
    A  (the dry run's output) is asserted inside B and C, on the real CLI.

Each step's database effect is a before/after comparison of the stored rows.

Needs `DASK_TEST_DATABASE_URL` (disposable `*_test` database); the CLI and the servers
connect to it only.
"""

from __future__ import annotations

import json
import re
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from dask.admin import recover_turn
from tests_app import pg_support
from tests_app.pg_support import requires_postgres
from tests_app.test_m2_e2e import pdftotext  # noqa: F401
from tests_app.test_postgres_api_integration import (
    admin,  # noqa: F401 - module fixtures shared with the integration tests
    connections_of_service,
    count,
    pg,  # noqa: F401
    url_with_password,
)
from tests_app.test_postgres_crash_recovery_e2e import (  # noqa: F401
    Gate,
    asynchronously,
    kill_while_processing,
    launch,
    lock_is_free,
    role_rows,
)
from tests_app.test_postgres_instance_lock import (
    instance_lock_holder_pid,
    q,
    strand,
    turn_row,
    wait_for,
)
from tests_app.test_postgres_restart_persistence import dump
from tests_app.turns import new_turn_id

ROOT = Path(__file__).resolve().parents[1]
FINGERPRINT = re.compile(r"^[0-9a-f]{12}$")
CLI_PASSWORD = "cli-secret-77"


class Cli:
    """`python -m dask.admin.recover_turn` as a separate process, with the service's variables."""

    def __init__(self, pg_engine) -> None:
        self.env = {
            "PATH": "/usr/bin:/bin",
            "PYTHONPATH": str(ROOT / "src"),
            "DASK_ENVIRONMENT": "test",
            "DASK_CONVERSATION_STORE": "postgres",
            "DASK_DATABASE_URL": url_with_password(pg_engine, CLI_PASSWORD),
            "DASK_LOG_LEVEL": "INFO",
        }

    def __call__(self, cid: str, turn: str, *extra: str) -> tuple[int, dict | None, str]:
        done = subprocess.run(
            [sys.executable, "-m", "dask.admin.recover_turn", "--conversation-id", cid, "--turn-id", turn, *extra],
            cwd=ROOT, env=self.env, capture_output=True, text=True, timeout=120,
        )
        report = json.loads(done.stdout) if done.stdout.strip() else None
        # Whatever happened, the output is identifiers and outcomes only.
        for secret in (CLI_PASSWORD, "postgresql+psycopg"):
            assert secret not in done.stdout + done.stderr, f"{secret!r} leaked into the CLI output"
        return done.returncode, report, done.stderr

    def execute(self, cid: str, turn: str, fingerprint: str) -> tuple[int, dict | None, str]:
        return self(cid, turn, "--execute", "--expect-claim-fingerprint", fingerprint)


@pytest.fixture
def cli(pg) -> Cli:
    return Cli(pg)


def snapshot(pg, *cids: str) -> dict[str, dict]:
    return {cid: dump(pg, cid) for cid in cids}


def changed_turns(before: dict, after: dict) -> list[tuple[str, tuple, tuple]]:
    """Every turn row that differs between two snapshots: (conversation, old row, new row)."""
    differences = []
    for cid in before:
        assert after[cid]["conversations"] == before[cid]["conversations"]
        assert after[cid]["messages"] == before[cid]["messages"], "a message was added, changed or removed"
        assert after[cid]["citation_snapshots"] == before[cid]["citation_snapshots"]
        for old, new in zip(before[cid]["turns"], after[cid]["turns"], strict=True):
            if old != new:
                differences.append((cid, old, new))
    return differences


def hold_turns(pg, launch, how_many: int) -> list[dict]:
    """A real server with `how_many` turns held open inside the AI call, then SIGKILL."""
    gate: Gate = launch.gate
    gate.hold()
    server = launch(pg).wait_serving()
    server.register_document()
    turns, threads = [], []
    for _ in range(how_many):
        cid, turn = server.new_conversation(), new_turn_id()
        thread, outcome = asynchronously(lambda cid=cid, turn=turn: server.chat(cid, turn))
        turns.append({"cid": cid, "turn": turn})
        threads.append((thread, outcome))
    assert wait_for(lambda: count(pg, "turns", "status = 'PROCESSING'") == how_many, timeout=60)
    for item in turns:
        status, item["token"] = turn_row(pg, item["cid"], item["turn"])
        assert status == "PROCESSING" and item["token"]
    assert server.stop(signal.SIGKILL) == -signal.SIGKILL
    for thread, outcome in threads:
        thread.join(timeout=30)
        assert "error" in outcome and "response" not in outcome
    assert lock_is_free(pg)
    return turns


# ----------------------------------------- A + B: the whole procedure, service stopped


@requires_postgres
def test_the_operator_procedure_releases_exactly_one_turn_and_the_restart_recovers_the_rest(
    pdftotext, pg, launch, cli
) -> None:
    mine, other = hold_turns(pg, launch, 2)
    cid, turn, token = mine["cid"], mine["turn"], mine["token"]
    assert wait_for(lambda: connections_of_service(pg) == 0), "the stopped service left a connection behind"
    before = snapshot(pg, cid, other["cid"])

    # A. dry run: the default. Found, PROCESSING, a fingerprint — and no change, no lock.
    code, report, err = cli(cid, turn)
    assert code == recover_turn.EXIT_DONE == 0
    assert report["outcome"] == "DRY_RUN" and report["mode"] == "dry-run" and report["found"] is True
    assert (report["status"], report["has_claim"]) == ("PROCESSING", True)
    assert (report["user_message_count"], report["assistant_message_count"]) == (1, 0)
    assert report["instance_lock_held_by_pid"] is None, "the service is stopped: nobody holds the lock"
    fingerprint = report["claim_fingerprint"]
    assert FINGERPRINT.match(fingerprint)
    assert token not in json.dumps(report) + err, "the claim token must never be printed"
    assert snapshot(pg, cid, other["cid"]) == before, "a dry run changed the database"
    assert instance_lock_holder_pid(pg) is None

    # B. execute with the printed fingerprint.
    code, report, err = cli.execute(cid, turn, fingerprint)
    assert code == 0 and report["outcome"] == "RELEASED" and report["mode"] == "execute"
    assert turn_row(pg, cid, turn) == ("FAILED", None)
    after = snapshot(pg, cid, other["cid"])
    differences = changed_turns(before, after)
    assert [d[0] for d in differences] == [cid], "exactly one turn may change"
    old, new = differences[0][1], differences[0][2]
    assert (old[3], old[4]) == ("PROCESSING", token) and (new[3], new[4]) == ("FAILED", None)
    assert old[:3] == new[:3] and old[5:] == new[5:], "only status and claim_token may change"
    assert [role for role, _ in role_rows(pg, cid)] == ["USER"], "no ASSISTANT message may be created"
    assert turn_row(pg, other["cid"], other["turn"]) == ("PROCESSING", other["token"])
    assert instance_lock_holder_pid(pg) is None, "the tool must release the lock when it ends"
    assert connections_of_service(pg) == 0

    # The audit record is on stderr, in structure, with identifiers and the outcome.
    audit = [json.loads(line) for line in err.splitlines() if '"dask.admin.recover_turn"' in line]
    assert [(r["mode"], r["outcome"], r["conversation_id"], r["turn_id"]) for r in audit] == [
        ("execute", "RELEASED", cid, turn)
    ]

    # Verify step of the runbook: a second dry run reports FAILED, no claim, exit 3.
    code, report, _ = cli(cid, turn)
    assert code == recover_turn.EXIT_NOTHING and report["outcome"] == "NOTHING_TO_RECOVER"
    assert (report["status"], report["has_claim"], report["assistant_message_count"]) == ("FAILED", False, 0)

    # Restart. Start-up recovery fails the turn the operator left alone — by itself.
    launch.gate.release()
    second = launch(pg).wait_serving()
    assert turn_row(pg, other["cid"], other["turn"]) == ("FAILED", None)
    assert turn_row(pg, cid, turn) == ("FAILED", None)
    assert [role for role, _ in role_rows(pg, other["cid"])] == ["USER"]

    # And the API answers both again, each once, on its own stored question.
    second.register_document()
    for item in (mine, other):
        retry = second.chat(item["cid"], item["turn"])
        assert retry.status_code == 200, retry.text
        assert turn_row(pg, item["cid"], item["turn"]) == ("COMPLETED", None)
        assert [role for role, _ in role_rows(pg, item["cid"])] == ["USER", "ASSISTANT"]


# --------------------------------------- C: the CLI cannot act on a running service


@requires_postgres
def test_the_cli_is_refused_by_a_running_service_and_the_request_in_flight_is_not_affected(
    pdftotext, pg, launch, cli
) -> None:
    gate: Gate = launch.gate
    gate.hold()
    service = launch(pg).wait_serving()
    service.register_document()
    cid = service.new_conversation()
    turn = new_turn_id()
    thread, outcome = asynchronously(lambda: service.chat(cid, turn))
    assert gate.wait_reached()
    status, token = turn_row(pg, cid, turn)
    assert status == "PROCESSING" and token
    holder = instance_lock_holder_pid(pg)
    assert holder is not None

    # The dry run is allowed and tells the operator the service is up.
    code, report, _ = cli(cid, turn)
    assert code == 0 and report["instance_lock_held_by_pid"] == holder
    fingerprint = report["claim_fingerprint"]
    before = snapshot(pg, cid)

    code, report, err = cli.execute(cid, turn, fingerprint)
    assert code == recover_turn.EXIT_REFUSED == 4
    assert report["outcome"] == "REFUSED" and "no force option" in report["reason"]
    assert report["instance_lock_held_by_pid"] == holder
    assert token not in json.dumps(report) + err
    # Nothing changed, the lock is still the service's, and the service is still serving.
    assert snapshot(pg, cid) == before
    assert turn_row(pg, cid, turn) == ("PROCESSING", token)
    assert instance_lock_holder_pid(pg) == holder
    assert service.health() == 200

    # The request the tool could not touch finishes normally.
    gate.release()
    thread.join(timeout=60)
    response = outcome["response"]
    assert response.status_code == 200, response.text
    assert turn_row(pg, cid, turn) == ("COMPLETED", None)
    assert [role for role, _ in role_rows(pg, cid)] == ["USER", "ASSISTANT"]
    assert instance_lock_holder_pid(pg) == holder, "the refused tool must not have disturbed the lock"


# ------------------------------------------------ D: a fingerprint gone stale


@requires_postgres
def test_a_fingerprint_from_before_a_restart_and_a_new_claim_changes_nothing(
    pdftotext, pg, launch, cli
) -> None:
    crashed = kill_while_processing(pg, launch)
    cid, turn, old_token = crashed["cid"], crashed["turn"], crashed["token"]
    gate: Gate = launch.gate

    # The operator's dry run, on the stopped service.
    code, report, _ = cli(cid, turn)
    assert code == 0
    stale = report["claim_fingerprint"]

    # While they deliberated, the service was restarted (recovery) and the user retried:
    # the turn is PROCESSING again — under a different claim — and that process then died.
    gate.release()
    restarted = launch(pg).wait_serving()
    restarted.register_document()
    gate.hold()
    thread, outcome = asynchronously(lambda: restarted.chat(cid, turn))
    assert gate.wait_reached()
    status, new_token = turn_row(pg, cid, turn)
    assert status == "PROCESSING" and new_token not in (None, old_token)
    assert restarted.stop(signal.SIGKILL) == -signal.SIGKILL
    thread.join(timeout=30)
    assert lock_is_free(pg)
    strand(pg, "c-bystander", "t-bystander", "tok-bystander")  # another stranded turn, not the target

    before = snapshot(pg, cid, "c-bystander")
    code, report, _ = cli.execute(cid, turn, stale)
    assert code == recover_turn.EXIT_REFUSED and report["outcome"] == "CLAIM_CHANGED"
    assert changed_turns(before, snapshot(pg, cid, "c-bystander")) == [], "a stale fingerprint changed a row"
    assert turn_row(pg, cid, turn) == ("PROCESSING", new_token)
    assert turn_row(pg, "c-bystander", "t-bystander") == ("PROCESSING", "tok-bystander")

    # The operator starts over: a fresh dry run gives a different fingerprint, and that one works.
    code, report, _ = cli(cid, turn)
    assert code == 0 and report["claim_fingerprint"] != stale
    code, report, _ = cli.execute(cid, turn, report["claim_fingerprint"])
    assert code == 0 and report["outcome"] == "RELEASED"
    assert turn_row(pg, cid, turn) == ("FAILED", None)
    assert turn_row(pg, "c-bystander", "t-bystander") == ("PROCESSING", "tok-bystander")
    assert [role for role, _ in role_rows(pg, cid)] == ["USER"]


# ---------------------------------- E: wrong targets and a repeated run, real exit statuses


@requires_postgres
def test_wrong_targets_and_repeated_runs_have_the_documented_exit_status_and_change_nothing(
    pg, cli
) -> None:
    from dask.conversation.models import AssistantResult, Message, MessageRole, ResultType
    from dask.infrastructure.persistence.postgres_conversations import PostgresConversationRepository

    pg_support.truncate(pg)
    strand(pg, "c-live", "t-live", "tok-live")
    strand(pg, "c-done", "t-done", "tok-done")
    strand(pg, "c-fail", "t-fail", "tok-fail")
    repo = PostgresConversationRepository(pg)
    repo.complete_turn(
        "c-done", "t-done",
        Message("a-done", MessageRole.ASSISTANT, "답변", q("x").created_at, reply_to="m-t-done",
                result=AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)),
        "tok-done",
    )
    repo.fail_turn("c-fail", "t-fail", "tok-fail")
    cids = ("c-live", "c-done", "c-fail")
    before = snapshot(pg, *cids)
    bogus = "0" * 12

    cases = [
        ("unknown conversation", ("no-such-conversation", "t-live"), recover_turn.EXIT_NOTHING),
        ("unknown turn", ("c-live", "no-such-turn"), recover_turn.EXIT_NOTHING),
        ("a turn of another conversation", ("c-done", "t-live"), recover_turn.EXIT_NOTHING),
        ("already COMPLETED", ("c-done", "t-done"), recover_turn.EXIT_NOTHING),
        ("already FAILED", ("c-fail", "t-fail"), recover_turn.EXIT_NOTHING),
    ]
    for label, (cid, turn), expected in cases:
        for extra in ((), ("--execute", "--expect-claim-fingerprint", bogus)):
            code, report, _ = cli(cid, turn, *extra)
            assert code == expected, (label, extra, code)
            assert report["outcome"] == "NOTHING_TO_RECOVER", (label, extra, report)
    assert snapshot(pg, *cids) == before, "a wrong target changed the database"

    # Usage errors come from argparse, before anything is read: exit 2.
    usage = subprocess.run(
        [sys.executable, "-m", "dask.admin.recover_turn", "--conversation-id", "c-live"],
        cwd=ROOT, env=cli.env, capture_output=True, text=True, timeout=60,
    )
    assert usage.returncode == 2 and usage.stdout == ""
    # --execute without the fingerprint: refused (4), nothing read as a target.
    code, report, _ = cli("c-live", "t-live", "--execute")
    assert code == recover_turn.EXIT_REFUSED and report["outcome"] == "REFUSED"
    assert snapshot(pg, *cids) == before

    # The same run, twice: the first releases, the repeat finds nothing and changes nothing.
    code, report, _ = cli("c-live", "t-live")
    fingerprint = report["claim_fingerprint"]
    first = cli.execute("c-live", "t-live", fingerprint)
    assert (first[0], first[1]["outcome"]) == (0, "RELEASED")
    released = snapshot(pg, *cids)
    assert [d[0] for d in changed_turns(before, released)] == ["c-live"]
    for _ in range(2):
        again = cli.execute("c-live", "t-live", fingerprint)
        assert (again[0], again[1]["outcome"]) == (recover_turn.EXIT_NOTHING, "NOTHING_TO_RECOVER")
        assert again[1]["status"] == "FAILED"
        assert snapshot(pg, *cids) == released, "a repeated run changed the database"
    assert instance_lock_holder_pid(pg) is None
