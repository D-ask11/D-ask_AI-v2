"""`scripts/budget_report.py` against a disposable PostgreSQL (M11-4 S10, ADR-023 §3.8).

The tool is run the way an operator runs it — `main(argv, environ)` over the service's own `DASK_*` settings, and once as
a real subprocess — and what is pinned is what the operator relies on:

    output       the text names every part of the report; a guard that is not ready is never printed as ready, an
                 expired window never as ENFORCE; `--json` is one object with a fixed structure;
    exit codes   0 / 10 / 20 for a report, 11 for `--readiness` that is not ready, 2 for a bad command line, and one
                 code per kind of failure (30 settings, 31 guard OFF, 40 database, 41 privileges, 42 wrong database,
                 43 timeout, 50 anything else) — the report is not made, and the output says what kind, not the
                 database's own words;
    secrets      a password, a provider key, an admin secret, a host, a call id, a prompt: never in stdout or stderr, on
                 success or on any failure;
    read-only    no row written, no epoch started (the tool starts none), no connection left behind, and a SELECT-only
                 role is enough.
"""

from __future__ import annotations

import ast
import io
import json
import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import text

import dask.infrastructure.persistence.postgres_budget_guard as guard_module
from dask.infrastructure.persistence.postgres_budget_guard import PostgresBudgetGuard
from tests_app import pg_support
from tests_app.conftest import TEST_ADMIN_SECRET
from tests_app.pg_support import requires_postgres
from tests_app.test_budget_policy import MODEL
from tests_app.test_postgres_budget_continuity import (  # noqa: F401 - fixtures are used by name
    ACTIVATED,
    M0,
    World,
    add_unreserved,
    pin,
)
from tests_app.test_postgres_budget_diagnostics import held  # noqa: F401
from tests_app.test_postgres_budget_guard import (  # noqa: F401
    SIM_FACTS,
    SIM_NOW,
    T0,
    _engine,
    add_ledger,
    db,
    guards,
    hex32,
    priced,
    register_price,
    reserve,
    simulated_clock,
)

pytestmark = requires_postgres

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "budget_report.py"
UTC = timezone.utc
PASSWORD = "pw-SECRET-4711"
OPENAI_KEY = "sk-SENTINEL-OPENAI-5521"
S0 = datetime(2026, 10, 5, tzinfo=UTC)

import importlib.util  # noqa: E402

_spec = importlib.util.spec_from_file_location("budget_report_cli", SCRIPT)
cli = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = cli
_spec.loader.exec_module(cli)


# ------------------------------------------------------------------------------------ plumbing


def environment(db, mode: str = "ENFORCE", *, url: str | None = None, **over) -> dict[str, str]:
    """The service's own settings, as an environment file would give them, with sentinels where secrets would be."""
    env = {
        "DASK_ENVIRONMENT": "test",
        "DASK_CONVERSATION_STORE": "postgres",
        "DASK_DATABASE_URL": url or db.url.set(password=PASSWORD).render_as_string(hide_password=False),
        "DASK_USAGE_LEDGER_ENABLED": "true",
        "DASK_GENERATION_MODEL": MODEL,
        "DASK_BUDGET_GUARD_MODE": mode,
        "DASK_BUDGET_KRW_PER_USD_CEILING": "1500",
        "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD": "0.05",
        "DASK_BUDGET_SERVICE_TIER_POLICY": "PINNED_DEFAULT",
        "DASK_ADMIN_BEARER_SECRET": TEST_ADMIN_SECRET,
        "OPENAI_API_KEY": OPENAI_KEY,
    }
    env.update(over)
    return env


def run(argv: list[str], env: dict[str, str]) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(argv, env, out, err)
    return code, out.getvalue(), err.getvalue()


def counts(engine) -> dict[str, int]:
    names = ("llm_budget_epochs", "llm_budget_reservations", "llm_budget_observations", "llm_usage_ledger",
             "llm_price_versions", "fx_rate_versions")
    with engine.connect() as connection:
        return {n: connection.execute(text(f"SELECT count(*) FROM {n}")).scalar_one() for n in names}


def guard_connections(engine) -> int:
    with engine.connect() as connection:
        return connection.execute(
            text("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'dask-budget-guard'")
        ).scalar_one()


@pytest.fixture
def world(db, guards, priced):
    return World(db, guards)


@pytest.fixture
def ready(world):
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    return world


# The test cluster's port. A report holds random lowercase-hex ids (`epoch_id`, `call_id`: 32 hex characters), and
# any five-digit run can occur inside one by chance, so the port is a leak only when it is not part of a hex token.
_PORT_LEAK = re.compile(r"(?<![0-9a-f])54390(?![0-9a-f])")


def assert_clean(text_: str, *extra: str) -> None:
    for secret in (PASSWORD, OPENAI_KEY, TEST_ADMIN_SECRET, "127.0.0.1", "postgresql", *extra):
        assert secret not in text_, secret
    assert _PORT_LEAK.search(text_) is None, "54390"


# ====================================================================================== text


def test_the_text_report_of_a_ready_guard_names_every_part_and_exits_zero(ready) -> None:
    code, out, err = run([], environment(ready.engine))

    assert (code, err) == (0, "") and "STATE       ENFORCE ready=true" in out and out.rstrip().endswith("EXIT        0")
    for heading in ("BUDGET", "SPEND", "HELD", "CHECKPOINT", "RECONCILE", "COVERAGE", "MODELS", "EPOCHS", "SIGNALS"):
        assert f"\n{heading}" in "\n" + out, heading
    assert "month 2026-10" in out and "4500 KRW" in out and "gpt-5.4-mini (guard model): ready" in out
    assert_clean(out)


@pytest.mark.parametrize(
    ("mode", "start", "expected"),
    [("ENFORCE", ACTIVATED, "ENFORCE ready=false NOT READY"), ("SHADOW", S0, "SHADOW (limit not enforced) enforce_ready=false")],
)
def test_a_guard_that_is_not_ready_is_never_printed_as_ready(world, mode, start, expected) -> None:
    world.epoch(start, mode=mode)

    code, out, err = run([], environment(world.engine, mode))

    assert err == "" and expected in out and "COVERAGE_GAP" in out
    assert "ready=true" not in out and "enforce_ready=true" not in out


def test_an_expired_window_is_never_printed_as_enforce_or_ready(world, monkeypatch) -> None:
    world.epoch(S0, mode="SHADOW")
    pin(monkeypatch, S0 + timedelta(days=7))

    code, out, err = run([], environment(world.engine, "SHADOW"))

    status = next(line for line in out.splitlines() if line.startswith("STATE"))
    assert code == 10 and "SHADOW_EXPIRED" in status and "ready=true" not in out and "ENFORCE" not in status
    assert "state=ENFORCE" not in out and "not ready because: SHADOW_EXPIRED_NOT_READY, COVERAGE_GAP" in out
    assert "OVER: SHADOW_EXPIRED" in out and "SHADOW_EXPIRED_UNCONFIRMED" in out


def test_the_shadow_window_and_the_run_are_described(world) -> None:
    world.epoch(S0, mode="SHADOW")
    code, out, _ = run([], environment(world.engine, "SHADOW"))
    assert code == 0 and "WINDOW      SHADOW opened 2026-10-05T00:00:00Z, ends 2026-10-12T00:00:00Z" in out
    assert "SHADOW (limit not enforced) enforce_ready=false blocking=COVERAGE_GAP" in out


def test_a_run_that_began_in_enforce_says_it_has_no_window(world) -> None:
    world.epoch(datetime(2026, 10, 8, tzinfo=UTC), mode="ENFORCE")
    world.epoch(datetime(2026, 10, 9, tzinfo=UTC), mode="SHADOW")
    code, out, _ = run([], environment(world.engine, "SHADOW"))
    assert "none: the current run began in ENFORCE, which opens no window" in out and "SHADOW_EXPIRED" in out


def test_orphans_are_listed_by_cause_with_their_amounts(ready) -> None:
    for _ in range(2):
        held(ready, reserved_at=SIM_NOW - timedelta(hours=1))
    failed = hex32()
    held(ready, call_id=failed, reserved_at=SIM_NOW - timedelta(hours=1))
    add_ledger(ready.engine, call_id=failed, at=T0, status="NO_RESPONSE", outcome_="FAILED")

    code, out, _ = run([], environment(ready.engine))

    assert "3 orphan" in out and "NO_ROW_SAME_EPOCH: 2" in out and "LEDGER_NO_RESPONSE_FAILED: 1" in out
    assert "orphans hold 0.113418 USD" in out and "% of the limit" in out and "oldest 0d 1h 0m" in out
    assert code == 10  # three of three reservations are orphans: well past five percent


def test_the_checkpoint_the_ignored_observations_and_the_clock_are_in_the_text(world) -> None:
    world.epoch(ACTIVATED, mode="ENFORCE")
    bad = world.observe(cutoff=ACTIVATED - timedelta(days=1), observed_at=ACTIVATED - timedelta(days=1))
    code, out, _ = run([], environment(world.engine))
    assert "none valid (1 entered for the month)" in out and f"ignored {bad}: V2_NOT_SETTLED, V4_BEFORE_CONTINUITY" in out
    assert "COVERAGE_GAP: no checkpoint and the run began inside the month" in out
    assert "RECONCILE   OK" in out and "until it blocks" in out


# ====================================================================================== JSON

TOP_LEVEL = {
    "anomalies", "budget", "checkpoint", "coverage", "epochs", "exit_code", "generated_at", "models", "month",
    "month_end", "month_is_current", "month_start", "orphans", "reconciliation", "schema_version", "spend", "state",
    "warnings", "window",
}


def test_the_json_is_one_object_with_a_fixed_structure_and_the_same_numbers_as_the_text(ready) -> None:
    guard = ready.guard(mode=guard_module.GuardMode.ENFORCE)
    reserve(guard)
    code, out, err = run(["--json"], environment(ready.engine))
    data = json.loads(out)

    assert (code, err) == (0, "") and set(data) == TOP_LEVEL and data["schema_version"] == 1 and data["exit_code"] == 0
    assert set(data["state"]) == {"mode", "state", "ready", "reasons", "log_reasons", "warnings", "complete", "checks", "status", "model"}
    assert set(data["budget"]) >= {"monthly_budget_krw", "usable_limit_krw", "spent_usd", "spent_krw", "remaining_krw", "exhausted"}
    assert set(data["orphans"]) >= {"reservations", "orphans", "unsettled_usd", "by_cause", "journal_ids_given"}
    assert data["spend"]["total_usd"] == "0.0378060000" and data["state"]["ready"] is True
    assert data["models"][0]["model"] == MODEL and data["generated_at"] == "2026-10-10T04:00:00Z"
    assert out == json.dumps(data, indent=2, sort_keys=True) + "\n"  # (stable: sorted keys, one object)
    assert_clean(out)


def test_the_json_carries_the_same_facts_as_the_report_the_guard_makes(ready) -> None:
    guard = ready.guard(mode=guard_module.GuardMode.ENFORCE)
    reserve(guard)
    expected = guard.diagnostics().to_dict()
    _, out, _ = run(["--json"], environment(ready.engine))
    data = json.loads(out)
    for section in ("budget", "spend", "orphans", "checkpoint", "reconciliation", "coverage", "models", "state", "window"):
        assert data[section] == expected[section], section


# =================================================================================== readiness


def test_readiness_is_exit_zero_only_when_the_guard_can_enforce(ready) -> None:
    code, out, _ = run(["--readiness"], environment(ready.engine))
    assert code == 0 and out.splitlines()[0] == "ENFORCE ready=true" and "not ready" not in out


def test_readiness_lists_every_reason_and_exits_eleven(world) -> None:
    world.epoch(ACTIVATED, mode="ENFORCE")
    add_unreserved(world, at=datetime(2026, 10, 6, tzinfo=UTC))
    code, out, _ = run(["--readiness"], environment(world.engine))
    assert code == 11 and "ENFORCE ready=false NOT READY" in out and "not ready because: COVERAGE_GAP, BYPASS_SUSPECTED" in out
    assert "ready=true" not in out


def test_readiness_in_json(world) -> None:
    world.epoch(ACTIVATED, mode="ENFORCE")
    code, out, _ = run(["--readiness", "--json"], environment(world.engine))
    data = json.loads(out)
    assert code == 11 and data["ready"] is False and data["reasons"] == ["COVERAGE_GAP"] and data["state"] == "ENFORCE"
    assert set(data) == {"status", "state", "mode", "ready", "reasons", "log_reasons", "warnings", "complete", "model", "month", "generated_at", "window_start", "window_end"}


def test_readiness_of_an_expired_window_says_so(world, monkeypatch) -> None:
    world.epoch(S0, mode="SHADOW")
    pin(monkeypatch, S0 + timedelta(days=7))
    code, out, _ = run(["--readiness"], environment(world.engine, "SHADOW"))
    assert code == 11 and out.splitlines()[0].startswith("SHADOW_EXPIRED ready=false") and "SHADOW_EXPIRED_NOT_READY" in out
    assert "ENFORCE" not in out.splitlines()[0]


# ==================================================================================== exit codes


def test_a_report_with_a_ledger_row_nobody_reserved_exits_twenty(ready) -> None:
    add_unreserved(ready, at=datetime(2026, 10, 4, tzinfo=UTC))
    code, out, _ = run([], environment(ready.engine))
    assert code == 20 and "BYPASS_SUSPECTED" in out and "anomalies: BYPASS_SUSPECTED" in out


def test_a_spent_month_exits_ten_and_says_so(ready) -> None:
    env = environment(ready.engine, DASK_BUDGET_MONTHLY_KRW="50", DASK_BUDGET_USABLE_RATIO="1")
    held(ready, usd=Decimal("0.05"), reserved_at=SIM_NOW)  # 75 KRW held against a 50 KRW month

    code, out, _ = run([], env)

    assert code == 10 and "[EXHAUSTED]" in out and "BUDGET_EXHAUSTED" in out


def test_a_reconciliation_that_is_due_exits_ten(ready, monkeypatch) -> None:
    pin(monkeypatch, M0 + timedelta(days=10))
    code, out, _ = run([], environment(ready.engine))
    assert code == 10 and "RECONCILE   DUE" in out and "RECONCILIATION_DUE" in out


def test_a_guard_that_is_not_ready_but_has_nothing_wrong_exits_zero(world) -> None:
    world.epoch(ACTIVATED, mode="ENFORCE")
    code, out, _ = run([], environment(world.engine))
    assert code == 0 and "ready=false" in out  # `--readiness` is what turns it into a code


# ====================================================================== options and the journal


def test_another_month_can_be_asked_for(ready) -> None:
    held(ready, at=datetime(2026, 9, 10, tzinfo=UTC))
    code, out, _ = run(["--month", "2026-09", "--json"], environment(ready.engine))
    data = json.loads(out)
    assert data["month"] == "2026-09" and data["month_is_current"] is False and data["orphans"]["reservations"] == 1


@pytest.mark.parametrize("argv", [["--month", "2026-9"], ["--month", "x"], ["--month", "2026-13"], ["--epochs", "0"], ["--epochs", "1001"], ["--bogus"]])
def test_a_bad_command_line_is_exit_two_and_touches_no_database(db, argv) -> None:
    before = counts(db)
    code, out, err = run(argv, environment(db))
    assert code == 2 and counts(db) == before and guard_connections(db) == 0
    assert_clean(out + err)


def test_help_is_zero(db) -> None:
    code, out, err = run(["--help"], {})
    assert code == 0


def test_the_journal_file_is_matched_by_call_id_and_the_ids_never_appear(ready, tmp_path) -> None:
    ids = [hex32() for _ in range(2)]
    for call_id in ids:
        held(ready, call_id=call_id, reserved_at=SIM_NOW - timedelta(hours=1))
    journal = tmp_path / "journal.txt"
    journal.write_text("".join(f"Oct 10 dask: llm usage ledger write failed call_id={c}\n" for c in ids[:1]) + "noise " + hex32() + "\n")

    code, out, _ = run(["--journal-callids", str(journal), "--json"], environment(ready.engine))
    data = json.loads(out)

    assert data["orphans"]["journal_ids_given"] == 2 and data["orphans"]["orphans_in_journal"] == 1
    assert not any(c in out for c in ids)
    _, text_out, _ = run(["--journal-callids", str(journal)], environment(ready.engine))
    assert "journal: 1 of 2 orphans named in 2 call ids" in text_out


def test_a_journal_that_cannot_be_read_is_exit_two(ready, tmp_path) -> None:
    code, out, err = run(["--journal-callids", str(tmp_path / "missing.txt")], environment(ready.engine))
    assert code == 2 and "cannot be read" in err and str(tmp_path) not in err and out == ""


# ====================================================================================== failures


def test_settings_that_are_invalid_are_exit_thirty_and_name_the_variable(db) -> None:
    env = environment(db)
    del env["DASK_BUDGET_KRW_PER_USD_CEILING"]
    code, out, err = run([], env)
    assert code == 30 and "CONFIG_INVALID" in err and "DASK_BUDGET_KRW_PER_USD_CEILING" in err
    assert_clean(out + err)


def test_a_guard_that_is_off_here_is_exit_thirty_one(db) -> None:
    code, out, err = run([], {k: v for k, v in environment(db).items() if not k.startswith("DASK_BUDGET")})
    assert code == 31 and "GUARD_OFF" in err and "OFF" in err
    assert_clean(out + err)


def test_a_database_that_cannot_be_reached_is_exit_forty_and_leaks_nothing(db) -> None:
    url = db.url.set(port=54399, password=PASSWORD).render_as_string(hide_password=False)
    code, out, err = run([], environment(db, url=url))
    assert code == 40 and "DATABASE_UNAVAILABLE" in err
    assert_clean(out + err, "54399")


def test_a_role_that_may_not_read_is_exit_forty_one(db, guards, ready) -> None:
    role = f"ro_{hex32()[:10]}"
    with db.begin() as connection:
        connection.execute(text(f'CREATE ROLE "{role}" LOGIN'))
        connection.execute(text(f'GRANT USAGE ON SCHEMA public TO "{role}"'))
        connection.execute(text(f'GRANT SELECT ON ALL TABLES IN SCHEMA public TO "{role}"'))
        connection.execute(text(f'REVOKE SELECT ON llm_budget_epochs FROM "{role}"'))
    try:
        url = db.url.set(username=role).render_as_string(hide_password=False)
        code, out, err = run([], environment(db, url=url))
    finally:
        with db.begin() as connection:
            connection.execute(text(f'DROP OWNED BY "{role}"'))
            connection.execute(text(f'DROP ROLE "{role}"'))
    assert code == 41 and "PERMISSION_DENIED" in err
    assert_clean(out + err, role)


@pytest.mark.parametrize("revision", ["0003", "0001"])
def test_a_database_at_another_schema_revision_is_exit_forty_two(ready, revision) -> None:
    with ready.engine.begin() as connection:
        connection.execute(text("UPDATE alembic_version SET version_num = :v"), {"v": revision})
    try:
        code, out, err = run([], environment(ready.engine))
    finally:
        with ready.engine.begin() as connection:
            connection.execute(text("UPDATE alembic_version SET version_num = :v"), {"v": pg_support.head_revision()})
    assert code == 42 and "DATABASE_MISMATCH" in err
    assert_clean(out + err)


def test_a_database_marked_for_another_environment_is_exit_forty_two(ready) -> None:
    pg_support.mark_database(ready.engine, "local")
    try:
        code, out, err = run([], environment(ready.engine))
    finally:
        pg_support.mark_database(ready.engine, "test")
    assert code == 42 and "DATABASE_MISMATCH" in err


def test_a_statement_that_times_out_is_exit_forty_three(ready, monkeypatch) -> None:
    monkeypatch.setattr(cli, "STATEMENT_TIMEOUT_MS", 200)
    monkeypatch.setattr(guard_module, "_DIAG_EPOCHS", text("SELECT now(), pg_sleep(1)"))
    code, out, err = run([], environment(ready.engine))
    assert code == 43 and "TIMEOUT" in err
    assert_clean(out + err)


def test_anything_else_is_exit_fifty_by_class_name_and_its_text_is_not_printed(ready, monkeypatch) -> None:
    def boom(self, *a, **k):
        raise RuntimeError(f"secret-xyz postgresql://u:{PASSWORD}@10.9.9.9/db {OPENAI_KEY}")

    monkeypatch.setattr(PostgresBudgetGuard, "diagnostics", boom)
    code, out, err = run([], environment(ready.engine))
    assert code == 50 and "INTERNAL_ERROR: unexpected failure (RuntimeError)" in err
    assert_clean(out + err, "secret-xyz", "10.9.9.9")


def test_a_failure_in_json_is_one_error_object(db) -> None:
    code, out, err = run(["--json"], environment(db, url=db.url.set(port=54399).render_as_string(hide_password=False)))
    assert code == 40 and err == "" and json.loads(out) == {
        "error": {"kind": "DATABASE_UNAVAILABLE", "exit_code": 40, "message": json.loads(out)["error"]["message"]}
    }


# ======================================================================= read-only, no secrets


def test_the_tool_writes_nothing_starts_no_epoch_and_leaves_no_connection(ready) -> None:
    held(ready, reserved_at=SIM_NOW - timedelta(hours=1))
    add_unreserved(ready, at=datetime(2026, 10, 4, tzinfo=UTC))
    before = counts(ready.engine)

    for argv in ([], ["--json"], ["--readiness"], ["--month", "2026-09"]):
        run(argv, environment(ready.engine))
        assert counts(ready.engine) == before, argv
        assert guard_connections(ready.engine) == 0, argv


def test_a_role_that_can_only_select_runs_the_whole_tool(ready) -> None:
    role = f"ro_{hex32()[:10]}"
    with ready.engine.begin() as connection:
        connection.execute(text(f'CREATE ROLE "{role}" LOGIN'))
        connection.execute(text(f'GRANT USAGE ON SCHEMA public TO "{role}"'))
        connection.execute(text(f'GRANT SELECT ON ALL TABLES IN SCHEMA public TO "{role}"'))
    try:
        url = ready.engine.url.set(username=role).render_as_string(hide_password=False)
        before = counts(ready.engine)
        results = [run(argv, environment(ready.engine, url=url)) for argv in ([], ["--json"], ["--readiness"])]
        assert [r[0] for r in results] == [0, 0, 0]
        assert counts(ready.engine) == before
    finally:
        with ready.engine.begin() as connection:
            connection.execute(text(f'DROP OWNED BY "{role}"'))
            connection.execute(text(f'DROP ROLE "{role}"'))


def test_no_secret_a_call_id_or_a_conversation_text_is_in_any_output(ready, tmp_path) -> None:
    ids = [hex32() for _ in range(2)]
    for call_id in ids:
        held(ready, call_id=call_id, reserved_at=SIM_NOW - timedelta(hours=1))
    journal = tmp_path / "j.txt"
    journal.write_text("\n".join(ids))
    outputs = []
    for argv in ([], ["--json"], ["--readiness"], ["--journal-callids", str(journal)], ["--journal-callids", str(journal), "--json"]):
        _, out, err = run(argv, environment(ready.engine))
        outputs.append(out + err)
    blob = "\n".join(outputs)
    assert_clean(blob, *ids)
