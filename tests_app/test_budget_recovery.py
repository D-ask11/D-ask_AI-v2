"""The recovery runbook, proved (M11-4 S11, ADR-023 §3.6; `deploy/README.md` "Monthly budget guard — runbook").

Each test is one row of the runbook: the failure is **reproduced** on a disposable PostgreSQL, what the guard and
`scripts/budget_report.py` show for it is **asserted**, the one lever the runbook names is **pulled** (a registration,
a setting, a restart, or the passing of time), and the state afterwards is **re-verified** the way an operator would.
The levers are the ones the database lets the service's operators have: a price row, an observation row, a setting. There
is no lever that edits or removes a reservation, a ledger row or an epoch, and none that switches the guard off; the tests
that end in "no lever" say so and pin it.

Test values only. None of the numbers or the model name is a production value.

    R1  a required setting is missing or malformed            operator   (settings; the service does not start)
    R2  the model has no registered price                      operator   (04_register_price.sql; no restart)
    R3  the price evidence expired / does not match / violated operator   (a newer attested price row; no restart)
    R4  the external checkpoint is missing, or has expired     operator   (06_register_budget_observation.sql)
    R5  COVERAGE_GAP after a break in the guard's own record   operator   (a checkpoint after the break)
    R6  BYPASS_SUSPECTED                                       operator   (a checkpoint after the unreserved call)
    R7  PostgreSQL cannot be reached                           automatic  (nothing to do once it is back)
    R8  the month's budget is exhausted                        operator or automatic (setting; or the next month)
    R9  unsettled reservations grow                            no lever   (they stay counted; setting or next month)
"""

from __future__ import annotations

import dataclasses
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

import dask.infrastructure.persistence.postgres_budget_guard as guard_module
from dask.budget import BlockReason, BudgetBlocked, GuardMode, Invariant
from dask.composition_root.config import load_settings
from dask.composition_root.wiring import build_budget_guard
from dask.errors import SystemFailure
from tests_app.pg_support import requires_postgres
from tests_app.test_budget_policy import CFG, MODEL
from tests_app.test_budget_report_cli import assert_clean, environment, run
from tests_app.test_m2_e2e import e2e_settings
from tests_app.test_postgres_budget_assumptions import paired
from tests_app.test_postgres_budget_diagnostics import held
from tests_app.test_postgres_budget_continuity import (  # noqa: F401 - fixtures are used by name
    ACTIVATED,
    World,
    add_unreserved,
    pin,
    refusal,
    world,
)
from tests_app.test_postgres_budget_guard import (  # noqa: F401
    SIM_NOW,
    SMALL,
    T0,
    _engine,
    db,
    guards,
    outcome,
    priced,
    register_price,
    reservation_count,
    reserve,
    simulated_clock,
)

pytestmark = requires_postgres

UTC = timezone.utc
ENFORCE = GuardMode.ENFORCE


def report(world, mode="ENFORCE", *args, **over):
    """`budget_report.py --json` as an operator runs it: (exit code, the parsed report)."""
    code, out, err = run(["--json", *args], environment(world.engine, mode, **over))
    assert err == "", err
    assert_clean(out)
    return code, json.loads(out)


def blocking(world, mode="ENFORCE", **over) -> list[str]:
    code, out, err = run(["--readiness", "--json"], environment(world.engine, mode, **over))
    assert err == ""
    return json.loads(out)["reasons"]


def renew_attestation(db) -> str:
    """The runbook's lever for expired or mismatched evidence: a CHANGE row, same numbers, new effective_from."""
    return register_price(db, start=datetime(2026, 10, 9, tzinfo=UTC))


# ================================================================================================== R1


def test_r1_a_missing_or_malformed_setting_stops_the_service_and_the_tool_and_names_the_variable(db) -> None:
    """Trigger: a variable is absent or malformed. Impact: the service does not start (and the preflight fails).
    Diagnostic: `load_settings` / `budget_report.py` exit 30 CONFIG_INVALID naming the variable, never a value.
    Recovery: set it, run the preflight. Auto: no. Operator: yes."""
    complete = environment(db)
    assert run(["--readiness"], complete)[0] != 30
    for variable in (
        "DASK_BUDGET_KRW_PER_USD_CEILING",
        "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD",
        "DASK_BUDGET_SERVICE_TIER_POLICY",
        "DASK_GENERATION_MODEL",
    ):
        broken = {k: v for k, v in complete.items() if k != variable}
        with pytest.raises(ValueError, match=variable):
            load_settings(broken)
        code, out, err = run(["--readiness"], broken)
        assert code == 30 and "CONFIG_INVALID" in out + err and variable in out + err
        assert_clean(out + err)
        assert run(["--readiness"], {**broken, variable: complete[variable]})[0] != 30  # the recovery

    code, out, err = run(["--readiness"], {**complete, "DASK_BUDGET_KRW_PER_USD_CEILING": "fifteen hundred"})
    assert code == 30 and "CONFIG_INVALID" in out + err
    assert_clean(out + err)


# ================================================================================================== R2


def test_r2_a_model_without_a_price_is_refused_until_one_is_registered_and_needs_no_restart(db, guards) -> None:
    """Trigger: no price row for the configured model. Impact: ENFORCE blocks every call (PRICE_MISSING, 503);
    SHADOW serves and logs. Diagnostic: `--readiness` exit 11 PRICE_MISSING. Recovery: 04_register_price.sql (owner
    role). Re-verify: `--readiness` exit 0, the next call is admitted — by the process that was already running.
    Auto: no. Operator: yes."""
    world = World(db, guards)
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    guard = world.guard(mode=ENFORCE)

    assert blocking(world) == ["PRICE_MISSING"]
    assert run(["--readiness"], environment(db))[0] == 11
    assert refusal(guard).reasons == (BlockReason.PRICE_MISSING,) and reservation_count(db) == 0

    register_price(db)

    assert blocking(world) == [] and run(["--readiness"], environment(db))[0] == 0
    assert outcome(guard)[0] == "admitted"  # the same guard object: nothing was restarted


# ================================================================================================== R3


def test_r3a_an_expired_attestation_blocks_until_a_newer_attested_row_is_registered(db, guards) -> None:
    """Trigger: the attestation is 35 days old or older (a closed boundary). Impact: ENFORCE blocks
    (ASSUMPTION_STALE). Diagnostic: `--readiness` names it; the report's models section shows the age. Recovery: a
    CHANGE row with the same numbers, a later effective_from and a fresh attestation. Re-verify: ready, admitted.
    Auto: no. Operator: yes."""
    world = World(db, guards)
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    register_price(db, attest_ago=timedelta(days=36))
    guard = world.guard(mode=ENFORCE)

    assert blocking(world) == ["ASSUMPTION_STALE"]
    assert refusal(guard).reasons == (BlockReason.ASSUMPTION_STALE,)

    renew_attestation(db)

    assert blocking(world) == [] and outcome(guard)[0] == "admitted"


def test_r3b_a_price_that_was_not_re_checked_blocks_until_a_newer_row_is_registered(db, guards) -> None:
    """Trigger: the price row's own `source_checked_at` is too old. Impact: ENFORCE blocks (PRICE_STALE).
    Recovery: the same CHANGE row, with a new source_checked_at. Auto: no. Operator: yes."""
    world = World(db, guards)
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    register_price(db, checked_ago=timedelta(days=60))
    guard = world.guard(mode=ENFORCE)

    assert blocking(world)[0] == "PRICE_STALE"
    assert refusal(guard).reasons[0] is BlockReason.PRICE_STALE

    renew_attestation(db)

    assert blocking(world) == [] and outcome(guard)[0] == "admitted"


def test_r3c_a_service_tier_policy_the_evidence_does_not_attest_blocks_until_they_agree(db, guards) -> None:
    """Trigger: the adapter's declared policy (DASK_BUDGET_SERVICE_TIER_POLICY) is not the one the price row attests.
    Impact: ENFORCE blocks (ASSUMPTION_UNVERIFIED) — a changed setting cannot make a call cheaper than the evidence
    says. Recovery (either): restore the setting, or register a row that attests the new policy. Auto: no."""
    world = World(db, guards)
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    register_price(db)  # attests PINNED_DEFAULT
    attested = {
        "DASK_BUDGET_SERVICE_TIER_POLICY": "PROJECT_ATTESTED_DEFAULT",
        "DASK_BUDGET_TIER_ATTESTATION_BY": "reviewer",
        "DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT": "2026-10-09T00:00:00+00:00",
        "DASK_BUDGET_TIER_ATTESTATION_EVIDENCE_URLS": "https://example.test/evidence",
    }
    guard = world.guard(mode=ENFORCE, service_tier_policy="PROJECT_ATTESTED_DEFAULT")

    assert blocking(world, **attested) == ["ASSUMPTION_UNVERIFIED"]
    assert refusal(guard).reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)

    register_price(db, start=datetime(2026, 10, 9, tzinfo=UTC), policy="PROJECT_ATTESTED_DEFAULT")

    assert blocking(world, **attested) == [] and outcome(guard)[0] == "admitted"
    # and the other way round: the original setting is unverified by the new row until it is attested again
    assert blocking(world) == ["ASSUMPTION_UNVERIFIED"]


def test_r3d_a_violated_invariant_blocks_the_model_until_a_later_attested_row_clears_it(db, guards) -> None:
    """Trigger: a settled call whose ledger row contradicts the attestation (I1-I4: tier, model, verification).
    Impact: ENFORCE blocks the model (ASSUMPTION_VIOLATED) from then on. Diagnostic: the report lists the invariants.
    Recovery: investigate, then register a row with a LATER effective_from and a fresh attestation (a CORRECTION of the
    old row does not clear it: only a later row says it was looked at again). Auto: no. Operator: yes."""
    world = World(db, guards)
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    register_price(db)
    guard = world.guard(mode=ENFORCE)
    paired(guard, db, at=datetime(2026, 10, 7, tzinfo=UTC), tier="flex")  # a call that was not on the standard tier

    assert blocking(world) == ["ASSUMPTION_VIOLATED"]
    code, data = report(world)
    assert any(m["violated_invariants"] for m in data["models"]) and data["state"]["ready"] is False
    assert refusal(guard).invariants == (Invariant.I3_SERVICE_TIER_NOT_VERIFIED,)

    renew_attestation(db)  # effective 9 October, after the violating call

    assert blocking(world) == [] and outcome(guard)[0] == "admitted"


# ================================================================================================== R4


def test_r4a_a_missing_checkpoint_in_a_month_the_guard_did_not_see_is_a_gap_until_one_is_registered(world) -> None:
    """Trigger: the guard was switched on mid-month and no external observation covers what came before.
    Impact: ENFORCE blocks (COVERAGE_GAP); SHADOW serves and says so. Diagnostic: `--readiness` COVERAGE_GAP, the
    report's coverage section (continuity_start). Recovery: 06_register_budget_observation.sql with a cutoff after the
    guard's first epoch, observed at least 24 hours after the cutoff. Auto: no. Operator: yes."""
    world.epoch(ACTIVATED, mode="ENFORCE")
    guard = world.guard(mode=ENFORCE)

    assert blocking(world) == ["COVERAGE_GAP"]
    _, data = report(world)
    assert data["coverage"]["gap"] is True and data["coverage"]["continuity_start"] == "2026-10-03T00:00:00Z"
    assert refusal(guard).reasons == (BlockReason.COVERAGE_GAP,)

    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="0")

    assert blocking(world) == [] and outcome(guard)[0] == "admitted"
    assert report(world)[1]["coverage"]["gap"] is False


def test_r4b_a_checkpoint_that_is_too_old_blocks_at_fourteen_days_and_a_new_one_unblocks(world, monkeypatch) -> None:
    """Trigger: the last reconciliation (or the start of the month, without one) is 14 days old: warning from 10 days
    (RECONCILIATION_DUE), block at 14 (RECONCILIATION_STALE). Recovery: register a newer observation. Auto: no."""
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    guard = world.guard(mode=ENFORCE)

    pin(monkeypatch, datetime(2026, 10, 12, tzinfo=UTC))  # 11 days after the month began: due, not stale
    code, data = report(world)
    assert "RECONCILIATION_DUE" in data["warnings"] and data["state"]["ready"] is True and outcome(guard)[0] == "admitted"

    pin(monkeypatch, datetime(2026, 10, 16, tzinfo=UTC))  # 15 days: stale
    assert blocking(world) == ["RECONCILIATION_STALE"]
    assert refusal(guard).reasons == (BlockReason.RECONCILIATION_STALE,)

    world.observe(cutoff=datetime(2026, 10, 14, tzinfo=UTC), external="0")  # the provider's figure, read on the 16th

    assert blocking(world) == [] and outcome(guard)[0] == "admitted"
    assert "RECONCILIATION_DUE" not in report(world)[1]["warnings"]


# ================================================================================================== R5


def test_r5_a_break_in_the_guards_own_record_is_a_gap_until_a_checkpoint_after_the_break(world) -> None:
    """Trigger: a start with the guard OFF or the usage ledger off between two guarded runs (in production OFF is
    refused, so this is a ledger switched off, or a restore). Impact: ENFORCE blocks (COVERAGE_GAP): calls in the
    break were not seen. Diagnostic: the report's continuity_start is the first epoch AFTER the break. Recovery: a
    checkpoint with a cutoff after it. Auto: no. Operator: yes."""
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    world.epoch(datetime(2026, 10, 4, tzinfo=UTC), ledger=False)  # a start with the ledger off: the run is broken
    world.epoch(datetime(2026, 10, 4, 1, tzinfo=UTC))
    guard = world.guard(mode=ENFORCE)

    assert blocking(world) == ["COVERAGE_GAP"]
    assert report(world)[1]["coverage"]["continuity_start"] == "2026-10-04T01:00:00Z"
    assert refusal(guard).reasons == (BlockReason.COVERAGE_GAP,)

    world.observe(cutoff=datetime(2026, 10, 6, tzinfo=UTC), external="0")

    assert blocking(world) == [] and outcome(guard)[0] == "admitted"


# ================================================================================================== R6


def test_r6_a_ledger_row_nobody_reserved_is_a_suspected_bypass_until_a_checkpoint_after_it(world) -> None:
    """Trigger: a ledger row with no reservation inside the guarded run (a code path that did not ask the guard, a
    restored row, a second writer). Impact: ENFORCE blocks (BYPASS_SUSPECTED) and the report exits 20. Diagnostic: the
    report's coverage.unreserved_rows. Recovery: investigate where it came from; then a checkpoint whose cutoff is after
    it (the provider's figure now accounts for it). The row itself is never deleted. Auto: no. Operator: yes."""
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    guard = world.guard(mode=ENFORCE)
    add_unreserved(world, at=datetime(2026, 10, 6, tzinfo=UTC))

    assert blocking(world) == ["BYPASS_SUSPECTED"]
    code, data = report(world)
    assert code == 20 and "BYPASS_SUSPECTED" in data["anomalies"] and data["coverage"]["unreserved_rows"] == 1
    assert refusal(guard).reasons == (BlockReason.BYPASS_SUSPECTED,)

    world.observe(cutoff=datetime(2026, 10, 8, tzinfo=UTC), external="0.10")

    assert blocking(world) == [] and outcome(guard)[0] == "admitted"
    assert report(world)[1]["coverage"]["unreserved_rows"] == 0


# ================================================================================================== R7


def test_r7_a_database_that_cannot_be_reached_stops_the_start_and_the_tool_and_recovers_by_itself(db, guards, monkeypatch) -> None:
    """Trigger: PostgreSQL is down, unreachable, or answers a read with an error. Impact: no call is made in ANY
    mode — a reservation that cannot be recorded stops the call (GUARD_UNAVAILABLE, 503); the service does not
    start. Diagnostic: `budget_report.py` exit 40 DATABASE_UNAVAILABLE (never the address). Recovery: bring the
    database back; nothing else — the running process reconnects. Re-verify: `--readiness`. Auto: yes. Operator: only
    for the database itself."""
    world = World(db, guards)
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    register_price(db)
    guard = world.guard(mode=ENFORCE)
    assert outcome(guard)[0] == "admitted"

    # (a) the database is not there: the tool and the start say so, and say nothing about where it is
    nowhere = db.url.set(port=1).render_as_string(hide_password=False)
    code, out, err = run(["--readiness"], environment(db, url=nowhere))
    assert code == 40 and "DATABASE_UNAVAILABLE" in out + err
    assert_clean(out + err, "port=1")
    settings = e2e_settings(
        conversation_store="postgres", database_url=nowhere, usage_ledger_enabled=True, generation_model=MODEL,
        budget_guard_mode="ENFORCE", budget_krw_per_usd_ceiling=Decimal(1500),
        budget_unknown_call_penalty_usd=Decimal("0.05"), budget_service_tier_policy="PINNED_DEFAULT",
    )
    with pytest.raises(SystemFailure) as stopped:
        build_budget_guard(settings, start=False)  # (what the preflight runs)
    assert "127.0.0.1" not in str(stopped.value) and "port" not in str(stopped.value).lower()

    # (b) a read fails while the process runs: every mode refuses and nothing is written
    original = guard_module._MONTH_ROWS
    monkeypatch.setattr(guard_module, "_MONTH_ROWS", text("SELECT * FROM no_such_table WHERE :start < :end"))
    before = reservation_count(db)
    assert refusal(guard).reasons == (BlockReason.GUARD_UNAVAILABLE,) and reservation_count(db) == before

    monkeypatch.setattr(guard_module, "_MONTH_ROWS", original)  # the database is back
    assert outcome(guard)[0] == "admitted"  # the same process, no restart
    assert run(["--readiness"], environment(db))[0] == 0


# ================================================================================================== R8


def test_r8_an_exhausted_month_blocks_until_the_budget_is_raised_or_the_month_ends(world, monkeypatch) -> None:
    """Trigger: reservations and spend reach the usable limit (budget x 0.9). Impact: ENFORCE blocks new model calls
    (BUDGET_EXHAUSTED, 503); the answers that need no model still work; readiness stays ready (it does not depend on
    the size of a call). Diagnostic: the report's budget.exhausted and remaining. Recovery: either raise
    DASK_BUDGET_MONTHLY_KRW and restart (operator: a real decision about money), or wait for the next month in
    Asia/Seoul (automatic). Re-verify: the next call is admitted. Provider-side limits are not a cap and are not used."""
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    small_month = dataclasses.replace(CFG, monthly_budget_krw=Decimal(100))  # 90 KRW usable: one call fits, two do not
    guard = world.guard(small_month, mode=ENFORCE)
    assert outcome(guard)[0] == "admitted"

    assert refusal(guard).reasons == (BlockReason.BUDGET_EXHAUSTED,)
    code, data = report(world, DASK_BUDGET_MONTHLY_KRW="100")
    assert code in (0, 10) and data["budget"]["exhausted"] is False  # one more small call does not fit, ~32 KRW is left
    assert data["state"]["ready"] is True  # readiness is independent of the size of the next call

    # lever 1: a higher budget (a setting, then a restart: the epoch records the change; it never blocks)
    bigger = world.guard(dataclasses.replace(CFG, monthly_budget_krw=Decimal(5000)), mode=ENFORCE)
    assert outcome(bigger)[0] == "admitted"

    # lever 2: the month ends (31 October 15:00Z is 1 November 00:00 KST); the new month starts at zero
    pin(monkeypatch, datetime(2026, 10, 31, 15, 0, 1, tzinfo=UTC))
    after = outcome(guard, at=datetime(2026, 10, 31, 15, 0, 1, tzinfo=UTC))
    assert after[0] == "admitted", after


# ================================================================================================== R9


def test_r9_unsettled_reservations_stay_counted_and_there_is_no_lever_that_releases_them(world, monkeypatch) -> None:
    """Trigger: reservations without a ledger row — a process that died between the reservation and the call's record
    (NO_ROW_AFTER_RESTART), a record that failed (LEDGER_*). Impact: each is counted at its WORST case until the
    month ends, so a stream of them eats the budget and ENFORCE blocks (BUDGET_EXHAUSTED); an in-flight one (age <= 90 s)
    is expected. Diagnostic: the report's `orphans` section by cause, the ORPHAN_RATIO_HIGH warning, `--journal-callids`
    for the cause. Recovery: there is no release — an append-only reservation is never edited or deleted (the owner role
    included); raise the budget, or the month ends. That is the conservative design, and it is a product decision
    (a documented void/release procedure), see the S11 report. Auto: only by the month ending. Operator: the budget."""
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    guard = world.guard(mode=ENFORCE)
    for hour in range(6):
        held(world, at=datetime(2026, 10, 9, hour, tzinfo=UTC), reserved_at=datetime(2026, 10, 9, hour, tzinfo=UTC))

    code, data = report(world)
    assert data["orphans"]["reservations"] == 6 and data["orphans"]["orphans"] == 6
    assert "ORPHAN_RATIO_HIGH" in data["warnings"]
    assert data["orphans"]["unsettled_usd"] == "0.2268360000"  # six at the worst case
    assert data["spend"]["total_usd"] == "0.2268360000"  # and they are what the month has "spent"

    for statement in (
        "UPDATE llm_budget_reservations SET reserved_usd = 0",
        "DELETE FROM llm_budget_reservations",
        "TRUNCATE llm_budget_reservations",
    ):
        with pytest.raises(DBAPIError), world.engine.begin() as connection:  # even for the role that owns the table
            connection.exec_driver_sql(statement)

    tight = dataclasses.replace(CFG, monthly_budget_krw=Decimal(300))  # 270 KRW usable = 0.18 USD: the orphans exceed it
    blocked = world.guard(tight, mode=ENFORCE)
    assert refusal(blocked).reasons == (BlockReason.BUDGET_EXHAUSTED,)
    assert outcome(world.guard(dataclasses.replace(CFG, monthly_budget_krw=Decimal(5000)), mode=ENFORCE))[0] == "admitted"
