"""`PostgresBudgetGuard.diagnostics()` over a real PostgreSQL (M11-4 S10, ADR-023 §3.8).

Runs against the disposable cluster of `DASK_TEST_DATABASE_URL` (`requires_postgres`); nothing here touches an
operating database or the OpenAI API. The report is one read-only look at one snapshot and one instant; what is
pinned is that it says what the rows say, and only that:

  state         mode, derived state, `ready` and the reasons it is not, the SHADOW window (when it opened, when it
                ends, whether it is over), and never `ready=true` for a guard that is not ready nor `ENFORCE` for
                an expired one;
  money         the month's budget, the usable limit, the spend (settled + held + penalty), what is left, exhausted
                or nearly so — in KRW and USD at the rate the budget is judged with;
  orphans       every reservation SETTLED, IN_FLIGHT (TTL, closed) or ORPHAN with one of the six causes the rows give,
                their count, amount and share of the limit, summing to what the aggregate holds;
  continuity    the checkpoint and why an observation was ignored, the reconciliation clock (due / stale to the
                second), coverage and the rows nobody reserved;
  assumptions   per model: the price, its age, the attestation and its age, I1..I4;
  epochs        the starts, the configuration fingerprint now and at the last start, the changes;
  read-only     a READ ONLY transaction, no write, no lock, nothing counted twice, a SELECT-only role is enough, and
                one snapshot: a row committed while the report is being made is in none of it.
"""

from __future__ import annotations

import dataclasses
import json
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import event, text

import dask.infrastructure.persistence.postgres_budget_guard as guard_module
from dask.budget import BlockReason, GuardMode, config_fingerprint
from dask.infrastructure.persistence.postgres_budget_guard import (
    PostgresBudgetGuard,
    create_budget_engine,
)
from tests_app.pg_support import requires_postgres
from tests_app.test_budget_policy import CFG, MODEL
from tests_app.test_postgres_budget_continuity import (  # noqa: F401 - fixtures are used by name
    ACTIVATED,
    M0,
    TICK,
    World,
    add_unreserved,
    pin,
    since_august,
    world,
)
from tests_app.test_postgres_budget_guard import (  # noqa: F401
    NOV_FIRST,
    OCT,
    SIM_NOW,
    SMALL,
    T0,
    _engine,
    add_ledger,
    broken,
    collect_since,
    db,
    guards,
    hex32,
    outcome,
    priced,
    register_price,
    register_rate,
    reserve,
    simulated_clock,
)

pytestmark = requires_postgres

UTC = timezone.utc
TTL = timedelta(seconds=CFG.provider_timeout_seconds + CFG.grace_seconds)  # 90 s
EXACT_TEN = dataclasses.replace(CFG, monthly_budget_krw=Decimal("567.09"), usable_ratio=Decimal(1))
SHADOW, ENFORCE = GuardMode.SHADOW, GuardMode.ENFORCE
S0 = datetime(2026, 10, 5, tzinfo=UTC)  # a SHADOW run that began on the 5th: its window ends on the 12th


def held(world, *, at=T0, reserved_at=None, usd=SMALL, call_id=None, model=MODEL, purpose="GENERATION") -> str:
    """A reservation row with its own `reserved_at` (the age the TTL is judged by)."""
    call_id = call_id or hex32()
    with world.engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_budget_reservations (call_id, occurred_at, reserved_at, purpose, model, price_id,"
                " reserved_usd, input_bound_tokens, output_bound_tokens, epoch_id, limit_usd, spent_before_usd)"
                " VALUES (:id, :at, :rat, :purpose, :model, (SELECT price_id FROM llm_price_versions WHERE model = :model LIMIT 1),"
                " :usd, 1256, 8192, :epoch, 3, 0)"
            ),
            {"id": call_id, "at": at, "rat": reserved_at or SIM_NOW - timedelta(hours=1), "purpose": purpose,
             "model": model, "usd": usd, "epoch": world.last_epoch},
        )
    return call_id


def snapshot(d):
    return d.to_dict()


@pytest.fixture
def bare_world(db, guards):
    """A database with no price at all."""
    return World(db, guards)


@pytest.fixture
def ready_world(world):
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    return world


def counts(engine) -> dict[str, int]:
    names = ("llm_budget_epochs", "llm_budget_reservations", "llm_budget_observations", "llm_usage_ledger",
             "llm_price_versions", "fx_rate_versions")
    with engine.connect() as connection:
        return {n: connection.execute(text(f"SELECT count(*) FROM {n}")).scalar_one() for n in names}


# ================================================================================== the shape


def test_a_ready_enforce_guard_reports_ready_and_nothing_to_look_at(ready_world) -> None:
    guard = ready_world.guard(mode=ENFORCE)
    reserve(guard)

    d = guard.diagnostics()

    assert d.state.status == "ENFORCE ready=true" and d.state.ready and d.state.reasons == ()
    assert (d.state.mode, d.state.state, d.state.model, d.state.complete) == ("ENFORCE", "ENFORCE", MODEL, True)
    assert d.state.checks == ("ASSUMPTIONS", "CONTINUITY", "CORE")
    assert (d.anomalies, d.warnings, d.exit_code) == ((), (), 0)
    assert (d.month, d.month_is_current, d.generated_at) == ("2026-10", True, SIM_NOW)
    assert d.schema_version == 1


def test_the_report_is_plain_json_and_money_is_never_a_float(ready_world) -> None:
    guard = ready_world.guard(mode=ENFORCE)
    reserve(guard)

    data = snapshot(guard.diagnostics())

    assert json.loads(json.dumps(data)) == data
    assert data["spend"]["total_usd"] == "0.0378060000" and data["budget"]["usable_limit_usd"] == "3.0000000000"
    assert data["generated_at"] == "2026-10-10T04:00:00Z" and data["exit_code"] == 0

    def floats(value):
        if isinstance(value, float):
            return True
        if isinstance(value, dict):
            return any(floats(v) for v in value.values())
        if isinstance(value, list):
            return any(floats(v) for v in value)
        return False

    assert not floats(data)


# ======================================================================== state and the window


def test_shadow_reports_its_window_and_that_it_could_not_enforce_yet(world) -> None:
    world.epoch(S0, mode="SHADOW")
    d = world.guard(mode=SHADOW).diagnostics()

    assert (d.state.state, d.state.ready) == ("SHADOW", False) and d.state.reasons == ("COVERAGE_GAP",)
    assert d.state.status == "SHADOW (limit not enforced) enforce_ready=false blocking=COVERAGE_GAP"
    assert d.window.opened and d.window.started_at == S0 and d.window.ends_at == S0 + timedelta(days=7)
    assert d.window.seconds_remaining == int((S0 + timedelta(days=7) - SIM_NOW).total_seconds())
    assert (d.window.expired, d.window.run_began_in, d.window.run_started_at) == (False, "SHADOW", S0)
    assert d.exit_code == 0  # not being ready yet is a state, not a thing to be alarmed by


def test_an_expired_window_is_told_from_enforce_and_is_a_warning(world, monkeypatch) -> None:
    world.epoch(S0, mode="SHADOW")
    guard = world.guard(mode=SHADOW)
    pin(monkeypatch, S0 + timedelta(days=7))  # exactly seven days

    d = guard.diagnostics()

    assert d.state.state == "SHADOW_EXPIRED" and d.window.expired and d.window.seconds_remaining is None
    assert d.state.ready is False and d.state.log_reasons[0] == "SHADOW_EXPIRED_NOT_READY"
    assert "ENFORCE" not in d.state.status and "ready=true" not in d.state.status
    assert "SHADOW_EXPIRED_UNCONFIRMED" in d.warnings and d.exit_code == 10


def test_an_expired_window_that_is_ready_says_ready_and_still_not_enforce(world, monkeypatch) -> None:
    world.epoch(S0, mode="SHADOW")
    guard = world.guard(mode=SHADOW)
    world.observe(cutoff=datetime(2026, 10, 6, tzinfo=UTC), external="0")
    pin(monkeypatch, S0 + timedelta(days=7))

    d = guard.diagnostics()

    assert d.state.state == "SHADOW_EXPIRED" and d.state.ready is True
    assert d.state.status == "SHADOW_EXPIRED ready=true" and "ENFORCE" not in d.state.status


def test_enforce_after_shadow_keeps_the_window_it_began_in(world) -> None:
    world.epoch(S0, mode="SHADOW")
    world.epoch(S0 + timedelta(days=3), mode="ENFORCE")
    d = world.guard(mode=ENFORCE).diagnostics()
    assert (d.state.state, d.window.opened, d.window.started_at, d.window.run_began_in) == ("ENFORCE", True, S0, "SHADOW")
    assert d.window.seconds_remaining is None  # (only a SHADOW state has time left on it)


def test_a_run_that_began_in_enforce_has_no_window_and_shadow_in_it_is_expired(world) -> None:
    world.epoch(datetime(2026, 10, 8, tzinfo=UTC), mode="ENFORCE")
    world.epoch(datetime(2026, 10, 9, tzinfo=UTC), mode="SHADOW")
    d = world.guard(mode=SHADOW).diagnostics()
    assert (d.state.state, d.window.opened, d.window.run_began_in) == ("SHADOW_EXPIRED", False, "ENFORCE")


def test_a_guard_that_is_not_ready_in_enforce_says_so_with_every_reason(bare_world) -> None:
    world = bare_world
    world.epoch(ACTIVATED, mode="ENFORCE")  # mid-month, no checkpoint, no price
    add_unreserved(world, at=datetime(2026, 10, 6, tzinfo=UTC))
    d = world.guard(mode=ENFORCE).diagnostics()
    assert d.state.ready is False and d.state.status.startswith("ENFORCE ready=false NOT READY")
    assert d.state.reasons == ("PRICE_MISSING", "COVERAGE_GAP", "BYPASS_SUSPECTED")
    assert "ready=true" not in d.state.status


# ============================================================================== the money


def test_the_budget_section_is_the_configuration_in_krw_and_usd(ready_world, priced) -> None:
    d = ready_world.guard(mode=ENFORCE).diagnostics()
    b = d.budget
    assert (b.monthly_budget_krw, b.usable_ratio, b.usable_limit_krw) == (Decimal(5000), Decimal("0.9"), Decimal("4500.0"))
    assert (b.krw_per_usd_ceiling, b.registered_krw_per_usd, b.effective_krw_per_usd) == (Decimal(1500), None, Decimal(1500))
    assert b.usable_limit_usd == Decimal(3) and b.spent_usd == 0 and b.remaining_usd == Decimal(3)
    assert (b.exhausted, b.low_headroom, b.percent_of_limit) == (False, False, Decimal("0.00"))


def test_a_registered_rate_above_the_ceiling_is_the_rate_the_budget_is_judged_with(ready_world, priced) -> None:
    register_rate(ready_world.engine, start=datetime(2026, 10, 1, tzinfo=UTC), rate="3000")
    guard = ready_world.guard(mode=ENFORCE)
    reserve(guard)
    b = guard.diagnostics().budget
    assert b.registered_krw_per_usd == Decimal(3000) and b.effective_krw_per_usd == Decimal(3000)
    assert b.usable_limit_usd == Decimal("1.5") and b.spent_krw == Decimal("113.42")  # 0.037806 x 3000, rounded up


def test_the_spend_is_settled_plus_held_plus_penalty_and_the_aggregate_agrees(ready_world, priced) -> None:
    guard = ready_world.guard(mode=ENFORCE)
    settled = hex32()
    reserve(guard, call_id=settled)
    add_ledger(ready_world.engine, call_id=settled, at=T0, tokens=(100, 0, 10))  # costs 0.00012
    reserve(guard)  # held
    add_unreserved(ready_world, at=T0, status="NO_RESPONSE")  # the penalty, 0.05

    s = guard.diagnostics().spend

    assert s.actual_usd == Decimal("0.0001200000") and s.held_usd == SMALL and s.penalty_usd == Decimal("0.05")
    assert s.total_usd == s.actual_usd + s.held_usd + s.penalty_usd and s.internal_matches
    assert s.by_basis == {"ACTUAL": 1, "RESERVED": 1, "UNRESERVED_PENALTY": 1} and s.calls == 3


def test_exhausted_is_at_the_limit_and_one_unit_before_it_is_not(ready_world, priced) -> None:
    guard = ready_world.guard(EXACT_TEN, mode=ENFORCE)
    for _ in range(9):
        reserve(guard)
    before = guard.diagnostics()
    assert before.budget.exhausted is False and before.budget.low_headroom  # 56.709 KRW left < the largest call
    assert "LOW_HEADROOM" in before.warnings and before.exit_code == 10

    reserve(guard)
    after = guard.diagnostics()
    assert after.budget.exhausted and after.budget.remaining_krw == Decimal("0.00")
    assert after.budget.spent_krw == Decimal("567.09") and after.budget.percent_of_limit == Decimal("100.00")
    assert "BUDGET_EXHAUSTED" in after.warnings and after.state.ready is True  # a spent month is a working guard


def test_the_remaining_budget_goes_negative_when_a_shadow_guard_let_it_be_exceeded(world, priced) -> None:
    world.epoch(S0, mode="SHADOW")
    guard = world.guard(EXACT_TEN, mode=SHADOW)
    for _ in range(12):
        reserve(guard)
    b = guard.diagnostics().budget
    assert b.exhausted and b.remaining_krw < 0 and b.percent_of_limit > 100


# ============================================================ checkpoint, reconciliation, coverage


def test_without_a_checkpoint_the_report_says_so_and_how_many_were_entered(world, priced) -> None:
    world.epoch(ACTIVATED, mode="ENFORCE")
    bad = world.observe(cutoff=ACTIVATED - timedelta(days=1), observed_at=ACTIVATED - timedelta(days=1))
    d = world.guard(mode=ENFORCE).diagnostics()

    assert d.checkpoint.valid is False and d.checkpoint.observations == 1
    assert [i["observation_id"] for i in d.checkpoint.ignored] == [bad]
    assert d.checkpoint.ignored[0]["issues"] == ["V2_NOT_SETTLED", "V4_BEFORE_CONTINUITY"]
    assert d.coverage.gap and not d.coverage.covered and d.coverage.continuity_start == ACTIVATED


def test_a_valid_checkpoint_covers_the_month_and_is_described(world, priced) -> None:
    world.epoch(ACTIVATED, mode="ENFORCE")
    good = world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="0.50")
    d = world.guard(mode=ENFORCE).diagnostics()
    assert d.checkpoint.valid and d.checkpoint.observation_id == good and d.checkpoint.external_usd == Decimal("0.5")
    assert d.checkpoint.cutoff_at == datetime(2026, 10, 5, tzinfo=UTC) and d.coverage.covered and not d.coverage.gap
    assert d.spend.prefix_usd == Decimal("0.5") and d.spend.external_exceeds_internal
    assert "EXTERNAL_EXCEEDS_INTERNAL" in d.anomalies and d.exit_code == 20


@pytest.mark.parametrize(
    ("age", "status", "warning", "code"),
    [
        (timedelta(days=10) - TICK, "OK", None, 0),
        (timedelta(days=10), "DUE", "RECONCILIATION_DUE", 10),
        (timedelta(days=14) - TICK, "DUE", "RECONCILIATION_DUE", 10),
        (timedelta(days=14), "STALE", "RECONCILIATION_STALE", 10),
    ],
)
def test_the_reconciliation_clock_to_the_microsecond(ready_world, priced, monkeypatch, age, status, warning, code) -> None:
    guard = ready_world.guard(mode=ENFORCE)
    pin(monkeypatch, M0 + age)

    d = guard.diagnostics()

    r = d.reconciliation
    assert (r.status, r.anchor, r.warn_after_days, r.block_after_days) == (status, M0, 10, 14)
    assert r.age_seconds == int(age.total_seconds()) and r.due_at == M0 + timedelta(days=10) and r.stale_at == M0 + timedelta(days=14)
    assert r.seconds_until_stale == int((M0 + timedelta(days=14) - (M0 + age)).total_seconds())
    assert (warning in d.warnings) is (warning is not None) and d.exit_code == code


def test_the_reconciliation_runs_from_the_checkpoint_not_the_months_start(ready_world, priced, monkeypatch) -> None:
    cutoff = datetime(2026, 10, 6, tzinfo=UTC)
    ready_world.observe(cutoff=cutoff, external="0")
    guard = ready_world.guard(mode=ENFORCE)
    pin(monkeypatch, cutoff + timedelta(days=11))
    r = guard.diagnostics().reconciliation
    assert (r.anchor, r.status, r.age_seconds) == (cutoff, "DUE", 11 * 86400)


def test_a_ledger_row_nobody_reserved_is_reported_as_a_bypass_and_an_anomaly(ready_world, priced) -> None:
    guard = ready_world.guard(mode=ENFORCE)
    add_unreserved(ready_world, at=datetime(2026, 10, 4, tzinfo=UTC), status="NO_RESPONSE")
    add_unreserved(ready_world, at=datetime(2026, 10, 5, tzinfo=UTC), status="UNAVAILABLE")

    d = guard.diagnostics()

    assert d.coverage.bypass_suspected and d.coverage.unreserved_rows == 2 and d.coverage.unreserved_since == M0
    assert "BYPASS_SUSPECTED" in d.anomalies and d.exit_code == 20
    assert d.state.ready is False and "BYPASS_SUSPECTED" in d.state.reasons


def test_rows_from_before_the_guard_existed_are_a_gap_and_are_not_counted_as_a_bypass(world, priced) -> None:
    world.epoch(ACTIVATED, mode="ENFORCE")
    add_unreserved(world, at=datetime(2026, 10, 1, 3, tzinfo=UTC))
    d = world.guard(mode=ENFORCE).diagnostics()
    assert d.coverage.unreserved_rows == 0 and d.coverage.unreserved_since == ACTIVATED and d.coverage.gap


# ============================================================================= models and I1-I4


def test_a_model_section_describes_the_price_and_the_attestation_and_their_ages(ready_world, priced) -> None:
    d = ready_world.guard(mode=ENFORCE).diagnostics()
    (m,) = d.models
    assert (m.model, m.guard_model, m.attested, m.ready, m.reasons) == (MODEL, True, True, True, ())
    assert m.price_id == priced and m.price_stale is False and m.assumption_stale is False
    assert (m.assumption_set, m.service_tier_policy, m.regional_processing) == ("budget-assumptions-v1", "PINNED_DEFAULT", "NONE")
    assert m.price_age_days == Decimal("0.0") and m.assumption_age_days == Decimal("0.0")


def test_models_are_listed_each_with_its_own_verdict_and_the_guards_model_is_marked(ready_world, priced) -> None:
    register_price(ready_world.engine, model="model-b", attested=False)
    register_price(ready_world.engine, model="model-c", attest_ago=timedelta(days=40))
    d = ready_world.guard(mode=ENFORCE).diagnostics()

    by_name = {m.model: m for m in d.models}
    assert [m.model for m in d.models] == sorted(by_name) == ["gpt-5.4-mini", "model-b", "model-c"]
    assert by_name[MODEL].ready and by_name[MODEL].guard_model and not by_name["model-b"].guard_model
    assert not by_name["model-b"].attested and by_name["model-b"].reasons == ("ASSUMPTION_UNVERIFIED",)
    assert by_name["model-c"].assumption_stale and by_name["model-c"].reasons == ("ASSUMPTION_STALE",)
    assert by_name["model-c"].assumption_age_days == Decimal("40.0")


def test_the_guards_own_model_is_listed_even_when_it_has_no_price(bare_world) -> None:
    bare_world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    d = bare_world.guard(mode=ENFORCE).diagnostics()
    (m,) = d.models
    assert (m.model, m.price_id, m.attested, m.ready, m.reasons) == (MODEL, None, False, False, ("PRICE_MISSING",))


def test_a_stale_price_is_reported_as_such(bare_world) -> None:
    bare_world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    register_price(bare_world.engine, checked_ago=timedelta(days=36))
    (m,) = bare_world.guard(mode=ENFORCE).diagnostics().models
    assert m.price_stale and m.price_age_days == Decimal("36.0") and "PRICE_STALE" in m.reasons


VIOLATIONS = [
    ("I1", dict(tokens=(1257, 0, 10)), ["I1_INPUT_ABOVE_BOUND"]),
    ("I2", dict(tokens=(100, 0, 8193)), ["I2_OUTPUT_ABOVE_BOUND"]),
    ("I3", dict(tier="flex"), ["I3_SERVICE_TIER_NOT_VERIFIED"]),
    ("I4", dict(response_model="other", check="UNVERIFIED", reasons=["RESPONSE_MODEL"]), ["I4_RESPONSE_NOT_VERIFIED"]),
]


@pytest.mark.parametrize(("name", "ledger", "found"), VIOLATIONS, ids=[v[0] for v in VIOLATIONS])
def test_each_invariant_violation_is_named_for_its_model_and_is_an_anomaly(ready_world, priced, name, ledger, found) -> None:
    guard = ready_world.guard(mode=ENFORCE)
    call_id = hex32()
    reserve(guard, call_id=call_id)
    add_ledger(ready_world.engine, call_id=call_id, at=T0, **ledger)

    d = guard.diagnostics()

    (m,) = d.models
    assert list(m.violated_invariants) == found and not m.ready and "ASSUMPTION_VIOLATED" in m.reasons
    assert f"INVARIANT_VIOLATED:{MODEL}:{name}" in d.anomalies and d.exit_code == 20


def test_a_violation_of_one_model_does_not_mark_another(ready_world, priced) -> None:
    register_price(ready_world.engine, model="model-b")
    guard = ready_world.guard(mode=ENFORCE)
    call_id = hex32()
    reserve(guard, call_id=call_id)
    add_ledger(ready_world.engine, call_id=call_id, at=T0, tier="flex")
    by_name = {m.model: m for m in guard.diagnostics().models}
    assert by_name[MODEL].violated_invariants and not by_name["model-b"].violated_invariants and by_name["model-b"].ready


# ==================================================================================== orphans


@pytest.fixture
def audit(ready_world, priced):
    """A guard on a database that has collected since August, with a clock the reservations can be aged against."""
    return ready_world, ready_world.guard(mode=ENFORCE)


def test_the_in_flight_boundary_is_the_providers_wait_inclusive(audit) -> None:
    world, guard = audit
    held(world, reserved_at=SIM_NOW - TTL)  # exactly 90 s: in flight
    held(world, reserved_at=SIM_NOW - TTL - TICK)  # a microsecond more: an orphan

    o = guard.diagnostics().orphans

    assert (o.reservations, o.in_flight, o.orphans, o.settled) == (2, 1, 1, 0)
    assert o.by_cause == {"NO_ROW_SAME_EPOCH": {"count": 1, "usd": SMALL}}


def test_all_six_causes_each_from_its_own_fixture(audit) -> None:
    world, guard = audit
    old = SIM_NOW - timedelta(hours=2)
    failed, succeeded, unavailable, unpriced, restart, same = (hex32() for _ in range(6))
    for call_id in (failed, succeeded, unavailable, unpriced):
        held(world, call_id=call_id, reserved_at=old)
    add_ledger(world.engine, call_id=failed, at=T0, status="NO_RESPONSE", outcome_="FAILED")
    add_ledger(world.engine, call_id=succeeded, at=T0, status="NO_RESPONSE", outcome_="SUCCEEDED")
    add_ledger(world.engine, call_id=unavailable, at=T0, status="UNAVAILABLE")
    add_ledger(world.engine, call_id=unpriced, at=T0, model="no-such-model")  # REPORTED, but no price for that name
    held(world, call_id=same, reserved_at=SIM_NOW - timedelta(minutes=10))  # no row; no start since
    world.epoch(SIM_NOW - timedelta(minutes=5))  # a start after the next one was reserved
    held(world, call_id=restart, reserved_at=SIM_NOW - timedelta(minutes=30))  # no row; a start came after it
    guard = world.guard(mode=ENFORCE)

    o = guard.diagnostics().orphans

    assert o.by_cause.keys() == {
        "LEDGER_NO_RESPONSE_FAILED", "LEDGER_NO_RESPONSE_SUCCEEDED", "LEDGER_USAGE_UNAVAILABLE",
        "LEDGER_UNPRICEABLE:PRICE_MISSING", "NO_ROW_AFTER_RESTART",
    } | {"NO_ROW_AFTER_RESTART"}
    # (`same` was reserved ten minutes ago and a start came five minutes ago: it, too, is after a restart)
    assert o.orphans == 6 and o.in_flight == 0 and o.settled == 0
    assert sum(entry["count"] for entry in o.by_cause.values()) == 6
    assert o.by_cause["NO_ROW_AFTER_RESTART"]["count"] == 2


def test_a_missing_row_is_the_same_epoch_when_no_start_came_after_it(audit) -> None:
    world, guard = audit
    held(world, reserved_at=SIM_NOW - timedelta(hours=3))
    assert guard.diagnostics().orphans.by_cause == {"NO_ROW_SAME_EPOCH": {"count": 1, "usd": SMALL}}


def test_the_orphans_amounts_are_the_aggregates_held_amount_and_the_percentage_of_the_limit(audit) -> None:
    world, guard = audit
    for _ in range(3):
        held(world, reserved_at=SIM_NOW - timedelta(hours=1))
    held(world, reserved_at=SIM_NOW)  # in flight
    call_id = hex32()
    held(world, call_id=call_id, reserved_at=SIM_NOW - timedelta(hours=1))
    add_ledger(world.engine, call_id=call_id, at=T0, tokens=(100, 0, 10))  # settled

    d = guard.diagnostics()

    o, s = d.orphans, d.spend
    assert (o.reservations, o.settled, o.in_flight, o.orphans) == (5, 1, 1, 3)
    assert o.orphan_usd == 3 * SMALL and o.unsettled_usd == 4 * SMALL == s.held_usd  # the held part of the aggregate
    assert s.total_usd == s.actual_usd + o.unsettled_usd and s.internal_matches
    assert o.orphan_krw == (3 * SMALL * 1500).quantize(Decimal("0.01"))
    assert o.orphan_percent_of_limit == (o.orphan_krw / Decimal(4500) * 100).quantize(Decimal("0.01"))
    assert o.oldest_orphan_age_seconds == 3600 and o.by_purpose == {"GENERATION": 3} and o.by_model == {MODEL: 3}


def test_a_reservation_belongs_to_the_month_it_started_in_at_the_very_edges(audit) -> None:
    world, guard = audit
    held(world, at=M0)  # the first instant of October (KST)
    held(world, at=NOV_FIRST - TICK)  # the last microsecond of October
    held(world, at=NOV_FIRST)  # the first instant of November: not October's

    october = guard.diagnostics()
    november = guard.diagnostics(guard_module.CalendarMonth(2026, 11))

    assert october.orphans.reservations == 2 and november.orphans.reservations == 1
    assert october.spend.internal_matches and november.spend.internal_matches
    assert october.spend.held_usd == 2 * SMALL and november.spend.held_usd == SMALL


def test_a_call_that_ended_a_moment_ago_is_an_orphan_not_in_flight(audit) -> None:
    world, guard = audit
    call_id = hex32()
    held(world, call_id=call_id, reserved_at=SIM_NOW - timedelta(seconds=30))  # inside the provider's wait
    add_ledger(world.engine, call_id=call_id, at=T0, status="NO_RESPONSE", outcome_="FAILED")
    o = guard.diagnostics().orphans
    assert (o.in_flight, o.orphans) == (0, 1) and o.by_cause == {"LEDGER_NO_RESPONSE_FAILED": {"count": 1, "usd": SMALL}}


def test_the_money_figures_round_the_way_that_never_overstates_what_is_left(audit) -> None:
    world, guard = audit
    held(world, usd=Decimal("0.0000001"), reserved_at=SIM_NOW)  # 0.00015 KRW at 1,500 KRW per USD

    b = guard.diagnostics().budget

    assert b.spent_krw == Decimal("0.01")  # spent rounds up: never shown as less than it is
    assert b.remaining_krw == Decimal("4499.99")  # what remains rounds down: never shown as more than it is
    assert b.spent_krw + b.remaining_krw <= b.usable_limit_krw + Decimal("0.01")


def test_the_orphan_warning_threshold_is_five_percent_of_the_months_reservations(audit) -> None:
    world, guard = audit
    for _ in range(19):
        call_id = hex32()
        held(world, call_id=call_id, reserved_at=SIM_NOW - timedelta(hours=1))
        add_ledger(world.engine, call_id=call_id, at=T0)
    held(world, reserved_at=SIM_NOW - timedelta(hours=1))  # 1 orphan in 20: exactly 5%
    d = guard.diagnostics()
    assert d.orphans.orphan_ratio == Decimal("0.05") and "ORPHAN_RATIO_HIGH" in d.warnings and d.exit_code == 10

    call_id = hex32()
    held(world, call_id=call_id, reserved_at=SIM_NOW - timedelta(hours=1))
    add_ledger(world.engine, call_id=call_id, at=T0)
    d = guard.diagnostics()  # 1 in 21: below
    assert "ORPHAN_RATIO_HIGH" not in d.warnings


def test_an_answer_the_ledger_has_no_record_of_as_a_failure_is_an_anomaly(audit) -> None:
    world, guard = audit
    call_id = hex32()
    held(world, call_id=call_id, reserved_at=SIM_NOW - timedelta(hours=1))
    add_ledger(world.engine, call_id=call_id, at=T0, status="NO_RESPONSE", outcome_="SUCCEEDED")
    d = guard.diagnostics()
    assert "LEDGER_NO_RESPONSE_SUCCEEDED" in d.anomalies and d.exit_code == 20


def test_a_call_that_cost_more_than_it_was_reserved_at_is_an_anomaly(audit) -> None:
    world, guard = audit
    call_id = hex32()
    held(world, call_id=call_id, reserved_at=SIM_NOW - timedelta(hours=1))
    add_ledger(world.engine, call_id=call_id, at=T0, tokens=(10_000_000, 0, 1_000_000))  # 12 USD
    d = guard.diagnostics()
    assert d.spend.overruns == 1 and "ACTUAL_EXCEEDS_RESERVED" in d.anomalies


def test_a_late_ledger_row_turns_an_orphan_into_a_settled_reservation(audit) -> None:
    world, guard = audit
    call_id = hex32()
    held(world, call_id=call_id, reserved_at=SIM_NOW - timedelta(hours=1))
    assert guard.diagnostics().orphans.orphans == 1
    add_ledger(world.engine, call_id=call_id, at=T0)
    o = guard.diagnostics().orphans
    assert (o.orphans, o.settled) == (0, 1)


def test_the_journal_call_ids_are_matched_and_counted_never_listed(audit) -> None:
    world, guard = audit
    ids = [hex32() for _ in range(3)]
    for call_id in ids:
        held(world, call_id=call_id, reserved_at=SIM_NOW - timedelta(hours=1))

    d = guard.diagnostics(journal_call_ids=frozenset({ids[0], ids[2], hex32()}))

    assert (d.orphans.journal_ids_given, d.orphans.orphans_in_journal) == (3, 2)
    assert not any(call_id in json.dumps(d.to_dict()) for call_id in ids)
    plain = guard.diagnostics().orphans
    assert (plain.journal_ids_given, plain.orphans_in_journal) == (None, None)


# ========================================================================= epochs, config


def test_a_change_of_configuration_is_listed_and_the_current_fingerprint_is_compared_with_the_last_start(world, priced) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), fingerprint="aa" * 32)
    changed = datetime(2026, 9, 15, tzinfo=UTC)
    world.epoch(changed, fingerprint="bb" * 32)
    guard = world.guard(mode=ENFORCE)

    e = guard.diagnostics().epochs

    assert e.total == 2 and e.in_current_run == 2 and e.config_changes == (changed,)
    assert [h.config_changed for h in e.history] == [False, True] and e.history[-1].current
    assert e.current_fingerprint == config_fingerprint(CFG, model=MODEL) and e.latest_epoch_fingerprint == "bb" * 32
    assert e.matches_latest_epoch is False  # the configuration read now is not the one the last start recorded


def test_a_guard_that_started_itself_matches_its_own_epoch(db, guards, priced) -> None:
    guard = guards.make()
    e = guard.diagnostics().epochs
    assert e.matches_latest_epoch and e.history[-1].current and e.history[-1].config_fingerprint == e.current_fingerprint


def test_the_history_is_the_most_recent_starts_oldest_first_and_bounded(world, priced) -> None:
    for day in range(1, 8):
        world.epoch(datetime(2026, 9, day, tzinfo=UTC))
    guard = world.guard(mode=ENFORCE)
    e = guard.diagnostics(epoch_history=3).epochs
    assert e.total == 7 and [h.started_at.day for h in e.history] == [5, 6, 7]


def test_an_off_start_ends_the_run_the_report_describes(world, priced) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    world.epoch(datetime(2026, 9, 1, tzinfo=UTC), mode="OFF")
    world.epoch(datetime(2026, 9, 2, tzinfo=UTC))
    e = world.guard(mode=ENFORCE).diagnostics().epochs
    assert e.total == 3 and e.in_current_run == 1


# ====================================================================== another month


def test_another_months_spend_is_reported_and_the_state_is_still_now(ready_world, priced) -> None:
    guard = ready_world.guard(mode=ENFORCE)
    held(ready_world, at=datetime(2026, 9, 10, tzinfo=UTC))  # (September is long past this clock's reconciliation window)
    reserve(guard)

    sept = guard.diagnostics(guard_module.CalendarMonth(2026, 9))

    assert sept.month == "2026-09" and sept.month_is_current is False
    assert sept.spend.total_usd == SMALL and sept.orphans.reservations == 1
    assert sept.state.state == "ENFORCE" and sept.generated_at == SIM_NOW


# =================================================================== read-only, one snapshot


def recorded(guard):
    seen: list[str] = []

    @event.listens_for(guard._engine, "before_cursor_execute")
    def capture(connection, cursor, statement, parameters, context, executemany):
        seen.append(statement)

    return seen


def test_the_report_writes_nothing_locks_nothing_and_runs_read_only(ready_world, priced) -> None:
    guard = ready_world.guard(mode=ENFORCE)
    reserve(guard)
    held(ready_world, reserved_at=SIM_NOW - timedelta(hours=1))
    before = counts(ready_world.engine)
    statements = recorded(guard)

    guard.diagnostics()

    assert counts(ready_world.engine) == before
    assert statements[0].strip().upper() == "SET TRANSACTION READ ONLY"
    lowered = " ".join(statements).lower()
    for forbidden in ("insert ", "update ", "delete ", "truncate", "pg_advisory", "for update", "lock table", "create ", "drop "):
        assert forbidden not in lowered, forbidden


def test_a_role_that_can_only_select_can_make_the_report(ready_world, priced) -> None:
    role = f"ro_{hex32()[:10]}"
    with ready_world.engine.begin() as connection:
        connection.execute(text(f'CREATE ROLE "{role}" LOGIN'))
        connection.execute(text(f'GRANT USAGE ON SCHEMA public TO "{role}"'))
        connection.execute(text(f'GRANT SELECT ON ALL TABLES IN SCHEMA public TO "{role}"'))
    try:
        url = ready_world.engine.url.set(username=role).render_as_string(hide_password=False)
        guard = PostgresBudgetGuard(
            create_budget_engine(url, connect_timeout_seconds=5, pool_size=1), CFG, hex32(), mode=ENFORCE, model=MODEL
        )
        ready_world.guards._made.append(guard)
        before = counts(ready_world.engine)

        d = guard.diagnostics()

        assert d.state.ready and counts(ready_world.engine) == before
    finally:
        ready_world.guards.close()
        with ready_world.engine.begin() as connection:
            connection.execute(text(f'DROP OWNED BY "{role}"'))
            connection.execute(text(f'DROP ROLE "{role}"'))


def test_one_snapshot_a_row_committed_in_the_middle_is_in_none_of_the_report(ready_world, priced, monkeypatch) -> None:
    guard = ready_world.guard(mode=ENFORCE)
    original = PostgresBudgetGuard._report

    def report_after_a_commit(self, connection, month, now):
        add_unreserved(ready_world, at=datetime(2026, 10, 4, tzinfo=UTC))  # committed by another session, mid-report
        return original(self, connection, month, now)

    monkeypatch.setattr(PostgresBudgetGuard, "_report", report_after_a_commit)

    during = guard.diagnostics()

    # The readiness was read before the commit and the continuity after it: at one snapshot they agree, and agree
    # that the row is not there. (At READ COMMITTED the continuity would count it and the readiness would not.)
    assert during.coverage.unreserved_rows == 0 and not during.coverage.bypass_suspected
    assert "BYPASS_SUSPECTED" not in during.state.reasons and during.spend.penalty_usd == 0 and during.spend.internal_matches
    monkeypatch.undo()
    monkeypatch.setattr(guard_module, "_FACTS", text(__import__("tests_app.test_postgres_budget_guard", fromlist=["SIM_FACTS"]).SIM_FACTS))
    after = guard.diagnostics()
    assert after.coverage.unreserved_rows == 1 and "BYPASS_SUSPECTED" in after.state.reasons  # the next report sees it


def test_every_time_in_one_report_is_the_same_instant(ready_world, priced, monkeypatch) -> None:
    guard = ready_world.guard(mode=ENFORCE)
    pin(monkeypatch, M0 + timedelta(days=3, hours=5))
    d = guard.diagnostics()
    assert d.generated_at == M0 + timedelta(days=3, hours=5)
    assert d.reconciliation.age_seconds == int((d.generated_at - d.reconciliation.anchor).total_seconds())
    assert d.reconciliation.seconds_until_stale == int((d.reconciliation.stale_at - d.generated_at).total_seconds())


# ===================================================================================== failure


def test_a_database_that_cannot_be_read_makes_the_report_raise_not_look_healthy(ready_world, priced, broken) -> None:
    guard = ready_world.guard(mode=ENFORCE)
    broken("_PRICES", "SELECT 1/0")
    with pytest.raises(Exception):
        guard.diagnostics()


def test_a_dead_database_raises(db, guards) -> None:
    dead = create_budget_engine(db.url.set(port=54399).render_as_string(hide_password=False), connect_timeout_seconds=1)
    guard = PostgresBudgetGuard(dead, CFG, hex32(), mode=ENFORCE, model=MODEL)
    guards._made.append(guard)
    with pytest.raises(Exception):
        guard.diagnostics()


def test_a_month_of_five_thousand_reservations_is_reported_inside_the_statement_timeout(ready_world, priced) -> None:
    guard = ready_world.guard(mode=ENFORCE)  # the default 2 s per statement
    with ready_world.engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_budget_reservations (call_id, occurred_at, reserved_at, purpose, model, price_id,"
                " reserved_usd, input_bound_tokens, output_bound_tokens, epoch_id, limit_usd, spent_before_usd)"
                " SELECT md5(g::text), :t0 + (g || ' seconds')::interval, :r, 'GENERATION', :m,"
                " (SELECT price_id FROM llm_price_versions LIMIT 1), 0.000001, 1256, 8192, :e, 3, 0"
                " FROM generate_series(1, 5000) g"
            ),
            {"t0": datetime(2026, 10, 3, tzinfo=UTC), "r": SIM_NOW - timedelta(hours=2), "m": MODEL, "e": ready_world.last_epoch},
        )
    started = time.perf_counter()
    d = guard.diagnostics()
    assert time.perf_counter() - started < 5
    assert d.orphans.reservations == 5000 and d.orphans.orphans == 5000 and d.spend.internal_matches
