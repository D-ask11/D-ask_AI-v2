"""When an external observation was read — judged by the database's clock (M11-4 R2, review F-C, ADR-023 §3.4 V-6, V-7).

An observation carries three instants: `cutoff_at` (the end of the interval the provider's figure covers), `observed_at`
(when the operator says the figure was read: a claim) and `entered_at` (when the database wrote the row down: a fact). A
figure cannot have been read in the database's future (V-6) or after it was written down (V-7), so a row that says so is
ignored — as if absent — however long ago it was stored, and it can neither lift `COVERAGE_GAP` nor enter a month's spend.
The 24-hour settle rule (V-2) is unchanged and is measured on `observed_at` as before.

The database's clock is pinned (`pin`), so every boundary — exactly now, one microsecond later, exactly 24 hours — is
exact. Disposable PostgreSQL only; nothing touches an operating database or the OpenAI API.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from dask.budget import BlockReason, ObservationIssue
from tests_app.pg_support import requires_postgres
from tests_app.test_budget_report_cli import environment, run
from tests_app.test_postgres_budget_continuity import (  # noqa: F401 - fixtures are used by name
    ACTIVATED,
    DAY,
    M0,
    SETTLE,
    TICK,
    World,
    activated,
    issues_of,
    pin,
    refusal,
    since_august,
    world,
)
from tests_app.test_postgres_budget_guard import (  # noqa: F401
    NOV_FIRST,
    OCT,
    SIM_NOW,
    SMALL,
    _engine,
    add_ledger,
    db,
    guards,
    outcome,
    priced,
    simulated_clock,
)

pytestmark = requires_postgres

UTC = timezone.utc
# The registered price and its attestation are dated 10 October 13:00Z (SIM_NOW), so the clock is never earlier than that.
NOW = SIM_NOW  # the database's present in most tests below
CUTOFF = ACTIVATED + 5 * DAY  # 8 October 00:00Z: after the guard began on the 3rd, so it covers the gap
READ = CUTOFF + SETTLE  # 9 October 00:00Z: a settled reading, well before NOW


def flagged(guard) -> dict[str, set[str]]:
    return issues_of(guard.continuity(OCT))


# ================================================================== V-6: not in the database's future


def test_an_observation_read_in_the_future_of_the_database_does_not_lift_the_gap(world, activated, monkeypatch) -> None:
    pin(monkeypatch, NOW)
    observation = world.observe(cutoff=CUTOFF, external="0", observed_at=NOW + timedelta(days=1))  # "read tomorrow"

    assert BlockReason.COVERAGE_GAP in refusal(activated).reasons  # still a gap, still no calls
    assert flagged(activated)[observation] == {ObservationIssue.V6_OBSERVED_IN_FUTURE.value}
    assert activated.continuity(OCT).checkpoint is None
    assert BlockReason.COVERAGE_GAP in activated.readiness().reasons


def test_an_observation_read_exactly_now_is_valid_and_one_microsecond_later_is_not(world, activated, monkeypatch) -> None:
    pin(monkeypatch, NOW)
    late = world.observe(cutoff=CUTOFF, external="0", observed_at=NOW + TICK)
    assert BlockReason.COVERAGE_GAP in refusal(activated).reasons
    assert flagged(activated)[late] == {ObservationIssue.V6_OBSERVED_IN_FUTURE.value}

    on_time = world.observe(cutoff=CUTOFF + TICK, external="0", observed_at=NOW)  # the database's very instant
    assert outcome(activated)[0] == "admitted"
    assert activated.continuity(OCT).checkpoint.observation_id == on_time
    assert on_time not in flagged(activated)  # (inclusive on the valid side)


def test_a_past_observation_is_valid_and_recovers_the_guard(world, activated, monkeypatch) -> None:
    pin(monkeypatch, NOW + timedelta(days=3))
    assert BlockReason.COVERAGE_GAP in refusal(activated).reasons

    world.observe(cutoff=CUTOFF, external="0", observed_at=READ)  # read three days ago, entered then

    assert outcome(activated)[0] == "admitted"
    assert activated.readiness().ready is True


def test_the_future_observation_is_valid_once_the_clock_reaches_it_only_if_it_was_not_written_before_the_reading(
    world, activated, monkeypatch
) -> None:
    """V-6 alone moves with the clock; the row's own entry time (V-7) does not."""
    pin(monkeypatch, NOW)
    honest = world.observe(cutoff=CUTOFF, external="0", observed_at=NOW + DAY, entered_at=NOW + DAY)  # written when read
    assert BlockReason.COVERAGE_GAP in refusal(activated).reasons  # tomorrow's reading is not known today

    pin(monkeypatch, NOW + DAY)  # tomorrow comes
    assert outcome(activated)[0] == "admitted"
    assert flagged(activated).get(honest) is None


# ================================================================== V-7: not after it was written down


def test_an_observation_stored_before_the_reading_it_claims_is_never_valid(world, activated, monkeypatch) -> None:
    """The row exists, with a reading dated a day after the moment the database recorded it. It is ignored now and it is
    still ignored after the claimed day has passed: the entry time does not move."""
    pin(monkeypatch, NOW)
    stored = world.observe(cutoff=CUTOFF, external="0", observed_at=READ, entered_at=CUTOFF + timedelta(hours=1))

    assert flagged(activated)[stored] == {ObservationIssue.V7_OBSERVED_AFTER_ENTRY.value}
    assert BlockReason.COVERAGE_GAP in refusal(activated).reasons

    pin(monkeypatch, READ + timedelta(days=30))  # long after the claimed reading
    assert flagged(activated)[stored] == {ObservationIssue.V7_OBSERVED_AFTER_ENTRY.value}
    assert BlockReason.COVERAGE_GAP in refusal(activated).reasons


def test_an_observation_stored_in_the_future_carries_both_names_until_the_clock_passes_it(world, activated, monkeypatch) -> None:
    pin(monkeypatch, NOW)
    stored = world.observe(cutoff=CUTOFF, external="0", observed_at=NOW + DAY, entered_at=NOW)
    assert flagged(activated)[stored] == {
        ObservationIssue.V6_OBSERVED_IN_FUTURE.value,
        ObservationIssue.V7_OBSERVED_AFTER_ENTRY.value,
    }
    pin(monkeypatch, NOW + 2 * DAY)
    assert flagged(activated)[stored] == {ObservationIssue.V7_OBSERVED_AFTER_ENTRY.value}


def test_read_exactly_when_written_down_is_valid_and_one_microsecond_after_is_not(world, activated, monkeypatch) -> None:
    pin(monkeypatch, NOW + DAY)
    bad = world.observe(cutoff=CUTOFF, external="0", observed_at=READ, entered_at=READ - TICK)
    assert flagged(activated)[bad] == {ObservationIssue.V7_OBSERVED_AFTER_ENTRY.value}
    good = world.observe(cutoff=CUTOFF - TICK, external="0", observed_at=READ, entered_at=READ)  # (24 h and a tick settled)
    assert good not in flagged(activated) and activated.continuity(OCT).checkpoint.observation_id == good


def test_the_usual_order_read_first_and_written_down_later_is_valid(world, activated, monkeypatch) -> None:
    pin(monkeypatch, NOW + timedelta(days=2))
    world.observe(cutoff=CUTOFF, external="0", observed_at=READ, entered_at=READ + timedelta(days=1, hours=7))
    assert outcome(activated)[0] == "admitted"


# ================================================================== the 24-hour settle rule is as it was


@pytest.mark.parametrize(
    ("gap", "settled"),
    [(SETTLE - TICK, False), (SETTLE, True), (SETTLE + TICK, True)],
    ids=["a microsecond short", "exactly 24 h", "a microsecond over"],
)
def test_the_24_hour_boundary_between_cutoff_and_reading_is_unchanged(world, activated, monkeypatch, gap, settled) -> None:
    pin(monkeypatch, CUTOFF + 3 * DAY)  # the reading is in the past in all three cases
    observation = world.observe(cutoff=CUTOFF, external="0", observed_at=CUTOFF + gap)

    assert (ObservationIssue.V2_NOT_SETTLED.value in flagged(activated).get(observation, set())) is (not settled)
    assert (outcome(activated)[0] == "admitted") is settled
    assert not {ObservationIssue.V6_OBSERVED_IN_FUTURE.value, ObservationIssue.V7_OBSERVED_AFTER_ENTRY.value} & flagged(
        activated
    ).get(observation, set())


def test_entering_an_unsettled_figure_early_and_claiming_a_later_reading_does_not_pass_the_settle_rule(
    world, activated, monkeypatch
) -> None:
    """The mistake this fixes: the figure was read an hour after its cutoff (unsettled) and entered then, while the row
    says it was read a day later. It would have satisfied V-2 on its claim alone."""
    pin(monkeypatch, CUTOFF + 10 * DAY)
    entered = CUTOFF + timedelta(hours=1)
    stored = world.observe(cutoff=CUTOFF, external="0", observed_at=CUTOFF + SETTLE, entered_at=entered)
    assert BlockReason.COVERAGE_GAP in refusal(activated).reasons
    assert ObservationIssue.V7_OBSERVED_AFTER_ENTRY.value in flagged(activated)[stored]


# ================================================================== a bad row neither masks nor replaces a good one


def test_a_future_observation_does_not_displace_a_valid_earlier_one_nor_enter_the_spend(world, since_august, monkeypatch) -> None:
    pin(monkeypatch, datetime(2026, 10, 10, 13, tzinfo=UTC))
    good = world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="0.50", observed_at=datetime(2026, 10, 6, tzinfo=UTC))
    bad = world.observe(cutoff=datetime(2026, 10, 9, tzinfo=UTC), external="99", observed_at=datetime(2026, 10, 11, tzinfo=UTC))

    spend = since_august.spend(OCT)

    assert since_august.continuity(OCT).checkpoint.observation_id == good
    assert flagged(since_august)[bad] == {ObservationIssue.V6_OBSERVED_IN_FUTURE.value}
    assert spend.total_usd < Decimal("1")  # the 99 USD figure is not in it
    assert since_august.readiness().ready is True


def test_a_valid_observation_registered_after_a_bad_one_recovers_the_guard(world, activated, monkeypatch) -> None:
    pin(monkeypatch, NOW)
    bad = world.observe(cutoff=CUTOFF, external="0", observed_at=NOW + DAY)
    assert BlockReason.COVERAGE_GAP in refusal(activated).reasons

    # its cutoff is used up for good (one row per month and cutoff): the corrected reading takes another
    world.observe(cutoff=CUTOFF + timedelta(hours=1), external="0", observed_at=NOW)

    assert outcome(activated)[0] == "admitted"
    assert bad in flagged(activated)  # and the bad one stays on record as ignored, with its reason


# ================================================================== months and Asia/Seoul


def test_an_october_observation_read_in_november_is_valid_in_november_and_future_in_october(world, since_august, monkeypatch) -> None:
    cutoff = OCT.end - timedelta(hours=1)  # 23:00 KST on 31 October
    read = cutoff + SETTLE  # 23:00 KST on 1 November: a Novemeber instant, for an October interval
    world.observe(cutoff=cutoff, external="1.00", observed_at=read)

    pin(monkeypatch, read - TICK)  # still 31 October 23:59:59.999999 KST
    assert since_august.continuity(OCT).checkpoint is None
    assert flagged(since_august)  # ignored: read in the future

    pin(monkeypatch, read)  # the first instant it can be true
    assert since_august.continuity(OCT).checkpoint is not None
    assert since_august.spend(OCT).total_usd == Decimal("1.00")


def test_the_kst_month_boundary_is_the_months_for_v1_and_the_database_clock_for_v6(world, since_august, monkeypatch) -> None:
    pin(monkeypatch, NOV_FIRST + 2 * DAY)
    inside = world.observe(cutoff=OCT.end - TICK, external="1.00", observed_at=OCT.end - TICK + SETTLE)  # last instant of October
    outside = world.observe(cutoff=OCT.end, external="2.00", observed_at=OCT.end + SETTLE, month="2026-10")  # first of November

    flags = flagged(since_august)
    assert inside not in flags  # valid: V-1 inside, read in the (database's) past
    assert flags[outside] == {ObservationIssue.V1_CUTOFF_OUTSIDE_MONTH.value}  # V-1 only: the reading was fine


# ================================================================== what the operator sees


def test_the_report_names_the_new_rules_and_exits_as_before(world, activated, monkeypatch) -> None:
    pin(monkeypatch, NOW)
    bad = world.observe(cutoff=CUTOFF, external="0", observed_at=NOW + DAY, entered_at=NOW)

    code, out, err = run(["--json"], environment(world.engine))
    data = json.loads(out)

    assert err == ""
    assert data["state"]["ready"] is False and data["state"]["reasons"] == ["COVERAGE_GAP"]
    assert data["checkpoint"]["ignored"][0]["issues"] == ["V6_OBSERVED_IN_FUTURE", "V7_OBSERVED_AFTER_ENTRY"]
    assert data["checkpoint"]["ignored"][0]["observation_id"] == bad  # (an observation id, never a call id)
    text_code, text_out, _ = run([], environment(world.engine))
    assert "V6_OBSERVED_IN_FUTURE, V7_OBSERVED_AFTER_ENTRY" in text_out and text_code == code


def test_a_log_line_for_a_gap_names_the_rules_that_ignored_the_observation(world, activated, monkeypatch, caplog) -> None:
    pin(monkeypatch, NOW)
    world.observe(cutoff=CUTOFF, external="0", observed_at=NOW + DAY)
    with caplog.at_level(logging.DEBUG):
        refusal(activated)
    gaps = [r for r in caplog.records if r.getMessage() == "budget coverage gap"]
    assert gaps and gaps[0].ignored == ["V6_OBSERVED_IN_FUTURE"]


# ================================================================== the registration script (real psql, real roles)
#
# `deploy/postgres/06_register_budget_observation.sql` refuses a time the guard would ignore, so the row is not written
# (a row the guard ignores would still use up its cutoff: one row per month and cutoff).

from tests_app.test_postgres_production_guard import (  # noqa: E402,F401 - the fixture is used by name
    OBSERVATION,
    cluster,
    requires_psql,
)

SCRIPT = "06_register_budget_observation.sql"


def _rows(cluster, cutoff_iso: str) -> int:
    from sqlalchemy import text

    engine = cluster.engine(cluster.runtime)
    try:
        with engine.connect() as connection:
            return connection.execute(
                text("SELECT count(*) FROM llm_budget_observations WHERE cutoff_at = CAST(:c AS timestamptz)"),
                {"c": cutoff_iso},
            ).scalar_one()
    finally:
        engine.dispose()


def _register(cluster, **over):
    return cluster.psql(SCRIPT, as_user=cluster.migrator, **{**OBSERVATION, **over})


def _cutoff_at(offset_seconds: int) -> str:
    base = datetime.fromisoformat(OBSERVATION["cutoff_at"])
    return (base - timedelta(seconds=offset_seconds)).isoformat()


@requires_psql
@pytest.mark.parametrize("ahead", [timedelta(seconds=1), timedelta(minutes=5), timedelta(hours=9), timedelta(days=1)])
def test_the_script_refuses_an_observed_at_later_than_the_database_clock_and_writes_nothing(cluster, ahead) -> None:
    cutoff = _cutoff_at(1000 + int(ahead.total_seconds()))  # a cutoff of its own, so nothing else shares it
    future = (datetime.now(timezone.utc) + ahead).isoformat()

    refused = _register(cluster, cutoff_at=cutoff, observed_at=future)

    assert refused.returncode != 0 and "observed_at is in the future" in refused.stderr
    assert _rows(cluster, cutoff) == 0  # nothing written, so the cutoff is still free for the corrected reading
    assert _register(cluster, cutoff_at=cutoff, observed_at=(datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()).returncode == 0
    assert _rows(cluster, cutoff) == 1


@requires_psql
@pytest.mark.parametrize("field", ["cutoff_at", "observed_at"])
@pytest.mark.parametrize("naive", ["2026-10-05T09:00:00", "2026-10-05 09:00", "2026-10-05"])
def test_the_script_demands_an_explicit_utc_offset_on_both_times(cluster, field, naive) -> None:
    refused = _register(cluster, **{field: naive})
    assert refused.returncode != 0 and f"{field} must carry an explicit UTC offset" in refused.stdout + refused.stderr


@requires_psql
@pytest.mark.parametrize("zone", ["Z", "+00:00", "+0900", "+09", "-05:30"])
def test_the_script_accepts_every_spelling_of_an_offset(cluster, zone) -> None:
    n = {"Z": 1, "+00:00": 2, "+0900": 3, "+09": 4, "-05:30": 5}[zone]
    cutoff = _cutoff_at(5000 + n)
    read = (datetime.now(timezone.utc) - timedelta(hours=2)).replace(microsecond=0)
    local = {"Z": read.strftime("%Y-%m-%dT%H:%M:%SZ")}.get(zone)
    if local is None:
        offset = {"+00:00": 0, "+0900": 9 * 60, "+09": 9 * 60, "-05:30": -(5 * 60 + 30)}[zone]
        stamp = (read + timedelta(minutes=offset)).strftime("%Y-%m-%dT%H:%M:%S")
        local = stamp + zone
    assert _register(cluster, cutoff_at=cutoff, observed_at=local).returncode == 0, local


@requires_psql
def test_a_row_the_script_writes_is_one_the_guard_accepts(cluster) -> None:
    """Whatever the script lets in satisfies V-6 and V-7 at the moment it is written, by the database's own clock."""
    from sqlalchemy import text

    from dask.budget import BudgetConfig, Observation, validate_observation
    from dask.usage_ledger import CalendarMonth

    cutoff = _cutoff_at(9000)
    assert _register(cluster, cutoff_at=cutoff).returncode == 0
    engine = cluster.engine(cluster.runtime)
    try:
        with engine.connect() as connection:
            row = connection.execute(
                text("SELECT observation_id, month, cutoff_at, external_spend_usd, observed_at, key_scope_attested,"
                     " entered_at FROM llm_budget_observations WHERE cutoff_at = CAST(:c AS timestamptz)"),
                {"c": cutoff},
            ).one()
    finally:
        engine.dispose()
    assert row.observed_at <= row.entered_at  # V-7
    observation = Observation(row.observation_id, CalendarMonth.parse(row.month), row.cutoff_at, Decimal(row.external_spend_usd),
                              row.observed_at, row.key_scope_attested, row.entered_at)
    config = BudgetConfig(krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192, unknown_call_penalty_usd=Decimal("0.05"))
    issues = validate_observation(observation, month=observation.month, continuity_start=row.cutoff_at - timedelta(days=30),
                                  config=config, now=row.entered_at)
    assert ObservationIssue.V6_OBSERVED_IN_FUTURE not in issues and ObservationIssue.V7_OBSERVED_AFTER_ENTRY not in issues
