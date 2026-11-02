"""The checkpoint, the continuity and the bypass check, read from PostgreSQL (M11-4 S7, ADR-023 §3.4, §3.5.2).

Runs against the disposable cluster of `DASK_TEST_DATABASE_URL` (`requires_postgres`); nothing here touches an
operating database or the OpenAI API. The pure rules (V-1..V-5, `C`, the reconciliation windows) are
`test_budget_observations.py` / `test_budget_modes.py`; what is pinned here is that the guard reads the right
rows and applies them:

  arithmetic    before a checkpoint's cutoff a month costs `max(external, what the guard recorded)` — one
                figure, never both — and from the cutoff on only the guard's own rows, to the instant; the
                provider's figure can raise the total and never lower it; the latest valid cutoff wins;
  observations  V-1 (cutoff in the month), V-2 (settled 24 h, closed), V-4 (after `C` + the provider's wait,
                closed) each ignore an observation, with their names in the report; V-3 and V-5 are the
                table's own CHECK and UNIQUE, so such a row cannot exist (and is shown to be refused);
  coverage      a month the guard did not see from its first second needs a checkpoint; a guard or ledger
                that was off breaks the run and moves `C`; a configuration change is shown, not blocking;
  bypass        a ledger row nobody reserved, from the checkpoint (or the month's start) on and inside the
                guard's run, blocks; before the checkpoint it is covered by the external figure;
  reconciliation  10 days since the checkpoint (or the month's start) warn, 14 block — both closed;
  restart       the same answers from the same rows, on a new pool and a new epoch; a restart with the guard
                off breaks continuity;
  concurrency   a request waiting for the month's lock reads what was committed while it waited; every
                request that starts after a checkpoint or a bypass row is committed sees it;
  failure       a read that fails, stalls, or returns what cannot be read blocks the call.
"""

from __future__ import annotations

import dataclasses
import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from tests_app import pg_support
from tests_app.pg_support import requires_postgres

sa = pytest.importorskip("sqlalchemy")
pytest.importorskip("psycopg")
from sqlalchemy import text  # noqa: E402
from sqlalchemy.exc import DBAPIError  # noqa: E402

import dask.infrastructure.persistence.postgres_budget_guard as guard_module  # noqa: E402
from dask.budget import (  # noqa: E402
    BlockReason,
    BudgetBlocked,
    BudgetGuardedLLM,
    GuardMode,
    ObservationIssue,
    SpendBasis,
)
from dask.infrastructure.persistence.postgres_budget_guard import (  # noqa: E402
    PostgresBudgetGuard,
    create_budget_engine,
)
from dask.infrastructure.persistence.postgres_usage_ledger import PostgresUsageLedgerSink  # noqa: E402
from dask.usage import UsagePurpose, UsageRecordingLLM, bind_call  # noqa: E402
from dask.usage_ledger import CalendarMonth  # noqa: E402
from tests_app.test_budget_admission import build  # noqa: E402
from tests_app.test_budget_policy import CFG, MODEL  # noqa: E402
from tests_app.test_postgres_budget_guard import (  # noqa: E402,F401 - fixtures are used by name
    NOV_FIRST,
    OCT,
    OCT_LAST,
    SIM_FACTS,
    SIM_NOW,
    SMALL,
    T0,
    Provider,
    _engine,
    add_ledger,
    assert_unavailable_and_provider_never_called,
    broken,
    collect_since,
    db,
    guarded_llm,
    guards,
    hex32,
    hold_month_lock,
    outcome,
    priced,
    register_price,
    reservation_count,
    reservation_rows,
    reserve,
    run_threads,
    simulated_clock,
)

pytestmark = requires_postgres

UTC = timezone.utc
NOV = CalendarMonth(2026, 11)
M0 = OCT.start  # 2026-10-01 00:00 KST = 2026-09-30 15:00Z
TICK = timedelta(microseconds=1)
DAY = timedelta(days=1)
WAIT = timedelta(seconds=CFG.provider_timeout_seconds + CFG.grace_seconds)  # the provider's wait: 90 s
SETTLE = timedelta(hours=CFG.observation_settle_hours)  # 24 h
ACTIVATED = datetime(2026, 10, 3, tzinfo=UTC)  # a guard switched on three days into October
ROOMY = dataclasses.replace(CFG, monthly_budget_krw=Decimal(10**8))  # a limit no stream here can reach


# ------------------------------------------------------------------------------ helpers


def pin(monkeypatch, instant: datetime) -> None:
    """The database clock as the guard reads it, fixed at `instant`."""
    monkeypatch.setattr(
        guard_module,
        "_FACTS",
        text("SELECT TIMESTAMPTZ '" + instant.isoformat() + "', current_setting('transaction_isolation')"),
    )


class World:
    """A database whose epochs and observations the test writes, and guards that read them."""

    def __init__(self, engine, guards) -> None:
        self.engine = engine
        self.guards = guards
        self.url = engine.url.render_as_string(hide_password=False)
        self.last_epoch: str | None = None

    def epoch(self, at: datetime, *, mode: str = "ENFORCE", ledger: bool = True, fingerprint: str = "cd" * 32) -> str:
        epoch_id = hex32()
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO llm_budget_epochs (epoch_id, started_at, environment, schema_revision, guard_mode,"
                    " ledger_enabled, model, config_fingerprint, budget_krw, usable_ratio)"
                    " VALUES (:id, :at, 'test', :rev, :mode, :ledger, :model, :fp, 5000, 0.9)"
                ),
                {
                    "id": epoch_id, "at": at, "rev": pg_support.head_revision(), "mode": mode, "ledger": ledger,
                    "model": MODEL, "fp": fingerprint,
                },
            )
        self.last_epoch = epoch_id
        return epoch_id

    def guard(
        self,
        config=CFG,
        *,
        epoch_id: str | None = None,
        service_tier_policy=None,
        mode=GuardMode.ENFORCE,
        model: str | None = MODEL,
        **timeouts,
    ) -> PostgresBudgetGuard:
        """A guard (a new pool) bound to an epoch row the test wrote — a process that started then."""
        engine = create_budget_engine(self.url, connect_timeout_seconds=5, pool_size=4, **timeouts)
        guard = PostgresBudgetGuard(
            engine, config, epoch_id or self.last_epoch, service_tier_policy=service_tier_policy, mode=mode,
            model=model,
        )
        self.guards._made.append(guard)
        return guard

    def observe(
        self,
        *,
        cutoff: datetime,
        external: str = "1.20",
        month: str = "2026-10",
        observed_at: datetime | None = None,
        purpose: str = "BASELINE",
        entered_at: datetime | None = None,
    ) -> str:
        """Register an observation. `entered_at` (the instant the database wrote it down) is **the same instant as
        `observed_at` unless a test says otherwise**: these tests run on simulated clocks, and the row's real
        `now()` would put it before a simulated date (M11-4 R2: a figure cannot be read after it was written)."""
        observation_id = hex32()
        observed = observed_at or cutoff + SETTLE + timedelta(hours=1)
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO llm_budget_observations (observation_id, month, purpose, cutoff_at, external_spend_usd,"
                    " observed_at, provider_view, scope_description, evidence_ref, source_note, key_scope_attested,"
                    " entered_at)"
                    " VALUES (:id, :month, :purpose, :cutoff, :ext, :obs, 'usage dashboard', 'the service key',"
                    " 'evidence/x.txt', 'read by a test', TRUE, :entered)"
                ),
                {
                    "id": observation_id, "month": month, "purpose": purpose, "cutoff": cutoff, "ext": external,
                    "obs": observed, "entered": entered_at or observed,
                },
            )
        return observation_id


@pytest.fixture
def world(db, guards, priced):
    return World(db, guards)


def add_reservation(world: World, *, at: datetime, usd: Decimal = SMALL, epoch_id: str | None = None) -> str:
    """A reservation row without a ledger row: held at `usd`, counted at `usd`."""
    call_id = hex32()
    with world.engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_budget_reservations (call_id, occurred_at, purpose, model, price_id, reserved_usd,"
                " input_bound_tokens, output_bound_tokens, epoch_id, limit_usd, spent_before_usd)"
                " VALUES (:id, :at, 'GENERATION', :model, (SELECT price_id FROM llm_price_versions LIMIT 1), :usd,"
                " 1256, 8192, :epoch, 3, 0)"
            ),
            {"id": call_id, "at": at, "model": MODEL, "usd": usd, "epoch": epoch_id or world.last_epoch},
        )
    return call_id


def add_unreserved(world: World, *, at: datetime, **ledger) -> str:
    call_id = hex32()
    add_ledger(world.engine, call_id=call_id, at=at, **ledger)
    return call_id


def refusal(guard, **kwargs) -> BudgetBlocked:
    with pytest.raises(BudgetBlocked) as caught:
        reserve(guard, **kwargs)
    return caught.value


def issues_of(report) -> dict[str, set[str]]:
    return {o.observation_id: {i.value for i in o.issues} for o in report.ignored}


@pytest.fixture
def since_august(world):
    """The common case: a guard that has been collecting since long before October."""
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    return world.guard()


# ======================================================================== the arithmetic


def test_a_month_with_no_checkpoint_is_the_sum_of_the_guards_own_rows(world, since_august) -> None:
    for day in (2, 5, 8):
        add_reservation(world, at=datetime(2026, 10, day, 3, tzinfo=UTC))

    spend = since_august.spend(OCT)

    assert spend.total_usd == 3 * SMALL and spend.checkpoint is None and spend.prefix_usd == 0


def test_an_external_figure_above_what_the_guard_recorded_replaces_it_and_is_not_added_to_it(world, since_august) -> None:
    for day in (2, 3, 4):  # three calls before the cutoff: 3 x SMALL recorded by the guard
        add_reservation(world, at=datetime(2026, 10, day, 3, tzinfo=UTC))
    for day in (7, 8):  # two after it
        add_reservation(world, at=datetime(2026, 10, day, 3, tzinfo=UTC))
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="1.20")

    spend = since_august.spend(OCT)

    assert spend.prefix_usd == Decimal("1.20")  # the provider's figure for [month start, cutoff)
    assert spend.internal_prefix_usd == 3 * SMALL  # ... which the guard's own 3 calls are inside of
    assert spend.after_usd == 2 * SMALL  # from the cutoff on, only the guard's rows
    assert spend.total_usd == Decimal("1.20") + 2 * SMALL  # and never 1.20 + 3 x SMALL as well
    assert spend.external_exceeds_internal is True


def test_an_external_figure_below_what_the_guard_recorded_is_ignored(world, since_august) -> None:
    for day in (2, 3, 4):
        add_reservation(world, at=datetime(2026, 10, day, 3, tzinfo=UTC))
    add_reservation(world, at=datetime(2026, 10, 7, 3, tzinfo=UTC))
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="0.05")  # a low figure cannot lower the total

    spend = since_august.spend(OCT)

    assert spend.prefix_usd == 3 * SMALL and spend.total_usd == 4 * SMALL
    assert spend.external_exceeds_internal is False


def test_an_external_figure_equal_to_what_the_guard_recorded_changes_nothing(world, since_august) -> None:
    for day in (2, 3):
        add_reservation(world, at=datetime(2026, 10, day, 3, tzinfo=UTC))
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external=str(2 * SMALL))
    spend = since_august.spend(OCT)
    assert spend.total_usd == 2 * SMALL and spend.external_exceeds_internal is False


def test_the_adr_example_with_ledger_rows_settled_at_their_actual_cost(world, since_august, db, monkeypatch) -> None:
    # External 1.20, the guard's own prefix 1.05 (1,400,000 input tokens at 0.75 USD/M) -> 1.20, plus 0.60 after.
    pin(monkeypatch, datetime(2026, 10, 17, tzinfo=UTC))  # the observation (read the day after its cutoff) is in the past
    world.observe(cutoff=datetime(2026, 10, 15, tzinfo=UTC), external="1.20")
    before = add_reservation(world, at=datetime(2026, 10, 14, 3, tzinfo=UTC))
    add_ledger(db, call_id=before, at=datetime(2026, 10, 14, 3, tzinfo=UTC), tokens=(1_400_000, 0, 0))
    after = add_reservation(world, at=datetime(2026, 10, 16, 3, tzinfo=UTC))
    add_ledger(db, call_id=after, at=datetime(2026, 10, 16, 3, tzinfo=UTC), tokens=(800_000, 0, 0))

    spend = since_august.spend(OCT)

    assert spend.internal_prefix_usd == Decimal("1.05") and spend.prefix_usd == Decimal("1.20")
    assert spend.after_usd == Decimal("0.60") and spend.total_usd == Decimal("1.80")
    # and when the guard's own prefix is the larger one, it is the larger one that counts (never the sum)
    higher = add_reservation(world, at=datetime(2026, 10, 14, 4, tzinfo=UTC))
    add_ledger(db, call_id=higher, at=datetime(2026, 10, 14, 4, tzinfo=UTC), tokens=(600_000, 0, 0))  # +0.45
    again = since_august.spend(OCT)
    assert again.internal_prefix_usd == Decimal("1.50") and again.prefix_usd == Decimal("1.50")
    assert again.total_usd == Decimal("2.10")


def test_the_instant_of_the_cutoff_belongs_to_the_guards_count_and_the_instant_before_it_to_the_external(world, since_august) -> None:
    cutoff = datetime(2026, 10, 5, tzinfo=UTC)
    world.observe(cutoff=cutoff, external="1.00")
    add_reservation(world, at=cutoff - TICK)  # started before the cutoff: inside the provider's figure
    add_reservation(world, at=cutoff)  # started at the cutoff: the guard's

    spend = since_august.spend(OCT)

    assert spend.internal_prefix_usd == SMALL and spend.after_usd == SMALL
    assert spend.total_usd == Decimal("1.00") + SMALL


def test_the_latest_valid_cutoff_wins_and_an_earlier_figure_is_not_carried(world, since_august) -> None:
    world.observe(cutoff=datetime(2026, 10, 3, tzinfo=UTC), external="2.50")
    world.observe(cutoff=datetime(2026, 10, 6, tzinfo=UTC), external="1.00")  # lower, but later: it replaces the interval
    add_reservation(world, at=datetime(2026, 10, 7, tzinfo=UTC))

    spend = since_august.spend(OCT)

    assert spend.checkpoint.cutoff_at == datetime(2026, 10, 6, tzinfo=UTC)
    assert spend.prefix_usd == Decimal("1.00") and spend.total_usd == Decimal("1.00") + SMALL


def test_a_checkpoint_changes_what_the_next_call_is_admitted_against(world, since_august) -> None:
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="2.99")  # limit: 3.00 USD (4,500 KRW at 1,500)
    assert refusal(since_august).reasons == (BlockReason.BUDGET_EXHAUSTED,)  # 2.99 + 0.037806 > 3.00
    assert reservation_count(world.engine) == 0


def test_an_observation_only_raises_the_total_never_lowers_it(world, since_august) -> None:
    for day in (2, 3):
        add_reservation(world, at=datetime(2026, 10, day, 3, tzinfo=UTC))
    base = since_august.spend(OCT).total_usd
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="0")
    assert since_august.spend(OCT).total_usd == base


def test_a_checkpoint_of_one_month_does_not_reach_another_and_the_kst_boundary_is_the_months(
    world, since_august, monkeypatch
) -> None:
    pin(monkeypatch, datetime(2026, 11, 2, tzinfo=UTC))  # after the observation was read (the day after its cutoff)
    world.observe(cutoff=datetime(2026, 10, 31, 14, 0, tzinfo=UTC), external="1.00")  # October, 23:00 KST on the 31st
    add_reservation(world, at=OCT_LAST)  # 23:59:59 KST: October, after the cutoff
    add_reservation(world, at=NOV_FIRST)  # 00:00:00 KST on 1 November: November

    october, november = since_august.spend(OCT), since_august.spend(NOV)

    assert october.total_usd == Decimal("1.00") + SMALL and november.total_usd == SMALL
    assert november.checkpoint is None


def test_an_observation_labelled_with_another_month_is_not_read_for_this_one(world, since_august) -> None:
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), month="2026-09", external="2.50")
    assert since_august.spend(OCT).checkpoint is None


# ================================================================= the observation rules


@pytest.fixture
def activated(world):
    world.epoch(ACTIVATED)  # the guard began on 3 October 00:00Z: October needs a checkpoint
    return world.guard()


def test_a_guard_switched_on_mid_month_cannot_reserve_until_a_checkpoint_exists(world, activated) -> None:
    assert refusal(activated).reasons == (BlockReason.COVERAGE_GAP,)
    report = activated.continuity(OCT)
    assert report.continuity_start == ACTIVATED and report.checkpoint is None and report.ignored == ()
    assert reservation_count(world.engine) == 0


def test_a_valid_observation_covers_the_month_and_the_call_is_admitted(world, activated) -> None:
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="0.50")

    assert outcome(activated)[0] == "admitted"
    assert activated.continuity(OCT).checkpoint.external_spend_usd == Decimal("0.5")


def test_a_purpose_of_baseline_or_reconciliation_makes_no_difference_to_a_valid_observation(world, activated) -> None:
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), purpose="RECONCILIATION")
    assert outcome(activated)[0] == "admitted"


@pytest.mark.parametrize(
    ("cutoff", "month"),
    [
        (M0, "2026-10"),  # exactly the month's first instant: the cutoff must be strictly inside
        (OCT.end, "2026-10"),  # exactly its end
        (M0 - TICK, "2026-10"),
        (datetime(2026, 11, 2, tzinfo=UTC), "2026-10"),  # after the month the row says it is for
    ],
)
def test_v1_a_cutoff_outside_the_month_is_ignored(world, activated, cutoff, month) -> None:
    observation = world.observe(cutoff=cutoff, month=month)

    assert refusal(activated).reasons == (BlockReason.COVERAGE_GAP,)
    assert ObservationIssue.V1_CUTOFF_OUTSIDE_MONTH.value in issues_of(activated.continuity(OCT))[observation]


def test_v1_the_first_and_last_instants_inside_the_month_are_inside(world, activated, monkeypatch) -> None:
    # (the guard began on the 3rd, so the cutoff of a covering observation is after that; the last instant is fine)
    pin(monkeypatch, OCT.end + timedelta(days=2))  # (read the day after the cutoff: the clock must be past that)
    world.observe(cutoff=OCT.end - TICK)
    assert outcome(activated)[0] == "admitted"


@pytest.mark.parametrize(
    ("settled_for", "valid"),
    [(SETTLE - TICK, False), (SETTLE, True), (SETTLE + TICK, True), (timedelta(0), False)],
    ids=["a microsecond short", "exactly 24 h", "a microsecond over", "read at the cutoff"],
)
def test_v2_an_observation_must_have_settled_for_24_hours(world, activated, settled_for, valid) -> None:
    cutoff = datetime(2026, 10, 5, tzinfo=UTC)
    observation = world.observe(cutoff=cutoff, observed_at=cutoff + settled_for)

    if valid:
        assert outcome(activated)[0] == "admitted"
    else:
        assert refusal(activated).reasons == (BlockReason.COVERAGE_GAP,)
        assert issues_of(activated.continuity(OCT))[observation] == {ObservationIssue.V2_NOT_SETTLED.value}


@pytest.mark.parametrize(
    ("after_activation", "valid"),
    [(WAIT - TICK, False), (WAIT, True), (WAIT + TICK, True), (timedelta(0), False), (-DAY, False)],
    ids=["a microsecond short", "exactly the wait", "a microsecond over", "at the activation", "before it"],
)
def test_v4_a_cutoff_must_be_after_the_guards_start_plus_the_providers_wait(world, activated, after_activation, valid) -> None:
    observation = world.observe(cutoff=ACTIVATED + after_activation)

    if valid:
        assert outcome(activated)[0] == "admitted"
    else:
        assert refusal(activated).reasons == (BlockReason.COVERAGE_GAP,)
        assert issues_of(activated.continuity(OCT))[observation] == {ObservationIssue.V4_BEFORE_CONTINUITY.value}


def test_v4_with_no_guarded_ledgered_run_at_all_no_observation_is_believed(world) -> None:
    world.epoch(ACTIVATED, mode="OFF")
    guard = world.guard()
    observation = world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC))

    assert refusal(guard).reasons == (BlockReason.COVERAGE_GAP,)
    report = guard.continuity(OCT)
    assert report.continuity_start is None
    assert issues_of(report)[observation] == {ObservationIssue.V4_NO_CONTINUITY.value}


def test_several_rules_broken_at_once_are_all_named(world, activated) -> None:
    observation = world.observe(cutoff=ACTIVATED - DAY, observed_at=ACTIVATED - DAY)  # unsettled and before the start
    assert issues_of(activated.continuity(OCT))[observation] == {
        ObservationIssue.V2_NOT_SETTLED.value, ObservationIssue.V4_BEFORE_CONTINUITY.value,
    }


def test_v3_an_observation_that_does_not_attest_the_key_cannot_be_stored(world) -> None:
    with pytest.raises(DBAPIError) as raised, world.engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_budget_observations (observation_id, month, purpose, cutoff_at, external_spend_usd,"
                " observed_at, provider_view, scope_description, evidence_ref, source_note, key_scope_attested)"
                " VALUES (:id, '2026-10', 'BASELINE', :c, 1, :o, 'v', 's', 'e', 'n', FALSE)"
            ),
            {"id": hex32(), "c": datetime(2026, 10, 5, tzinfo=UTC), "o": datetime(2026, 10, 7, tzinfo=UTC)},
        )
    assert getattr(raised.value.orig, "sqlstate", None) == "23514"  # check_violation


def test_v5_one_cutoff_cannot_be_observed_twice(world) -> None:
    cutoff = datetime(2026, 10, 5, tzinfo=UTC)
    world.observe(cutoff=cutoff)
    with pytest.raises(DBAPIError) as raised:
        world.observe(cutoff=cutoff, external="9.00")
    assert getattr(raised.value.orig, "sqlstate", None) == "23505"  # unique_violation


def test_an_invalid_observation_does_not_displace_an_earlier_valid_one(world, activated) -> None:
    good = world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="0.50")
    bad = world.observe(cutoff=datetime(2026, 10, 9, tzinfo=UTC), external="99", observed_at=datetime(2026, 10, 9, 1, tzinfo=UTC))

    report = activated.continuity(OCT)

    assert report.checkpoint.observation_id == good and set(issues_of(report)) == {bad}
    assert activated.spend(OCT).prefix_usd == Decimal("0.50")  # the unsettled 99 is not in it
    assert outcome(activated)[0] == "admitted"


def test_a_refusal_for_coverage_logs_the_rules_that_failed_by_name_only(world, activated, caplog) -> None:
    world.observe(cutoff=ACTIVATED - DAY, observed_at=ACTIVATED - DAY)
    with caplog.at_level(logging.DEBUG):
        refusal(activated)
    (record,) = [r for r in caplog.records if r.getMessage() == "budget coverage gap"]
    assert record.ignored == ["V2_NOT_SETTLED", "V4_BEFORE_CONTINUITY"] and record.continuity is True
    assert "2026-10" not in caplog.text


# ============================================================================== coverage


def test_a_guard_collecting_since_before_the_month_needs_no_checkpoint(world, since_august) -> None:
    assert outcome(since_august)[0] == "admitted"
    assert since_august.continuity(OCT).continuity_start == datetime(2026, 8, 1, tzinfo=UTC)


@pytest.mark.parametrize(("started", "covered"), [(M0, True), (M0 - TICK, True), (M0 + TICK, False)])
def test_collection_that_began_at_the_months_first_instant_covers_it_and_a_microsecond_later_does_not(world, started, covered) -> None:
    world.epoch(started)
    guard = world.guard()
    if covered:
        assert outcome(guard)[0] == "admitted"
    else:
        assert refusal(guard).reasons == (BlockReason.COVERAGE_GAP,)


def test_a_guard_that_was_off_for_a_while_moves_the_start_of_the_run(world) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    world.epoch(datetime(2026, 10, 2, tzinfo=UTC), mode="OFF")
    world.epoch(ACTIVATED)  # on again on the 3rd
    guard = world.guard()

    assert refusal(guard).reasons == (BlockReason.COVERAGE_GAP,)
    assert guard.continuity(OCT).continuity_start == ACTIVATED
    # a checkpoint inside the gap does not help; one after the run began does
    inside = world.observe(cutoff=datetime(2026, 10, 2, 12, tzinfo=UTC))
    assert refusal(guard).reasons == (BlockReason.COVERAGE_GAP,)
    assert issues_of(guard.continuity(OCT))[inside] == {ObservationIssue.V4_BEFORE_CONTINUITY.value}
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC))
    assert outcome(guard)[0] == "admitted"


def test_a_ledger_that_was_off_breaks_the_run_too(world) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    world.epoch(datetime(2026, 9, 20, tzinfo=UTC), ledger=False)  # reservations without the ledger: unsettled forever
    world.epoch(datetime(2026, 9, 21, tzinfo=UTC))
    guard = world.guard()

    assert guard.continuity(OCT).continuity_start == datetime(2026, 9, 21, tzinfo=UTC)
    assert outcome(guard)[0] == "admitted"  # ... which is still before October: October is covered
    world.epoch(datetime(2026, 10, 4, tzinfo=UTC), ledger=False)
    world.epoch(datetime(2026, 10, 5, tzinfo=UTC))
    assert refusal(world.guard()).reasons == (BlockReason.COVERAGE_GAP,)


def test_the_shadow_mode_counts_as_a_guarded_epoch_and_does_not_break_the_run(world) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="SHADOW")
    world.epoch(datetime(2026, 8, 9, tzinfo=UTC), mode="ENFORCE")
    guard = world.guard()
    assert guard.continuity(OCT).continuity_start == datetime(2026, 8, 1, tzinfo=UTC)
    assert outcome(guard)[0] == "admitted"


def test_epochs_are_ordered_by_when_they_started_not_by_when_they_were_written(world) -> None:
    world.epoch(datetime(2026, 10, 4, tzinfo=UTC))  # written first, started later
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    guard = world.guard()
    assert guard.continuity(OCT).continuity_start == datetime(2026, 8, 1, tzinfo=UTC)


def test_a_change_of_configuration_is_shown_and_does_not_block(world) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), fingerprint="aa" * 32)
    world.epoch(datetime(2026, 9, 1, tzinfo=UTC), fingerprint="aa" * 32)  # a restart, the same configuration
    changed = datetime(2026, 9, 15, tzinfo=UTC)
    world.epoch(changed, fingerprint="bb" * 32)
    guard = world.guard()

    assert guard.continuity(OCT).config_changes == (changed,)
    assert outcome(guard)[0] == "admitted"


def test_a_change_of_configuration_before_a_break_is_not_part_of_the_current_run(world) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), fingerprint="aa" * 32)
    world.epoch(datetime(2026, 8, 5, tzinfo=UTC), fingerprint="bb" * 32)
    world.epoch(datetime(2026, 8, 9, tzinfo=UTC), mode="OFF")
    world.epoch(datetime(2026, 8, 10, tzinfo=UTC), fingerprint="cc" * 32)
    assert world.guard().continuity(OCT).config_changes == ()


# ================================================================================ bypass


def test_a_ledger_row_nobody_reserved_blocks_the_next_call(world, since_august) -> None:
    add_unreserved(world, at=datetime(2026, 10, 4, 3, tzinfo=UTC))

    assert refusal(since_august).reasons == (BlockReason.BYPASS_SUSPECTED,)
    assert since_august.continuity(OCT).unreserved_rows == 1
    assert reservation_count(world.engine) == 0


def test_every_kind_of_unreserved_row_counts(world, since_august) -> None:
    at = datetime(2026, 10, 4, 3, tzinfo=UTC)
    add_unreserved(world, at=at, legacy=True)
    add_unreserved(world, at=at, status="NO_RESPONSE", outcome_="FAILED")
    add_unreserved(world, at=at, status="UNAVAILABLE")
    assert since_august.continuity(OCT).unreserved_rows == 3


def test_a_reserved_call_and_its_ledger_row_are_not_a_bypass(world, since_august) -> None:
    for _ in range(5):
        call_id = hex32()
        reserve(since_august, call_id=call_id)
        add_ledger(world.engine, call_id=call_id, at=T0)
    assert since_august.continuity(OCT).unreserved_rows == 0 and outcome(since_august)[0] == "admitted"


def test_a_ledger_row_of_another_month_is_not_this_months_bypass(world, since_august) -> None:
    add_unreserved(world, at=datetime(2026, 9, 20, tzinfo=UTC))
    add_unreserved(world, at=NOV_FIRST)
    assert since_august.continuity(OCT).unreserved_rows == 0
    assert outcome(since_august)[0] == "admitted"
    assert since_august.continuity(NOV).unreserved_rows == 1


def test_the_months_first_and_last_instants_are_inside_it_for_the_bypass_too(world, since_august) -> None:
    add_unreserved(world, at=M0)
    add_unreserved(world, at=OCT.end - TICK)
    add_unreserved(world, at=OCT.end)  # November's
    assert since_august.continuity(OCT).unreserved_rows == 2


def test_a_row_before_the_checkpoint_is_covered_by_the_external_figure_and_one_at_or_after_it_is_not(world, since_august) -> None:
    cutoff = datetime(2026, 10, 5, tzinfo=UTC)
    world.observe(cutoff=cutoff, external="0.10")
    add_unreserved(world, at=cutoff - TICK)

    assert since_august.continuity(OCT).unreserved_rows == 0 and outcome(since_august)[0] == "admitted"

    add_unreserved(world, at=cutoff)  # started at the cutoff: the guard's, and nobody reserved it
    assert since_august.continuity(OCT).unreserved_rows == 1
    assert refusal(since_august).reasons == (BlockReason.BYPASS_SUSPECTED,)


def test_a_later_checkpoint_resolves_a_bypass_it_covers(world, since_august) -> None:
    add_unreserved(world, at=datetime(2026, 10, 4, 3, tzinfo=UTC))
    assert refusal(since_august).reasons == (BlockReason.BYPASS_SUSPECTED,)

    world.observe(cutoff=datetime(2026, 10, 6, tzinfo=UTC), external="0.50")  # the provider's figure now includes it

    assert outcome(since_august)[0] == "admitted"


def test_rows_from_before_the_guard_existed_are_a_coverage_gap_not_a_bypass(world, activated) -> None:
    add_unreserved(world, at=datetime(2026, 10, 1, 3, tzinfo=UTC))  # before the guard began on the 3rd

    report = activated.continuity(OCT)
    assert report.unreserved_rows == 0 and report.since == ACTIVATED
    assert refusal(activated).reasons == (BlockReason.COVERAGE_GAP,)  # and only that


def test_a_bypass_through_the_real_chain_without_the_guard_is_found(world, since_august, db) -> None:
    # The adapter used without an admission, a binding for the ledger row only: the call is made and recorded,
    # but nothing reserved it.
    adapter, client = build(admission=False, max_output_tokens=CFG.max_output_tokens)
    unguarded = UsageRecordingLLM(adapter, UsagePurpose.GENERATION, PostgresUsageLedgerSink(db))
    with bind_call(hex32(), T0):
        assert unguarded.generate("질문") == "완성"
    assert len(client.responses.calls) == 1

    assert refusal(since_august).reasons == (BlockReason.BYPASS_SUSPECTED,)


# ========================================================================== reconciliation


def log_names(caplog, message="budget warning"):
    return [r.warnings for r in caplog.records if r.getMessage() == message]


@pytest.mark.parametrize(
    ("age", "admitted", "warned"),
    [
        (timedelta(days=10) - TICK, True, False),
        (timedelta(days=10), True, True),  # exactly 10 days: the warning is due
        (timedelta(days=14) - TICK, True, True),
        (timedelta(days=14), False, False),  # exactly 14 days: blocked
        (timedelta(days=14) + TICK, False, False),
    ],
)
def test_the_10_day_warning_and_the_14_day_block_from_the_start_of_the_month(
    world, since_august, monkeypatch, caplog, age, admitted, warned
) -> None:
    pin(monkeypatch, M0 + age)

    with caplog.at_level(logging.DEBUG):
        kind, detail = outcome(since_august)

    if admitted:
        assert kind == "admitted"
    else:
        assert (kind, detail) == ("blocked", (BlockReason.RECONCILIATION_STALE,))
        assert reservation_count(world.engine) == 0
    assert (log_names(caplog) == [["RECONCILIATION_DUE"]]) is warned
    assert since_august.continuity(OCT).reconciliation_age == age


@pytest.mark.parametrize(
    ("age", "admitted", "warned"),
    [(timedelta(days=10) - TICK, True, False), (timedelta(days=10), True, True), (timedelta(days=14), False, False)],
)
def test_the_same_windows_run_from_the_latest_checkpoint_not_from_the_months_start(
    world, since_august, monkeypatch, caplog, age, admitted, warned
) -> None:
    cutoff = datetime(2026, 10, 6, tzinfo=UTC)
    world.observe(cutoff=cutoff, external="0")  # (not above the guard's own figure: no other warning)
    pin(monkeypatch, cutoff + age)  # long after the month began, well within the windows of the checkpoint

    with caplog.at_level(logging.DEBUG):
        kind, detail = outcome(since_august)

    assert (kind == "admitted") is admitted
    if not admitted:
        assert detail == (BlockReason.RECONCILIATION_STALE,)
    assert (log_names(caplog) == [["RECONCILIATION_DUE"]]) is warned


def test_a_stale_reconciliation_is_cleared_by_a_newer_observation_and_by_nothing_else(world, since_august, monkeypatch) -> None:
    pin(monkeypatch, M0 + timedelta(days=15))
    assert refusal(since_august).reasons == (BlockReason.RECONCILIATION_STALE,)

    world.observe(cutoff=M0 + timedelta(days=14), external="0.10", observed_at=M0 + timedelta(days=15))  # a day later, as it
    # must be: exactly the clock's now, which is valid (V-6 is inclusive)

    assert outcome(since_august)[0] == "admitted"
    assert since_august.continuity(OCT).reconciliation_age == timedelta(days=1)


def test_the_warning_is_logged_once_per_process_and_month_and_again_for_a_new_process(world, since_august, monkeypatch, caplog) -> None:
    pin(monkeypatch, M0 + timedelta(days=11))
    with caplog.at_level(logging.DEBUG):
        for _ in range(3):
            assert outcome(since_august)[0] == "admitted"
        assert log_names(caplog) == [["RECONCILIATION_DUE"]]
        assert outcome(world.guard())[0] == "admitted"  # a new process
    assert log_names(caplog) == [["RECONCILIATION_DUE"], ["RECONCILIATION_DUE"]]


def test_an_external_figure_above_the_guards_own_is_warned_of_by_name_without_the_figures(world, since_august, caplog) -> None:
    add_reservation(world, at=datetime(2026, 10, 3, tzinfo=UTC))
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="0.90")

    with caplog.at_level(logging.DEBUG):
        assert outcome(since_august)[0] == "admitted"

    assert log_names(caplog) == [["EXTERNAL_EXCEEDS_INTERNAL"]]
    assert "0.90" not in caplog.text
    assert since_august.continuity(OCT).external_exceeds_internal is True


# ============================================================================== restart


def snapshot(report):
    return (
        report.continuity_start, report.checkpoint, issues_of(report), report.anchor, report.since,
        report.unreserved_rows, report.config_changes, report.external_exceeds_internal,
    )


def test_every_continuity_state_is_the_same_after_a_restart(world, db) -> None:
    world.epoch(ACTIVATED)
    first = world.guard()
    good = world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="0.50")
    world.observe(cutoff=datetime(2026, 10, 9, tzinfo=UTC), external="99", observed_at=datetime(2026, 10, 9, 2, tzinfo=UTC))
    add_unreserved(world, at=datetime(2026, 10, 7, tzinfo=UTC))
    add_reservation(world, at=datetime(2026, 10, 6, tzinfo=UTC))
    before = (snapshot(first.continuity(OCT)), first.spend(OCT).total_usd, refusal(first).reasons)

    world.epoch(datetime(2026, 10, 8, tzinfo=UTC))  # the process restarts: a new epoch, a new pool
    second = world.guard()

    assert second.epoch_id != first.epoch_id
    assert (snapshot(second.continuity(OCT)), second.spend(OCT).total_usd, refusal(second).reasons) == before
    assert before[2] == (BlockReason.BYPASS_SUSPECTED,) and second.continuity(OCT).checkpoint.observation_id == good


def test_a_gap_and_a_stale_reconciliation_are_the_same_after_a_restart(world, monkeypatch) -> None:
    world.epoch(ACTIVATED)
    assert refusal(world.guard()).reasons == (BlockReason.COVERAGE_GAP,)
    world.epoch(datetime(2026, 10, 4, tzinfo=UTC))
    assert refusal(world.guard()).reasons == (BlockReason.COVERAGE_GAP,)

    other = World(world.engine, world.guards)
    other.epoch(datetime(2026, 7, 1, tzinfo=UTC))  # the run now began long before October
    pin(monkeypatch, M0 + timedelta(days=20))
    assert refusal(other.guard()).reasons == (BlockReason.RECONCILIATION_STALE,)
    other.epoch(M0 + timedelta(days=19))
    assert refusal(other.guard()).reasons == (BlockReason.RECONCILIATION_STALE,)


def test_a_restart_with_the_guard_off_breaks_the_continuity_a_checkpoint_stood_on(world) -> None:
    world.epoch(ACTIVATED)
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC))
    assert outcome(world.guard())[0] == "admitted"

    world.epoch(datetime(2026, 10, 8, tzinfo=UTC), mode="OFF")  # the process comes back with the guard off
    world.epoch(datetime(2026, 10, 9, tzinfo=UTC))  # and later with it on again

    restarted = world.guard()
    assert restarted.continuity(OCT).continuity_start == datetime(2026, 10, 9, tzinfo=UTC)
    assert refusal(restarted).reasons == (BlockReason.COVERAGE_GAP,)  # the old checkpoint precedes the new run


# ============================================================================= concurrency


def test_a_request_waiting_for_the_lock_reads_a_checkpoint_committed_while_it_waited(world, since_august) -> None:
    guard = world.guard(lock_timeout_ms=5000)
    held = hold_month_lock(world.engine, OCT)
    result: list = []
    waiter = threading.Thread(target=lambda: result.append(outcome(guard)))
    waiter.start()
    time.sleep(0.4)
    assert waiter.is_alive() and not result

    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="2.99")  # lands while it waits
    held.release()
    waiter.join(10)

    assert result == [("blocked", (BlockReason.BUDGET_EXHAUSTED,))]


def storm_until_committed(world, guard, commit):
    stop = threading.Event()
    results: list = []
    lock = threading.Lock()

    def worker():
        while not stop.is_set():
            r = outcome(guard)
            with lock:
                results.append(r)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    time.sleep(0.6)
    commit()
    with world.engine.connect() as connection:
        committed_by = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
    time.sleep(0.8)
    stop.set()
    for t in threads:
        t.join(10)
    return results, committed_by


def test_every_reservation_that_starts_after_a_checkpoint_is_committed_sees_it(world) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    guard = world.guard(ROOMY, pool_timeout=30.0, lock_timeout_ms=15000, statement_timeout_ms=15000)

    results, committed_by = storm_until_committed(
        world, guard, lambda: world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="100000")
    )

    admitted = [r for r in results if r[0] == "admitted"]
    refused = [r for r in results if r[0] == "blocked"]
    assert admitted and refused and all(r[1] == (BlockReason.BUDGET_EXHAUSTED,) for r in refused)
    assert [r for r in reservation_rows(world.engine) if r["reserved_at"] > committed_by] == []


def test_every_reservation_that_starts_after_a_bypass_row_is_committed_is_refused(world) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    guard = world.guard(ROOMY, pool_timeout=30.0, lock_timeout_ms=15000, statement_timeout_ms=15000)

    results, committed_by = storm_until_committed(
        world, guard, lambda: add_unreserved(world, at=datetime(2026, 10, 6, tzinfo=UTC))
    )

    refused = [r for r in results if r[0] == "blocked"]
    assert [r for r in results if r[0] == "admitted"] and refused
    assert all(r[1] == (BlockReason.BYPASS_SUSPECTED,) for r in refused)
    assert [r for r in reservation_rows(world.engine) if r["reserved_at"] > committed_by] == []


def test_concurrent_reservations_with_a_checkpoint_in_force_never_over_reserve(world) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    # external 2.50 of a 3.00 limit leaves room for 13 reservations of 0.037806 (0.4914 USD): exactly 13
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="2.50")
    guard = world.guard(pool_timeout=30.0, lock_timeout_ms=15000, statement_timeout_ms=15000)

    results = run_threads(40, lambda _i: outcome(guard, at=datetime(2026, 10, 7, tzinfo=UTC)))

    assert sum(r[0] == "admitted" for r in results) == 13
    assert all(r[1] == (BlockReason.BUDGET_EXHAUSTED,) for r in results if r[0] == "blocked")
    assert guard.spend(OCT).total_usd <= Decimal(3)


# =================================================================================== failure


@pytest.mark.parametrize("name", ["_EPOCHS", "_OBSERVATIONS", "_UNRESERVED"])
def test_a_continuity_read_that_fails_blocks_and_leaves_nothing(world, since_august, broken, name) -> None:
    sql = {
        "_EPOCHS": "SELECT 1/0 AS started_at, 'ENFORCE' AS guard_mode, TRUE AS ledger_enabled, 'x' AS config_fingerprint",
        "_OBSERVATIONS": "SELECT 1/0 WHERE :month IS NOT NULL",
        "_UNRESERVED": "SELECT 1/0 WHERE :since IS NOT NULL AND :end IS NOT NULL",
    }[name]
    broken(name, sql)
    assert_unavailable_and_provider_never_called(since_august, world.engine)


def test_a_continuity_read_past_its_timeout_blocks_quickly(world, broken) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    guard = world.guard(statement_timeout_ms=200)
    broken("_UNRESERVED", "SELECT count(*) FROM (SELECT pg_sleep(1)) s WHERE :since IS NOT NULL AND :end IS NOT NULL")
    started = time.perf_counter()
    assert_unavailable_and_provider_never_called(guard, world.engine)
    assert time.perf_counter() - started < 1.0


def test_an_observation_row_that_cannot_be_read_blocks_rather_than_being_skipped(world, since_august, broken) -> None:
    broken(
        "_OBSERVATIONS",
        "SELECT 'x' AS observation_id, 'not-a-month' AS month, now() AS cutoff_at, 1 AS external_spend_usd,"
        " now() AS observed_at, TRUE AS key_scope_attested WHERE :month IS NOT NULL",
    )
    assert_unavailable_and_provider_never_called(since_august, world.engine)


def test_an_epoch_row_that_cannot_be_read_blocks(world, since_august, broken) -> None:
    broken("_EPOCHS", "SELECT now() AS started_at, 'SOMETHING_ELSE' AS guard_mode, TRUE AS ledger_enabled, 'x' AS config_fingerprint")
    assert_unavailable_and_provider_never_called(since_august, world.engine)


def test_a_failure_in_the_continuity_reads_does_not_hold_the_lock_for_the_next_request(world, since_august, broken, monkeypatch) -> None:
    guard = world.guard(lock_timeout_ms=500)
    broken("_UNRESERVED", "SELECT 1/0 WHERE :since IS NOT NULL AND :end IS NOT NULL")
    assert outcome(guard) == ("blocked", (BlockReason.GUARD_UNAVAILABLE,))
    monkeypatch.undo()
    monkeypatch.setattr(guard_module, "_FACTS", text(SIM_FACTS))
    assert outcome(guard)[0] == "admitted"
    with world.engine.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'")).scalar_one() == 0


# ======================================================================= scale and the chain


def test_a_month_of_five_thousand_calls_with_a_checkpoint_is_read_inside_the_statement_timeout(world) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC))
    guard = world.guard()
    world.observe(cutoff=datetime(2026, 10, 2, tzinfo=UTC), external="0.10")
    with world.engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_budget_reservations (call_id, occurred_at, purpose, model, price_id, reserved_usd,"
                " input_bound_tokens, output_bound_tokens, epoch_id, limit_usd, spent_before_usd)"
                " SELECT md5(g::text), :t0 + (g || ' seconds')::interval, 'GENERATION', :m,"
                " (SELECT price_id FROM llm_price_versions LIMIT 1), 0.000001, 1256, 8192, :e, 3, 0"
                " FROM generate_series(1, 5000) g"
            ),
            {"t0": datetime(2026, 10, 3, tzinfo=UTC), "m": MODEL, "e": world.last_epoch},
        )
        connection.execute(
            text(
                "INSERT INTO llm_usage_ledger (call_id, occurred_at, recorded_at, purpose, model, outcome, usage_status,"
                " input_tokens, cached_tokens, output_tokens, service_tier, response_model, response_check,"
                " unverified_reasons)"
                " SELECT md5(g::text), :t0 + (g || ' seconds')::interval, now(), 'GENERATION', :m, 'SUCCEEDED',"
                " 'REPORTED', 100, 0, 10, 'default', :m || '-2026-03-17', 'VERIFIED', ARRAY[]::text[]"
                " FROM generate_series(1, 2500) g"
            ),
            {"t0": datetime(2026, 10, 3, tzinfo=UTC), "m": MODEL},
        )

    started = time.perf_counter()
    kind, _ = outcome(guard, at=datetime(2026, 10, 9, tzinfo=UTC))
    elapsed = time.perf_counter() - started

    assert kind == "admitted"
    assert elapsed < guard_module.BUDGET_STATEMENT_TIMEOUT_MS / 1000 / 2


def test_the_whole_chain_runs_under_a_checkpoint_and_settles_into_it(world, db) -> None:
    world.epoch(ACTIVATED)
    guard = world.guard(service_tier_policy="PINNED_DEFAULT")
    world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="0.50")
    adapter, client = build(max_output_tokens=CFG.max_output_tokens)
    llm = BudgetGuardedLLM(
        UsageRecordingLLM(adapter, UsagePurpose.GENERATION, PostgresUsageLedgerSink(db)),
        UsagePurpose.GENERATION, guard, config=CFG, clock=lambda: datetime(2026, 10, 9, tzinfo=UTC),
    )

    assert llm.generate("질문") == "완성"

    (reservation,) = reservation_rows(db)
    spend = guard.spend(OCT)
    assert spend.prefix_usd == Decimal("0.5") and spend.by_basis == ((SpendBasis.ACTUAL, 1),)
    assert guard.continuity(OCT).unreserved_rows == 0 and len(client.responses.calls) == 1


def test_a_blocked_call_through_the_chain_reaches_neither_the_provider_nor_the_ledger(world, db) -> None:
    world.epoch(ACTIVATED)
    guard = world.guard(service_tier_policy="PINNED_DEFAULT")  # no checkpoint: October is not covered
    adapter, client = build(max_output_tokens=CFG.max_output_tokens)
    llm = BudgetGuardedLLM(
        UsageRecordingLLM(adapter, UsagePurpose.GENERATION, PostgresUsageLedgerSink(db)),
        UsagePurpose.GENERATION, guard, config=CFG, clock=lambda: datetime(2026, 10, 9, tzinfo=UTC),
    )
    with pytest.raises(BudgetBlocked) as caught:
        llm.generate("질문")
    assert caught.value.reasons == (BlockReason.COVERAGE_GAP,)
    assert client.responses.calls == []
    with db.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM llm_usage_ledger")).scalar_one() == 0
