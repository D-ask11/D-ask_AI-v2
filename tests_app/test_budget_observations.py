"""`dask.budget` — external observations and the checkpoint arithmetic (ADR-023 §3.4, V-1..V-5).

The figures are the ADR's worked example: an observation of $1.20 taken at 2026-10-15 00:00 KST,
against an internal prefix of $1.05 (or $1.50), and $0.40 spent after it.
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

import dask.budget as budget
from dask.budget import (
    BudgetConfig,
    CallSpend,
    Checkpoint,
    Observation,
    ObservationIssue,
    SpendBasis,
    SpendRecord,
)
from dask.usage_ledger import CalendarMonth

UTC = timezone.utc
MONTH = CalendarMonth(2026, 10)
CFG = BudgetConfig(
    krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192, unknown_call_penalty_usd=Decimal("0.05")
)
CUTOFF = datetime(2026, 10, 14, 15, 0, tzinfo=UTC)  # 2026-10-15 00:00 KST
CONTINUITY = MONTH.start - timedelta(days=1)
SETTLE = timedelta(hours=24)


def obs(observation_id="o1", **over) -> Observation:
    fields = dict(
        observation_id=observation_id, month=MONTH, cutoff_at=CUTOFF, external_spend_usd=Decimal("1.20"),
        observed_at=CUTOFF + SETTLE, key_scope_attested=True,
    )
    fields.update(over)
    # An honest row was written down when the figure was read, unless a test says otherwise.
    fields.setdefault("entered_at", fields["observed_at"])
    return Observation(**fields)


# The database's present for the rules that need one (V-6): long after every observation these tests make, unless a
# test passes its own.
NOW = datetime(2026, 12, 1, tzinfo=UTC)


def issues(o: Observation, continuity=CONTINUITY, now=NOW):
    return budget.validate_observation(o, month=MONTH, continuity_start=continuity, config=CFG, now=now)


def record(amount: str, when: datetime) -> SpendRecord:
    return SpendRecord(when, CallSpend(Decimal(amount), SpendBasis.ACTUAL))


# ---------------------------------------------------------------------------- V-1..V-4


def test_a_settled_attested_observation_inside_the_month_is_valid():
    assert issues(obs()) == ()


@pytest.mark.parametrize(
    ("cutoff", "valid"),
    [
        (MONTH.start, False),  # the month's first instant is not "after" it
        (MONTH.start + timedelta(seconds=1), True),
        (MONTH.end - timedelta(seconds=1), True),
        (MONTH.end, False),
    ],
)
def test_v1_the_cutoff_lies_strictly_inside_the_month(cutoff, valid):
    result = issues(obs(cutoff_at=cutoff, observed_at=cutoff + SETTLE))
    assert (ObservationIssue.V1_CUTOFF_OUTSIDE_MONTH not in result) is valid


def test_v1_an_observation_of_another_month_is_not_valid_for_this_one():
    other = obs(month=CalendarMonth(2026, 9))
    assert ObservationIssue.V1_CUTOFF_OUTSIDE_MONTH in issues(other)


@pytest.mark.parametrize(
    ("gap", "valid"),
    [(SETTLE - timedelta(seconds=1), False), (SETTLE, True), (SETTLE + timedelta(hours=1), True)],
)
def test_v2_the_observation_is_read_at_least_a_settle_period_after_the_cutoff(gap, valid):
    result = issues(obs(observed_at=CUTOFF + gap))
    assert (ObservationIssue.V2_NOT_SETTLED not in result) is valid


def test_v3_the_figure_must_be_attested_to_a_dedicated_key():
    assert issues(obs(key_scope_attested=False)) == (ObservationIssue.V3_KEY_NOT_ATTESTED,)


@pytest.mark.parametrize(
    ("offset", "valid"),
    [(timedelta(seconds=-1), False), (timedelta(0), True), (timedelta(seconds=1), True)],
)
def test_v4_the_cutoff_is_after_collection_began_plus_the_longest_a_call_can_run(offset, valid):
    continuity = CUTOFF - CFG.provider_wait - offset  # cutoff = continuity + wait + offset
    result = issues(obs(), continuity=continuity)
    assert (ObservationIssue.V4_BEFORE_CONTINUITY not in result) is valid


def test_v4_without_any_collection_there_is_nothing_for_an_observation_to_continue():
    assert issues(obs(), continuity=None) == (ObservationIssue.V4_NO_CONTINUITY,)


def test_several_failures_are_all_reported():
    bad = obs(cutoff_at=MONTH.end, observed_at=MONTH.end, key_scope_attested=False)
    assert issues(bad) == (
        ObservationIssue.V1_CUTOFF_OUTSIDE_MONTH,
        ObservationIssue.V2_NOT_SETTLED,
        ObservationIssue.V3_KEY_NOT_ATTESTED,
    )


# ---------------------------------------------------------------------------- V-6, V-7 (M11-4 R2, review F-C)
#
# `observed_at` is the operator's claim of when the figure was read. The database's clock decides whether the claim can be
# true: not later than the database's now (V-6), not later than the instant the row was written down (V-7).

TICK = timedelta(microseconds=1)
OBSERVED = CUTOFF + SETTLE  # a settled observation


def test_v6_an_observation_read_in_the_future_of_the_database_is_ignored():
    assert issues(obs(), now=OBSERVED - TICK) == (ObservationIssue.V6_OBSERVED_IN_FUTURE,)
    assert issues(obs(), now=OBSERVED - timedelta(days=1)) == (ObservationIssue.V6_OBSERVED_IN_FUTURE,)


def test_v6_an_observation_read_exactly_now_is_valid_and_one_tick_later_is_not():
    assert issues(obs(), now=OBSERVED) == ()  # inclusive on the valid side
    assert issues(obs(observed_at=OBSERVED + TICK, entered_at=OBSERVED + TICK), now=OBSERVED) == (
        ObservationIssue.V6_OBSERVED_IN_FUTURE,
    )


def test_v6_a_past_observation_stays_valid_however_long_ago():
    assert issues(obs(), now=OBSERVED + timedelta(days=400)) == ()


def test_v7_an_observation_read_after_it_was_written_down_is_ignored():
    # observed_at is a day ahead of the row's own entry time: when it was entered, the reading had not happened
    result = issues(obs(entered_at=OBSERVED - timedelta(days=1)))
    assert result == (ObservationIssue.V7_OBSERVED_AFTER_ENTRY,)


def test_v7_is_not_undone_by_the_time_passing():
    """The case V-6 alone misses: entered unsettled, claiming a later reading. Once the claimed instant has passed, V-6
    no longer objects; V-7 still does, because the row's own entry time never moves."""
    entered = CUTOFF + timedelta(hours=1)  # one hour after the cutoff: the provider's page had not caught up
    claimed = CUTOFF + SETTLE  # "read a day later"
    row = obs(observed_at=claimed, entered_at=entered)
    assert issues(row, now=entered) == (ObservationIssue.V6_OBSERVED_IN_FUTURE, ObservationIssue.V7_OBSERVED_AFTER_ENTRY)
    assert issues(row, now=claimed + timedelta(days=30)) == (ObservationIssue.V7_OBSERVED_AFTER_ENTRY,)


def test_v7_read_exactly_when_it_was_written_down_is_valid_and_one_tick_after_is_not():
    assert issues(obs(entered_at=OBSERVED)) == ()
    assert issues(obs(entered_at=OBSERVED - TICK)) == (ObservationIssue.V7_OBSERVED_AFTER_ENTRY,)


def test_a_row_written_down_after_it_was_read_is_valid_as_before():
    """An operator reads the figure, then enters it later: the usual case."""
    assert issues(obs(entered_at=OBSERVED + timedelta(hours=5)), now=OBSERVED + timedelta(hours=5)) == ()


@pytest.mark.parametrize(
    ("gap", "settled"),
    [(SETTLE - TICK, False), (SETTLE, True), (SETTLE + TICK, True)],
    ids=["a tick short", "exactly 24 h", "a tick over"],
)
def test_the_24_hour_settle_boundary_is_unchanged_by_the_new_rules(gap, settled):
    """V-2 is as it was: observed_at - cutoff_at >= 24 h. The new rules neither loosen nor replace it."""
    row = obs(observed_at=CUTOFF + gap, entered_at=CUTOFF + gap)
    result = issues(row, now=CUTOFF + gap)
    assert (ObservationIssue.V2_NOT_SETTLED not in result) is settled
    assert not {ObservationIssue.V6_OBSERVED_IN_FUTURE, ObservationIssue.V7_OBSERVED_AFTER_ENTRY} & set(result)


def test_the_new_rules_are_reported_with_the_old_ones_in_rule_order():
    bad = obs(cutoff_at=MONTH.end, observed_at=MONTH.end + timedelta(days=2), entered_at=MONTH.end, key_scope_attested=False)
    assert issues(bad, now=MONTH.end + timedelta(days=1)) == (
        ObservationIssue.V1_CUTOFF_OUTSIDE_MONTH,
        ObservationIssue.V3_KEY_NOT_ATTESTED,
        ObservationIssue.V6_OBSERVED_IN_FUTURE,
        ObservationIssue.V7_OBSERVED_AFTER_ENTRY,
    )


def test_a_future_observation_is_not_a_checkpoint_and_a_valid_older_one_still_is():
    older = obs("older", cutoff_at=CUTOFF - timedelta(days=3), observed_at=CUTOFF - timedelta(days=2),
                external_spend_usd=Decimal("0.50"))
    future = obs("future", cutoff_at=CUTOFF, observed_at=NOW + timedelta(days=1), entered_at=NOW + timedelta(days=1),
                 external_spend_usd=Decimal("9.99"))
    selection = select([older, future])
    assert selection.checkpoint is not None and selection.checkpoint.observation_id == "older"
    assert [(i.observation_id, i.issues) for i in selection.ignored] == [
        ("future", (ObservationIssue.V6_OBSERVED_IN_FUTURE,))
    ]


def test_the_database_clock_the_selection_is_given_decides_not_the_process_clock():
    row = obs("o", observed_at=OBSERVED, entered_at=OBSERVED)
    assert select([row]).checkpoint is not None  # NOW is far after
    early = budget.select_checkpoint([row], month=MONTH, continuity_start=CONTINUITY, config=CFG, now=OBSERVED - TICK)
    assert early.checkpoint is None and early.ignored[0].issues == (ObservationIssue.V6_OBSERVED_IN_FUTURE,)


def test_an_observation_needs_a_recorded_entry_time():
    with pytest.raises(TypeError):
        Observation(observation_id="o", month=MONTH, cutoff_at=CUTOFF, external_spend_usd=Decimal(1),
                    observed_at=OBSERVED, key_scope_attested=True)  # (no entered_at: nothing to judge the claim by)
    with pytest.raises(ValueError):
        obs(entered_at=datetime(2026, 10, 15))  # naive


@pytest.mark.parametrize(
    ("field", "value", "error"),
    [
        ("external_spend_usd", 1.2, TypeError),
        ("external_spend_usd", Decimal(-1), ValueError),
        ("external_spend_usd", Decimal("NaN"), ValueError),
        ("cutoff_at", datetime(2026, 10, 14, 15, 0), ValueError),
        ("observed_at", "2026-10-15", TypeError),
        ("key_scope_attested", 1, TypeError),
        ("observation_id", "", ValueError),
        ("month", (2026, 10), TypeError),
    ],
)
def test_an_observation_built_from_bad_values_is_refused(field, value, error):
    with pytest.raises(error):
        obs(**{field: value})


# ---------------------------------------------------------------------------- selection


def select(observations):
    return budget.select_checkpoint(observations, month=MONTH, continuity_start=CONTINUITY, config=CFG, now=NOW)


def test_the_valid_observation_with_the_latest_cutoff_is_the_checkpoint():
    later = CUTOFF + timedelta(days=3)
    chosen = select([obs("early"), obs("late", cutoff_at=later, observed_at=later + SETTLE,
                                       external_spend_usd=Decimal("2.5"))])
    assert chosen.checkpoint == Checkpoint(MONTH, later, Decimal("2.5"), "late") and chosen.ignored == ()


def test_an_invalid_later_observation_does_not_displace_a_valid_earlier_one():
    later = CUTOFF + timedelta(days=3)
    chosen = select([obs("ok"), obs("bad", cutoff_at=later, observed_at=later, key_scope_attested=False)])
    assert chosen.checkpoint.observation_id == "ok"
    assert [(i.observation_id, i.issues) for i in chosen.ignored] == [
        ("bad", (ObservationIssue.V2_NOT_SETTLED, ObservationIssue.V3_KEY_NOT_ATTESTED))
    ]


def test_with_nothing_valid_there_is_no_checkpoint_and_the_reasons_are_kept():
    chosen = select([obs("a", key_scope_attested=False), obs("b", cutoff_at=MONTH.end, observed_at=MONTH.end + SETTLE)])
    assert chosen.checkpoint is None and {i.observation_id for i in chosen.ignored} == {"a", "b"}
    assert select([]).checkpoint is None


def test_v5_two_observations_of_one_cutoff_count_once():
    chosen = select([obs("first"), obs("second")])
    assert chosen.checkpoint.observation_id == "first"
    assert [(i.observation_id, i.issues) for i in chosen.ignored] == [
        ("second", (ObservationIssue.V5_DUPLICATE_CUTOFF,))
    ]


def test_observations_of_other_months_are_not_this_months_business():
    chosen = select([obs("sept", month=CalendarMonth(2026, 9))])
    assert chosen.checkpoint is None and chosen.ignored == ()


# ---------------------------------------------------------------------- the checkpoint sum


def worked(external: str, internal_before: str) -> budget.MonthSpend:
    before = CUTOFF - timedelta(days=2)
    after = CUTOFF + timedelta(days=1)
    return budget.month_spend(
        MONTH,
        [record(internal_before, before), record("0.40", after)],
        checkpoint=Checkpoint(MONTH, CUTOFF, Decimal(external), "o1"),
    )


def test_the_adr_example_the_external_figure_is_larger():
    m = worked("1.20", "1.05")
    assert (m.prefix_usd, m.after_usd, m.total_usd) == (Decimal("1.20"), Decimal("0.40"), Decimal("1.60"))
    assert m.external_exceeds_internal and m.internal_prefix_usd == Decimal("1.05")


def test_the_adr_example_the_internal_figure_is_larger_and_nothing_is_added_twice():
    m = worked("1.20", "1.50")
    assert (m.prefix_usd, m.total_usd) == (Decimal("1.50"), Decimal("1.90"))  # not 1.20 + 1.50 + 0.40
    assert not m.external_exceeds_internal


def test_an_observation_can_raise_the_figure_but_never_lower_it():
    rng = random.Random(1027)
    for _ in range(200):
        amounts_before = [Decimal(rng.randrange(0, 5000)).scaleb(-3) for _ in range(rng.randrange(0, 5))]
        amounts_after = [Decimal(rng.randrange(0, 5000)).scaleb(-3) for _ in range(rng.randrange(0, 5))]
        external = Decimal(rng.randrange(0, 12000)).scaleb(-3)
        before = [SpendRecord(CUTOFF - timedelta(minutes=rng.randrange(1, 9999)),
                              CallSpend(a, SpendBasis.ACTUAL)) for a in amounts_before]
        after = [SpendRecord(CUTOFF + timedelta(minutes=rng.randrange(0, 9999)),
                             CallSpend(a, SpendBasis.ACTUAL)) for a in amounts_after]
        with_checkpoint = budget.month_spend(
            MONTH, before + after, checkpoint=Checkpoint(MONTH, CUTOFF, external, "o")
        )
        without = budget.month_spend(MONTH, before + after)
        assert with_checkpoint.total_usd >= without.total_usd  # never lower
        assert with_checkpoint.total_usd == max(external, sum(amounts_before, Decimal(0))) + sum(
            amounts_after, Decimal(0)
        )  # and never both sources


def test_an_observation_of_zero_changes_nothing():
    plain = budget.month_spend(MONTH, [record("0.7", CUTOFF - timedelta(hours=1)), record("0.1", CUTOFF)])
    zero = budget.month_spend(
        MONTH, [record("0.7", CUTOFF - timedelta(hours=1)), record("0.1", CUTOFF)],
        checkpoint=Checkpoint(MONTH, CUTOFF, Decimal(0), "o"),
    )
    assert zero.total_usd == plain.total_usd == Decimal("0.8")


def test_a_call_that_starts_at_the_cutoff_belongs_to_the_guard_one_before_it_to_the_provider():
    m = budget.month_spend(
        MONTH,
        [record("0.3", CUTOFF - timedelta(microseconds=1)), record("0.2", CUTOFF)],
        checkpoint=Checkpoint(MONTH, CUTOFF, Decimal(0), "o"),
    )
    assert (m.internal_prefix_usd, m.after_usd) == (Decimal("0.3"), Decimal("0.2"))


def test_a_checkpoint_must_belong_to_the_month_it_is_applied_to():
    with pytest.raises(ValueError):
        budget.month_spend(MONTH, [], checkpoint=Checkpoint(CalendarMonth(2026, 9), CUTOFF, Decimal(0), "o"))
    with pytest.raises(ValueError):  # the first instant of the month is not a cutoff
        budget.month_spend(MONTH, [], checkpoint=Checkpoint(MONTH, MONTH.start, Decimal(0), "o"))
