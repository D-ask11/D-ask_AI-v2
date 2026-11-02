"""`dask.budget` — guard states: SHADOW, SHADOW_EXPIRED, ENFORCE and what they are called (ADR-023 §3.6).

The rules these tests pin: the SHADOW window is seven days from the **first** SHADOW epoch of the
current run and is never reopened; its end is a state of its own, `SHADOW_EXPIRED`, which applies
the ENFORCE checks and is not `ENFORCE`; and nothing that is not ready is ever described as ready.
"""

from __future__ import annotations

import dataclasses
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

import dask.budget as budget
from dask.budget import BlockReason, BudgetBlocked, BudgetConfig, EpochFact, GuardMode, GuardState
from dask.usage import UsagePurpose
from dask.usage_ledger import CalendarMonth, PriceVersion

UTC = timezone.utc
D0 = datetime(2026, 10, 12, 1, 0, tzinfo=UTC)
DAY = timedelta(days=1)
CFG = BudgetConfig(
    krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192, unknown_call_penalty_usd=Decimal("0.05")
)
MODEL = "gpt-5.4-mini"
PRICE = PriceVersion("a" * 32, MODEL, D0 - 100 * DAY, Decimal("0.75"), Decimal("4.50"))


def epoch(days: float, mode: GuardMode, ledger: bool = True) -> EpochFact:
    return EpochFact(D0 + timedelta(days=days), mode, ledger)


S, E, O = GuardMode.SHADOW, GuardMode.ENFORCE, GuardMode.OFF


# ------------------------------------------------------------------------------- epochs


def test_collection_continuity_starts_with_the_current_unbroken_run():
    assert budget.continuity_start([]) is None
    assert budget.continuity_start([epoch(0, S), epoch(3, E), epoch(5, S)]) == D0
    broken = [epoch(0, S), epoch(2, O), epoch(3, S)]
    assert budget.continuity_start(broken) == D0 + 3 * DAY  # the OFF epoch ended the earlier run
    no_ledger = [epoch(0, E), epoch(1, E, ledger=False), epoch(2, E)]
    assert budget.continuity_start(no_ledger) == D0 + 2 * DAY
    assert budget.continuity_start([epoch(0, S), epoch(1, O)]) is None  # the latest epoch is unguarded


def test_epochs_may_arrive_in_any_order():
    shuffled = [epoch(5, S), epoch(0, S), epoch(3, E)]
    assert budget.continuity_start(shuffled) == D0 and budget.shadow_window_start(shuffled) == D0


def test_the_shadow_window_opens_at_the_first_epoch_of_a_run_that_began_in_shadow():
    assert budget.shadow_window_start([epoch(0, S)]) == D0
    assert budget.shadow_window_start([epoch(0, S), epoch(1, S), epoch(2, S)]) == D0  # restarts do not reopen it


def test_going_to_enforce_and_back_to_shadow_does_not_reset_the_window():
    epochs = [epoch(0, S), epoch(3, E), epoch(5, S)]
    assert budget.shadow_window_start(epochs) == D0
    state = lambda days: budget.resolve_state(  # noqa: E731
        GuardMode.SHADOW, window_start=budget.shadow_window_start(epochs), now=D0 + timedelta(days=days), config=CFG
    )
    assert state(6.99) is GuardState.SHADOW  # counted from day 0, not from the epoch at day 5
    assert state(7) is GuardState.SHADOW_EXPIRED


def test_a_run_that_began_in_enforce_never_had_a_window_so_shadow_after_it_is_already_expired():
    epochs = [epoch(0, E), epoch(2, S)]
    assert budget.shadow_window_start(epochs) is None
    assert budget.resolve_state(S, window_start=None, now=D0 + 2 * DAY, config=CFG) is GuardState.SHADOW_EXPIRED


def test_an_unguarded_epoch_ends_the_run_and_with_it_the_window():
    epochs = [epoch(0, S), epoch(6, O), epoch(7, S)]
    assert budget.shadow_window_start(epochs) == D0 + 7 * DAY  # a new run, a new window (OFF is not allowed in production)


def test_an_epoch_must_be_well_formed():
    with pytest.raises(ValueError):
        EpochFact(datetime(2026, 10, 12), S, True)
    with pytest.raises(TypeError):
        EpochFact(D0, "SHADOW", True)
    with pytest.raises(TypeError):
        EpochFact(D0, S, 1)


# ---------------------------------------------------------------------------- the state


@pytest.mark.parametrize(
    ("age", "state"),
    [
        (timedelta(0), GuardState.SHADOW),
        (timedelta(days=7) - timedelta(microseconds=1), GuardState.SHADOW),
        (timedelta(days=7), GuardState.SHADOW_EXPIRED),  # exactly seven days is already over
        (timedelta(days=30), GuardState.SHADOW_EXPIRED),
        (timedelta(days=-1), GuardState.SHADOW),  # a clock a little behind the epoch is still inside it
    ],
)
def test_the_seven_day_window_counts_from_the_first_shadow_epoch(age, state):
    assert budget.resolve_state(S, window_start=D0, now=D0 + age, config=CFG) is state


def test_the_window_length_is_configurable_but_the_rule_is_the_same():
    short = BudgetConfig(
        krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192,
        unknown_call_penalty_usd=Decimal("0.05"), shadow_max_days=2,
    )
    assert budget.resolve_state(S, window_start=D0, now=D0 + timedelta(days=2, microseconds=-1), config=short) is GuardState.SHADOW
    assert budget.resolve_state(S, window_start=D0, now=D0 + timedelta(days=2), config=short) is GuardState.SHADOW_EXPIRED
    assert budget.shadow_window_end(D0, CFG) == D0 + 7 * DAY


def test_the_state_of_an_explicit_mode_ignores_the_window():
    far = D0 + 400 * DAY
    assert budget.resolve_state(E, window_start=D0, now=far, config=CFG) is GuardState.ENFORCE
    assert budget.resolve_state(E, window_start=None, now=far, config=CFG) is GuardState.ENFORCE
    assert budget.resolve_state(O, window_start=D0, now=far, config=CFG) is GuardState.OFF


def test_a_shadow_guard_that_cannot_show_when_its_window_opened_has_no_window():
    assert budget.resolve_state(S, window_start=None, now=D0, config=CFG) is GuardState.SHADOW_EXPIRED


def test_the_state_inputs_are_checked():
    with pytest.raises(TypeError):
        budget.resolve_state("SHADOW", window_start=D0, now=D0, config=CFG)
    with pytest.raises(ValueError):
        budget.resolve_state(S, window_start=D0, now=datetime(2026, 10, 12), config=CFG)


# -------------------------------------------------- the decision in each state


def facts(*, now=D0, price_checked=None, attest=True, spend=None, prompt_bytes=1000, continuity=None, unreserved=0):
    month = budget.month_of(now)
    checked = now - DAY if price_checked is None else price_checked
    evidence = budget.AssumptionEvidence(
        budget.BUDGET_ASSUMPTION_SET, "PINNED_DEFAULT", True, "NONE", checked
    ) if attest else None
    return budget.GuardFacts(
        now=now, occurred_at=now, purpose=UsagePurpose.GENERATION, model=MODEL, prompt_bytes=prompt_bytes,
        spend=budget.month_spend(month, []) if spend is None else spend,
        price=budget.PriceFacts(PRICE, checked, evidence),
        continuity_start=month.start - DAY if continuity is None else continuity,
        unreserved_rows_since_checkpoint=unreserved,
    )


def test_a_shadow_guard_admits_everything_and_reports_what_would_have_been_blocked():
    d = budget.decide(facts(attest=False), CFG, state=GuardState.SHADOW)
    assert d.admit and d.would_block and d.reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)
    assert d.quote is not None and not d.unreserved  # the price is known, so it can be reserved
    assert d.require_admitted() is d.quote
    ok = budget.decide(facts(), CFG, state=GuardState.SHADOW)
    assert ok.admit and not ok.would_block and ok.ready


def test_a_shadow_guard_that_cannot_reserve_says_so():
    d = budget.decide(
        budget.GuardFacts(
            now=D0, occurred_at=D0, purpose=UsagePurpose.GENERATION, model=MODEL, prompt_bytes=10,
            spend=budget.month_spend(CalendarMonth(2026, 10), []), price=None,
            continuity_start=D0 - 30 * DAY,
        ),
        CFG, state=GuardState.SHADOW,
    )
    assert d.admit and d.unreserved and d.would_block and d.reasons == (BlockReason.PRICE_MISSING,)


def test_an_expired_guard_that_is_not_ready_blocks_a_paid_call_and_names_the_expiry_first():
    d = budget.decide(facts(attest=False), CFG, state=GuardState.SHADOW_EXPIRED)
    assert not d.admit and not d.ready and d.state is GuardState.SHADOW_EXPIRED
    assert d.reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)
    assert d.log_reasons == (BlockReason.SHADOW_EXPIRED_NOT_READY, BlockReason.ASSUMPTION_UNVERIFIED)
    with pytest.raises(BudgetBlocked) as caught:
        d.require_admitted()
    assert caught.value.state is GuardState.SHADOW_EXPIRED
    assert caught.value.reasons[0] is BlockReason.SHADOW_EXPIRED_NOT_READY
    assert BlockReason.SHADOW_EXPIRED_NOT_READY not in d.reasons  # a headline for the log, not a check


def test_an_expired_guard_that_is_ready_applies_the_budget_but_is_still_called_expired():
    d = budget.decide(facts(), CFG, state=GuardState.SHADOW_EXPIRED)
    assert d.admit and d.ready and d.state is GuardState.SHADOW_EXPIRED
    assert budget.GuardWarning.SHADOW_EXPIRED_UNCONFIRMED in d.warnings
    full = budget.decide(
        facts(spend=budget.month_spend(CalendarMonth(2026, 10), [
            budget.SpendRecord(D0, budget.CallSpend(Decimal(3), budget.SpendBasis.ACTUAL))])),
        CFG, state=GuardState.SHADOW_EXPIRED,
    )
    assert not full.admit and BlockReason.BUDGET_EXHAUSTED in full.reasons


def near_the_end() -> budget.MonthSpend:
    """$2.95 spent: a 1,000-byte call (~$0.038) still fits the $3.00 limit, the largest one ($0.086) does not."""
    return budget.month_spend(
        CalendarMonth(2026, 10),
        [budget.SpendRecord(D0, budget.CallSpend(Decimal("2.95"), budget.SpendBasis.ACTUAL))],
    )


def test_a_nearly_spent_month_is_not_an_unready_guard_an_expired_one_still_serves_the_calls_that_fit():
    d = budget.decide(facts(spend=near_the_end()), CFG, state=GuardState.SHADOW_EXPIRED)
    assert d.ready and d.readiness_reasons == () and d.state is GuardState.SHADOW_EXPIRED
    assert d.admit and d.reasons == () and d.verdict.fits
    assert {budget.GuardWarning.LOW_HEADROOM, budget.GuardWarning.SHADOW_EXPIRED_UNCONFIRMED} <= set(d.warnings)
    big = budget.decide(facts(spend=near_the_end(), prompt_bytes=64 * 1024), CFG, state=GuardState.SHADOW_EXPIRED)
    assert not big.admit and big.reasons == (BlockReason.BUDGET_EXHAUSTED,) and big.ready
    assert big.log_reasons == big.reasons  # the expiry headline is for a guard that is not ready

def test_an_enforce_guard_with_a_nearly_spent_month_serves_the_calls_that_fit_and_stays_ready():
    d = budget.decide(facts(spend=near_the_end()), CFG, state=GuardState.ENFORCE)
    assert d.ready and d.admit and d.reasons == () and BlockReason.BUDGET_EXHAUSTED not in d.readiness_reasons
    assert budget.GuardWarning.LOW_HEADROOM in d.warnings
    assert budget.status_line(d.state, d.ready, d.readiness_reasons) == "ENFORCE ready=true"
    big = budget.decide(facts(spend=near_the_end(), prompt_bytes=64 * 1024), CFG, state=GuardState.ENFORCE)
    assert not big.admit and big.reasons == (BlockReason.BUDGET_EXHAUSTED,) and big.ready
    full = budget.decide(facts(spend=budget.month_spend(CalendarMonth(2026, 10), [
        budget.SpendRecord(D0, budget.CallSpend(Decimal(3), budget.SpendBasis.ACTUAL))])), CFG, state=GuardState.ENFORCE)
    assert not full.admit and full.ready  # a spent month blocks the call; the guard itself is fine


def _unready_facts():
    month_start = CalendarMonth(2026, 10).start
    return {
        "unverified": facts(attest=False),
        "coverage gap": facts(continuity=D0 + DAY),
        "stale price": facts(price_checked=D0 - 40 * DAY),
        "reconciliation overdue": facts(now=month_start + 20 * DAY),
        "bypass": facts(unreserved=2),
    }


@pytest.mark.parametrize("scenario", ["unverified", "coverage gap", "stale price", "reconciliation overdue", "bypass"])
@pytest.mark.parametrize("state", [GuardState.ENFORCE, GuardState.SHADOW_EXPIRED])
def test_a_guard_that_is_not_ready_blocks_every_call_whatever_its_size(scenario, state):
    for size in (0, 10, 1000, 64 * 1024):
        base = _unready_facts()[scenario]
        d = budget.decide(dataclasses.replace(base, prompt_bytes=size), CFG, state=state)
        assert not d.ready and d.readiness_reasons, scenario
        assert not d.admit, (scenario, size)  # an unready guard lets nothing out
        assert set(d.readiness_reasons) <= set(d.reasons)  # the readiness reasons are call reasons too


@pytest.mark.parametrize("state", list(GuardState))
def test_ready_is_independent_of_the_size_of_the_call_and_of_what_is_left_of_the_month(state):
    seen = set()
    for spent in (None, near_the_end()):
        for size in (0, 1000, 64 * 1024, 64 * 1024 + 1):
            d = budget.decide(facts(spend=spent, prompt_bytes=size), CFG, state=state)
            seen.add((d.ready, d.readiness_reasons))
    assert len(seen) == 1  # one answer for every call and every state of the month

def test_shadow_with_a_nearly_spent_month_admits_and_does_not_even_report_a_would_block_for_a_call_that_fits():
    d = budget.decide(facts(spend=near_the_end()), CFG, state=GuardState.SHADOW)
    assert d.admit and d.ready and not d.would_block and d.reasons == ()
    big = budget.decide(facts(spend=near_the_end(), prompt_bytes=64 * 1024), CFG, state=GuardState.SHADOW)
    assert big.admit and big.would_block and big.reasons == (BlockReason.BUDGET_EXHAUSTED,)

def test_readiness_is_judged_for_the_largest_prompt_not_the_one_in_hand():
    small = budget.decide(facts(prompt_bytes=10), CFG, state=GuardState.ENFORCE)
    big = budget.decide(facts(prompt_bytes=64 * 1024), CFG, state=GuardState.ENFORCE)
    assert small.ready == big.ready and small.readiness_reasons == big.readiness_reasons


def test_the_state_given_is_the_state_reported():
    for state in GuardState:
        assert budget.decide(facts(), CFG, state=state).state is state
    with pytest.raises(TypeError):
        budget.decide(facts(), CFG, state="ENFORCE")


# --------------------------------------------------------------------------- display

REASONS = (BlockReason.COVERAGE_GAP, BlockReason.BUDGET_EXHAUSTED)
COMBINATIONS = [
    (state, ready, reasons)
    for state in GuardState
    for ready in (True, False)
    for reasons in ((), REASONS)
]


@pytest.mark.parametrize(("state", "ready", "reasons"), COMBINATIONS)
def test_nothing_that_is_not_ready_is_ever_described_as_ready(state, ready, reasons):
    line = budget.status_line(state, ready, reasons)
    message = budget.startup_message(state, ready, reasons)
    if state is GuardState.OFF:
        assert line == "OFF" and message.text == "budget guard off"
        return
    if not ready:
        assert "ready=true" not in line and "ready=true" not in message.text
        assert "budget guard ready" not in message.text
        assert message.level == "WARNING" or state is GuardState.SHADOW
        for reason in reasons:  # what blocks is named wherever the state is shown
            assert reason.value in line and reason.value in message.text
    else:
        assert "ready=true" in line or state is GuardState.SHADOW


@pytest.mark.parametrize(("state", "ready", "reasons"), COMBINATIONS)
def test_an_expired_shadow_is_never_shown_as_enforce_and_the_ready_banner_is_for_a_ready_enforce_only(
    state, ready, reasons
):
    line = budget.status_line(state, ready, reasons)
    message = budget.startup_message(state, ready, reasons)
    if state is GuardState.SHADOW_EXPIRED:
        assert "ENFORCE" not in line and "ENFORCE" not in message.text
        assert line.startswith("SHADOW_EXPIRED") and "state=SHADOW_EXPIRED" in message.text
    banner = message.text.startswith("budget guard ready")
    assert banner == (state is GuardState.ENFORCE and ready)


def test_a_not_ready_enforce_says_so_plainly():
    line = budget.status_line(GuardState.ENFORCE, False, REASONS)
    assert line == "ENFORCE ready=false NOT READY blocking=COVERAGE_GAP,BUDGET_EXHAUSTED"
    text = budget.startup_message(GuardState.ENFORCE, False, REASONS)
    assert text.level == "WARNING" and text.text.startswith("budget guard NOT READY: state=ENFORCE ready=false")
    assert "paid LLM calls are blocked" in text.text
    assert budget.startup_message(GuardState.ENFORCE, True).text == "budget guard ready: state=ENFORCE ready=true"


def test_a_shadow_guard_says_the_limit_is_not_enforced():
    assert "NOT enforced" in budget.startup_message(GuardState.SHADOW, True).text
    assert "limit not enforced" in budget.status_line(GuardState.SHADOW, True)
    assert budget.startup_message(GuardState.SHADOW, True).level == "WARNING"
