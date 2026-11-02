"""`dask.budget` — the pure budget policy (M11-4 S2, ADR-023 revision 3).

Money here is chosen so the expected figure is known exactly: a 1,000-byte prompt reserves
$0.037806 at a $0.75 / $4.50 per 1M price (1,256 input tokens + the 8,192 output cap), and a
$3.00 month is exactly the 4,500 KRW usable limit at 1,500 KRW per USD. Nothing below is a
measurement of the service or a real price.
"""

from __future__ import annotations

import ast
import decimal
import random
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import pytest

import dask.budget as budget
from dask.budget import (
    BUDGET_ASSUMPTION_SET,
    AssumptionEvidence,
    BlockReason,
    BudgetBlocked,
    BudgetConfig,
    CallSpend,
    GuardFacts,
    GuardState,
    Invariant,
    LedgerFacts,
    PriceFacts,
    SpendBasis,
    SpendRecord,
)
from dask.errors import FailedComponent, SystemFailure
from dask.usage import UsagePurpose
from dask.usage_ledger import CalendarMonth, PriceVersion

UTC = timezone.utc
DAY = timedelta(days=1)
MODEL = "gpt-5.4-mini"
MONTH = CalendarMonth(2026, 10)
T0 = datetime(2026, 10, 10, 3, 0, tzinfo=UTC)  # 2026-10-10 12:00 KST
PRICE = PriceVersion(
    price_id="a" * 32,
    model=MODEL,
    effective_from=datetime(2026, 1, 1, tzinfo=UTC),
    input_usd_per_mtok=Decimal("0.75"),
    output_usd_per_mtok=Decimal("4.50"),
    cached_input_usd_per_mtok=Decimal("0.075"),
)
CFG = BudgetConfig(
    krw_per_usd_ceiling=Decimal(1500),
    max_output_tokens=8192,
    unknown_call_penalty_usd=Decimal("0.05"),
)
SMALL = Decimal("0.037806")  # reservation of a 1,000-byte prompt under PRICE and CFG
LIMIT_USD = Decimal(3)  # 4,500 KRW at 1,500 KRW per USD


def evidence(checked_at: datetime, **over) -> AssumptionEvidence:
    fields = dict(
        assumption_set=BUDGET_ASSUMPTION_SET,
        service_tier_policy="PINNED_DEFAULT",
        dedicated_key_attested=True,
        regional_processing="NONE",
        checked_at=checked_at,
    )
    fields.update(over)
    return AssumptionEvidence(**fields)


def spend_of(*amounts: str, month: CalendarMonth = MONTH, when: datetime = T0) -> budget.MonthSpend:
    return budget.month_spend(
        month,
        [SpendRecord(when, CallSpend(Decimal(a), SpendBasis.ACTUAL)) for a in amounts],
    )


def make_facts(*, now: datetime = T0, **over) -> GuardFacts:
    """A guard that is ready: price and attestation a day old, collection older than the month."""
    occurred_at = over.pop("occurred_at", now)
    month = budget.month_of(occurred_at)
    base = dict(
        now=now,
        occurred_at=occurred_at,
        purpose=UsagePurpose.GENERATION,
        model=MODEL,
        prompt_bytes=1000,
        spend=budget.month_spend(month, []),
        price=PriceFacts(PRICE, now - DAY, evidence(now - DAY)),
        continuity_start=month.start - DAY,
    )
    base.update(over)
    return GuardFacts(**base)


def decide(facts, state=GuardState.ENFORCE, config=CFG):
    return budget.decide(facts, config, state=state)


# --------------------------------------------------------------------------- configuration


def test_the_defaults_are_the_values_the_adr_states():
    assert CFG.monthly_budget_krw == 5000 and CFG.usable_ratio == Decimal("0.9")
    assert CFG.usable_limit_krw == Decimal(4500)
    assert (CFG.max_prompt_bytes, CFG.input_overhead_tokens) == (64 * 1024, 256)
    assert (CFG.shadow_max_days, CFG.observation_settle_hours) == (7, 24)
    assert (CFG.reconciliation_warn_days, CFG.reconciliation_block_days) == (10, 14)
    assert (CFG.price_max_age_days, CFG.assumption_max_age_days) == (35, 35)
    assert CFG.provider_wait == timedelta(seconds=90)


@pytest.mark.parametrize(
    ("field", "value", "error"),
    [
        ("krw_per_usd_ceiling", 1500.0, TypeError),  # a float hides rounding
        ("krw_per_usd_ceiling", "1500", TypeError),
        ("krw_per_usd_ceiling", True, TypeError),
        ("krw_per_usd_ceiling", Decimal(0), ValueError),
        ("krw_per_usd_ceiling", Decimal("NaN"), ValueError),
        ("krw_per_usd_ceiling", Decimal("Infinity"), ValueError),
        ("monthly_budget_krw", Decimal(-1), ValueError),
        ("monthly_budget_krw", 5000.0, TypeError),
        ("usable_ratio", Decimal(0), ValueError),
        ("usable_ratio", Decimal("1.01"), ValueError),
        ("unknown_call_penalty_usd", Decimal(0), ValueError),  # an unknown cost is not a free one
        ("max_output_tokens", 0, ValueError),
        ("max_output_tokens", True, TypeError),
        ("max_output_tokens", 8192.0, TypeError),
        ("input_overhead_tokens", -1, ValueError),
        ("max_prompt_bytes", 0, ValueError),
        ("shadow_max_days", 0, ValueError),
        ("reconciliation_block_days", 10, ValueError),  # must exceed the warning
        ("provider_timeout_seconds", 0, ValueError),
    ],
)
def test_a_configuration_with_a_bad_value_is_refused(field, value, error):
    fields = dict(krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192, unknown_call_penalty_usd=Decimal("0.05"))
    fields[field] = value
    with pytest.raises(error):
        BudgetConfig(**fields)


def test_a_zero_budget_is_valid_and_has_a_zero_limit():
    zero = BudgetConfig(
        krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192,
        unknown_call_penalty_usd=Decimal("0.05"), monthly_budget_krw=Decimal(0),
    )
    assert zero.usable_limit_krw == 0


def test_the_exchange_rate_used_is_the_ceiling_or_a_higher_registered_rate():
    assert budget.effective_krw_per_usd(CFG) == 1500
    assert budget.effective_krw_per_usd(CFG, Decimal(1400)) == 1500  # a lower rate never lowers it
    assert budget.effective_krw_per_usd(CFG, Decimal("1520.25")) == Decimal("1520.25")
    with pytest.raises(ValueError):
        budget.effective_krw_per_usd(CFG, Decimal(0))
    with pytest.raises(TypeError):
        budget.effective_krw_per_usd(CFG, 1520.25)


# ----------------------------------------------------------------------------- the reservation


def quote(prompt_bytes=1000, price=PRICE, config=CFG, occurred_at=T0):
    return budget.quote_reservation(
        occurred_at=occurred_at, purpose=UsagePurpose.GENERATION,
        prompt_bytes=prompt_bytes, price=price, config=config,
    )


def test_a_reservation_is_input_bytes_plus_overhead_and_the_whole_output_cap():
    q = quote(1000)
    assert (q.input_bound_tokens, q.output_bound_tokens) == (1256, 8192)
    assert q.reserved_usd == SMALL == (Decimal(1256 * 75 + 8192 * 450) / Decimal(100_000_000))
    assert (q.month, q.model, q.price_id) == (MONTH, MODEL, "a" * 32)
    assert quote(0).input_bound_tokens == 256  # an empty prompt still carries the overhead


def test_the_largest_prompt_reserves_what_the_adr_example_says():
    q = quote(64 * 1024)
    assert q.reserved_usd == Decimal("0.086208")  # (65,792 x 0.75 + 8,192 x 4.5) / 1e6
    assert q.reserved_usd * 1500 == Decimal("129.312000")


@pytest.mark.parametrize("bad", [-1, True, 1000.0, "1000", None])
def test_a_bad_prompt_size_is_refused(bad):
    with pytest.raises((TypeError, ValueError)):
        quote(bad)


def test_a_naive_time_and_a_negative_rate_are_refused():
    with pytest.raises(ValueError):
        quote(occurred_at=datetime(2026, 10, 10, 3, 0))
    cheap = PriceVersion("b" * 32, MODEL, T0, Decimal(-1), Decimal(1))
    with pytest.raises(ValueError):
        quote(price=cheap)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("0", "0E-10"),
        ("1", "1.0000000000"),
        ("0.0000000001", "1E-10"),
        ("0.00000000001", "1E-10"),  # 1e-11 goes UP to 1e-10, never down to 0
        ("0.00000000010000000000000001", "2E-10"),
        ("0.12345678901", "0.1234567891"),
        ("0.12345678909999", "0.1234567891"),
    ],
)
def test_a_usd_amount_is_rounded_up_to_the_column_scale(value, expected):
    assert str(budget.round_up_usd(Decimal(value))) == expected


def test_rounding_up_never_lowers_an_amount_and_never_adds_more_than_one_unit():
    rng = random.Random(20261027)
    for _ in range(500):
        value = Decimal(rng.randrange(0, 10**25)).scaleb(-rng.randrange(0, 20))
        if value >= Decimal(10) ** 9:
            continue
        rounded = budget.round_up_usd(value)
        assert Fraction(rounded) >= Fraction(value)
        assert Fraction(rounded) - Fraction(value) < Fraction(budget.USD_SCALE)


def test_an_amount_that_does_not_fit_the_column_is_refused():
    with pytest.raises(ValueError):
        budget.round_up_usd(Decimal(10) ** 10)
    with pytest.raises(TypeError):
        budget.round_up_usd(0.5)


def test_a_reservation_is_never_below_the_exact_cost():
    rng = random.Random(7)
    for _ in range(300):
        rate_in = Decimal(rng.randrange(0, 10**12)).scaleb(-10)
        rate_out = Decimal(rng.randrange(0, 10**12)).scaleb(-10)
        cfg = BudgetConfig(
            krw_per_usd_ceiling=Decimal(1500), max_output_tokens=rng.randrange(1, 20_000),
            unknown_call_penalty_usd=Decimal("0.05"), input_overhead_tokens=rng.randrange(0, 1000),
        )
        price = PriceVersion("c" * 32, MODEL, T0, rate_in, rate_out)
        size = rng.randrange(0, 70_000)
        reserved = quote(size, price=price, config=cfg).reserved_usd
        exact = (
            Fraction(size + cfg.input_overhead_tokens) * Fraction(rate_in)
            + Fraction(cfg.max_output_tokens) * Fraction(rate_out)
        ) / 1_000_000
        assert Fraction(reserved) >= exact
        assert Fraction(reserved) - exact < Fraction(budget.USD_SCALE)


def test_a_sub_unit_remainder_rounds_the_reservation_up():
    # 3 tokens x 0.7500000001 / 1e6 has 16 decimals; the column keeps 10
    price = PriceVersion("d" * 32, MODEL, T0, Decimal("0.7500000001"), Decimal(0))
    cfg = BudgetConfig(
        krw_per_usd_ceiling=Decimal(1500), max_output_tokens=1,
        unknown_call_penalty_usd=Decimal("0.05"), input_overhead_tokens=3,
    )
    reserved = quote(0, price=price, config=cfg).reserved_usd
    assert reserved == Decimal("0.0000022501")  # exact is 0.0000022500000003; nearest would be ...2500


def test_the_ambient_decimal_context_cannot_lower_an_amount():
    expected = quote(1000).reserved_usd
    with decimal.localcontext() as ctx:
        ctx.prec = 3
        ctx.rounding = decimal.ROUND_FLOOR
        assert quote(1000).reserved_usd == expected
        assert budget.within_budget(
            spent_usd=Decimal("2.962194"), reserved_usd=SMALL, config=CFG
        ).fits


# ------------------------------------------------------------------------------- KST months


@pytest.mark.parametrize(
    ("instant", "month"),
    [
        (datetime(2026, 10, 31, 14, 59, 59, 999999, tzinfo=UTC), CalendarMonth(2026, 10)),  # 23:59:59.999999 KST
        (datetime(2026, 10, 31, 15, 0, 0, tzinfo=UTC), CalendarMonth(2026, 11)),  # 00:00:00 KST
        (datetime(2026, 11, 30, 14, 59, 59, tzinfo=UTC), CalendarMonth(2026, 11)),
        (datetime(2026, 12, 31, 14, 59, 59, 999999, tzinfo=UTC), CalendarMonth(2026, 12)),
        (datetime(2026, 12, 31, 15, 0, 0, tzinfo=UTC), CalendarMonth(2027, 1)),
        (datetime(2026, 10, 1, 0, 0, tzinfo=timezone(timedelta(hours=9))), CalendarMonth(2026, 10)),
        (datetime(2026, 9, 30, 15, 0, tzinfo=UTC), CalendarMonth(2026, 10)),  # the same instant, UTC date still September
    ],
)
def test_a_call_belongs_to_the_korean_month_it_started_in(instant, month):
    assert budget.month_of(instant) == month


def test_a_naive_instant_has_no_month():
    with pytest.raises(ValueError):
        budget.month_of(datetime(2026, 10, 10, 3, 0))
    with pytest.raises(TypeError):
        budget.month_of("2026-10-10")


def test_a_call_that_ends_in_the_next_month_still_counts_where_it_started():
    started = datetime(2026, 10, 31, 14, 59, 30, tzinfo=UTC)  # 23:59:30 KST; a 60 s call ends in November
    assert budget.month_of(started) == CalendarMonth(2026, 10)
    assert budget.month_of(started + timedelta(seconds=60)) == CalendarMonth(2026, 11)
    assert budget.month_spend(MONTH, [SpendRecord(started, CallSpend(Decimal(1), SpendBasis.RESERVED))]).total_usd == 1
    with pytest.raises(ValueError):  # filed under the month it ended in: refused, not silently moved
        budget.month_spend(CalendarMonth(2026, 11), [SpendRecord(started, CallSpend(Decimal(1), SpendBasis.RESERVED))])


def test_month_ordinals_are_consecutive_across_a_year_end():
    assert budget.month_ordinal(CalendarMonth(2027, 1)) - budget.month_ordinal(CalendarMonth(2026, 12)) == 1
    assert budget.month_ordinal(CalendarMonth(2026, 11)) - budget.month_ordinal(CalendarMonth(2026, 10)) == 1
    assert len({budget.month_ordinal(CalendarMonth(y, m)) for y in (2026, 2027) for m in range(1, 13)}) == 24


# ---------------------------------------------------------------------- what a call cost


def ledger(**over):
    fields = dict(
        usage_status="REPORTED", model=MODEL, input_tokens=1000, cached_tokens=0,
        output_tokens=100, price=PRICE,
    )
    fields.update(over)
    return LedgerFacts(**fields)


def spend(reserved=SMALL, row=None):
    return budget.call_spend(reserved_usd=reserved, ledger=row, config=CFG)


def test_a_priced_reported_call_costs_what_it_cost_not_what_was_reserved():
    s = spend(row=ledger())
    assert s.basis is SpendBasis.ACTUAL and s.amount_usd == Decimal("0.0012") and not s.overrun


def test_a_call_the_ledger_cannot_price_stays_at_its_reservation():
    for row in (
        None,  # no ledger row (a lost write, a crash)
        ledger(usage_status="NO_RESPONSE", input_tokens=None, output_tokens=None, cached_tokens=None),
        ledger(usage_status="UNAVAILABLE", input_tokens=None, output_tokens=None, cached_tokens=None),
        ledger(cached_tokens=None),  # the provider did not say how many were cached
        ledger(price=None),
        ledger(cached_tokens=5, price=PriceVersion("e" * 32, MODEL, T0, Decimal("0.75"), Decimal("4.5"))),
    ):
        s = spend(row=row)
        assert (s.basis, s.amount_usd) == (SpendBasis.RESERVED, SMALL), row


def test_a_call_with_no_reservation_is_charged_its_price_or_the_penalty_never_zero():
    assert budget.call_spend(reserved_usd=None, ledger=ledger(), config=CFG).basis is SpendBasis.ACTUAL
    s = budget.call_spend(reserved_usd=None, ledger=ledger(usage_status="NO_RESPONSE", input_tokens=None,
                                                          output_tokens=None, cached_tokens=None), config=CFG)
    assert (s.basis, s.amount_usd) == (SpendBasis.UNRESERVED_PENALTY, Decimal("0.05"))


def test_a_call_whose_cost_exceeds_its_reservation_is_charged_in_full_and_flagged():
    s = spend(reserved=Decimal("0.0001"), row=ledger())
    assert (s.amount_usd, s.overrun) == (Decimal("0.0012"), True)  # not min(actual, reserved)


def test_a_call_with_neither_reservation_nor_ledger_row_is_not_a_call():
    with pytest.raises(ValueError):
        budget.call_spend(reserved_usd=None, ledger=None, config=CFG)
    with pytest.raises(TypeError):
        budget.call_spend(reserved_usd=0.5, ledger=None, config=CFG)
    with pytest.raises(ValueError):
        budget.call_spend(reserved_usd=Decimal(-1), ledger=None, config=CFG)


# ---------------------------------------------------------------------- the monthly budget


def fits(spent, reserved=SMALL, **kw):
    return budget.within_budget(spent_usd=Decimal(spent), reserved_usd=reserved, config=CFG, **kw)


def test_spending_exactly_the_limit_fits_and_one_unit_more_does_not():
    exact = fits("2.962194")  # 2.962194 + 0.037806 = 3.000000 USD = 4,500 KRW
    assert exact.fits and exact.projected_krw == Decimal(4500) and exact.remaining_krw == 0
    over = fits("2.9621940001")
    assert not over.fits and over.remaining_krw < 0
    assert fits("2.9621939999").fits


def test_an_empty_month_fits_and_a_full_month_does_not():
    assert fits(0).fits
    full = fits(LIMIT_USD)
    assert not full.fits and full.remaining_krw == -SMALL * 1500


def test_a_zero_budget_blocks_every_paid_call_and_only_a_free_one_passes():
    zero = BudgetConfig(
        krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192,
        unknown_call_penalty_usd=Decimal("0.05"), monthly_budget_krw=Decimal(0),
    )
    paid = budget.within_budget(spent_usd=Decimal(0), reserved_usd=SMALL, config=zero)
    free = budget.within_budget(spent_usd=Decimal(0), reserved_usd=Decimal(0), config=zero)
    assert not paid.fits and free.fits
    verdict = decide(make_facts(), config=zero)
    assert not verdict.admit and verdict.reasons == (BlockReason.BUDGET_EXHAUSTED,)


def test_the_higher_of_the_ceiling_and_the_registered_rate_is_used():
    assert fits(LIMIT_USD - SMALL, registered_krw_per_usd=Decimal(1400)).fits  # 1,400 < 1,500: ignored
    assert not fits(LIMIT_USD - SMALL, registered_krw_per_usd=Decimal("1520.25")).fits
    assert fits("2.9", registered_krw_per_usd=Decimal("1520.25")).projected_krw == (
        (Decimal("2.9") + SMALL) * Decimal("1520.25")
    )


def test_the_limit_is_never_converted_to_dollars_by_a_rounding_division():
    cfg = BudgetConfig(
        krw_per_usd_ceiling=Decimal(1333), max_output_tokens=8192, unknown_call_penalty_usd=Decimal("0.05")
    )
    # 4,500 / 1,333 USD has no finite decimal form. The dollar figure just above it must not fit,
    # the one just below must.
    scale = Decimal("1E-10")
    below = (Decimal(4500) / Decimal(1333)).quantize(scale, rounding=decimal.ROUND_FLOOR)
    above = below + scale
    zero = Decimal(0)
    assert budget.within_budget(spent_usd=below, reserved_usd=zero, config=cfg).fits
    assert not budget.within_budget(spent_usd=above, reserved_usd=zero, config=cfg).fits


@pytest.mark.parametrize("bad", [0.5, "1", True, None])
def test_a_bad_amount_is_refused_not_coerced(bad):
    with pytest.raises(TypeError):
        budget.within_budget(spent_usd=bad, reserved_usd=SMALL, config=CFG)
    with pytest.raises(TypeError):
        budget.within_budget(spent_usd=Decimal(1), reserved_usd=bad, config=CFG)


def test_a_negative_or_non_finite_amount_is_refused():
    for bad in (Decimal(-1), Decimal("NaN"), Decimal("Infinity")):
        with pytest.raises(ValueError):
            budget.within_budget(spent_usd=bad, reserved_usd=SMALL, config=CFG)


# ------------------------------------------------------------------------ the month's spend


def test_a_month_without_a_checkpoint_is_the_sum_of_its_calls():
    records = [
        SpendRecord(T0, CallSpend(Decimal("0.5"), SpendBasis.ACTUAL)),
        SpendRecord(T0, CallSpend(SMALL, SpendBasis.RESERVED)),
        SpendRecord(T0, CallSpend(Decimal("0.05"), SpendBasis.UNRESERVED_PENALTY, overrun=False)),
        SpendRecord(T0, CallSpend(Decimal("0.001"), SpendBasis.ACTUAL, overrun=True)),
    ]
    m = budget.month_spend(MONTH, records)
    assert m.total_usd == Decimal("0.5") + SMALL + Decimal("0.05") + Decimal("0.001")
    assert (m.prefix_usd, m.calls, m.overruns, m.external_exceeds_internal) == (0, 4, 1, False)
    assert dict(m.by_basis) == {SpendBasis.ACTUAL: 2, SpendBasis.RESERVED: 1, SpendBasis.UNRESERVED_PENALTY: 1}


def test_an_empty_month_has_spent_nothing():
    m = budget.month_spend(MONTH, [])
    assert m.total_usd == 0 and m.calls == 0 and m.by_basis == ()


def test_a_call_from_another_month_or_a_bad_amount_is_refused():
    with pytest.raises(ValueError):
        budget.month_spend(MONTH, [SpendRecord(datetime(2026, 11, 1, tzinfo=UTC), CallSpend(Decimal(1), SpendBasis.ACTUAL))])
    with pytest.raises(TypeError):
        budget.month_spend(MONTH, [SpendRecord(T0, CallSpend(0.5, SpendBasis.ACTUAL))])


# ---------------------------------------------------------------------------- admission


def test_a_ready_guard_admits_a_call_that_fits_and_returns_its_reservation():
    d = decide(make_facts())
    assert (d.admit, d.ready, d.reasons, d.readiness_reasons, d.warnings) == (True, True, (), (), ())
    assert d.quote.reserved_usd == SMALL and d.verdict.fits and d.primary_reason is None
    assert d.require_admitted() is d.quote


def test_the_budget_check_admits_a_call_that_lands_exactly_on_the_limit_and_blocks_one_unit_over():
    # A 1,000-byte call reserves $0.037806: at $2.962194 spent it ends exactly on $3.00 = 4,500 KRW.
    at_limit = decide(make_facts(spend=spend_of("2.962194")))
    assert at_limit.admit and at_limit.verdict.projected_krw == 4500
    over = decide(make_facts(spend=spend_of("2.9621940001")))
    assert not over.admit and over.reasons == (BlockReason.BUDGET_EXHAUSTED,)
    # a spent month is a blocked call, not an unready guard: nothing about the guard is wrong
    assert at_limit.ready and over.ready and over.readiness_reasons == ()
    # the same exactness for the largest prompt ($0.086208 reserved)
    biggest = 64 * 1024
    assert decide(make_facts(prompt_bytes=biggest, spend=spend_of("2.913792"))).admit
    blocked = decide(make_facts(prompt_bytes=biggest, spend=spend_of("2.9137920001")))
    assert not blocked.admit and blocked.reasons == (BlockReason.BUDGET_EXHAUSTED,)

def test_a_small_call_that_fits_is_served_even_when_the_largest_prompt_no_longer_would_fit():
    near_the_end = make_facts(spend=spend_of("2.95"))  # $0.05 left: a 1,000-byte call ($0.0378) fits, 64 KiB ($0.0862) does not
    small = decide(near_the_end)
    assert small.admit and small.ready and small.reasons == () and small.verdict.fits
    assert small.warnings == (budget.GuardWarning.LOW_HEADROOM,)
    large = decide(make_facts(spend=spend_of("2.95"), prompt_bytes=64 * 1024))
    assert not large.admit and large.reasons == (BlockReason.BUDGET_EXHAUSTED,) and large.ready


def test_the_low_headroom_notice_starts_exactly_where_the_largest_call_stops_fitting():
    assert decide(make_facts(spend=spend_of("2.913792"))).warnings == ()  # the largest still fits, exactly
    assert decide(make_facts(spend=spend_of("2.9137920001"))).warnings == (budget.GuardWarning.LOW_HEADROOM,)
    assert decide(make_facts()).warnings == ()  # an empty month
    assert budget.GuardWarning.LOW_HEADROOM not in decide(make_facts(price=None)).warnings  # no price: nothing to size

def test_a_prompt_over_the_limit_is_refused_without_a_reservation():
    d = decide(make_facts(prompt_bytes=64 * 1024 + 1))
    assert d.reasons == (BlockReason.PROMPT_TOO_LARGE,) and d.quote is None and d.verdict is None
    assert decide(make_facts(prompt_bytes=64 * 1024)).admit  # the limit itself is allowed


def test_a_missing_price_blocks_and_skips_the_checks_that_need_one():
    d = decide(make_facts(price=None))
    assert d.reasons == (BlockReason.PRICE_MISSING,) and d.quote is None


@pytest.mark.parametrize(
    ("age", "stale"),
    [(timedelta(days=35) - timedelta(seconds=1), False), (timedelta(days=35), True), (timedelta(days=40), True)],
)
def test_a_price_and_an_attestation_expire_at_the_age_limit_not_after_it(age, stale):
    price = decide(make_facts(price=PriceFacts(PRICE, T0 - age, evidence(T0 - DAY))))
    assert (BlockReason.PRICE_STALE in price.reasons) is stale
    attest = decide(make_facts(price=PriceFacts(PRICE, T0 - DAY, evidence(T0 - age))))
    assert (BlockReason.ASSUMPTION_STALE in attest.reasons) is stale


@pytest.mark.parametrize(
    "bad",
    [
        None,
        dict(assumption_set="budget-assumptions-v0"),
        dict(service_tier_policy="AUTO"),
        dict(dedicated_key_attested=False),
        dict(regional_processing="EU"),
    ],
)
def test_a_model_without_a_complete_current_attestation_is_unverified_and_blocked(bad):
    attestation = None if bad is None else evidence(T0 - DAY, **bad)
    d = decide(make_facts(price=PriceFacts(PRICE, T0 - DAY, attestation)))
    assert d.reasons == (BlockReason.ASSUMPTION_UNVERIFIED,) and not d.admit


@pytest.mark.parametrize("invariant", list(Invariant))
def test_every_invariant_including_an_unverified_response_blocks_the_model(invariant):
    d = decide(make_facts(violated_invariants=(invariant,)))
    assert d.reasons == (BlockReason.ASSUMPTION_VIOLATED,) and not d.admit
    assert Invariant.I4_RESPONSE_NOT_VERIFIED in set(Invariant)  # ADR-023 P-21


def test_an_observed_violation_of_an_assumption_blocks_the_model():
    d = decide(make_facts(violated_invariants=(Invariant.I3_SERVICE_TIER_NOT_VERIFIED,)))
    assert d.reasons == (BlockReason.ASSUMPTION_VIOLATED,)
    no_evidence = decide(
        make_facts(price=PriceFacts(PRICE, T0 - DAY, None), violated_invariants=(Invariant.I1_INPUT_ABOVE_BOUND,))
    )
    assert no_evidence.reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)


def test_coverage_needs_a_checkpoint_or_collection_that_began_before_the_month():
    assert decide(make_facts(continuity_start=None)).reasons == (BlockReason.COVERAGE_GAP,)
    assert decide(make_facts(continuity_start=MONTH.start + timedelta(seconds=1))).reasons == (BlockReason.COVERAGE_GAP,)
    assert decide(make_facts(continuity_start=MONTH.start)).admit  # began exactly at the start: covered
    checkpoint = budget.Checkpoint(MONTH, MONTH.start + 3 * DAY, Decimal("0.5"), "o1")
    covered = decide(make_facts(continuity_start=None, spend=budget.month_spend(MONTH, [], checkpoint=checkpoint)))
    assert BlockReason.COVERAGE_GAP not in covered.reasons


def test_a_ledger_row_with_no_reservation_since_the_checkpoint_is_a_suspected_bypass():
    d = decide(make_facts(unreserved_rows_since_checkpoint=1))
    assert d.reasons == (BlockReason.BYPASS_SUSPECTED,)
    with pytest.raises(ValueError):
        make_facts(unreserved_rows_since_checkpoint=-1)


def test_reconciliation_warns_at_ten_days_and_blocks_at_fourteen_with_no_checkpoint():
    start = MONTH.start
    nine = decide(make_facts(now=start + timedelta(days=10) - timedelta(seconds=1)))
    assert nine.admit and nine.warnings == ()
    ten = decide(make_facts(now=start + timedelta(days=10)))
    assert ten.admit and ten.warnings == (budget.GuardWarning.RECONCILIATION_DUE,)
    almost = decide(make_facts(now=start + timedelta(days=14) - timedelta(seconds=1)))
    assert almost.admit and budget.GuardWarning.RECONCILIATION_DUE in almost.warnings
    due = decide(make_facts(now=start + timedelta(days=14)))
    assert due.reasons == (BlockReason.RECONCILIATION_STALE,) and not due.admit


def test_a_checkpoint_restarts_the_reconciliation_clock_from_its_cutoff():
    cutoff = MONTH.start + 10 * DAY
    spend = budget.month_spend(MONTH, [], checkpoint=budget.Checkpoint(MONTH, cutoff, Decimal(0), "o1"))
    assert decide(make_facts(now=cutoff + timedelta(days=13), spend=spend)).admit
    assert not decide(make_facts(now=cutoff + timedelta(days=14), spend=spend)).admit


def test_every_failing_check_is_listed_in_the_order_of_the_adr():
    now = MONTH.start + 20 * DAY
    d = decide(
        make_facts(
            now=now,
            price=PriceFacts(PRICE, now - 40 * DAY, evidence(now - 40 * DAY)),
            violated_invariants=(Invariant.I2_OUTPUT_ABOVE_BOUND,),
            continuity_start=None,
            unreserved_rows_since_checkpoint=3,
            spend=spend_of("10", when=now),
        )
    )
    assert d.reasons == (
        BlockReason.PRICE_STALE, BlockReason.ASSUMPTION_STALE, BlockReason.ASSUMPTION_VIOLATED,
        BlockReason.COVERAGE_GAP, BlockReason.BYPASS_SUSPECTED, BlockReason.RECONCILIATION_STALE,
        BlockReason.BUDGET_EXHAUSTED,
    )
    assert d.primary_reason is BlockReason.PRICE_STALE
    assert list(d.reasons) == sorted(d.reasons, key=list(BlockReason).index)  # declaration order IS the ADR order
    both = decide(make_facts(prompt_bytes=10**6, price=None))
    assert both.reasons == (BlockReason.PROMPT_TOO_LARGE, BlockReason.PRICE_MISSING)


def test_facts_that_could_not_be_read_block_wherever_blocking_is_in_force():
    for state in (GuardState.ENFORCE, GuardState.SHADOW_EXPIRED):
        d = decide(None, state)
        assert not d.admit and d.reasons == (BlockReason.GUARD_UNAVAILABLE,) and not d.ready
    shadow = decide(None, GuardState.SHADOW)
    assert shadow.admit and shadow.would_block and shadow.unreserved


def test_an_off_guard_checks_and_reserves_nothing():
    d = decide(make_facts(price=None, prompt_bytes=10**9), GuardState.OFF)
    assert d.admit and d.reasons == () and d.quote is None and not d.would_block


def test_facts_must_agree_with_themselves():
    with pytest.raises(ValueError):  # the spend is for another month than the call started in
        make_facts(spend=spend_of("1", month=CalendarMonth(2026, 11), when=datetime(2026, 11, 5, tzinfo=UTC)))
    with pytest.raises(ValueError):  # the price is for another model
        make_facts(model="gpt-5.4")
    with pytest.raises(ValueError):
        make_facts(now=datetime(2026, 10, 10, 3, 0))
    with pytest.raises(TypeError):
        make_facts(prompt_bytes=1000.0)


def test_a_call_started_in_the_last_second_of_the_month_is_judged_against_that_months_spend():
    last = datetime(2026, 10, 31, 14, 59, 59, tzinfo=UTC)
    first = datetime(2026, 10, 31, 15, 0, 0, tzinfo=UTC)
    october_full = spend_of("3", month=MONTH, when=T0)
    assert not decide(make_facts(now=last, spend=october_full)).admit
    november = budget.month_spend(CalendarMonth(2026, 11), [])
    fresh = decide(make_facts(now=first, spend=november))
    assert fresh.admit  # the new month starts at zero


# ------------------------------------------------------------------------- the exception


def test_a_blocked_call_is_a_system_failure_for_the_llm_with_a_message_that_says_nothing():
    d = decide(make_facts(spend=spend_of("3")))
    with pytest.raises(BudgetBlocked) as caught:
        d.require_admitted()
    error = caught.value
    assert isinstance(error, SystemFailure) and error.component is FailedComponent.LLM
    assert error.reasons == (BlockReason.BUDGET_EXHAUSTED,) and error.state is GuardState.ENFORCE
    assert "BUDGET" not in str(error) and "3" not in error.message  # nothing about the reason or the money


# ---------------------------------------------------------------------------- purity


SOURCE = Path(budget.__file__)


def test_the_module_imports_only_the_standard_library_and_two_pure_siblings():
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add(node.module or "")
    assert {m for m in imported if m.startswith("dask")} <= {"dask.errors", "dask.usage", "dask.usage_ledger"}
    assert {m.split(".")[0] for m in imported if not m.startswith("dask")} <= {
        "__future__", "collections", "dataclasses", "datetime", "decimal", "enum", "hashlib", "json", "logging",
        "typing",
    }


def test_the_module_never_reads_a_clock_or_does_io():
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    called = {
        node.func.attr if isinstance(node.func, ast.Attribute) else node.func.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, (ast.Attribute, ast.Name))
    }
    assert not called & {"now", "utcnow", "today", "time", "monotonic", "open", "print", "sleep", "getenv"}


def test_importing_it_loads_no_database_driver_framework_or_provider_sdk():
    code = (
        "import sys, dask.budget;"
        "bad = [m for m in ('sqlalchemy','psycopg','openai','fastapi','starlette','numpy') if m in sys.modules];"
        "sys.exit(1 if bad else 0)"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
