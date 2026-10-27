"""M11-3 cost arithmetic, price resolution and monthly folding — `dask.usage_ledger` (ADR-022).

No database and no network: this is the pure core a future BudgetGuard shares with the PostgreSQL
reader. What is pinned:

* **unknown is never free** — a call with no response, no usable counts, no model, no registered
  price, unknown cached tokens, or cached tokens without a cached rate is *unknown spend* with a
  reason, contributes nothing to `known_cost_usd`, and is counted;
* **exact arithmetic** — `Decimal`, no per-call rounding, linear in the tokens;
* **price versions** — a CHANGE applies from its `effective_from` (inclusive) and leaves earlier
  calls on the old price; a CORRECTION replaces its target for the same window; no price is built
  in;
* **Asia/Seoul months** — boundaries on KST midnight, equal to the zone's own;
* **coverage and the lower bound** — a month the ledger did not see all of is not reported as
  complete, and nothing here claims an exact total.
"""

from __future__ import annotations

import ast
import dataclasses
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

import dask.usage_ledger as ledger
from dask.usage_ledger import (
    CalendarMonth,
    Coverage,
    FxRate,
    LedgerHealthState,
    LedgerHealthTracker,
    PriceVersion,
    UnknownReason,
    UsageGroup,
    UsageLedgerReader,
    call_cost_usd,
    resolve_fx,
    resolve_heads,
    resolve_price,
    summarize_month,
)

UTC = timezone.utc
OCT = CalendarMonth(2026, 10)


def price(
    price_id="p1",
    model="m",
    effective_from=datetime(2026, 1, 1, tzinfo=UTC),
    in_=Decimal("2"),
    cached=Decimal("1"),
    out=Decimal("8"),
    supersedes=None,
):
    return PriceVersion(
        price_id=price_id, model=model, effective_from=effective_from,
        input_usd_per_mtok=in_, cached_input_usd_per_mtok=cached,
        output_usd_per_mtok=out, supersedes_price_id=supersedes,
    )


def group(*, status="REPORTED", model="m", p=None, calls=1, i=1_000_000, c=0, o=1_000_000):
    reported = status == "REPORTED"
    return UsageGroup(
        model=model, usage_status=status, price=p, calls=calls,
        input_tokens=i if reported else None,
        cached_tokens=c if reported else None,
        output_tokens=o if reported else None,
    )


# ------------------------------------------------------------------ calendar


@pytest.mark.parametrize("text", ["2026-1", "26-10", "2026-13", "2026-00", "2026/10", "٢٠٢٦-١٠", ""])
def test_a_month_is_written_yyyy_mm_only(text) -> None:
    with pytest.raises(ValueError):
        CalendarMonth.parse(text)


def test_month_boundaries_are_kst_midnight_in_utc() -> None:
    assert OCT.start == datetime(2026, 9, 30, 15, 0, tzinfo=UTC)
    assert OCT.end == datetime(2026, 10, 31, 15, 0, tzinfo=UTC)
    assert CalendarMonth(2026, 12).end == datetime(2026, 12, 31, 15, 0, tzinfo=UTC)
    assert CalendarMonth.parse("2026-10") == OCT and OCT.label == "2026-10"


def test_an_instant_belongs_to_the_kst_month_it_falls_in() -> None:
    assert CalendarMonth.containing(datetime(2026, 9, 30, 14, 59, 59, 999999, tzinfo=UTC)) == CalendarMonth(2026, 9)
    assert CalendarMonth.containing(datetime(2026, 9, 30, 15, 0, tzinfo=UTC)) == OCT
    assert CalendarMonth.containing(datetime(2026, 10, 31, 14, 59, 59, tzinfo=UTC)) == OCT
    assert CalendarMonth.containing(datetime(2026, 10, 31, 15, 0, tzinfo=UTC)) == CalendarMonth(2026, 11)
    with pytest.raises(ValueError):
        CalendarMonth.containing(datetime(2026, 10, 1))  # naive


def test_the_fixed_offset_is_the_asia_seoul_zone_for_the_years_that_matter() -> None:
    zoneinfo = pytest.importorskip("zoneinfo")
    try:
        seoul = zoneinfo.ZoneInfo("Asia/Seoul")
    except zoneinfo.ZoneInfoNotFoundError:  # pragma: no cover - no tzdata on this host
        pytest.skip("no tz database")
    for year in range(1990, 2101):
        for month in range(1, 13):
            expected = datetime(year, month, 1, tzinfo=seoul).astimezone(UTC)
            assert CalendarMonth(year, month).start == expected


# --------------------------------------------------------------- price lookup


def test_a_change_applies_from_its_effective_instant_and_not_before() -> None:
    old = price("old", effective_from=datetime(2026, 1, 1, tzinfo=UTC), in_=Decimal(2))
    new = price("new", effective_from=datetime(2026, 10, 15, tzinfo=UTC), in_=Decimal(3))
    heads = resolve_heads([old, new], identity="price_id", supersedes="supersedes_price_id")
    assert resolve_price(heads, "m", datetime(2026, 10, 14, 23, 59, 59, tzinfo=UTC)).price_id == "old"
    assert resolve_price(heads, "m", datetime(2026, 10, 15, tzinfo=UTC)).price_id == "new"  # inclusive
    assert resolve_price(heads, "m", datetime(2025, 12, 31, tzinfo=UTC)) is None  # before any price


def test_a_correction_replaces_its_target_for_the_whole_window_and_the_wrong_row_never_applies() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    wrong = price("wrong", effective_from=start, in_=Decimal(20))
    fixed = price("fixed", effective_from=start, in_=Decimal(2), supersedes="wrong")
    heads = resolve_heads([wrong, fixed], identity="price_id", supersedes="supersedes_price_id")
    assert [h.price_id for h in heads] == ["fixed"]
    assert resolve_price(heads, "m", datetime(2026, 6, 1, tzinfo=UTC)).input_usd_per_mtok == 2


def test_a_correction_of_a_correction_leaves_only_the_last() -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    rows = [
        price("a", effective_from=start),
        price("b", effective_from=start, supersedes="a"),
        price("c", effective_from=start, supersedes="b"),
    ]
    heads = resolve_heads(rows, identity="price_id", supersedes="supersedes_price_id")
    assert [h.price_id for h in heads] == ["c"]


def test_a_price_is_per_model() -> None:
    heads = (price("a", model="m"),)
    assert resolve_price(heads, "other", datetime(2026, 10, 1, tzinfo=UTC)) is None


def test_no_price_is_built_in() -> None:
    assert resolve_price((), "m", datetime(2026, 10, 1, tzinfo=UTC)) is None
    source = Path(ledger.__file__).read_text(encoding="utf-8")
    assert "Decimal(\"" not in source and "Decimal('" not in source  # no literal rate anywhere


# ----------------------------------------------------------------------- cost


def test_cost_is_exact_decimal_arithmetic_per_million_tokens() -> None:
    p = price(in_=Decimal("0.4"), cached=Decimal("0.1"), out=Decimal("1.6"))
    # 800 uncached + 200 cached input, 300 output
    cost = call_cost_usd(
        usage_status="REPORTED", model="m", input_tokens=1000, cached_tokens=200,
        output_tokens=300, price=p,
    )
    assert cost == (Decimal(800) * Decimal("0.4") + Decimal(200) * Decimal("0.1") + Decimal(300) * Decimal("1.6")) / 1_000_000
    assert isinstance(cost, Decimal) and cost == Decimal("0.000820")


def test_cost_is_linear_so_summing_tokens_equals_summing_costs() -> None:
    p = price(in_=Decimal("0.33"), cached=Decimal("0.07"), out=Decimal("1.31"))
    calls = [(1234, 100, 77), (999, 0, 1), (5, 5, 0)]
    one_by_one = sum(
        call_cost_usd(usage_status="REPORTED", model="m", input_tokens=i, cached_tokens=c, output_tokens=o, price=p)
        for i, c, o in calls
    )
    summed = call_cost_usd(
        usage_status="REPORTED", model="m", input_tokens=sum(x[0] for x in calls),
        cached_tokens=sum(x[1] for x in calls), output_tokens=sum(x[2] for x in calls), price=p,
    )
    assert one_by_one == summed


def test_a_zero_token_call_costs_zero_which_is_a_known_cost() -> None:
    cost = call_cost_usd(
        usage_status="REPORTED", model="m", input_tokens=0, cached_tokens=0, output_tokens=0, price=price()
    )
    assert cost == 0 and not isinstance(cost, UnknownReason)


@pytest.mark.parametrize(
    ("kwargs", "reason"),
    [
        (dict(usage_status="NO_RESPONSE"), UnknownReason.NO_RESPONSE),
        (dict(usage_status="UNAVAILABLE"), UnknownReason.USAGE_UNAVAILABLE),
        (dict(usage_status="REPORTED", model=None), UnknownReason.MODEL_UNKNOWN),
        (dict(usage_status="REPORTED", cached_tokens=None), UnknownReason.CACHED_UNKNOWN),
        (dict(usage_status="REPORTED", price=None), UnknownReason.PRICE_MISSING),
        (dict(usage_status="REPORTED", cached_tokens=5, price=price(cached=None)), UnknownReason.CACHED_PRICE_MISSING),
        (dict(usage_status="REPORTED", input_tokens=None), UnknownReason.USAGE_UNAVAILABLE),
    ],
)
def test_what_cannot_be_priced_is_unknown_with_a_reason_never_zero(kwargs, reason) -> None:
    base = dict(
        usage_status="REPORTED", model="m", input_tokens=10, cached_tokens=0,
        output_tokens=10, price=price(),
    )
    assert call_cost_usd(**{**base, **kwargs}) is reason


def test_unused_cached_rate_is_not_needed_when_no_cached_token_was_used() -> None:
    cost = call_cost_usd(
        usage_status="REPORTED", model="m", input_tokens=10, cached_tokens=0, output_tokens=10,
        price=price(cached=None),
    )
    assert isinstance(cost, Decimal)


# --------------------------------------------------------------- month folding


def test_unknown_calls_are_counted_and_add_nothing_to_the_known_cost() -> None:
    p = price()
    spend = summarize_month(
        OCT,
        [
            group(p=p, calls=2),                         # priced
            group(status="NO_RESPONSE", calls=3),        # unknown: no response
            group(status="UNAVAILABLE", calls=1),        # unknown: no counts
            group(model="other", p=None, calls=4),       # unknown: no price
        ],
        first_recorded_at=OCT.start - timedelta(days=1),
    )
    assert spend.calls_total == 10
    assert (spend.calls_reported, spend.calls_unavailable, spend.calls_no_response) == (6, 1, 3)
    assert spend.priced_calls == 2 and spend.unknown_calls == 8
    assert dict(spend.unknown_by_reason) == {
        UnknownReason.NO_RESPONSE: 3, UnknownReason.USAGE_UNAVAILABLE: 1, UnknownReason.PRICE_MISSING: 4,
    }
    # The priced group's token sums: 1M input @2 + 1M output @8 = 10 USD; the eight unknown calls add nothing.
    assert spend.known_cost_usd == Decimal(10)
    assert spend.price_ids_used == ("p1",)
    assert spend.is_exact_for_known_calls is False


def test_a_month_with_only_unpriced_calls_has_zero_known_cost_and_says_so() -> None:
    spend = summarize_month(OCT, [group(p=None, calls=5)], first_recorded_at=OCT.start - timedelta(days=1))
    assert spend.known_cost_usd == 0 and spend.priced_calls == 0 and spend.unknown_calls == 5


def test_the_figure_is_always_a_lower_bound_and_has_no_total_or_float() -> None:
    spend = summarize_month(OCT, [group(p=price())], first_recorded_at=OCT.start - timedelta(days=1))
    assert spend.lower_bound is True
    assert spend.unknown_calls == 0 and spend.is_exact_for_known_calls  # complete for what it saw
    names = {f.name for f in dataclasses.fields(spend)}
    assert "total" not in names and "total_cost_usd" not in names
    assert not hasattr(spend, "__float__")
    with pytest.raises(dataclasses.FrozenInstanceError):
        spend.known_cost_usd = Decimal(0)  # type: ignore[misc]


@pytest.mark.parametrize(
    ("first", "coverage"),
    [
        (None, Coverage.NOT_COLLECTED),                                  # nothing ever recorded
        (OCT.end, Coverage.NOT_COLLECTED),                               # first row after the month
        (OCT.end + timedelta(days=3), Coverage.NOT_COLLECTED),
        (OCT.start + timedelta(days=9), Coverage.PARTIAL),               # collection began mid-month
        (OCT.start, Coverage.FULL),                                      # from the first instant
        (OCT.start - timedelta(days=40), Coverage.FULL),
    ],
)
def test_coverage_says_what_the_ledger_could_have_seen(first, coverage) -> None:
    spend = summarize_month(OCT, [], first_recorded_at=first)
    assert spend.coverage is coverage
    assert spend.calls_total == 0
    assert spend.is_exact_for_known_calls is (coverage is Coverage.FULL)


def test_an_empty_month_is_not_called_complete_unless_collection_covered_it() -> None:
    assert summarize_month(OCT, [], first_recorded_at=None).is_exact_for_known_calls is False


def test_krw_comes_only_from_a_rate_registered_for_that_month() -> None:
    rate_oct = FxRate("r-oct", Decimal("1400.5"), OCT.start)
    rate_sep = FxRate("r-sep", Decimal("1300"), CalendarMonth(2026, 9).start)
    assert resolve_fx([rate_sep], OCT) is None                      # a stale rate is not carried forward
    assert resolve_fx([rate_sep, rate_oct], OCT).rate_id == "r-oct"
    assert resolve_fx([FxRate("late", Decimal(1), OCT.end)], OCT) is None  # next month's is not this month's
    spend = summarize_month(
        OCT, [group(p=price())], first_recorded_at=OCT.start - timedelta(days=1), fx=rate_oct
    )
    assert spend.known_cost_krw == Decimal(10) * Decimal("1400.5") and spend.fx_rate_id == "r-oct"
    none = summarize_month(OCT, [group(p=price())], first_recorded_at=OCT.start - timedelta(days=1))
    assert none.known_cost_krw is None and none.known_cost_usd == 10  # USD still there


def test_an_fx_correction_supersedes_its_target() -> None:
    wrong = FxRate("w", Decimal(14000), OCT.start)
    fixed = FxRate("f", Decimal(1400), OCT.start, supersedes_rate_id="w")
    heads = resolve_heads([wrong, fixed], identity="rate_id", supersedes="supersedes_rate_id")
    assert resolve_fx(heads, OCT).rate_id == "f"


# ---------------------------------------------------------------------- health


def test_a_lost_write_makes_the_health_degraded_for_good() -> None:
    tracker = LedgerHealthTracker()
    assert tracker.snapshot().state is LedgerHealthState.OK
    tracker.success()
    assert tracker.snapshot().state is LedgerHealthState.OK and tracker.snapshot().last_success_at
    tracker.failure()
    tracker.success()  # a later success does not undo a lost record
    health = tracker.snapshot()
    assert health.state is LedgerHealthState.DEGRADED and health.failed_writes == 1
    assert health.last_failure_at is not None


def test_a_conflict_counts_as_a_failure_and_as_a_conflict() -> None:
    tracker = LedgerHealthTracker()
    tracker.conflict()
    health = tracker.snapshot()
    assert (health.conflicts, health.failed_writes, health.state) == (1, 1, LedgerHealthState.DEGRADED)


# ------------------------------------------------------------------- the seam


def test_the_reader_protocol_is_the_whole_budget_guard_surface() -> None:
    class Fake:
        def monthly_spend(self, month):  # noqa: ANN001
            return summarize_month(month, [], first_recorded_at=None)

        def write_health(self):
            return LedgerHealthTracker().snapshot()

    assert isinstance(Fake(), UsageLedgerReader)
    assert not isinstance(object(), UsageLedgerReader)
    assert {n for n in dir(UsageLedgerReader) if not n.startswith("_")} >= {"monthly_spend", "write_health"}
    # Nothing here reserves, blocks or limits: no such name exists in the module.
    assert not [n for n in dir(ledger) if any(w in n.lower() for w in ("reserve", "block", "budget", "limit"))]


def test_the_module_uses_only_the_standard_library() -> None:
    tree = ast.parse(Path(ledger.__file__).read_text(encoding="utf-8"))
    imported = {
        (alias.name if isinstance(node, ast.Import) else node.module).split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, (ast.Import, ast.ImportFrom))
        for alias in (node.names if isinstance(node, ast.Import) else [None])
        if not (isinstance(node, ast.ImportFrom) and node.level)
    }
    assert imported <= set(sys.stdlib_module_names) | {"__future__"}, imported
