"""LLM usage ledger — types, price resolution and cost arithmetic (M11-3, ADR-022 Proposed).

Standard library only, and no I/O: the PostgreSQL ledger lives in
`dask.infrastructure.persistence.postgres_usage_ledger`; this module is what both it and
the future BudgetGuard (M11-4) agree on.

What the ledger holds, and what it does not
-------------------------------------------
The ledger holds **facts**: for each provider call, the tokens the provider reported (or
the fact that it reported none). It holds no cost. A cost is *derived*, at read time, from
the tokens and the price version in force when the call started, so "recalculating" a past
month is re-reading it, never rewriting it.

Unknown is not zero
-------------------
A call whose cost cannot be established is counted as **unknown spend**, with a reason, and
contributes nothing to `known_cost_usd`. It is never priced at 0:

    NO_RESPONSE            no response was observed (billing unknown)
    NOT_SENT               the adapter reported that it refused the call before any request existed
                           (M11-4 R3): nothing reached the provider, so it cost exactly nothing
    USAGE_UNAVAILABLE      a response arrived without usable counts
    MODEL_UNKNOWN          the ledger row has no model name
    PRICE_MISSING          no verified price version covers (model, call start)
    CACHED_UNKNOWN         the provider did not say how many input tokens were cached
    CACHED_PRICE_MISSING   cached tokens were used but the price version has no cached rate

`known_cost_usd` is therefore a *lower bound* of the month's spend even when `unknown_calls`
is 0: a call whose ledger write failed leaves no row at all, and the ledger cannot count what
it never received (`LedgerHealth`, ADR-022 §6). A caller that needs a spending limit must
treat the figure as "at least", not "exactly".

Price versions
--------------
A price row is `CHANGE` (`supersedes` is None: the provider's price really changed from
`effective_from`; calls before it keep the old price) or `CORRECTION` (`supersedes` names the
row it fixes, same model and same `effective_from`: an entry error, applied retroactively to
that window; the wrong row stays for audit). The version in force for (model, t) is the
*head* — a row nothing supersedes — with the greatest `effective_from <= t`. No price is
built in: a month with no registered, officially sourced price is priced as unknown.

Calendar month
--------------
Months are Asia/Seoul calendar months, `[first day 00:00 KST, next month's first day 00:00
KST)`, on the call's start time. Korea has had no daylight-saving time since 1988, so the
fixed UTC+9 offset is the same instant set as the zone; a test compares the two. OpenAI's
billing period and time zone can differ from this (ADR-022 §5) — this is an internal
accounting month, not an invoice.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from typing import Protocol, TypeVar, runtime_checkable

__all__ = [
    "KST",
    "CalendarMonth",
    "Coverage",
    "FxRate",
    "LedgerHealth",
    "LedgerHealthState",
    "LedgerHealthTracker",
    "MonthlySpend",
    "PriceVersion",
    "UnknownReason",
    "UsageGroup",
    "UsageLedgerReader",
    "call_cost_usd",
    "resolve_fx",
    "resolve_heads",
    "resolve_price",
    "summarize_month",
]

KST = timezone(timedelta(hours=9), "KST")  # Asia/Seoul since 1988; see the module docstring
_PER_MILLION = Decimal(1_000_000)


# ------------------------------------------------------------------ calendar


@dataclass(frozen=True, slots=True, order=True)
class CalendarMonth:
    year: int
    month: int

    def __post_init__(self) -> None:
        if isinstance(self.year, bool) or isinstance(self.month, bool):
            raise ValueError("year and month must be integers")
        if not (1 <= self.month <= 12) or not (1970 <= self.year <= 9998):
            raise ValueError("month must be 1..12 and year within 1970..9998")

    @classmethod
    def parse(cls, text: str) -> CalendarMonth:
        """`"2026-10"` (the only accepted form)."""
        parts = text.split("-")
        if len(parts) != 2 or len(parts[0]) != 4 or len(parts[1]) != 2 or not all(
            p.isascii() and p.isdigit() for p in parts
        ):
            raise ValueError("a month is written YYYY-MM")
        return cls(int(parts[0]), int(parts[1]))

    @classmethod
    def containing(cls, instant: datetime) -> CalendarMonth:
        if instant.tzinfo is None:
            raise ValueError("instant must be timezone-aware")
        local = instant.astimezone(KST)
        return cls(local.year, local.month)

    @property
    def label(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    @property
    def start(self) -> datetime:
        """The first instant of the month, in UTC."""
        return datetime(self.year, self.month, 1, tzinfo=KST).astimezone(timezone.utc)

    @property
    def end(self) -> datetime:
        """The first instant of the next month (exclusive), in UTC."""
        year, month = (self.year + 1, 1) if self.month == 12 else (self.year, self.month + 1)
        return datetime(year, month, 1, tzinfo=KST).astimezone(timezone.utc)


# --------------------------------------------------------------- versions


class UnknownReason(str, Enum):
    NO_RESPONSE = "NO_RESPONSE"
    USAGE_UNAVAILABLE = "USAGE_UNAVAILABLE"
    MODEL_UNKNOWN = "MODEL_UNKNOWN"
    PRICE_MISSING = "PRICE_MISSING"
    CACHED_UNKNOWN = "CACHED_UNKNOWN"
    CACHED_PRICE_MISSING = "CACHED_PRICE_MISSING"


class Coverage(str, Enum):
    """How much of the month the ledger can speak for."""

    FULL = "FULL"  # collection was on from before the month began
    PARTIAL = "PARTIAL"  # collection began inside the month: earlier calls left no row
    NOT_COLLECTED = "NOT_COLLECTED"  # no row was recorded before the month ended


@dataclass(frozen=True, slots=True)
class PriceVersion:
    """USD per one million tokens, as registered from an official source."""

    price_id: str
    model: str
    effective_from: datetime
    input_usd_per_mtok: Decimal
    output_usd_per_mtok: Decimal
    cached_input_usd_per_mtok: Decimal | None = None
    supersedes_price_id: str | None = None


@dataclass(frozen=True, slots=True)
class FxRate:
    """KRW per one USD, for the month that contains `effective_from`."""

    rate_id: str
    krw_per_usd: Decimal
    effective_from: datetime
    supersedes_rate_id: str | None = None


_V = TypeVar("_V")


def resolve_heads(
    versions: Iterable[_V], *, identity: str, supersedes: str
) -> tuple[_V, ...]:
    """The rows nothing supersedes, in input order.

    `identity` and `supersedes` name the attributes (`price_id`/`supersedes_price_id`).
    A row whose `supersedes` points at a row not in the input is kept as a head only if it
    is itself unreferenced; the database guarantees the pointer resolves.
    """
    rows = tuple(versions)
    replaced = {
        getattr(row, supersedes) for row in rows if getattr(row, supersedes) is not None
    }
    return tuple(row for row in rows if getattr(row, identity) not in replaced)


def resolve_price(
    heads: Sequence[PriceVersion], model: str, at: datetime
) -> PriceVersion | None:
    """The price version in force for `model` at the instant `at`; `None` if there is none."""
    candidates = [h for h in heads if h.model == model and h.effective_from <= at]
    if not candidates:
        return None
    return max(candidates, key=lambda h: h.effective_from)


def resolve_fx(heads: Sequence[FxRate], month: CalendarMonth) -> FxRate | None:
    """The rate registered *for* `month` (effective inside it); never a stale earlier one."""
    inside = [h for h in heads if month.start <= h.effective_from < month.end]
    if not inside:
        return None
    return max(inside, key=lambda h: h.effective_from)


# --------------------------------------------------------------------- cost


def call_cost_usd(
    *,
    usage_status: str,
    model: str | None,
    input_tokens: int | None,
    cached_tokens: int | None,
    output_tokens: int | None,
    price: PriceVersion | None,
) -> Decimal | UnknownReason:
    """The exact cost of tokens under `price`, or the reason it cannot be established.

    Not rounded. Input tokens already include the cached ones (`cached <= input`, a ledger
    CHECK): the uncached part is billed at the input rate and the cached part at the cached
    rate. Linear in the token counts, so the cost of a sum of calls under one price equals
    the sum of the costs.
    """
    if usage_status == "NOT_SENT":
        return Decimal(0)  # known, not unknown: no request was made (the adapter said so; it is never inferred)
    if usage_status == "NO_RESPONSE":
        return UnknownReason.NO_RESPONSE
    if usage_status != "REPORTED" or input_tokens is None or output_tokens is None:
        return UnknownReason.USAGE_UNAVAILABLE
    if model is None:
        return UnknownReason.MODEL_UNKNOWN
    if cached_tokens is None:
        return UnknownReason.CACHED_UNKNOWN
    if price is None:
        return UnknownReason.PRICE_MISSING
    if cached_tokens > 0 and price.cached_input_usd_per_mtok is None:
        return UnknownReason.CACHED_PRICE_MISSING
    uncached = input_tokens - cached_tokens
    if uncached < 0:
        return UnknownReason.USAGE_UNAVAILABLE
    cached_rate = price.cached_input_usd_per_mtok or Decimal(0)
    total = (
        Decimal(uncached) * price.input_usd_per_mtok
        + Decimal(cached_tokens) * cached_rate
        + Decimal(output_tokens) * price.output_usd_per_mtok
    )
    return total / _PER_MILLION


@dataclass(frozen=True, slots=True)
class UsageGroup:
    """Ledger rows of one month that share everything cost depends on.

    `price` is the version in force at each call's start (the same for the whole group by
    construction). Token fields are sums; `None` sums mean the rows had no counts.
    """

    model: str | None
    usage_status: str
    price: PriceVersion | None
    calls: int
    input_tokens: int | None
    cached_tokens: int | None
    output_tokens: int | None


# ------------------------------------------------------------------ results


@dataclass(frozen=True, slots=True)
class MonthlySpend:
    """What the ledger can say about one Asia/Seoul calendar month.

    `known_cost_usd` is the cost of the calls whose price could be established — a lower
    bound, deliberately not called `total`. It has no `float` form.
    """

    month: CalendarMonth
    window_start: datetime
    window_end: datetime
    coverage: Coverage
    calls_total: int
    calls_reported: int
    calls_unavailable: int
    calls_no_response: int
    priced_calls: int
    unknown_calls: int
    unknown_by_reason: tuple[tuple[UnknownReason, int], ...]
    known_cost_usd: Decimal
    price_ids_used: tuple[str, ...]
    calls_not_sent: int = 0  # refused by the adapter before any request: part of calls_total, cost known to be zero
    fx_rate_id: str | None = None
    known_cost_krw: Decimal | None = None
    lower_bound: bool = field(default=True, init=False)  # always: see the module docstring

    @property
    def is_exact_for_known_calls(self) -> bool:
        """True when no call in the window is unknown and collection covered the month.

        Still a lower bound: a lost write leaves no row (see `LedgerHealth`).
        """
        return self.unknown_calls == 0 and self.coverage is Coverage.FULL


def summarize_month(
    month: CalendarMonth,
    groups: Iterable[UsageGroup],
    *,
    first_recorded_at: datetime | None,
    fx: FxRate | None = None,
) -> MonthlySpend:
    """Fold grouped ledger rows into a `MonthlySpend`. Pure."""
    if first_recorded_at is None or first_recorded_at >= month.end:
        coverage = Coverage.NOT_COLLECTED
    elif first_recorded_at > month.start:
        coverage = Coverage.PARTIAL
    else:
        coverage = Coverage.FULL

    total = reported = unavailable = no_response = not_sent = priced = 0
    known = Decimal(0)
    unknown: dict[UnknownReason, int] = {}
    price_ids: set[str] = set()
    for group in groups:
        total += group.calls
        if group.usage_status == "REPORTED":
            reported += group.calls
        elif group.usage_status == "NO_RESPONSE":
            no_response += group.calls
        elif group.usage_status == "NOT_SENT":
            not_sent += group.calls
        else:
            unavailable += group.calls
        cost = call_cost_usd(
            usage_status=group.usage_status,
            model=group.model,
            input_tokens=group.input_tokens,
            cached_tokens=group.cached_tokens,
            output_tokens=group.output_tokens,
            price=group.price,
        )
        if isinstance(cost, UnknownReason):
            unknown[cost] = unknown.get(cost, 0) + group.calls
        else:
            known += cost
            priced += group.calls
            if group.price is not None:
                price_ids.add(group.price.price_id)
    unknown_calls = sum(unknown.values())
    return MonthlySpend(
        month=month,
        window_start=month.start,
        window_end=month.end,
        coverage=coverage,
        calls_total=total,
        calls_reported=reported,
        calls_unavailable=unavailable,
        calls_no_response=no_response,
        calls_not_sent=not_sent,
        priced_calls=priced,
        unknown_calls=unknown_calls,
        unknown_by_reason=tuple(sorted(unknown.items(), key=lambda item: item[0].value)),
        known_cost_usd=known,
        price_ids_used=tuple(sorted(price_ids)),
        fx_rate_id=None if fx is None else fx.rate_id,
        known_cost_krw=None if fx is None else known * fx.krw_per_usd,
    )


# ------------------------------------------------------------------- health


class LedgerHealthState(str, Enum):
    OK = "OK"
    DEGRADED = "DEGRADED"  # at least one write failed since this process started


@dataclass(frozen=True, slots=True)
class LedgerHealth:
    """What this process knows about its own ledger writes.

    In-process counters: they restart from zero with the process, and a write that failed
    before a crash is not remembered. `DEGRADED` is sticky for the process's life because
    a lost record does not heal — every month containing it stays a lower bound.
    """

    state: LedgerHealthState
    failed_writes: int
    conflicts: int
    last_success_at: datetime | None
    last_failure_at: datetime | None


class LedgerHealthTracker:
    """Thread-safe counters behind `LedgerHealth`. Never raises."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._failed = 0
        self._conflicts = 0
        self._last_success: datetime | None = None
        self._last_failure: datetime | None = None

    def success(self) -> None:
        with self._lock:
            self._last_success = datetime.now(timezone.utc)

    def failure(self) -> None:
        with self._lock:
            self._failed += 1
            self._last_failure = datetime.now(timezone.utc)

    def conflict(self) -> None:
        """A different record already holds this `call_id`: the new one was not stored."""
        with self._lock:
            self._conflicts += 1
            self._failed += 1
            self._last_failure = datetime.now(timezone.utc)

    def snapshot(self) -> LedgerHealth:
        with self._lock:
            degraded = self._failed > 0
            return LedgerHealth(
                state=LedgerHealthState.DEGRADED if degraded else LedgerHealthState.OK,
                failed_writes=self._failed,
                conflicts=self._conflicts,
                last_success_at=self._last_success,
                last_failure_at=self._last_failure,
            )


# --------------------------------------------------------------- the seam


@runtime_checkable
class UsageLedgerReader(Protocol):
    """What a future BudgetGuard (M11-4) may ask. Read-only; reserves and blocks nothing.

    `monthly_spend` raises if the ledger cannot be read; a caller must not read an error as
    "nothing was spent". `write_health` says whether this process has lost writes — which
    makes every figure `monthly_spend` returns a lower bound.
    """

    def monthly_spend(self, month: CalendarMonth) -> MonthlySpend: ...

    def write_health(self) -> LedgerHealth: ...
