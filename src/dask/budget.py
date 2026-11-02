"""Monthly budget policy — pure core (M11-4 S2, ADR-023 revision 3, Proposed).

Standard library plus two sibling modules that are themselves pure (`dask.usage`,
`dask.usage_ledger`). No I/O, no PostgreSQL, no provider SDK, no clock: every function takes
the instant it needs. The PostgreSQL guard (S5), the wiring (S9) and the report (S10) are made of
this module's decisions plus the facts they read; nothing here reads a fact itself.

What it decides
---------------
* **What a call may cost** (`quote_reservation`): prompt bytes + overhead as input tokens, the
  adapter's `max_output_tokens` as output tokens, the head price version's two rates.
* **What a month has cost** (`month_spend`): `max(external, internal prefix) + internal after the
  checkpoint` — one source per instant, never both (ADR-023 §3.4).
* **Whether a call is admitted** (`decide`): the §3.7 reasons in §3.7 order, for the state the
  guard is in, with the readiness of the whole guard reported beside the verdict.
* **What state the guard is in** (`resolve_state`, `shadow_window_start`): the configured mode and
  the epochs that were written to the database give `OFF`, `SHADOW`, `ENFORCE` or
  `SHADOW_EXPIRED` (§3.6).

Money never rounds down
-----------------------
Every amount is a `Decimal` computed under a 60-digit context that rounds **toward +infinity**, so
a value that cannot be written exactly is written above itself, never below. The one place an
amount has to fit a column — the reservation, stored as `NUMERIC(20,10)` — is rounded **up** to
that scale here (`round_up_usd`), so the database never rounds it for us (PostgreSQL rounds to
nearest, which can round down). The budget comparison is done in KRW by multiplying, never by
dividing the limit into USD. A float, a string, a bool or a non-finite number is refused, not
coerced.

Time
----
A call belongs to the Asia/Seoul calendar month **in which it started** (`month_of`), whenever it
ends. Windows are closed on the safe side: an age of exactly the limit is already over it.

`SHADOW_EXPIRED` is not `ENFORCE`
---------------------------------
When the SHADOW window ends the guard does not become `ENFORCE`; it becomes `SHADOW_EXPIRED`,
applies the ENFORCE rules (a paid call is blocked unless the guard is ready) and says so. No text
this module produces calls a guard that is not ready "ready", or a `SHADOW_EXPIRED` guard
"ENFORCE" (`status_line`, `startup_message`).
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import (
    ROUND_CEILING,
    ROUND_FLOOR,
    Context,
    Decimal,
    DivisionByZero,
    InvalidOperation,
    Overflow,
    localcontext,
)
from enum import Enum
from typing import Any, Protocol, runtime_checkable

from dask.errors import FailedComponent, SystemFailure
from dask.usage import VERIFIED_SERVICE_TIERS, UsagePurpose, bind_call, new_call_id, sanitize_model_name
from dask.usage_ledger import CalendarMonth, PriceVersion, UnknownReason, call_cost_usd

__all__ = [
    "ALLOWED_SERVICE_TIERS",
    "BUDGET_ASSUMPTION_SET",
    "USD_SCALE",
    "AdmissionDecision",
    "AssumptionEvidence",
    "BlockReason",
    "BudgetBlocked",
    "BudgetConfig",
    "BudgetGuardedLLM",
    "BudgetReserver",
    "BudgetVerdict",
    "CallSpend",
    "Checkpoint",
    "CheckGroup",
    "CheckpointSelection",
    "EpochFact",
    "GuardFacts",
    "GuardMode",
    "GuardState",
    "GuardWarning",
    "IgnoredObservation",
    "Invariant",
    "LedgerFacts",
    "MonthSpend",
    "Observation",
    "ObservationIssue",
    "PriceFacts",
    "ReservationQuote",
    "SpendBasis",
    "SpendRecord",
    "StartupMessage",
    "call_spend",
    "config_fingerprint",
    "continuity_start",
    "decide",
    "effective_krw_per_usd",
    "month_of",
    "month_ordinal",
    "month_spend",
    "quote_reservation",
    "resolve_state",
    "round_up_usd",
    "select_checkpoint",
    "shadow_window_end",
    "shadow_window_start",
    "startup_message",
    "status_line",
    "validate_observation",
    "within_budget",
]

# The version of the assumptions the reservation formula rests on (ADR-023 §3.3.2). A price row
# attests a version; changing the formula or an assumption changes this string, and every earlier
# attestation stops counting until the operator attests again.
BUDGET_ASSUMPTION_SET = "budget-assumptions-v1"

# Service tiers whose pricing the guard has verified (ADR-023 §3.3.1). Everything else — `auto`, an
# unspecified tier, `flex`, `scale`, `priority`, `fast`, a response without the field — is unverified.
ALLOWED_SERVICE_TIERS = VERIFIED_SERVICE_TIERS  # one definition, shared with what the usage wrapper verifies

SERVICE_TIER_POLICIES = frozenset({"PINNED_DEFAULT", "PROJECT_ATTESTED_DEFAULT"})
REGIONAL_PROCESSING = frozenset({"NONE", "UPLIFT_ACCEPTED"})

USD_SCALE = Decimal("1E-10")  # llm_price_versions / the reservation column: NUMERIC(20,10)
_USD_CEILING = Decimal(10) ** 10  # NUMERIC(20,10) holds 10 integer digits
_PER_MILLION = Decimal(1_000_000)

_TRAPS = [InvalidOperation, DivisionByZero, Overflow]
# Both contexts are wide enough that the sums and products here are exact; the rounding direction
# only matters if a caller feeds in more digits than that, and then it is the safe one.
_UP = Context(prec=60, rounding=ROUND_CEILING, traps=_TRAPS)
_DOWN = Context(prec=60, rounding=ROUND_FLOOR, traps=_TRAPS)


# ----------------------------------------------------------------------------- validation


def _decimal(value: Any, name: str, *, positive: bool = False) -> Decimal:
    """A finite `Decimal` (or int) that is not negative — and not zero if `positive`."""
    if isinstance(value, bool) or not isinstance(value, (Decimal, int)):
        raise TypeError(f"{name} must be a Decimal or int (a float or str would hide rounding)")
    number = Decimal(value)
    if not number.is_finite():
        raise ValueError(f"{name} must be finite")
    if number < 0 or (positive and number == 0):
        raise ValueError(f"{name} must be {'positive' if positive else 'not negative'}")
    return number


def _integer(value: Any, name: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int")
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    return value


def _instant(value: Any, name: str) -> datetime:
    if not isinstance(value, datetime):
        raise TypeError(f"{name} must be a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value


# ----------------------------------------------------------------------------- configuration


@dataclass(frozen=True, slots=True)
class BudgetConfig:
    """The numbers the policy needs. Defaults are the values ADR-023 states or proposes.

    Three fields have no default because a wrong guess is worse than a refusal to start: the
    exchange-rate ceiling, the adapter's output cap, and what an unreserved call of unknown cost
    is charged (never zero: an unknown cost is not a free one).
    """

    krw_per_usd_ceiling: Decimal
    max_output_tokens: int
    unknown_call_penalty_usd: Decimal
    monthly_budget_krw: Decimal = Decimal(5000)
    usable_ratio: Decimal = Decimal("0.9")
    input_overhead_tokens: int = 256
    max_prompt_bytes: int = 64 * 1024
    shadow_max_days: int = 7
    observation_settle_hours: int = 24
    reconciliation_warn_days: int = 10
    reconciliation_block_days: int = 14
    price_max_age_days: int = 35
    assumption_max_age_days: int = 35
    provider_timeout_seconds: int = 60
    grace_seconds: int = 30

    def __post_init__(self) -> None:
        _decimal(self.krw_per_usd_ceiling, "krw_per_usd_ceiling", positive=True)
        _decimal(self.unknown_call_penalty_usd, "unknown_call_penalty_usd", positive=True)
        _decimal(self.monthly_budget_krw, "monthly_budget_krw")  # 0 is allowed: it blocks every paid call
        ratio = _decimal(self.usable_ratio, "usable_ratio", positive=True)
        if ratio > 1:
            raise ValueError("usable_ratio must not exceed 1")
        _integer(self.max_output_tokens, "max_output_tokens", minimum=1)
        _integer(self.input_overhead_tokens, "input_overhead_tokens")
        _integer(self.max_prompt_bytes, "max_prompt_bytes", minimum=1)
        _integer(self.shadow_max_days, "shadow_max_days", minimum=1)
        _integer(self.observation_settle_hours, "observation_settle_hours", minimum=1)
        warn = _integer(self.reconciliation_warn_days, "reconciliation_warn_days", minimum=1)
        block = _integer(self.reconciliation_block_days, "reconciliation_block_days", minimum=1)
        if block <= warn:
            raise ValueError("reconciliation_block_days must be greater than reconciliation_warn_days")
        _integer(self.price_max_age_days, "price_max_age_days", minimum=1)
        _integer(self.assumption_max_age_days, "assumption_max_age_days", minimum=1)
        _integer(self.provider_timeout_seconds, "provider_timeout_seconds", minimum=1)
        _integer(self.grace_seconds, "grace_seconds")

    @property
    def usable_limit_krw(self) -> Decimal:
        """What may be spent in a month. Rounded down, so the limit is never read as larger."""
        with localcontext(_DOWN):
            return Decimal(self.monthly_budget_krw) * Decimal(self.usable_ratio)

    @property
    def provider_wait(self) -> timedelta:
        """How long after a call starts it may still be in flight (ADR-023 §3.4 V-4, §3.8 TTL)."""
        return timedelta(seconds=self.provider_timeout_seconds + self.grace_seconds)


def effective_krw_per_usd(config: BudgetConfig, registered: Decimal | None = None) -> Decimal:
    """The configured ceiling, or the month's registered rate if that is higher (ADR-023 §3.2)."""
    if registered is None:
        return Decimal(config.krw_per_usd_ceiling)
    return max(Decimal(config.krw_per_usd_ceiling), _decimal(registered, "registered rate", positive=True))


# ------------------------------------------------------------------------------ calendar


def month_of(occurred_at: datetime) -> CalendarMonth:
    """The Asia/Seoul month a call belongs to: the one it **started** in, however late it ends."""
    return CalendarMonth.containing(_instant(occurred_at, "occurred_at"))


def month_ordinal(month: CalendarMonth) -> int:
    """A month as one integer (months since year 0), e.g. for the advisory-lock key."""
    return month.year * 12 + (month.month - 1)


# ------------------------------------------------------------------------- the reservation


def round_up_usd(value: Decimal) -> Decimal:
    """Round a USD amount **up** to the `NUMERIC(20,10)` scale it will be stored in.

    The database rounds to nearest, which can round down; rounding up here means the stored
    reservation is never below the exact one, and the database has nothing left to round.
    """
    amount = _decimal(value, "amount")
    with localcontext(_UP):
        rounded = amount.quantize(USD_SCALE, rounding=ROUND_CEILING)
    if rounded >= _USD_CEILING:
        raise ValueError("amount does not fit NUMERIC(20,10)")
    return rounded


@dataclass(frozen=True, slots=True)
class ReservationQuote:
    """What one call is reserved at. The bounds are stored beside it: they are what the
    invariants of ADR-023 §3.3.2 compare the provider's reported tokens with."""

    month: CalendarMonth
    occurred_at: datetime
    purpose: UsagePurpose
    model: str
    price_id: str
    input_bound_tokens: int
    output_bound_tokens: int
    reserved_usd: Decimal


def quote_reservation(
    *,
    occurred_at: datetime,
    purpose: UsagePurpose,
    prompt_bytes: int,
    price: PriceVersion,
    config: BudgetConfig,
) -> ReservationQuote:
    """Worst-case cost of one call: UTF-8 bytes + overhead as input tokens (a token is at least one
    byte), `max_output_tokens` as output tokens, every input token at the full input rate."""
    month = month_of(occurred_at)
    size = _integer(prompt_bytes, "prompt_bytes")
    input_rate = _decimal(price.input_usd_per_mtok, "input rate")
    output_rate = _decimal(price.output_usd_per_mtok, "output rate")
    input_bound = size + config.input_overhead_tokens
    with localcontext(_UP):
        exact = (
            Decimal(input_bound) * input_rate + Decimal(config.max_output_tokens) * output_rate
        ) / _PER_MILLION
    return ReservationQuote(
        month=month,
        occurred_at=occurred_at,
        purpose=purpose,
        model=price.model,
        price_id=price.price_id,
        input_bound_tokens=input_bound,
        output_bound_tokens=config.max_output_tokens,
        reserved_usd=round_up_usd(exact),
    )


# ---------------------------------------------------------------------- what a call cost


class SpendBasis(str, Enum):
    ACTUAL = "ACTUAL"  # the provider's reported tokens, priced
    RESERVED = "RESERVED"  # unsettled or unknown: the reservation stands in, at its worst case
    UNRESERVED_PENALTY = "UNRESERVED_PENALTY"  # no reservation, cost unknown: the configured charge


@dataclass(frozen=True, slots=True)
class LedgerFacts:
    """The part of a ledger row (and its price version) that decides what a call cost."""

    usage_status: str
    model: str | None
    input_tokens: int | None
    cached_tokens: int | None
    output_tokens: int | None
    price: PriceVersion | None


@dataclass(frozen=True, slots=True)
class CallSpend:
    amount_usd: Decimal
    basis: SpendBasis
    overrun: bool = False  # the actual cost exceeded the reservation: a defect signal


def call_spend(
    *, reserved_usd: Decimal | None, ledger: LedgerFacts | None, config: BudgetConfig
) -> CallSpend:
    """`I(call)` of ADR-023 §3.2.

    A priced, reported call costs what it cost (not the reservation: settling frees headroom, and
    not the smaller of the two: an under-estimated reservation must show). Anything the ledger
    cannot price stays at its reservation. Without a reservation an unknown cost is charged the
    configured penalty — never zero.
    """
    reserved = None if reserved_usd is None else _decimal(reserved_usd, "reserved_usd")
    if reserved is None and ledger is None:
        raise ValueError("a call needs a reservation, a ledger row, or both")
    if ledger is not None:
        with localcontext(_UP):
            cost = call_cost_usd(
                usage_status=ledger.usage_status,
                model=ledger.model,
                input_tokens=ledger.input_tokens,
                cached_tokens=ledger.cached_tokens,
                output_tokens=ledger.output_tokens,
                price=ledger.price,
            )
        if not isinstance(cost, UnknownReason):
            return CallSpend(cost, SpendBasis.ACTUAL, overrun=reserved is not None and cost > reserved)
    if reserved is not None:
        return CallSpend(reserved, SpendBasis.RESERVED)
    return CallSpend(Decimal(config.unknown_call_penalty_usd), SpendBasis.UNRESERVED_PENALTY)


# ------------------------------------------------------------ checkpoints (observations)


class ObservationIssue(str, Enum):
    """Why an external observation is ignored (ADR-023 §3.4 V-1..V-7). An ignored one is as if absent."""

    V1_CUTOFF_OUTSIDE_MONTH = "V1_CUTOFF_OUTSIDE_MONTH"
    V2_NOT_SETTLED = "V2_NOT_SETTLED"
    V3_KEY_NOT_ATTESTED = "V3_KEY_NOT_ATTESTED"
    V4_NO_CONTINUITY = "V4_NO_CONTINUITY"
    V4_BEFORE_CONTINUITY = "V4_BEFORE_CONTINUITY"
    V5_DUPLICATE_CUTOFF = "V5_DUPLICATE_CUTOFF"
    # M11-4 R2 (review F-C). `observed_at` is the operator's claim of when the provider's figure was read; the
    # database's own clock decides whether the claim can be true.
    V6_OBSERVED_IN_FUTURE = "V6_OBSERVED_IN_FUTURE"  # the claim is later than the database's now
    V7_OBSERVED_AFTER_ENTRY = "V7_OBSERVED_AFTER_ENTRY"  # the claim is later than the row's own `entered_at`


@dataclass(frozen=True, slots=True)
class Observation:
    """The provider's own figure for `[month start, cutoff_at)`, read at `observed_at`.

    Every call that **started before** `cutoff_at` is inside `external_spend_usd`; every call that
    starts at or after it is the guard's to count.

    Three instants, three meanings. `cutoff_at` is the end of the interval the figure covers (a fact about the
    provider's data). `observed_at` is when the operator says the figure was read (a **claim**: nothing can show it
    was not read earlier, so it can only be refused when it cannot be true). `entered_at` is when the database
    recorded the row (a **fact**, the database's own clock): a figure cannot have been read after it was written
    down, nor after the database's present. The entry time proves the claim *can* be true; it does not prove how
    much of the provider's usage the figure covers.
    """

    observation_id: str
    month: CalendarMonth
    cutoff_at: datetime
    external_spend_usd: Decimal
    observed_at: datetime
    key_scope_attested: bool
    entered_at: datetime

    def __post_init__(self) -> None:
        if not isinstance(self.observation_id, str) or not self.observation_id:
            raise ValueError("observation_id must be a non-empty string")
        if not isinstance(self.month, CalendarMonth):
            raise TypeError("month must be a CalendarMonth")
        _instant(self.cutoff_at, "cutoff_at")
        _instant(self.observed_at, "observed_at")
        _instant(self.entered_at, "entered_at")
        _decimal(self.external_spend_usd, "external_spend_usd")
        if not isinstance(self.key_scope_attested, bool):
            raise TypeError("key_scope_attested must be a bool")


@dataclass(frozen=True, slots=True)
class Checkpoint:
    month: CalendarMonth
    cutoff_at: datetime
    external_spend_usd: Decimal
    observation_id: str


@dataclass(frozen=True, slots=True)
class IgnoredObservation:
    observation_id: str
    issues: tuple[ObservationIssue, ...]


@dataclass(frozen=True, slots=True)
class CheckpointSelection:
    checkpoint: Checkpoint | None
    ignored: tuple[IgnoredObservation, ...]


def validate_observation(
    observation: Observation,
    *,
    month: CalendarMonth,
    continuity_start: datetime | None,
    config: BudgetConfig,
    now: datetime,
) -> tuple[ObservationIssue, ...]:
    """V-1..V-4, V-6 and V-7 for one observation (V-5 needs the others: `select_checkpoint`).

    `now` is the **database's** present instant, never the process's. V-6 and V-7 are inclusive on the
    valid side: a figure read exactly now, or exactly when it was entered, is valid.
    """
    issues: list[ObservationIssue] = []
    now = _instant(now, "now")
    cutoff = observation.cutoff_at
    if observation.month != month or not (month.start < cutoff < month.end):
        issues.append(ObservationIssue.V1_CUTOFF_OUTSIDE_MONTH)
    if observation.observed_at - cutoff < timedelta(hours=config.observation_settle_hours):
        issues.append(ObservationIssue.V2_NOT_SETTLED)
    if not observation.key_scope_attested:
        issues.append(ObservationIssue.V3_KEY_NOT_ATTESTED)
    if continuity_start is None:
        issues.append(ObservationIssue.V4_NO_CONTINUITY)
    elif cutoff < _instant(continuity_start, "continuity_start") + config.provider_wait:
        issues.append(ObservationIssue.V4_BEFORE_CONTINUITY)
    if observation.observed_at > now:
        issues.append(ObservationIssue.V6_OBSERVED_IN_FUTURE)
    if observation.observed_at > observation.entered_at:
        issues.append(ObservationIssue.V7_OBSERVED_AFTER_ENTRY)
    return tuple(issues)


def select_checkpoint(
    observations: Iterable[Observation],
    *,
    month: CalendarMonth,
    continuity_start: datetime | None,
    config: BudgetConfig,
    now: datetime,
) -> CheckpointSelection:
    """The valid observation of `month` with the latest cutoff; every other one, with its reasons."""
    mine = sorted(
        (o for o in observations if o.month == month), key=lambda o: (o.cutoff_at, o.observation_id)
    )
    seen: set[datetime] = set()
    valid: list[Observation] = []
    ignored: list[IgnoredObservation] = []
    for observation in mine:
        issues = list(
            validate_observation(
                observation, month=month, continuity_start=continuity_start, config=config, now=now
            )
        )
        if observation.cutoff_at in seen:
            issues.append(ObservationIssue.V5_DUPLICATE_CUTOFF)
        seen.add(observation.cutoff_at)
        if issues:
            ignored.append(IgnoredObservation(observation.observation_id, tuple(issues)))
        else:
            valid.append(observation)
    if not valid:
        return CheckpointSelection(None, tuple(ignored))
    best = max(valid, key=lambda o: o.cutoff_at)
    return CheckpointSelection(
        Checkpoint(month, best.cutoff_at, Decimal(best.external_spend_usd), best.observation_id),
        tuple(ignored),
    )


# --------------------------------------------------------------------------- month spend


@dataclass(frozen=True, slots=True)
class SpendRecord:
    occurred_at: datetime
    spend: CallSpend


@dataclass(frozen=True, slots=True)
class MonthSpend:
    """`Spend(M) = P + G` of ADR-023 §3.4. `total_usd` is an upper bound, not an invoice."""

    month: CalendarMonth
    checkpoint: Checkpoint | None
    internal_prefix_usd: Decimal  # what the guard's own rows say about [month start, cutoff)
    prefix_usd: Decimal  # P: max(external, internal prefix), or 0 without a checkpoint
    after_usd: Decimal  # G: calls that started at or after the cutoff
    total_usd: Decimal
    external_exceeds_internal: bool  # spend the guard did not see: a bypass signal
    calls: int
    overruns: int
    by_basis: tuple[tuple[SpendBasis, int], ...]


def month_spend(
    month: CalendarMonth,
    records: Iterable[SpendRecord],
    *,
    checkpoint: Checkpoint | None = None,
) -> MonthSpend:
    """Fold a month's calls and (optionally) its checkpoint into one upper bound.

    Before the cutoff only one source counts — the larger of the provider's figure and the guard's
    own sum — so nothing is counted twice and an observation can raise the figure but never lower
    it. At and after the cutoff only the guard's rows count. A call is placed by the instant it
    started; one that started outside `month` is a caller bug and raises.
    """
    if checkpoint is not None:
        if checkpoint.month != month or not (month.start < checkpoint.cutoff_at < month.end):
            raise ValueError("the checkpoint does not belong to this month")
    cutoff = None if checkpoint is None else checkpoint.cutoff_at
    prefix = Decimal(0)
    after = Decimal(0)
    count = overruns = 0
    basis: dict[SpendBasis, int] = {}
    with localcontext(_UP):
        for record in records:
            if month_of(record.occurred_at) != month:
                raise ValueError("a call that started outside the month was passed for the month")
            amount = _decimal(record.spend.amount_usd, "call amount")
            if cutoff is not None and record.occurred_at < cutoff:
                prefix += amount
            else:
                after += amount
            count += 1
            overruns += 1 if record.spend.overrun else 0
            basis[record.spend.basis] = basis.get(record.spend.basis, 0) + 1
        if checkpoint is None:
            counted_prefix, exceeds = Decimal(0), False
        else:
            external = Decimal(checkpoint.external_spend_usd)
            counted_prefix = max(external, prefix)
            exceeds = external > prefix
        total = counted_prefix + after
    return MonthSpend(
        month=month,
        checkpoint=checkpoint,
        internal_prefix_usd=prefix,
        prefix_usd=counted_prefix,
        after_usd=after,
        total_usd=total,
        external_exceeds_internal=exceeds,
        calls=count,
        overruns=overruns,
        by_basis=tuple(sorted(basis.items(), key=lambda item: item[0].value)),
    )


# ------------------------------------------------------------------------- the budget test


@dataclass(frozen=True, slots=True)
class BudgetVerdict:
    projected_usd: Decimal
    projected_krw: Decimal
    limit_krw: Decimal
    remaining_krw: Decimal  # negative when the call would not fit
    fits: bool


def within_budget(
    *,
    spent_usd: Decimal,
    reserved_usd: Decimal,
    config: BudgetConfig,
    registered_krw_per_usd: Decimal | None = None,
) -> BudgetVerdict:
    """Does `spent + reserved` fit the month's usable limit? Equal fits; one unit more does not.

    The comparison is in KRW and multiplies (USD x rate) instead of dividing the limit into USD,
    so no division can round the limit upward.
    """
    spent = _decimal(spent_usd, "spent_usd")
    reserved = _decimal(reserved_usd, "reserved_usd")
    rate = effective_krw_per_usd(config, registered_krw_per_usd)
    limit = config.usable_limit_krw
    with localcontext(_UP):
        projected_usd = spent + reserved
        projected_krw = projected_usd * rate
        remaining = limit - projected_krw
    return BudgetVerdict(projected_usd, projected_krw, limit, remaining, projected_krw <= limit)


# --------------------------------------------------------------------- guard state (§3.6)


class GuardMode(str, Enum):
    """What the operator configured. Written to the epoch row at every start."""

    OFF = "OFF"
    SHADOW = "SHADOW"
    ENFORCE = "ENFORCE"


class GuardState(str, Enum):
    """What the guard is, derived from the mode and the epochs."""

    OFF = "OFF"
    SHADOW = "SHADOW"
    ENFORCE = "ENFORCE"
    SHADOW_EXPIRED = "SHADOW_EXPIRED"


@dataclass(frozen=True, slots=True)
class EpochFact:
    """One process start, as the epoch table records it."""

    started_at: datetime
    mode: GuardMode
    ledger_enabled: bool

    def __post_init__(self) -> None:
        _instant(self.started_at, "started_at")
        if not isinstance(self.mode, GuardMode):
            raise TypeError("mode must be a GuardMode")
        if not isinstance(self.ledger_enabled, bool):
            raise TypeError("ledger_enabled must be a bool")


def _current_run(epochs: Iterable[EpochFact]) -> list[EpochFact]:
    """The trailing run of epochs with the guard and the ledger both on (ADR-023 D-2)."""
    run: list[EpochFact] = []
    for epoch in reversed(sorted(epochs, key=lambda e: e.started_at)):
        if epoch.mode is GuardMode.OFF or not epoch.ledger_enabled:
            break
        run.append(epoch)
    run.reverse()
    return run


def continuity_start(epochs: Iterable[EpochFact]) -> datetime | None:
    """`C`: when the current unbroken run of guarded, ledgered epochs began."""
    run = _current_run(epochs)
    return run[0].started_at if run else None


def shadow_window_start(epochs: Iterable[EpochFact]) -> datetime | None:
    """When the one SHADOW window of the current run opened, or `None` if it never did.

    The window is opened only by a run that **begins** in SHADOW, and it is measured from that
    first epoch for good: moving to ENFORCE and back to SHADOW later does not open a new one. A run
    that began in ENFORCE never had a window, so a SHADOW epoch after it is expired at once —
    otherwise dropping to SHADOW would be a way to switch the limit off for another week.
    """
    run = _current_run(epochs)
    if run and run[0].mode is GuardMode.SHADOW:
        return run[0].started_at
    return None


def shadow_window_end(window_start: datetime, config: BudgetConfig) -> datetime:
    return _instant(window_start, "window_start") + timedelta(days=config.shadow_max_days)


def resolve_state(
    mode: GuardMode,
    *,
    window_start: datetime | None,
    now: datetime,
    config: BudgetConfig,
) -> GuardState:
    """The state the guard is in. Expiry is a state of its own, never `ENFORCE`.

    `SHADOW` with no window start is expired: the epoch was supposed to be written before this is
    asked, and a guard that cannot show when its window opened has no window to be inside.
    """
    if not isinstance(mode, GuardMode):
        raise TypeError("mode must be a GuardMode")
    _instant(now, "now")
    if mode is GuardMode.OFF:
        return GuardState.OFF
    if mode is GuardMode.ENFORCE:
        return GuardState.ENFORCE
    if window_start is None:
        return GuardState.SHADOW_EXPIRED
    if now >= shadow_window_end(window_start, config):  # exactly N days is already over
        return GuardState.SHADOW_EXPIRED
    return GuardState.SHADOW


# ----------------------------------------------------------------------- facts and verdicts


class BlockReason(str, Enum):
    """Why a call is blocked (or, in SHADOW, would be). Declaration order is the ADR-023 §3.7 order."""

    PROMPT_TOO_LARGE = "PROMPT_TOO_LARGE"
    PRICE_MISSING = "PRICE_MISSING"
    PRICE_STALE = "PRICE_STALE"
    ASSUMPTION_UNVERIFIED = "ASSUMPTION_UNVERIFIED"
    ASSUMPTION_STALE = "ASSUMPTION_STALE"
    ASSUMPTION_VIOLATED = "ASSUMPTION_VIOLATED"
    COVERAGE_GAP = "COVERAGE_GAP"
    BYPASS_SUSPECTED = "BYPASS_SUSPECTED"
    RECONCILIATION_STALE = "RECONCILIATION_STALE"
    BUDGET_EXHAUSTED = "BUDGET_EXHAUSTED"
    GUARD_UNAVAILABLE = "GUARD_UNAVAILABLE"  # the facts could not be read at all
    # A log headline, never in `reasons`: SHADOW_EXPIRED and not ready.
    SHADOW_EXPIRED_NOT_READY = "SHADOW_EXPIRED_NOT_READY"


class CheckGroup(str, Enum):
    """The groups of ADR-023 §3.7 checks, so that a stage of the implementation can say which it applies.

    `CORE` is what a reservation cannot do without: the prompt is not over the size limit, a price
    exists and is current, and this call's reservation fits what is left of the month. The other two
    arrive with their own stages (S6: the attestation and the invariants; S7: coverage, bypass and
    reconciliation). A decision made with fewer than all three says so (`AdmissionDecision.complete`)
    and is **never** `ready`: a guard that has not looked at the attestation has not shown that it
    is fit to enforce anything.
    """

    CORE = "CORE"
    ASSUMPTIONS = "ASSUMPTIONS"
    CONTINUITY = "CONTINUITY"


ALL_CHECKS = frozenset(CheckGroup)


class GuardWarning(str, Enum):
    RECONCILIATION_DUE = "RECONCILIATION_DUE"
    SHADOW_EXPIRED_UNCONFIRMED = "SHADOW_EXPIRED_UNCONFIRMED"
    # What is left of the month would not cover the largest call a prompt may be. Smaller calls
    # are still served; this is a notice, not a block and not a reason the guard is not ready.
    LOW_HEADROOM = "LOW_HEADROOM"


class Invariant(str, Enum):
    """ADR-023 §3.3.2: the assumptions a reserved call is checked against after it ends."""

    I1_INPUT_ABOVE_BOUND = "I1_INPUT_ABOVE_BOUND"
    I2_OUTPUT_ABOVE_BOUND = "I2_OUTPUT_ABOVE_BOUND"
    I3_SERVICE_TIER_NOT_VERIFIED = "I3_SERVICE_TIER_NOT_VERIFIED"
    # ADR-023 P-21: a response linked to a reservation was not verified — its tier or its model is
    # not what was priced, or the ledger row carries no verdict at all (never verified).
    I4_RESPONSE_NOT_VERIFIED = "I4_RESPONSE_NOT_VERIFIED"


@dataclass(frozen=True, slots=True)
class AssumptionEvidence:
    """The attestation carried by a price-version row (ADR-023 §3.3.2)."""

    assumption_set: str
    service_tier_policy: str
    dedicated_key_attested: bool
    regional_processing: str
    checked_at: datetime


@dataclass(frozen=True, slots=True)
class PriceFacts:
    price: PriceVersion
    source_checked_at: datetime
    assumption: AssumptionEvidence | None = None


@dataclass(frozen=True, slots=True)
class GuardFacts:
    """Everything one decision reads, already fetched. The decision does no I/O."""

    now: datetime
    occurred_at: datetime
    purpose: UsagePurpose
    model: str
    prompt_bytes: int
    spend: MonthSpend
    price: PriceFacts | None = None
    registered_krw_per_usd: Decimal | None = None
    continuity_start: datetime | None = None
    unreserved_rows_since_checkpoint: int = 0
    violated_invariants: tuple[Invariant, ...] = ()
    # The `ServiceTierPolicy` value of the adapter that will send the call (ADR-023 §3.3.1 item 7e).
    # `None` means the caller did not say, and nothing is compared; a guard that knows its adapter sets it.
    adapter_service_tier_policy: str | None = None

    def __post_init__(self) -> None:
        _instant(self.now, "now")
        if month_of(self.occurred_at) != self.spend.month:
            raise ValueError("the spend is for a different month than the call started in")
        _integer(self.prompt_bytes, "prompt_bytes")
        _integer(self.unreserved_rows_since_checkpoint, "unreserved_rows_since_checkpoint")
        if self.price is not None and self.price.price.model != self.model:
            raise ValueError("the price is for a different model")


@dataclass(frozen=True, slots=True)
class _Evaluation:
    reasons: tuple[BlockReason, ...]
    warnings: tuple[GuardWarning, ...]
    quote: ReservationQuote | None
    verdict: BudgetVerdict | None


def _assumption_reasons(
    facts: GuardFacts, evidence: AssumptionEvidence | None, config: BudgetConfig
) -> list[BlockReason]:
    if (
        evidence is None
        or evidence.assumption_set != BUDGET_ASSUMPTION_SET
        or evidence.service_tier_policy not in SERVICE_TIER_POLICIES
        or evidence.dedicated_key_attested is not True
        or evidence.regional_processing not in REGIONAL_PROCESSING
    ):
        return [BlockReason.ASSUMPTION_UNVERIFIED]
    checked_at = _instant(evidence.checked_at, "checked_at")
    if checked_at > facts.now:
        # Checked in the future: not something anyone could have seen. The adapter's own attestation is
        # refused for the same reason (§3.3.1 item 7b); an evidence row that cannot be true is no evidence.
        return [BlockReason.ASSUMPTION_UNVERIFIED]
    if (
        facts.adapter_service_tier_policy is not None
        and facts.adapter_service_tier_policy != evidence.service_tier_policy
    ):
        # The row attests a different way of reaching the standard tier than the adapter uses.
        return [BlockReason.ASSUMPTION_UNVERIFIED]
    reasons: list[BlockReason] = []
    if facts.now - checked_at >= timedelta(days=config.assumption_max_age_days):
        reasons.append(BlockReason.ASSUMPTION_STALE)
    if facts.violated_invariants:
        reasons.append(BlockReason.ASSUMPTION_VIOLATED)
    return reasons


def _evaluate(
    facts: GuardFacts,
    config: BudgetConfig,
    *,
    prompt_bytes: int,
    check_budget: bool = True,
    checks: frozenset[CheckGroup] = ALL_CHECKS,
) -> _Evaluation:
    """Every §3.7 check that can run, in §3.7 order. A check that needs a missing input is skipped.

    `check_budget=False` leaves out the one check that depends on how big *this call* is — the
    reservation against what is left of the month — which is what readiness must not depend on.
    """
    reasons: list[BlockReason] = []
    warnings: list[GuardWarning] = []
    month = facts.spend.month

    oversized = prompt_bytes > config.max_prompt_bytes
    if oversized:
        reasons.append(BlockReason.PROMPT_TOO_LARGE)

    price = facts.price
    if price is None:
        reasons.append(BlockReason.PRICE_MISSING)
    else:
        if facts.now - _instant(price.source_checked_at, "source_checked_at") >= timedelta(
            days=config.price_max_age_days
        ):
            reasons.append(BlockReason.PRICE_STALE)
        if CheckGroup.ASSUMPTIONS in checks:
            reasons.extend(_assumption_reasons(facts, price.assumption, config))

    if CheckGroup.CONTINUITY in checks:
        checkpoint = facts.spend.checkpoint
        covered = checkpoint is not None or (
            facts.continuity_start is not None and facts.continuity_start <= month.start
        )
        if not covered:
            reasons.append(BlockReason.COVERAGE_GAP)
        if facts.unreserved_rows_since_checkpoint > 0:
            reasons.append(BlockReason.BYPASS_SUSPECTED)
        anchor = month.start if checkpoint is None else checkpoint.cutoff_at
        age = facts.now - anchor
        if age >= timedelta(days=config.reconciliation_block_days):
            reasons.append(BlockReason.RECONCILIATION_STALE)
        elif age >= timedelta(days=config.reconciliation_warn_days):
            warnings.append(GuardWarning.RECONCILIATION_DUE)

    quote = verdict = None
    if check_budget and price is not None and not oversized:
        quote = quote_reservation(
            occurred_at=facts.occurred_at,
            purpose=facts.purpose,
            prompt_bytes=prompt_bytes,
            price=price.price,
            config=config,
        )
        verdict = within_budget(
            spent_usd=facts.spend.total_usd,
            reserved_usd=quote.reserved_usd,
            config=config,
            registered_krw_per_usd=facts.registered_krw_per_usd,
        )
        if not verdict.fits:
            reasons.append(BlockReason.BUDGET_EXHAUSTED)
    return _Evaluation(tuple(reasons), tuple(warnings), quote, verdict)


@dataclass(frozen=True, slots=True)
class AdmissionDecision:
    """What the guard says about one call, and about itself — two separate things.

    `reasons` are why *this* call is blocked (or would be): every check, including whether this
    call's reservation fits what is left of the month. `readiness_reasons` are why the guard as a
    whole cannot enforce the limit: the same checks **except** the size-dependent budget one — a
    price, an attestation, coverage, no bypass, a recent reconciliation. `ready` is true only when
    there are none, and it is what every status text must show.

    A month that is nearly spent is not an unready guard: the guard is working, and it admits
    the calls that still fit (`LOW_HEADROOM` says the largest no longer would). An unready guard,
    on the other hand, always has reasons of its own for every call (readiness reasons are a
    subset of the per-call reasons), so in `ENFORCE` and `SHADOW_EXPIRED` it lets nothing out.
    """

    state: GuardState
    admit: bool
    ready: bool
    reasons: tuple[BlockReason, ...]
    readiness_reasons: tuple[BlockReason, ...]
    warnings: tuple[GuardWarning, ...]
    quote: ReservationQuote | None
    verdict: BudgetVerdict | None
    would_block: bool  # SHADOW only: the call went through but would have been blocked
    unreserved: bool  # SHADOW only: no reservation could be made for an admitted call
    checks: frozenset[CheckGroup] = ALL_CHECKS
    invariants: tuple[Invariant, ...] = ()  # what the facts found violated (names for the log; no values)

    @property
    def complete(self) -> bool:
        """Every group of checks was applied. Anything less is not a guard fit to be called ready."""
        return self.checks >= ALL_CHECKS

    @property
    def primary_reason(self) -> BlockReason | None:
        return self.reasons[0] if self.reasons else None

    @property
    def log_reasons(self) -> tuple[BlockReason, ...]:
        """What to log for a blocked call; an expired, unready guard is named first."""
        if self.state is GuardState.SHADOW_EXPIRED and not self.ready and self.reasons:
            return (BlockReason.SHADOW_EXPIRED_NOT_READY, *self.reasons)
        return self.reasons

    def require_admitted(self) -> ReservationQuote | None:
        """The quote if the call may go ahead; `BudgetBlocked` if not."""
        if not self.admit:
            raise BudgetBlocked(self.log_reasons, state=self.state, invariants=self.invariants)
        return self.quote


def _headroom_low(facts: GuardFacts, config: BudgetConfig) -> bool:
    """Would the largest call a prompt may be no longer fit what is left of the month?"""
    if facts.price is None:
        return False
    largest = quote_reservation(
        occurred_at=facts.occurred_at,
        purpose=facts.purpose,
        prompt_bytes=config.max_prompt_bytes,
        price=facts.price.price,
        config=config,
    )
    return not within_budget(
        spent_usd=facts.spend.total_usd,
        reserved_usd=largest.reserved_usd,
        config=config,
        registered_krw_per_usd=facts.registered_krw_per_usd,
    ).fits


def decide(
    facts: GuardFacts | None,
    config: BudgetConfig,
    *,
    state: GuardState,
    checks: frozenset[CheckGroup] = ALL_CHECKS,
) -> AdmissionDecision:
    """Admit or block one call, for the guard in `state`.

    * `OFF`: nothing is checked and nothing is reserved.
    * `SHADOW`: everything is checked and reported; the call is admitted regardless.
    * `ENFORCE` and `SHADOW_EXPIRED`: the same rule — a call is blocked for its own reasons, and
      those include every reason the guard is not ready, so an unready guard lets nothing out.
      Whether the call fits what is left of the month is the call's own question, answered with
      its own reservation: a nearly-spent month still serves the calls that fit (`LOW_HEADROOM`
      warns that the largest would not) and does not make the guard "not ready" (ADR-023 §3.6).
      The two differ in what they are called: `SHADOW_EXPIRED` stays `SHADOW_EXPIRED` whether or
      not it is ready, and is never `ENFORCE`.
    * `facts is None`: the facts could not be read. That is `GUARD_UNAVAILABLE`, which blocks
      wherever blocking is in force.

    `checks` names the groups of §3.7 checks to apply (default: all). A stage that has not built
    the rest yet may apply `{CORE}`; the decision then carries `complete=False` and `ready=False`
    whatever the facts say, because a guard that skipped checks has not shown it is ready.
    """
    if not isinstance(state, GuardState):
        raise TypeError("state must be a GuardState")
    if state is GuardState.OFF:
        return AdmissionDecision(state, True, False, (), (), (), None, None, False, False)

    warnings: tuple[GuardWarning, ...]
    if facts is None:
        reasons: tuple[BlockReason, ...] = (BlockReason.GUARD_UNAVAILABLE,)
        readiness = reasons
        quote = verdict = None
        warnings = ()
    else:
        if CheckGroup.CORE not in checks:
            raise ValueError("the CORE checks cannot be left out")
        call = _evaluate(facts, config, prompt_bytes=facts.prompt_bytes, checks=checks)
        readiness = _evaluate(facts, config, prompt_bytes=0, check_budget=False, checks=checks).reasons
        reasons, quote, verdict, warnings = call.reasons, call.quote, call.verdict, call.warnings
        if _headroom_low(facts, config):
            warnings = (*warnings, GuardWarning.LOW_HEADROOM)
    if state is GuardState.SHADOW_EXPIRED:
        warnings = (*warnings, GuardWarning.SHADOW_EXPIRED_UNCONFIRMED)

    shadow = state is GuardState.SHADOW
    return AdmissionDecision(
        state=state,
        admit=shadow or not reasons,
        ready=not readiness and frozenset(checks) >= ALL_CHECKS,
        reasons=reasons,
        readiness_reasons=readiness,
        warnings=warnings,
        quote=quote,
        verdict=verdict,
        would_block=shadow and bool(reasons),
        unreserved=shadow and quote is None,
        checks=frozenset(checks),
        invariants=(
            facts.violated_invariants
            if facts is not None and BlockReason.ASSUMPTION_VIOLATED in reasons
            else ()
        ),
    )


class BudgetBlocked(SystemFailure):
    """A paid provider call was refused before it was made.

    A `SystemFailure` for the `LLM` component, as the architecture's taxonomy has it (§31/§32): the
    API layer maps it to `BUDGET_BLOCKED` (503) ahead of the generic handler (S9). The message is
    fixed and says nothing; the reasons are for the operator's log.
    """

    def __init__(
        self, reasons: Sequence[BlockReason], *, state: GuardState, invariants: Sequence[Invariant] = ()
    ) -> None:
        super().__init__(FailedComponent.LLM, "the monthly LLM budget guard blocked the call")
        self.reasons = tuple(reasons)
        self.state = state
        self.invariants = tuple(invariants)  # for the operator's log: which assumption was found violated


def _plain(number: Decimal) -> str:
    """A decimal as one canonical string: 5000, 5000.0 and 5E+3 are the same configuration."""
    return format(Decimal(number).normalize(), "f")


def config_fingerprint(config: BudgetConfig, *, model: str | None) -> str:
    """A SHA-256 of everything that decides what the guard does, for the epoch row (ADR-023 D-3).

    It lets a reader see that the limit, the exchange-rate ceiling, the output cap, the model or any
    window changed between two starts without storing the values' history anywhere else. It holds
    no secret and no URL: only the numbers in `BudgetConfig`, the model name and the assumption set.
    """
    fields = {
        "assumption_set": BUDGET_ASSUMPTION_SET,
        "model": model,
        "monthly_budget_krw": _plain(config.monthly_budget_krw),
        "usable_ratio": _plain(config.usable_ratio),
        "krw_per_usd_ceiling": _plain(config.krw_per_usd_ceiling),
        "unknown_call_penalty_usd": _plain(config.unknown_call_penalty_usd),
        "max_output_tokens": config.max_output_tokens,
        "input_overhead_tokens": config.input_overhead_tokens,
        "max_prompt_bytes": config.max_prompt_bytes,
        "shadow_max_days": config.shadow_max_days,
        "observation_settle_hours": config.observation_settle_hours,
        "reconciliation_warn_days": config.reconciliation_warn_days,
        "reconciliation_block_days": config.reconciliation_block_days,
        "price_max_age_days": config.price_max_age_days,
        "assumption_max_age_days": config.assumption_max_age_days,
        "provider_timeout_seconds": config.provider_timeout_seconds,
        "grace_seconds": config.grace_seconds,
    }
    canonical = json.dumps(fields, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("ascii")).hexdigest()


# ------------------------------------------------------------------ the wrapper (ADR-023 §3.1)

_logger = logging.getLogger("dask.budget")


@runtime_checkable
class BudgetReserver(Protocol):
    """What reserves a call before the provider is reached. The PostgreSQL guard is one.

    `reserve` returns the reservation or raises `BudgetBlocked`. It returns `None` only for a call that goes
    out by design without one — the guard is `OFF`, or `SHADOW` and the call cannot be priced — and otherwise
    never returns without having durably recorded the reservation. It never lets the provider be called after
    a failure to record.
    """

    def reserve(
        self,
        *,
        call_id: str,
        occurred_at: datetime,
        purpose: UsagePurpose,
        model: str,
        prompt_bytes: int,
    ) -> ReservationQuote | None: ...


class BudgetGuardedLLM:
    """Stands in for an `LLMPort`: same `generate(prompt) -> str`, but a call is reserved first.

    ```
    BudgetGuardedLLM(purpose)          reserve(call_id, occurred_at, ...)   -> BudgetBlocked: stop
      bind_call(call_id, occurred_at)  the admission for exactly this call
        UsageRecordingLLM              its ledger row is this call_id, at this occurred_at
          adapter                      sends only under the admission (admission_required)
    ```

    Nothing about the provider's own result or exception changes. What is new: a blocked call never
    reaches the provider, and *any* failure to reserve — not only a refusal — blocks it
    (`GUARD_UNAVAILABLE`): a call that could not be reserved is a call that could not be counted.

    Construction refuses a configuration that cannot be trusted rather than guessing: the wrapped
    LLM must name its model and report the same `max_output_tokens` the reservation is computed
    with. The time of the call comes from `clock`; this module reads none.
    """

    def __init__(
        self,
        llm: Any,
        purpose: UsagePurpose,
        reserver: BudgetReserver,
        *,
        config: BudgetConfig,
        clock: Callable[[], datetime],
    ) -> None:
        if not isinstance(purpose, UsagePurpose):
            raise TypeError("purpose must be a UsagePurpose")
        if not callable(getattr(llm, "generate", None)):
            raise TypeError("llm must have a generate(prompt) method")
        if not isinstance(reserver, BudgetReserver):
            raise TypeError("reserver must provide reserve(...)")
        if not callable(clock):
            raise TypeError("clock must be callable")
        model = sanitize_model_name(getattr(llm, "model", None))
        if model is None:
            raise ValueError("the wrapped LLM must name its model: a reservation is priced by model")
        output_cap = getattr(llm, "max_output_tokens", None)
        if isinstance(output_cap, bool) or output_cap != config.max_output_tokens:
            raise ValueError(
                "the wrapped LLM's max_output_tokens must equal the configured one: "
                "the reservation assumes the whole output cap"
            )
        declared = getattr(reserver, "service_tier_policy", None)
        if declared is not None:
            actual = getattr(llm, "service_tier_policy", None)
            if getattr(actual, "value", actual) != declared:
                raise ValueError(
                    "the wrapped LLM's service tier policy must be the one the budget guard checks the "
                    "price evidence against"
                )
        self._llm = llm
        self._purpose = purpose
        self._reserver = reserver
        self._model = model
        self._clock = clock

    def __getattr__(self, name: str) -> Any:
        # Only reached for names not found on the wrapper itself (`model`, `max_output_tokens`, ...).
        llm = self.__dict__.get("_llm")
        if llm is None:
            raise AttributeError(name)
        return getattr(llm, name)

    def generate(self, prompt: str) -> str:
        # What the adapter would refuse anyway is refused here, before anything is reserved for it.
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("prompt must be a non-empty string")
        try:
            call_id = new_call_id()
            occurred_at = self._clock()
            self._reserver.reserve(
                call_id=call_id,
                occurred_at=occurred_at,
                purpose=self._purpose,
                model=self._model,
                prompt_bytes=len(prompt.encode("utf-8")),
            )
        except BudgetBlocked:
            raise
        except Exception as exc:  # noqa: BLE001 - every failure to reserve blocks the call
            # Class name only: an exception message can echo a URL, a role or a value (NFR-S05).
            _logger.error(
                "budget reservation failed",
                extra={"error_type": type(exc).__name__, "purpose": self._purpose.value},
            )
            raise BudgetBlocked((BlockReason.GUARD_UNAVAILABLE,), state=GuardState.ENFORCE) from None
        with bind_call(call_id, occurred_at):
            return self._llm.generate(prompt)


# --------------------------------------------------------------- what the guard says of itself


def _names(reasons: Iterable[BlockReason]) -> str:
    return ",".join(reason.value for reason in reasons)


_INCOMPLETE = "INCOMPLETE (not every ADR-023 check is applied)"


def status_line(
    state: GuardState, ready: bool, reasons: Sequence[BlockReason] = (), *, complete: bool = True
) -> str:
    """One status string for a log, a report or a readiness check.

    It never says `ready=true` for a guard that is not ready, never shows `SHADOW_EXPIRED` as
    `ENFORCE`, and always names what blocks when something does. A guard that did not apply every
    group of checks (`complete=False`) is never ready and says INCOMPLETE.
    """
    if state is GuardState.OFF:
        return "OFF"
    if not complete:
        blocking = "" if not reasons else f" blocking={_names(reasons)}"
        return f"{state.value} ready=false {_INCOMPLETE}{blocking}"
    flag = "true" if ready else "false"
    blocking = "" if ready or not reasons else f" blocking={_names(reasons)}"
    if state is GuardState.SHADOW:
        return f"SHADOW (limit not enforced) enforce_ready={flag}{blocking}"
    if state is GuardState.SHADOW_EXPIRED:
        return f"SHADOW_EXPIRED ready={flag}{blocking}"
    return f"ENFORCE ready={flag}" + ("" if ready else f" NOT READY{blocking}")


@dataclass(frozen=True, slots=True)
class StartupMessage:
    level: str  # "INFO" or "WARNING"
    text: str


def startup_message(
    state: GuardState, ready: bool, reasons: Sequence[BlockReason] = (), *, complete: bool = True
) -> StartupMessage:
    """The line logged at start-up. `budget guard ready` appears only for a ready ENFORCE guard,
    and never for one that did not apply every group of checks."""
    blocking = "" if ready or not reasons else f" blocking={_names(reasons)}"
    if state is GuardState.OFF:
        return StartupMessage("INFO", "budget guard off")
    if not complete:
        incomplete_blocking = "" if not reasons else f" blocking={_names(reasons)}"
        return StartupMessage(
            "WARNING",
            f"budget guard INCOMPLETE: state={state.value} ready=false; not every ADR-023 check is applied"
            f"{incomplete_blocking}",
        )
    if state is GuardState.SHADOW:
        return StartupMessage(
            "WARNING",
            f"budget guard SHADOW: the monthly limit is NOT enforced; enforce_ready={str(ready).lower()}{blocking}",
        )
    if state is GuardState.SHADOW_EXPIRED:
        if ready:
            return StartupMessage(
                "WARNING",
                "budget guard state=SHADOW_EXPIRED ready=true: the shadow window has ended; the limit "
                "is being applied but the state is not confirmed, set the mode explicitly",
            )
        return StartupMessage(
            "WARNING",
            f"budget guard NOT READY: state=SHADOW_EXPIRED ready=false{blocking}; paid LLM calls are blocked",
        )
    if ready:
        return StartupMessage("INFO", "budget guard ready: state=ENFORCE ready=true")
    return StartupMessage(
        "WARNING", f"budget guard NOT READY: state=ENFORCE ready=false{blocking}; paid LLM calls are blocked"
    )
