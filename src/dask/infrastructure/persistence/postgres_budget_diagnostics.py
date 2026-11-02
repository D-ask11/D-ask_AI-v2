"""What the budget guard is, as one report (M11-4 S10, ADR-023 §3.8).

`PostgresBudgetGuard.diagnostics()` reads everything below in **one read-only transaction at one snapshot and one
instant** (so the readiness, the spend, the continuity and the orphans it reports are the same moment's, not four
reads that a call in between could have made disagree) and hands the facts to this module. Nothing here reads a
database, a clock or the environment: it classifies, adds up and describes.

What a report never holds (NFR-S05): a prompt, a question, an answer, a key, a connection string, an owner or a
conversation identifier, a `call_id`. A reservation is described by its class, its cause and its amount; the ids of
what was looked at are never listed. The ids that do appear — an epoch, an observation, a price row — are random
hexadecimal keys of the guard's own tables, and a configuration fingerprint is a SHA-256 of numbers.

The classification of a reservation (ADR-023 §3.8; none of it is a guess, each is a fact of the rows):

    SETTLED     the ledger row of the same call prices it: its actual cost is counted, not its reservation;
    IN_FLIGHT   no ledger row, and the reservation is no older than the provider's own wait (`provider_wait`,
                closed: exactly that old is still in flight): it counts at its reserved amount;
    ORPHAN      everything else — also counted at its reserved amount, never released automatically — with the
                cause the rows give: the ledger row says no response (`LEDGER_NO_RESPONSE_FAILED`, or
                `LEDGER_NO_RESPONSE_SUCCEEDED`, which an adapter that reports every call should not leave),
                answered without usage (`LEDGER_USAGE_UNAVAILABLE`), or cannot be priced
                (`LEDGER_UNPRICEABLE:<why>`); or there is no ledger row — and a later epoch exists
                (`NO_ROW_AFTER_RESTART`) or not (`NO_ROW_SAME_EPOCH`: a write that failed, a stalled process).
"""

from __future__ import annotations

import dataclasses
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from enum import Enum
from typing import Any

__all__ = [
    "ANOMALY_EXIT_CODE",
    "DIAGNOSTICS_SCHEMA_VERSION",
    "ORPHAN_WARN_RATIO",
    "WARNING_EXIT_CODE",
    "BudgetSection",
    "CheckpointSection",
    "CoverageSection",
    "Diagnostics",
    "EpochEntry",
    "EpochSection",
    "ModelSection",
    "OrphanClass",
    "OrphanSection",
    "ReconciliationSection",
    "ReservationFacts",
    "SpendSection",
    "StateSection",
    "WindowSection",
    "classify_reservation",
    "jsonable",
    "summarize_orphans",
]

DIAGNOSTICS_SCHEMA_VERSION = 1
ORPHAN_WARN_RATIO = Decimal("0.05")  # a twentieth of a month's reservations unsettled is worth a look (§3.8)
OK_EXIT_CODE, WARNING_EXIT_CODE, ANOMALY_EXIT_CODE = 0, 10, 20
CENT = Decimal("0.01")


class OrphanClass(str, Enum):
    SETTLED = "SETTLED"
    IN_FLIGHT = "IN_FLIGHT"
    ORPHAN = "ORPHAN"


@dataclass(frozen=True, slots=True)
class ReservationFacts:
    """One reservation and what the ledger says of the same call (nothing else about it)."""

    reserved_at: datetime
    purpose: str
    model: str
    reserved_usd: Decimal
    has_ledger: bool
    usage_status: str | None  # the ledger's, when it has a row
    outcome: str | None
    settled: bool  # the ledger prices it (its actual cost is what counts)
    unknown_reason: str | None  # why the ledger cannot price it, when it has a row and cannot
    call_id: str = field(default="", repr=False)  # only to be matched against a journal; never reported

    def __post_init__(self) -> None:
        # A reservation is settled by the ledger row of the same call: "settled" without a row is not a state.
        if self.settled and not self.has_ledger:
            raise ValueError("a reservation cannot be settled without a ledger row")


def classify_reservation(
    row: ReservationFacts, *, now: datetime, ttl: timedelta, epoch_starts: Iterable[datetime]
) -> tuple[OrphanClass, str | None]:
    """`(class, cause)`; the cause is `None` unless the reservation is an orphan."""
    if row.has_ledger and row.settled:
        return OrphanClass.SETTLED, None
    if not row.has_ledger and now - row.reserved_at <= ttl:
        return OrphanClass.IN_FLIGHT, None  # exactly `ttl` old is still in flight
    if row.has_ledger:
        if row.usage_status == "NO_RESPONSE":
            suffix = "FAILED" if row.outcome == "FAILED" else "SUCCEEDED"
            return OrphanClass.ORPHAN, f"LEDGER_NO_RESPONSE_{suffix}"
        if row.usage_status == "UNAVAILABLE":
            return OrphanClass.ORPHAN, "LEDGER_USAGE_UNAVAILABLE"
        return OrphanClass.ORPHAN, f"LEDGER_UNPRICEABLE:{row.unknown_reason or 'UNKNOWN'}"
    later = any(start > row.reserved_at for start in epoch_starts)
    return OrphanClass.ORPHAN, "NO_ROW_AFTER_RESTART" if later else "NO_ROW_SAME_EPOCH"


@dataclass(frozen=True, slots=True)
class OrphanSection:
    """The month's reservations by class, what the unsettled ones hold, and why they are unsettled."""

    reservations: int
    settled: int
    in_flight: int
    orphans: int
    orphan_ratio: Decimal | None  # orphans / reservations, None without reservations
    unsettled_usd: Decimal  # IN_FLIGHT + ORPHAN, at their reserved amounts: what is held, not yet an actual cost
    orphan_usd: Decimal
    orphan_krw: Decimal  # at the rate the budget is judged with, rounded up
    orphan_percent_of_limit: Decimal | None
    oldest_orphan_age_seconds: int | None
    by_cause: Mapping[str, Mapping[str, Any]]  # cause -> {"count", "usd"}
    by_purpose: Mapping[str, int]
    by_model: Mapping[str, int]
    journal_ids_given: int | None  # how many call ids the operator's journal file held; None when none was given
    orphans_in_journal: int | None  # how many orphans' call ids it names (a write the journal saw fail)
    # Settled reservations whose ledger row says the adapter refused the call before any request existed (M11-4 R3):
    # a subset of `settled`, held at nothing. A rising number is the adapter refusing calls (an expired attestation,
    # a missing admission), not spend.
    not_sent: int = 0


def summarize_orphans(
    rows: Iterable[ReservationFacts],
    *,
    now: datetime,
    ttl: timedelta,
    epoch_starts: Iterable[datetime],
    krw_per_usd: Decimal,
    limit_krw: Decimal,
    journal_call_ids: frozenset[str] | None = None,
) -> OrphanSection:
    starts = tuple(epoch_starts)
    counts = {OrphanClass.SETTLED: 0, OrphanClass.IN_FLIGHT: 0, OrphanClass.ORPHAN: 0}
    unsettled = orphan_usd = Decimal(0)
    causes: dict[str, dict[str, Any]] = {}
    purposes: dict[str, int] = {}
    models: dict[str, int] = {}
    oldest: timedelta | None = None
    in_journal = 0
    total = 0
    not_sent = 0
    for row in rows:
        total += 1
        klass, cause = classify_reservation(row, now=now, ttl=ttl, epoch_starts=starts)
        counts[klass] += 1
        if klass is OrphanClass.SETTLED:
            if row.usage_status == "NOT_SENT":
                not_sent += 1
            continue
        unsettled += row.reserved_usd
        if klass is not OrphanClass.ORPHAN:
            continue
        orphan_usd += row.reserved_usd
        entry = causes.setdefault(cause or "UNKNOWN", {"count": 0, "usd": Decimal(0)})
        entry["count"] += 1
        entry["usd"] += row.reserved_usd
        purposes[row.purpose] = purposes.get(row.purpose, 0) + 1
        models[row.model] = models.get(row.model, 0) + 1
        age = now - row.reserved_at
        oldest = age if oldest is None or age > oldest else oldest
        if journal_call_ids is not None and row.call_id in journal_call_ids:
            in_journal += 1
    orphans = counts[OrphanClass.ORPHAN]
    orphan_krw = (orphan_usd * krw_per_usd).quantize(CENT, rounding=ROUND_CEILING)
    return OrphanSection(
        reservations=total,
        settled=counts[OrphanClass.SETTLED],
        in_flight=counts[OrphanClass.IN_FLIGHT],
        orphans=orphans,
        orphan_ratio=None if total == 0 else Decimal(orphans) / Decimal(total),
        unsettled_usd=unsettled,
        orphan_usd=orphan_usd,
        orphan_krw=orphan_krw,
        orphan_percent_of_limit=None if limit_krw <= 0 else (orphan_krw / limit_krw * 100).quantize(CENT),
        oldest_orphan_age_seconds=None if oldest is None else max(0, math.floor(oldest.total_seconds())),
        by_cause=dict(sorted(causes.items())),
        by_purpose=dict(sorted(purposes.items())),
        by_model=dict(sorted(models.items())),
        journal_ids_given=None if journal_call_ids is None else len(journal_call_ids),
        orphans_in_journal=None if journal_call_ids is None else in_journal,
        not_sent=not_sent,
    )


# ------------------------------------------------------------------------------------ the report


@dataclass(frozen=True, slots=True)
class StateSection:
    mode: str
    state: str
    ready: bool  # whether the guard can enforce — not whether this call would fit (§3.6 item 5-1)
    reasons: tuple[str, ...]  # why it cannot, empty when it can
    log_reasons: tuple[str, ...]  # an expired window that is not ready names that first
    warnings: tuple[str, ...]
    complete: bool
    checks: tuple[str, ...]
    status: str  # the one status line: never `ready=true` when it is not, never `ENFORCE` when expired
    model: str | None


@dataclass(frozen=True, slots=True)
class WindowSection:
    """The SHADOW window of the current run: when it opened, when it ends, and whether it is over."""

    opened: bool
    started_at: datetime | None
    ends_at: datetime | None
    seconds_remaining: int | None
    expired: bool  # the state is SHADOW_EXPIRED
    run_began_in: str | None  # the mode of the first epoch of the current run: SHADOW opens a window, ENFORCE does not
    run_started_at: datetime | None  # `C`


@dataclass(frozen=True, slots=True)
class BudgetSection:
    monthly_budget_krw: Decimal
    usable_ratio: Decimal
    usable_limit_krw: Decimal
    krw_per_usd_ceiling: Decimal
    registered_krw_per_usd: Decimal | None
    effective_krw_per_usd: Decimal
    usable_limit_usd: Decimal
    spent_usd: Decimal
    spent_krw: Decimal  # rounded up
    remaining_usd: Decimal  # negative when over
    remaining_krw: Decimal  # rounded down
    percent_of_limit: Decimal | None
    exhausted: bool  # spent at or beyond the usable limit
    low_headroom: bool  # what is left would not cover the largest call a prompt may be


@dataclass(frozen=True, slots=True)
class SpendSection:
    """`Spend = max(external, internal prefix) + internal after the cutoff` (§3.4), and what the internal part is made of."""

    total_usd: Decimal
    prefix_usd: Decimal
    internal_prefix_usd: Decimal
    after_usd: Decimal
    calls: int
    overruns: int  # calls that cost more than they were reserved at: a defect signal
    actual_usd: Decimal  # settled calls, at their actual cost
    held_usd: Decimal  # unsettled reservations, at their reserved amount
    penalty_usd: Decimal  # ledger rows nobody reserved and nothing can price, at the configured penalty
    by_basis: Mapping[str, int]
    internal_matches: bool  # actual + held + penalty is what the aggregate counted (a mismatch is a defect)
    external_exceeds_internal: bool


@dataclass(frozen=True, slots=True)
class CheckpointSection:
    valid: bool
    observation_id: str | None
    cutoff_at: datetime | None
    external_usd: Decimal | None
    observations: int  # entered for this month
    ignored: tuple[Mapping[str, Any], ...]  # {"observation_id", "issues": [V1_…, …]}: why an observation is not believed


@dataclass(frozen=True, slots=True)
class ReconciliationSection:
    anchor: datetime  # the checkpoint's cutoff, else the month's start
    age_seconds: int
    status: str  # OK | DUE | STALE
    warn_after_days: int
    block_after_days: int
    due_at: datetime
    stale_at: datetime
    seconds_until_stale: int  # negative once stale


@dataclass(frozen=True, slots=True)
class CoverageSection:
    continuity_start: datetime | None
    covered: bool  # a checkpoint exists, or collection began before the month did
    gap: bool  # COVERAGE_GAP
    bypass_suspected: bool
    unreserved_rows: int  # ledger rows of the month nobody reserved, from the anchor on, inside the run
    unreserved_since: datetime


@dataclass(frozen=True, slots=True)
class ModelSection:
    """One priced model: its price, the attestation its reservations rest on, and what is violated."""

    model: str
    guard_model: bool
    price_id: str | None
    price_effective_from: datetime | None
    price_checked_at: datetime | None
    price_age_days: Decimal | None
    price_stale: bool | None
    attested: bool
    assumption_set: str | None
    service_tier_policy: str | None
    regional_processing: str | None
    assumption_checked_at: datetime | None
    assumption_age_days: Decimal | None
    assumption_stale: bool | None
    violated_invariants: tuple[str, ...]  # I1_…, I2_…, I3_…, I4_…
    ready: bool
    reasons: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class EpochEntry:
    epoch_id: str
    started_at: datetime
    mode: str
    ledger_enabled: bool
    environment: str
    schema_revision: str
    model: str | None
    config_fingerprint: str
    budget_krw: Decimal
    usable_ratio: Decimal
    config_changed: bool  # its fingerprint differs from the epoch before it
    current: bool  # the epoch of the process the report was made by (when it has started one)


@dataclass(frozen=True, slots=True)
class EpochSection:
    total: int
    in_current_run: int
    current_fingerprint: str  # of the configuration this process holds (a SHA-256 of numbers and the model name)
    latest_epoch_fingerprint: str | None
    matches_latest_epoch: bool  # false: the configuration read now is not the one the last start recorded
    config_changes: tuple[datetime, ...]  # starts, in the current run, whose fingerprint differs from the one before
    history: tuple[EpochEntry, ...]  # the most recent ones, oldest first


@dataclass(frozen=True, slots=True)
class Diagnostics:
    schema_version: int
    generated_at: datetime
    month: str
    month_start: datetime
    month_end: datetime
    month_is_current: bool
    state: StateSection
    window: WindowSection
    budget: BudgetSection
    spend: SpendSection
    orphans: OrphanSection
    checkpoint: CheckpointSection
    reconciliation: ReconciliationSection
    coverage: CoverageSection
    models: tuple[ModelSection, ...]
    epochs: EpochSection
    anomalies: tuple[str, ...]
    warnings: tuple[str, ...]

    @property
    def exit_code(self) -> int:
        """0 nothing to look at, 10 something worth a look, 20 something that should not happen (§3.8)."""
        if self.anomalies:
            return ANOMALY_EXIT_CODE
        if self.warnings:
            return WARNING_EXIT_CODE
        return OK_EXIT_CODE

    def to_dict(self) -> dict[str, Any]:
        return jsonable(self) | {"exit_code": self.exit_code}


def derive_signals(
    *,
    state: StateSection,
    spend: SpendSection,
    orphans: OrphanSection,
    reconciliation: ReconciliationSection,
    coverage: CoverageSection,
    models: Iterable[ModelSection],
    budget: BudgetSection,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """`(anomalies, warnings)`: names, each a fact of the sections above."""
    anomalies: list[str] = []
    warnings: list[str] = []
    for model in models:
        for invariant in model.violated_invariants:
            anomalies.append(f"INVARIANT_VIOLATED:{model.model}:{invariant.split('_', 1)[0]}")
    if coverage.bypass_suspected:
        anomalies.append("BYPASS_SUSPECTED")
    if spend.external_exceeds_internal:
        anomalies.append("EXTERNAL_EXCEEDS_INTERNAL")
    if spend.overruns:
        anomalies.append("ACTUAL_EXCEEDS_RESERVED")
    if orphans.by_cause.get("LEDGER_NO_RESPONSE_SUCCEEDED", {}).get("count"):
        anomalies.append("LEDGER_NO_RESPONSE_SUCCEEDED")
    if not spend.internal_matches:
        anomalies.append("SPEND_BREAKDOWN_MISMATCH")
    if reconciliation.status == "DUE":
        warnings.append("RECONCILIATION_DUE")
    if reconciliation.status == "STALE":
        warnings.append("RECONCILIATION_STALE")
    if budget.low_headroom:
        warnings.append("LOW_HEADROOM")
    if budget.exhausted:
        warnings.append("BUDGET_EXHAUSTED")
    if orphans.orphan_ratio is not None and orphans.orphan_ratio >= ORPHAN_WARN_RATIO:
        warnings.append("ORPHAN_RATIO_HIGH")
    if orphans.not_sent:
        warnings.append("NOT_SENT_CALLS")
    if state.state == "SHADOW_EXPIRED":
        warnings.append("SHADOW_EXPIRED_UNCONFIRMED")
    return tuple(anomalies), tuple(warnings)


# ------------------------------------------------------------------------------------ JSON


def _utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def jsonable(value: Any) -> Any:
    """A structure of plain JSON types. Money and rates are strings (a float would round them), times are UTC ISO 8601."""
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: jsonable(getattr(value, f.name)) for f in dataclasses.fields(value) if f.name != "call_id"}
    if isinstance(value, Mapping):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        items = sorted(value, key=str) if isinstance(value, (set, frozenset)) else value
        return [jsonable(v) for v in items]
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return _utc(value)
    if isinstance(value, Enum):
        return value.value
    return value


def money(value: Decimal, *, rounding: str) -> Decimal:
    """To cents: the figure shown for what has been spent rounds up, what remains rounds down."""
    return value.quantize(CENT, rounding=ROUND_CEILING if rounding == "up" else ROUND_FLOOR)
