"""PostgreSQL budget guard — the reservation transaction (M11-4 S5, ADR-023 §3.1, §3.2, §3.7).

`PostgresBudgetGuard.reserve` is what runs *before* a paid provider call. In one transaction, under a
per-month advisory lock, it totals what the month has cost, decides whether this call fits, and — only if
it does — appends the reservation. The provider is reached only after that transaction committed.

    BEGIN                                              (READ COMMITTED, checked inside the transaction)
      pg_advisory_xact_lock(BUDG, month)               one reservation at a time per month, across processes
      read: the clock, the price versions, the month's exchange rate, the month's reservations and ledger rows
      read: the head price row's attestation and the model's invariants I1-I4 (S6)
      decide (dask.budget.decide, ENFORCE, the CORE and ASSUMPTIONS checks)
      -> blocked : nothing is written, `BudgetBlocked`
      -> admitted: INSERT INTO llm_budget_reservations ... ON CONFLICT (call_id) DO NOTHING
    COMMIT                                             the lock is released with the transaction

Why the lock, and why READ COMMITTED
------------------------------------
Two requests that both read "$0.04 left" and both insert would spend $0.08. The advisory lock makes the
read and the insert one step *for a month*; a request for another month does not wait for it. The
transaction must be READ COMMITTED: the lock is taken by its first statement, so under REPEATABLE READ
the snapshot would already have been fixed before the wait ended and a waiting request would not see the
reservation committed ahead of it. The isolation level is set on the connection and checked inside the
transaction, and a transaction that finds otherwise is refused.

What a month has cost
---------------------
Every reservation of the month, joined by `call_id` to its ledger row (a full outer join: a call is one
row whichever side exists), plus ledger rows that have no reservation. `dask.budget.call_spend` decides
what each is worth: the priced actual cost when the ledger can price it, the **reserved amount** when it
cannot — no ledger row (a lost write, a crash), no response, no usage, no price — and the configured
penalty for a ledger row that has neither a reservation nor a price. So a call whose ledger write failed
is never counted as less than it was reserved at. A call counts toward the month it *started* in.

Fail closed
-----------
Everything that is not a plain refusal is a refusal: a database that cannot be reached, a lock that cannot
be had within `lock_timeout`, a statement past `statement_timeout`, a pool with no connection to give, a
commit that fails, a duplicate call id, an unreadable fact, a bug. `reserve` raises `BudgetBlocked` with
`GUARD_UNAVAILABLE`, nothing is left half-written (the transaction rolled back), and the provider is not
called. The log carries the reasons, the SQLSTATE and the exception *class* — never a message, a value, a
URL or a role.

The assumptions (S6, ADR-023 §3.3.2)
------------------------------------
The reservation rests on assumptions about the provider (a token is at least a byte, the output cap includes
reasoning, the standard tier is billed, the model's price is the one registered). Two things are read from
the database, inside the same locked transaction, every time — nothing is remembered between calls, so a
restart changes nothing:

  the attestation   the six columns on the head `llm_price_versions` row of the call's model. Missing,
                    another assumption set, older than `assumption_max_age_days` (closed boundary), dated
                    in the future, or attesting another tier policy than the adapter uses: the model is
                    `ASSUMPTION_UNVERIFIED` / `ASSUMPTION_STALE` and nothing is reserved for it;
  the invariants    I1 (input tokens above the reservation's bound), I2 (output above its bound), I3 (a
                    response that did not come on the standard tier), I4 (a response that was not
                    verified, or carries no verdict at all), over the reservation/ledger pairs of *this
                    model* since the head row took effect. One violating call blocks the model
                    (`ASSUMPTION_VIOLATED`) until a price row with a later `effective_from` is registered;
                    a CORRECTION has the same `effective_from` and does not clear it.

A violation is seen only once the call's ledger row is committed, and the ledger is not written under the
budget lock, so calls already in flight when a violation lands are not stopped (ADR-023 §5 R-3). Every
reservation that *starts* after the violating row is committed sees it.

Continuity (S7, ADR-023 §3.4, §3.5.2)
-------------------------------------
Spend is only as good as the record it is summed from. Three things are read from the database, in the same
locked transaction, every time, and the provider's own figure can only ever raise the total:

  the checkpoint   an external observation of `[month start, cutoff)` (`llm_budget_observations`), accepted
                   only if V-1..V-4, V-6 and V-7 hold (V-5 and the attestation are the table's own constraints; V-6/V-7 judge
                   the claimed `observed_at` by the database's clock and the row's `entered_at`). Before
                   its cutoff a month costs `max(external, what the guard itself recorded)` — one figure,
                   never their sum; from the cutoff on, only the guard's own rows count;
  the epochs       one row per process start. `C`, when guarded, ledgered collection began without a break
                   (guard off or ledger off in between moves it), decides whether a month is covered at all:
                   a month the guard did not see from its first second needs a checkpoint, else
                   `COVERAGE_GAP`;
  the bypass       a ledger row nobody reserved, from the checkpoint (or the month's start) on, inside the
                   unbroken run: `BYPASS_SUSPECTED`. Everything the guard lets out is reserved first, so such
                   a row is a call that did not go through it.

And the age of the last reconciliation: 10 days is a warning, 14 days (closed boundary) blocks as
`RECONCILIATION_STALE`. All of it is recomputed from rows; a restart changes nothing.

With S7 the guard applies every group of checks (`complete=True`).

Modes (S8, ADR-023 §3.6)
------------------------
The operator configures a mode (`OFF`, `SHADOW`, `ENFORCE`), which is written to the epoch row at every start.
What the guard *is* is derived, per call, from the epochs and the database clock — never from the process:

  OFF             nothing is checked, nothing is reserved, no connection is used;
  SHADOW          everything is checked and reserved, and nothing is refused for what the checks found: a call
                  that would have been blocked goes out and is logged (`budget would block`); a call that cannot
                  be priced goes out unreserved and is counted (`shadow_unreserved`). The window is seven days
                  from the first epoch of the current unbroken run — and only a run that *began* in SHADOW has
                  one, so going back from ENFORCE to SHADOW opens none and is expired at once;
  ENFORCE         every check, including the budget, refuses;
  SHADOW_EXPIRED  the mode says SHADOW and the window is over (exactly seven days is over): the ENFORCE rule
                  applies and a guard that is not ready lets nothing out. It is never shown as ENFORCE.

What SHADOW does not relax is the safety contract: a call is never sent without its admission (the adapter's
`admission_required`), and a reservation that cannot be recorded — the database is unreachable, the statement
fails, the call id is already taken — blocks the call in every mode (`GUARD_UNAVAILABLE`). Only what the
*checks* found is observed instead of enforced.

`readiness()` reports state and readiness separately, with the reasons the guard cannot enforce, in a read-only
transaction that takes no lock and writes nothing.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_FLOOR, Context, Decimal, localcontext

from sqlalchemy import text
from sqlalchemy.engine import Engine

from dask.budget import (
    USD_SCALE,
    AssumptionEvidence,
    BlockReason,
    BudgetBlocked,
    BudgetConfig,
    CallSpend,
    Checkpoint,
    CheckGroup,
    EpochFact,
    GuardFacts,
    GuardMode,
    GuardState,
    GuardWarning,
    IgnoredObservation,
    Invariant,
    LedgerFacts,
    MonthSpend,
    Observation,
    SERVICE_TIER_POLICIES,
    PriceFacts,
    ReservationQuote,
    SpendBasis,
    SpendRecord,
    StartupMessage,
    call_spend,
    config_fingerprint,
    continuity_start,
    decide,
    effective_krw_per_usd,
    month_ordinal,
    month_of,
    month_spend,
    round_up_usd,
    resolve_state,
    select_checkpoint,
    shadow_window_end,
    shadow_window_start,
    startup_message,
    status_line,
)
from dask.infrastructure.persistence.postgres_budget_diagnostics import (
    DIAGNOSTICS_SCHEMA_VERSION,
    BudgetSection,
    CheckpointSection,
    CoverageSection,
    Diagnostics,
    EpochEntry,
    EpochSection,
    ModelSection,
    ReconciliationSection,
    ReservationFacts,
    SpendSection,
    StateSection,
    WindowSection,
    derive_signals,
    money,
    summarize_orphans,
)
from dask.infrastructure.persistence.postgres_conversations import (
    EXPECTED_SCHEMA_REVISION,
    create_conversation_engine,
    verify_database_environment,
    verify_schema_revision,
)
from dask.infrastructure.persistence.postgres_instance_lock import INSTANCE_LOCK_KEYS
from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime
from dask.usage import UsagePurpose, new_call_id, sanitize_model_name
from dask.usage_ledger import (
    CalendarMonth,
    FxRate,
    UnknownReason,
    call_cost_usd,
    PriceVersion,
    resolve_fx,
    resolve_heads,
    resolve_price,
)

__all__ = [
    "BUDGET_LOCK_NAMESPACE",
    "BUDGET_LOCK_TIMEOUT_MS",
    "BUDGET_POOL_SIZE",
    "BUDGET_POOL_TIMEOUT_SECONDS",
    "BUDGET_STATEMENT_TIMEOUT_MS",
    "S5_CHECKS",
    "S6_CHECKS",
    "S7_CHECKS",
    "ContinuityReport",
    "Readiness",
    "Diagnostics",
    "PostgresBudgetGuard",
    "create_budget_engine",
    "open_budget_guard",
    "usable_limit_usd",
]

_logger = logging.getLogger("dask.budget.guard")

# "BUDG": the first key of the two-int4 form of `pg_advisory_xact_lock`; the second is the month. It is
# not the first key of the instance lock ("DASK"), so the two never share a lock.
BUDGET_LOCK_NAMESPACE = 0x42554447
assert BUDGET_LOCK_NAMESPACE != INSTANCE_LOCK_KEYS[0]

# Bounds on every wait the guard can impose on a chat request. Short on purpose: the reservation is made
# before every paid call, and a wait that cannot be bounded is a wait that blocks the call instead
# (`GUARD_UNAVAILABLE`). Provisional: S5 measures them under concurrency (docs/proposals/m11-4-*).
BUDGET_STATEMENT_TIMEOUT_MS = 2000
BUDGET_LOCK_TIMEOUT_MS = 1000
BUDGET_POOL_TIMEOUT_SECONDS = 2.0
BUDGET_POOL_SIZE = 4

# The groups of checks each stage applies (see `dask.budget.CheckGroup`). CONTINUITY arrives with S7; until
# then the guard is `complete=False` and never `ready`.
S5_CHECKS = frozenset({CheckGroup.CORE})
S6_CHECKS = frozenset({CheckGroup.CORE, CheckGroup.ASSUMPTIONS})
S7_CHECKS = frozenset(CheckGroup)  # every group: the guard is complete (wiring is S9)

# The reminder that a SHADOW window is over and ENFORCE should be confirmed: at most this often per process.
EXPIRED_NOTICE_SECONDS = 3600
_monotonic = time.monotonic  # replaceable, for the cadence of that reminder only; no decision reads a clock but the database's

_CALL_ID = re.compile(r"[0-9a-f]{32}")
_SQLSTATE = re.compile(r"[0-9A-Z]{5}")

_LOCK = text("SELECT pg_advisory_xact_lock(CAST(:namespace AS integer), CAST(:month AS integer))")
_FACTS = text("SELECT clock_timestamp(), current_setting('transaction_isolation')")
# The first statement of every transaction that only reads: a write in it is an error, not a surprise.
_READ_ONLY = text("SET TRANSACTION READ ONLY")
_PRICES = text(
    "SELECT price_id, model, effective_from, input_usd_per_mtok, cached_input_usd_per_mtok,"
    " output_usd_per_mtok, supersedes_price_id, source_checked_at, budget_assumption_set,"
    " service_tier_policy, dedicated_key_attested, regional_processing, assumption_checked_at"
    " FROM llm_price_versions"
)
# I1-I4 over the reservation/ledger pairs of one model since its head price row took effect. A pair is a
# reservation with a ledger row of the same call id: an old ledger row nobody reserved is not a pair, and a
# reservation whose ledger row never came has nothing to be checked against (its amount is already held).
# `bool_or` ignores NULL, so a token count the ledger could not report (UNAVAILABLE) is not a violation of
# I1/I2, while I3/I4 treat a missing tier or verdict as a violation (IS DISTINCT FROM).
_INVARIANTS = text(
    """
    SELECT COALESCE(bool_or(l.input_tokens > r.input_bound_tokens), FALSE),
           COALESCE(bool_or(l.output_tokens > r.output_bound_tokens), FALSE),
           COALESCE(bool_or(l.usage_status NOT IN ('NO_RESPONSE', 'NOT_SENT') AND l.service_tier IS DISTINCT FROM 'default'), FALSE),
           COALESCE(bool_or(l.usage_status NOT IN ('NO_RESPONSE', 'NOT_SENT') AND l.response_check IS DISTINCT FROM 'VERIFIED'), FALSE)
    FROM llm_budget_reservations r
    JOIN llm_usage_ledger l ON l.call_id = r.call_id
    WHERE r.model = :model AND r.occurred_at >= :since
    """
)
_RATES = text(
    "SELECT rate_id, krw_per_usd, effective_from, supersedes_rate_id FROM fx_rate_versions"
)
# One row per call_id, from whichever side has it. The month is the one the call started in: the
# reservation's start when there is one (it is the ledger's too, by construction), else the ledger's.
_MONTH_ROWS = text(
    """
    SELECT COALESCE(r.call_id, l.call_id), COALESCE(r.occurred_at, l.occurred_at),
           r.reserved_usd, (l.call_id IS NOT NULL),
           l.model, l.usage_status, l.input_tokens, l.cached_tokens, l.output_tokens
    FROM llm_budget_reservations r
    FULL OUTER JOIN llm_usage_ledger l ON l.call_id = r.call_id
    WHERE COALESCE(r.occurred_at, l.occurred_at) >= :start
      AND COALESCE(r.occurred_at, l.occurred_at) < :end
    """
)
# The FIRST epoch of the current run — the one fact the guard needs from the epoch history (M11-4 R4, review F-B).
#
# What is needed. `C` (the start of the unbroken, guarded, ledgered run) and the SHADOW window both come from the first
# epoch of the *trailing run*: the epochs after the last one that broke it (a guard that was OFF, or a ledger that was
# off). `continuity_start` is that epoch's `started_at`; `shadow_window_start` is the same instant if the epoch was SHADOW.
# Nothing else in the run, and nothing before the break, enters any decision. So this returns that one row — or none, when
# the latest epoch is itself a break (no current run) — instead of the whole history.
#
# Why it does not grow with the history. The last break is found through a partial index that holds only the breaking
# epochs (`ix_llm_budget_epochs_breaks`: a handful of rows however many starts the guard has made), and the row after it
# is found through the ordering index (`ix_llm_budget_epochs_started_at`) with the same tie-break the Python run always
# had: `(started_at, epoch_id)`. With no break, the first epoch of all. Both are index probes; the cost is that of two
# B-tree descents, not of the number of starts. Without the indexes (a database made from an earlier draft of 0004) the
# answer is the same and only slower.
_EPOCHS = text(
    """
    WITH last_break AS (
        SELECT started_at, epoch_id FROM llm_budget_epochs
        WHERE guard_mode = 'OFF' OR ledger_enabled IS NOT TRUE
        ORDER BY started_at DESC, epoch_id DESC
        LIMIT 1
    )
    SELECT e.started_at, e.guard_mode, e.ledger_enabled, e.config_fingerprint, e.epoch_id
    FROM llm_budget_epochs e
    WHERE (e.started_at, e.epoch_id) > (
        COALESCE((SELECT started_at FROM last_break), TIMESTAMPTZ '-infinity'),
        COALESCE((SELECT epoch_id FROM last_break), '')
    )
    ORDER BY e.started_at, e.epoch_id
    LIMIT 1
    """
)
# Where the configuration changed inside the current run (a report, never a decision, D-3): the start of every epoch
# whose fingerprint differs from the one before it. Reads the run only, from its first epoch on.
_RUN_CONFIG_CHANGES = text(
    """
    WITH run AS (
        SELECT started_at, epoch_id, config_fingerprint FROM llm_budget_epochs
        WHERE (started_at, epoch_id) >= (:head_started_at, :head_epoch_id)
    ), pairs AS (
        SELECT started_at, config_fingerprint,
               lag(config_fingerprint) OVER (ORDER BY started_at, epoch_id) AS previous
        FROM run
    )
    SELECT started_at FROM pairs WHERE previous IS NOT NULL AND previous <> config_fingerprint ORDER BY started_at
    """
)
# The provider's own figures for one month. Whether each is believed is `select_checkpoint`'s decision.
_OBSERVATIONS = text(
    "SELECT observation_id, month, cutoff_at, external_spend_usd, observed_at, key_scope_attested, entered_at"
    " FROM llm_budget_observations WHERE month = :month"
)
# Ledger rows of the month nobody reserved. Everything the guard lets out is reserved first (the reservation
# commits before the provider is reached), so such a row is a call that did not go through the guard. A row the
# adapter itself marked NOT_SENT is not one: nothing reached the provider, so there is nothing to have bypassed.
_UNRESERVED = text(
    "SELECT count(*) FROM llm_usage_ledger l"
    " WHERE l.occurred_at >= :since AND l.occurred_at < :end"
    " AND l.usage_status <> 'NOT_SENT'"
    " AND NOT EXISTS (SELECT 1 FROM llm_budget_reservations r WHERE r.call_id = l.call_id)"
)
# What `diagnostics()` classifies: every reservation of the month with what the ledger says of the same call, and
# the ledger rows nobody reserved. Together they are the rows `_MONTH_ROWS` joins, so the two must add up.
_DIAG_RESERVATIONS = text(
    """
    SELECT r.call_id, r.reserved_at, r.occurred_at, r.purpose, r.model, r.reserved_usd, (l.call_id IS NOT NULL),
           l.usage_status, l.outcome, l.model, l.input_tokens, l.cached_tokens, l.output_tokens
    FROM llm_budget_reservations r LEFT JOIN llm_usage_ledger l ON l.call_id = r.call_id
    WHERE r.occurred_at >= :start AND r.occurred_at < :end
    """
)
_DIAG_UNRESERVED_ROWS = text(
    """
    SELECT l.occurred_at, l.model, l.usage_status, l.input_tokens, l.cached_tokens, l.output_tokens
    FROM llm_usage_ledger l
    WHERE l.occurred_at >= :start AND l.occurred_at < :end
      AND l.usage_status <> 'NOT_SENT'
      AND NOT EXISTS (SELECT 1 FROM llm_budget_reservations r WHERE r.call_id = l.call_id)
    """
)
# The report shows the last `:n` starts (and one more, to say whether the newest of them changed the configuration),
# newest first; the caller puts them back in order. It never reads the whole history.
_DIAG_EPOCHS = text(
    "SELECT epoch_id, started_at, environment, schema_revision, guard_mode, ledger_enabled, model,"
    " config_fingerprint, budget_krw, usable_ratio FROM llm_budget_epochs"
    " ORDER BY started_at DESC, epoch_id DESC LIMIT :n"
)
# How many starts there have been, how many are in the current run, and the latest start. Counts, not rows.
_DIAG_EPOCH_TOTAL = text("SELECT count(*), max(started_at) FROM llm_budget_epochs")
_DIAG_RUN_COUNT = text(
    "SELECT count(*) FROM llm_budget_epochs WHERE (started_at, epoch_id) >= (:head_started_at, :head_epoch_id)"
)
_INSERT_RESERVATION = text(
    "INSERT INTO llm_budget_reservations (call_id, occurred_at, purpose, model, price_id, reserved_usd,"
    " input_bound_tokens, output_bound_tokens, epoch_id, limit_usd, spent_before_usd)"
    " VALUES (:call_id, :occurred_at, :purpose, :model, :price_id, :reserved_usd,"
    " :input_bound_tokens, :output_bound_tokens, :epoch_id, :limit_usd, :spent_before_usd)"
    " ON CONFLICT (call_id) DO NOTHING RETURNING call_id"
)
_INSERT_EPOCH = text(
    "INSERT INTO llm_budget_epochs (epoch_id, environment, schema_revision, guard_mode, ledger_enabled,"
    " model, config_fingerprint, budget_krw, usable_ratio)"
    " VALUES (:epoch_id, :environment, :schema_revision, :guard_mode, :ledger_enabled,"
    " :model, :config_fingerprint, :budget_krw, :usable_ratio)"
)

_FLOOR = Context(prec=60, rounding=ROUND_FLOOR)


def usable_limit_usd(config: BudgetConfig, registered_krw_per_usd: Decimal | None = None) -> Decimal:
    """The month's usable limit in USD, **rounded down**, for the audit columns of a reservation.

    The decision never uses this figure: it compares in KRW by multiplying (`dask.budget.within_budget`),
    so no division rounds the limit up. This is what an auditor reads beside `spent_before_usd`.
    """
    rate = effective_krw_per_usd(config, registered_krw_per_usd)
    with localcontext(_FLOOR):
        return (config.usable_limit_krw / rate).quantize(USD_SCALE, rounding=ROUND_FLOOR)


def _sqlstate(exc: BaseException) -> str | None:
    state = getattr(getattr(exc, "orig", None), "sqlstate", None)
    return state if isinstance(state, str) and _SQLSTATE.fullmatch(state) else None


def create_budget_engine(
    url: str,
    *,
    connect_timeout_seconds: int,
    pool_size: int = BUDGET_POOL_SIZE,
    lock_timeout_ms: int = BUDGET_LOCK_TIMEOUT_MS,
    statement_timeout_ms: int = BUDGET_STATEMENT_TIMEOUT_MS,
    pool_timeout: float = BUDGET_POOL_TIMEOUT_SECONDS,
) -> Engine:
    """The guard's own small pool, so a slow reservation cannot starve conversations of connections."""
    return create_conversation_engine(
        url,
        lock_timeout_ms=lock_timeout_ms,
        statement_timeout_ms=statement_timeout_ms,
        connect_timeout_seconds=connect_timeout_seconds,
        pool_size=pool_size,
        max_overflow=0,
        pool_timeout=pool_timeout,
        connect_args={"application_name": "dask-budget-guard"},
    )


@dataclass(frozen=True, slots=True)
class ContinuityReport:
    """What the continuity checks saw for one month (ADR-023 §3.4, §3.5.2). A read model: nothing here decides.

    `anchor` is where the reconciliation clock runs from (the checkpoint's cutoff, else the month's start)
    and `since` where unreserved ledger rows are looked for (the anchor, but not before the guard's own
    unbroken run began). `config_changes` are the starts of the epochs in the current run whose configuration
    fingerprint differs from the one before it — shown, never blocking (D-3).
    """

    month: CalendarMonth
    now: datetime
    continuity_start: datetime | None
    checkpoint: Checkpoint | None
    ignored: tuple[IgnoredObservation, ...]
    anchor: datetime
    since: datetime
    unreserved_rows: int
    reconciliation_age: timedelta
    config_changes: tuple[datetime, ...]
    external_exceeds_internal: bool


@dataclass(frozen=True, slots=True)
class Readiness:
    """The state of the guard and whether it is ready, as two separate facts (ADR-023 §3.6 items 3, 5-1, 6).

    `ready` is whether the guard can *enforce* — a price, a verified assumption, coverage, no bypass, a recent
    reconciliation, a database that answers. It does not depend on the size of any call or on how much of the
    month is left (a spent month is a working guard refusing calls, not an unready one). `reasons` are what keeps
    it from being ready, empty when it is. In SHADOW, `ready` is whether it *could* enforce (`enforce_ready`).
    `SHADOW_EXPIRED` is a state of its own: ready or not, it is never `ENFORCE`.
    """

    state: GuardState
    mode: GuardMode
    ready: bool
    reasons: tuple[BlockReason, ...]
    warnings: tuple[GuardWarning, ...]
    complete: bool
    checks: frozenset[CheckGroup]
    month: CalendarMonth
    now: datetime
    model: str | None
    window_start: datetime | None  # the SHADOW window of the current run, if it has one
    window_end: datetime | None

    @property
    def status(self) -> str:
        """The one status line: never `ready=true` for a guard that is not ready, never `ENFORCE` for an expired one."""
        return status_line(self.state, self.ready, self.reasons, complete=self.complete)

    @property
    def log_reasons(self) -> tuple[BlockReason, ...]:
        """An expired guard that is not ready names that first, then why (§3.6 item 4)."""
        if self.state is GuardState.SHADOW_EXPIRED and not self.ready and self.reasons:
            return (BlockReason.SHADOW_EXPIRED_NOT_READY, *self.reasons)
        return self.reasons

    def startup_message(self) -> StartupMessage:
        return startup_message(self.state, self.ready, self.reasons, complete=self.complete)


@dataclass(frozen=True, slots=True)
class _Continuity:
    """What `_read_continuity` found, for one month."""

    c_start: datetime | None
    since: datetime
    unreserved: int
    selection: object  # CheckpointSelection
    head: object  # the first epoch row of the current run (`_EPOCHS`), or None when there is no current run
    epochs: list  # [that epoch as an EpochFact] or []: all the run logic (`C`, the SHADOW window) needs of the history


class PostgresBudgetGuard:
    """Reserves paid LLM calls against the monthly budget (a `dask.budget.BudgetReserver`)."""

    def __init__(
        self,
        engine: Engine,
        config: BudgetConfig,
        epoch_id: str,
        *,
        service_tier_policy: str | None = None,
        mode: GuardMode = GuardMode.ENFORCE,
        model: str | None = None,
    ) -> None:
        if not isinstance(config, BudgetConfig):
            raise TypeError("config must be a BudgetConfig")
        if not isinstance(mode, GuardMode):
            raise TypeError("mode must be a GuardMode")
        if model is not None and sanitize_model_name(model) is None:
            raise ValueError("model must look like a model name")
        if not isinstance(epoch_id, str) or not _CALL_ID.fullmatch(epoch_id):
            raise ValueError("epoch_id must be 32 lowercase hex characters")
        policy = getattr(service_tier_policy, "value", service_tier_policy)
        if policy is not None and policy not in SERVICE_TIER_POLICIES:
            raise ValueError("service_tier_policy must be PINNED_DEFAULT or PROJECT_ATTESTED_DEFAULT")
        self._engine = engine
        self._config = config
        self._epoch_id = epoch_id
        # What the adapter that sends the calls uses. When set, a price row attesting another policy
        # does not cover this guard's calls (ADR-023 §3.3.1 item 7e). The wrapper checks the adapter
        # against it at construction.
        self.service_tier_policy: str | None = policy
        # Only so that a standing warning is logged once per process and month, not once per call. Never read
        # by a decision.
        self._warned: set[tuple[str, str]] = set()
        # What the operator configured for this process. The state is *derived* from it, the epochs and the
        # database clock on every call (`_state`).
        self._mode = mode
        self._model = model  # the model `readiness()` judges the price and the attestation of
        # Counts of what SHADOW let out. In-process; the durable trace is the ledger rows nobody reserved.
        self.shadow_would_block = 0
        self.shadow_unreserved = 0
        self._expired_notice_at: float | None = None
        self._closed = False
        self._guard = threading.Lock()

    # ------------------------------------------------------------------ start-up

    @classmethod
    def start(
        cls,
        engine: Engine,
        config: BudgetConfig,
        *,
        environment: str,
        model: str | None,
        ledger_enabled: bool = True,
        service_tier_policy: str | None = None,
        mode: GuardMode = GuardMode.ENFORCE,
    ) -> PostgresBudgetGuard:
        """Record this process start, in `mode`, as an epoch, then return the guard.

        A start that cannot be recorded raises: a guard that cannot show when it began has no
        continuity to stand on (ADR-023 D-2). The epoch is also what opens the SHADOW window, and what
        ends a run when the mode is `OFF`.
        """
        if not isinstance(mode, GuardMode):
            raise TypeError("mode must be a GuardMode")
        if not isinstance(config, BudgetConfig):
            raise TypeError("config must be a BudgetConfig")
        if model is not None and sanitize_model_name(model) is None:
            raise ValueError("model must look like a model name")
        epoch_id = new_call_id()
        with engine.begin() as connection:
            connection.execute(
                _INSERT_EPOCH,
                {
                    "epoch_id": epoch_id,
                    "environment": environment,
                    "schema_revision": EXPECTED_SCHEMA_REVISION,
                    "guard_mode": mode.value,
                    "ledger_enabled": bool(ledger_enabled),
                    "model": model,
                    "config_fingerprint": config_fingerprint(config, model=model),
                    "budget_krw": config.monthly_budget_krw,
                    "usable_ratio": config.usable_ratio,
                },
            )
        return cls(engine, config, epoch_id, service_tier_policy=service_tier_policy, mode=mode, model=model)

    @property
    def epoch_id(self) -> str:
        return self._epoch_id

    @property
    def checks(self) -> frozenset[CheckGroup]:
        return S7_CHECKS

    def close(self) -> None:
        with self._guard:
            if not self._closed:
                self._closed = True
                self._engine.dispose()

    # --------------------------------------------------------------------- reads

    def spend(self, month: CalendarMonth) -> MonthSpend:
        """What the month has cost so far, as the reservation transaction sees it (no lock taken)."""
        with self._engine.connect() as connection:
            connection = connection.execution_options(isolation_level="READ COMMITTED")
            with connection.begin():
                connection.execute(_READ_ONLY)
                heads = self._price_heads(connection)
                now = connection.execute(_FACTS).one()[0]
                read = self._read_continuity(connection, month, now)
                return self._month_spend(connection, month, heads[0], read.selection.checkpoint)

    def continuity(self, month: CalendarMonth) -> ContinuityReport:
        """What the continuity checks see for `month` (no lock taken; the same reads the reservation makes)."""
        with self._engine.connect() as connection:
            connection = connection.execution_options(isolation_level="READ COMMITTED")
            with connection.begin():
                connection.execute(_READ_ONLY)
                now = connection.execute(_FACTS).one()[0]
                return self._report(connection, month, now)

    # ------------------------------------------------------------------- reserve

    def reserve(
        self,
        *,
        call_id: str,
        occurred_at: datetime,
        purpose: UsagePurpose,
        model: str,
        prompt_bytes: int,
    ) -> ReservationQuote | None:
        """Reserve one call, or raise `BudgetBlocked`. Nothing is written unless the call is admitted.

        Returns `None` for a call that goes out without a reservation: in `OFF` always, in `SHADOW` when the
        call cannot be priced (counted in `shadow_unreserved`). `ENFORCE` and `SHADOW_EXPIRED` never do.
        """
        try:
            return self._reserve(call_id, occurred_at, purpose, model, prompt_bytes)
        except BudgetBlocked as blocked:
            if blocked.state is GuardState.SHADOW_EXPIRED:
                self._notice_expired()
            _logger.warning(
                "budget blocked",
                extra={
                    "reasons": [r.value for r in blocked.reasons],
                    "invariants": [i.value for i in blocked.invariants],
                    "purpose": getattr(purpose, "value", None),
                    "state": blocked.state.value,
                },
            )
            raise
        except Exception as exc:  # noqa: BLE001 - everything else is a reason the call cannot be counted
            _logger.error(
                "budget reservation failed",
                extra={
                    "error_type": type(exc).__name__,
                    "sqlstate": _sqlstate(exc),
                    "purpose": getattr(purpose, "value", None),
                },
            )
            # In every mode: a call whose reservation could not be recorded does not go out. The state is not
            # known (the epochs could not be read), so the configured mode names it.
            raise BudgetBlocked((BlockReason.GUARD_UNAVAILABLE,), state=self._configured_state()) from None

    def _configured_state(self) -> GuardState:
        return {
            GuardMode.OFF: GuardState.OFF,
            GuardMode.SHADOW: GuardState.SHADOW,
            GuardMode.ENFORCE: GuardState.ENFORCE,
        }[self._mode]

    def _state(self, epochs: list, now: datetime) -> tuple[GuardState, datetime | None]:
        """What the guard is, from the mode and the epochs, at the database's `now` (§3.6 SHADOW expiry).

        The window opens only for a run that began in SHADOW, from that first epoch's `started_at`, once; it
        ends at exactly `shadow_max_days`; and a SHADOW whose window cannot be shown is expired.
        """
        window_start = shadow_window_start(epochs)
        return resolve_state(self._mode, window_start=window_start, now=now, config=self._config), window_start

    def _reserve(
        self, call_id: str, occurred_at: datetime, purpose: UsagePurpose, model: str, prompt_bytes: int
    ) -> ReservationQuote | None:
        if not isinstance(call_id, str) or not _CALL_ID.fullmatch(call_id):
            raise ValueError("call_id must be 32 lowercase hex characters")
        if not isinstance(purpose, UsagePurpose):
            raise TypeError("purpose must be a UsagePurpose")
        if sanitize_model_name(model) is None:
            raise ValueError("model must look like a model name")
        month = month_of(occurred_at)  # also refuses a naive time
        if self._mode is GuardMode.OFF:
            return None  # nothing is checked and nothing is reserved
        with self._engine.connect() as connection:
            connection = connection.execution_options(isolation_level="READ COMMITTED")
            with connection.begin():
                connection.execute(_LOCK, {"namespace": BUDGET_LOCK_NAMESPACE, "month": month_ordinal(month)})
                now, isolation = connection.execute(_FACTS).one()
                if isolation != "read committed":
                    raise RuntimeError("the reservation transaction is not READ COMMITTED")
                heads, source_checked, attested = self._price_heads(connection)
                cont = self._read_continuity(connection, month, now)
                c_start, unreserved, selection = cont.c_start, cont.unreserved, cont.selection
                state, _window = self._state(cont.epochs, now)
                spend = self._month_spend(connection, month, heads, selection.checkpoint)
                price = resolve_price(heads, model, occurred_at)
                registered = self._registered_rate(connection, month)
                evidence = None if price is None else attested[price.price_id]
                # Only a model with an attestation can have it violated; an unattested one is blocked
                # before the invariants matter, so the pairs are not read for it.
                violated = (
                    ()
                    if price is None or evidence is None
                    else self._violated_invariants(connection, model, price.effective_from)
                )
                facts = GuardFacts(
                    now=now,
                    occurred_at=occurred_at,
                    purpose=purpose,
                    model=model,
                    prompt_bytes=prompt_bytes,
                    spend=spend,
                    price=None if price is None else PriceFacts(price, source_checked[price.price_id], evidence),
                    registered_krw_per_usd=registered,
                    violated_invariants=violated,
                    adapter_service_tier_policy=self.service_tier_policy,
                    continuity_start=c_start,
                    unreserved_rows_since_checkpoint=unreserved,
                )
                decision = decide(facts, self._config, state=state, checks=S7_CHECKS)
                if not decision.admit:
                    if BlockReason.COVERAGE_GAP in decision.reasons:
                        # Why no checkpoint was accepted, by rule name only (no ids, no figures).
                        _logger.warning(
                            "budget coverage gap",
                            extra={
                                "ignored": sorted({i.value for o in selection.ignored for i in o.issues}),
                                "continuity": c_start is not None,
                            },
                        )
                    # Leaving the block rolls the transaction back: no reservation, nothing written.
                    raise BudgetBlocked(decision.log_reasons, state=state, invariants=decision.invariants)
                quote = decision.quote
                if quote is None:
                    # Only SHADOW admits a call it cannot price: ENFORCE and SHADOW_EXPIRED block it (no price,
                    # a prompt over the limit), so an admitted call there always has a quote.
                    assert state is GuardState.SHADOW
                else:
                    inserted = connection.execute(
                        _INSERT_RESERVATION,
                        {
                            "call_id": call_id,
                            "occurred_at": occurred_at,
                            "purpose": purpose.value,
                            "model": model,
                            "price_id": quote.price_id,
                            "reserved_usd": quote.reserved_usd,
                            "input_bound_tokens": quote.input_bound_tokens,
                            "output_bound_tokens": quote.output_bound_tokens,
                            "epoch_id": self._epoch_id,
                            "limit_usd": usable_limit_usd(self._config, registered),
                            "spent_before_usd": round_up_usd(spend.total_usd),
                        },
                    ).first()
                    if inserted is None:
                        # The call id is already reserved. Returning the quote again would let one
                        # reservation stand behind two calls (a binding admits one), so the second
                        # attempt is refused and the first row stands, counted once. This blocks in
                        # SHADOW too: a reservation that cannot be recorded does not go out.
                        raise RuntimeError("duplicate reservation")
        # Committed. What SHADOW let out, and the standing warnings, are said once the call is safely recorded.
        if decision.would_block:
            self._note_would_block(decision, purpose)
        if decision.unreserved:
            self._note_unreserved(decision, purpose)
        if state is GuardState.SHADOW_EXPIRED:
            self._notice_expired()
        self._warn(month, decision.warnings, spend.external_exceeds_internal)
        return quote

    # ------------------------------------------------------------ transaction parts

    @staticmethod
    def _price_heads(
        connection,
    ) -> tuple[tuple[PriceVersion, ...], dict[str, datetime], dict[str, AssumptionEvidence | None]]:
        rows = connection.execute(_PRICES).all()
        prices = [
            PriceVersion(
                price_id=row.price_id,
                model=row.model,
                effective_from=row.effective_from,
                input_usd_per_mtok=Decimal(row.input_usd_per_mtok),
                cached_input_usd_per_mtok=(
                    None if row.cached_input_usd_per_mtok is None else Decimal(row.cached_input_usd_per_mtok)
                ),
                output_usd_per_mtok=Decimal(row.output_usd_per_mtok),
                supersedes_price_id=row.supersedes_price_id,
            )
            for row in rows
        ]
        heads = resolve_heads(prices, identity="price_id", supersedes="supersedes_price_id")
        return (
            tuple(heads),
            {row.price_id: row.source_checked_at for row in rows},
            {row.price_id: PostgresBudgetGuard._evidence(row) for row in rows},
        )

    @staticmethod
    def _evidence(row) -> AssumptionEvidence | None:
        """The attestation on a price row, or `None` when the row carries none (or not all of it).

        The table's CHECK makes the six columns all-or-none; a row that is somehow partial is read as
        not attested rather than half-trusted.
        """
        fields = (
            row.budget_assumption_set,
            row.service_tier_policy,
            row.dedicated_key_attested,
            row.regional_processing,
            row.assumption_checked_at,
        )
        if any(value is None for value in fields):
            return None
        return AssumptionEvidence(
            assumption_set=row.budget_assumption_set,
            service_tier_policy=row.service_tier_policy,
            dedicated_key_attested=row.dedicated_key_attested,
            regional_processing=row.regional_processing,
            checked_at=row.assumption_checked_at,
        )

    @staticmethod
    def _violated_invariants(connection, model: str, since: datetime) -> tuple[Invariant, ...]:
        i1, i2, i3, i4 = connection.execute(_INVARIANTS, {"model": model, "since": since}).one()
        found = (
            (Invariant.I1_INPUT_ABOVE_BOUND, i1),
            (Invariant.I2_OUTPUT_ABOVE_BOUND, i2),
            (Invariant.I3_SERVICE_TIER_NOT_VERIFIED, i3),
            (Invariant.I4_RESPONSE_NOT_VERIFIED, i4),
        )
        return tuple(invariant for invariant, violated in found if violated is True)

    @staticmethod
    def _registered_rate(connection, month: CalendarMonth) -> Decimal | None:
        fx_heads = resolve_heads(
            (
                FxRate(
                    rate_id=row.rate_id,
                    krw_per_usd=Decimal(row.krw_per_usd),
                    effective_from=row.effective_from,
                    supersedes_rate_id=row.supersedes_rate_id,
                )
                for row in connection.execute(_RATES).all()
            ),
            identity="rate_id",
            supersedes="supersedes_rate_id",
        )
        rate = resolve_fx(fx_heads, month)
        return None if rate is None else rate.krw_per_usd

    def _month_spend(
        self, connection, month: CalendarMonth, heads, checkpoint: Checkpoint | None = None
    ) -> MonthSpend:
        records: list[SpendRecord] = []
        for row in connection.execute(_MONTH_ROWS, {"start": month.start, "end": month.end}).all():
            call_id, occurred_at, reserved, has_ledger, model, status, tokens_in, cached, tokens_out = row
            ledger = None
            if has_ledger:
                ledger = LedgerFacts(
                    usage_status=status,
                    model=model,
                    input_tokens=None if tokens_in is None else int(tokens_in),
                    cached_tokens=None if cached is None else int(cached),
                    output_tokens=None if tokens_out is None else int(tokens_out),
                    price=None if model is None else resolve_price(heads, model, occurred_at),
                )
            spend: CallSpend = call_spend(
                reserved_usd=None if reserved is None else Decimal(reserved),
                ledger=ledger,
                config=self._config,
            )
            records.append(SpendRecord(occurred_at, spend))
        return month_spend(month, records, checkpoint=checkpoint)


    # ------------------------------------------------------------------ continuity (S7)

    def _read_continuity(self, connection, month: CalendarMonth, now: datetime) -> _Continuity:
        """`C`, where unreserved rows are looked for from, how many there are, the checkpoint selection and the
        epochs, for `month`.

        `C` is where the unbroken, guarded, ledgered run of epochs began; the observations are judged
        against it (V-4). Unreserved ledger rows are looked for from the checkpoint's cutoff — or the
        month's start — but not before `C`: a row from before the guard existed is a coverage gap
        (reported as such), not a bypass.
        """
        head = connection.execute(_EPOCHS).first()  # the run's first epoch only (see `_EPOCHS`): O(1) in the history
        epochs = (
            []
            if head is None
            else [EpochFact(started_at=head.started_at, mode=GuardMode(head.guard_mode), ledger_enabled=head.ledger_enabled is True)]
        )
        c_start = continuity_start(epochs)
        observations = [
            Observation(
                observation_id=r.observation_id,
                month=CalendarMonth.parse(r.month),
                cutoff_at=r.cutoff_at,
                external_spend_usd=Decimal(r.external_spend_usd),
                observed_at=r.observed_at,
                key_scope_attested=r.key_scope_attested is True,
                entered_at=r.entered_at,
            )
            for r in connection.execute(_OBSERVATIONS, {"month": month.label}).all()
        ]
        selection = select_checkpoint(
            observations, month=month, continuity_start=c_start, config=self._config, now=now
        )  # (`now`: the database's, the same instant every other rule of this read uses)
        anchor = month.start if selection.checkpoint is None else selection.checkpoint.cutoff_at
        since = anchor if c_start is None else max(anchor, c_start)
        unreserved = int(connection.execute(_UNRESERVED, {"since": since, "end": month.end}).scalar_one())
        return _Continuity(c_start, since, unreserved, selection, head, epochs)

    def _report(self, connection, month: CalendarMonth, now: datetime) -> ContinuityReport:
        read = self._read_continuity(connection, month, now)
        c_start, since, unreserved, selection, head = read.c_start, read.since, read.unreserved, read.selection, read.head
        heads = self._price_heads(connection)[0]
        spend = self._month_spend(connection, month, heads, selection.checkpoint)
        changes = (
            ()
            if head is None  # (no current run: nothing to compare)
            else tuple(
                connection.execute(
                    _RUN_CONFIG_CHANGES, {"head_started_at": head.started_at, "head_epoch_id": head.epoch_id}
                ).scalars()
            )
        )
        anchor = month.start if selection.checkpoint is None else selection.checkpoint.cutoff_at
        return ContinuityReport(
            month=month,
            now=now,
            continuity_start=c_start,
            checkpoint=selection.checkpoint,
            ignored=selection.ignored,
            anchor=anchor,
            since=since,
            unreserved_rows=unreserved,
            reconciliation_age=now - anchor,
            config_changes=changes,
            external_exceeds_internal=spend.external_exceeds_internal,
        )

    def _warn(self, month: CalendarMonth, warnings, external_exceeds_internal: bool) -> None:
        """Log a standing warning once per process and month. Names only: no figure, no id."""
        names = [w.value for w in warnings if w in (GuardWarning.RECONCILIATION_DUE, GuardWarning.LOW_HEADROOM)]
        if external_exceeds_internal:
            names.append("EXTERNAL_EXCEEDS_INTERNAL")
        with self._guard:
            fresh = [n for n in names if (month.label, n) not in self._warned]
            self._warned.update((month.label, n) for n in fresh)
        if fresh:
            _logger.warning("budget warning", extra={"warnings": fresh, "month": month.label})


    # ----------------------------------------------------------- SHADOW and the expiry notice (S8)

    def _note_would_block(self, decision, purpose: UsagePurpose) -> None:
        """SHADOW let out a call the checks would have refused: say what, by name only (§3.6)."""
        with self._guard:
            self.shadow_would_block += 1
        _logger.warning(
            "budget would block",
            extra={
                "reasons": [r.value for r in decision.reasons],
                "invariants": [i.value for i in decision.invariants],
                "purpose": purpose.value,
                "state": decision.state.value,
            },
        )

    def _note_unreserved(self, decision, purpose: UsagePurpose) -> None:
        """SHADOW let out a call it could not price, so it holds no reservation (counted in memory; the ledger
        row it leaves is what the bypass check later explains by a checkpoint)."""
        with self._guard:
            self.shadow_unreserved += 1
        _logger.warning(
            "budget shadow unreserved",
            extra={"reasons": [r.value for r in decision.reasons], "purpose": purpose.value},
        )

    def _notice_expired(self) -> None:
        """The window is over and ENFORCE has not been confirmed: say so, at most once an hour per process."""
        now = _monotonic()
        with self._guard:
            last = self._expired_notice_at
            if last is not None and now - last < EXPIRED_NOTICE_SECONDS:
                return
            self._expired_notice_at = now
        _logger.warning(
            "budget shadow window ended; set the mode to ENFORCE to confirm it",
            extra={"state": GuardState.SHADOW_EXPIRED.value},
        )

    # ------------------------------------------------------------------ readiness (S8)

    def readiness(self, model: str | None = None) -> Readiness:
        """The state and the readiness of the guard, now, and why it is not ready (ADR-023 §3.6 items 3, 5-1, 6).

        Read-only in every sense that can be shown: the transaction is `READ ONLY` (a write in it is an
        error), no advisory lock is taken, no epoch is written, no reservation is made. It judges the model of
        the guard (or `model`) at the database's `now` and the month it is in, with a call of no size: the
        readiness reasons never depend on a call, so the answer is the same whatever is asked next.
        A read that fails raises; the caller decides what an unreadable guard is.
        """
        judged = model if model is not None else self._model
        if judged is not None and sanitize_model_name(judged) is None:
            raise ValueError("model must look like a model name")
        with self._engine.connect() as connection:
            connection = connection.execution_options(isolation_level="READ COMMITTED")
            with connection.begin():
                connection.execute(_READ_ONLY)
                now = connection.execute(_FACTS).one()[0]
                return self._readiness_in(connection, now, judged)

    def _readiness_in(self, connection, now: datetime, judged: str | None) -> Readiness:
        """`readiness()` inside a transaction someone else opened (read-only, at `now`): what `diagnostics()` shares."""
        month = month_of(now)
        cont = self._read_continuity(connection, month, now)
        state, window_start = self._state(cont.epochs, now)
        window_end = None if window_start is None else shadow_window_end(window_start, self._config)
        if state is GuardState.OFF:
            return Readiness(state, self._mode, False, (), (), True, S7_CHECKS, month, now, judged, None, None)
        heads, source_checked, attested = self._price_heads(connection)
        spend = self._month_spend(connection, month, heads, cont.selection.checkpoint)
        price = None if judged is None else resolve_price(heads, judged, now)
        evidence = None if price is None else attested[price.price_id]
        violated = (
            ()
            if price is None or evidence is None
            else self._violated_invariants(connection, judged, price.effective_from)
        )
        facts = GuardFacts(
            now=now,
            occurred_at=now,
            purpose=UsagePurpose.GENERATION,
            model=judged if judged is not None else "unconfigured",
            prompt_bytes=0,
            spend=spend,
            price=None if price is None else PriceFacts(price, source_checked[price.price_id], evidence),
            registered_krw_per_usd=self._registered_rate(connection, month),
            violated_invariants=violated,
            adapter_service_tier_policy=self.service_tier_policy,
            continuity_start=cont.c_start,
            unreserved_rows_since_checkpoint=cont.unreserved,
        )
        decision = decide(facts, self._config, state=state, checks=S7_CHECKS)
        return Readiness(
            state=state,
            mode=self._mode,
            ready=decision.ready,
            reasons=decision.readiness_reasons,
            warnings=decision.warnings,
            complete=decision.complete,
            checks=decision.checks,
            month=month,
            now=now,
            model=judged,
            window_start=window_start,
            window_end=window_end,
        )

    # ---------------------------------------------------------------- diagnostics (S10)

    def diagnostics(
        self,
        month: CalendarMonth | None = None,
        *,
        journal_call_ids: frozenset[str] | None = None,
        epoch_history: int = 20,
    ) -> Diagnostics:
        """Everything an operator needs to know about the guard, in one report (ADR-023 §3.8).

        One `READ ONLY` transaction at `REPEATABLE READ` and one database instant: the readiness, the spend, the
        continuity, the models and the orphans are the same moment's. Nothing is written, no lock is taken, no
        epoch is started, no provider is reached; a SELECT-only role is enough. `month` defaults to the month the
        database's clock is in; the state and the readiness are always those of *now*. `journal_call_ids` are
        call ids read from the operator's journal (the ledger sink logs the id of every write it failed); the
        orphans among them are counted — never listed. A read that fails raises.
        """
        with self._engine.connect() as connection:
            connection = connection.execution_options(isolation_level="REPEATABLE READ")
            with connection.begin():
                connection.execute(_READ_ONLY)
                now = connection.execute(_FACTS).one()[0]
                return self._diagnose(connection, now, month, journal_call_ids, epoch_history)

    def _diagnose(
        self, connection, now: datetime, month: CalendarMonth | None, journal: frozenset[str] | None, history: int
    ) -> Diagnostics:
        config = self._config
        current_month = month_of(now)
        month = current_month if month is None else month
        readiness = self._readiness_in(connection, now, self._model)
        report = self._report(connection, month, now)
        cont = self._read_continuity(connection, month, now)
        heads, source_checked, attested = self._price_heads(connection)
        spend = self._month_spend(connection, month, heads, report.checkpoint)
        registered = self._registered_rate(connection, month)
        rate = effective_krw_per_usd(config, registered)
        limit_krw = config.usable_limit_krw

        # -- the month's rows, classified (the same rows the aggregate counted)
        # The epoch history is read as counts and a window, never whole (M11-4 R4): the total and the latest start, the
        # size of the current run, and the last `history` starts — whatever the guard has recorded in all.
        keep = max(1, history)
        epoch_total, latest_start = connection.execute(_DIAG_EPOCH_TOTAL).one()
        recent = list(reversed(connection.execute(_DIAG_EPOCHS, {"n": keep + 1}).all()))  # oldest first
        # (a reservation made before the newest start is an orphan "after a restart": only the newest start matters)
        epoch_starts = [] if latest_start is None else [latest_start]
        facts: list[ReservationFacts] = []
        amounts = {SpendBasis.ACTUAL: Decimal(0), SpendBasis.RESERVED: Decimal(0), SpendBasis.UNRESERVED_PENALTY: Decimal(0)}
        window = {"start": month.start, "end": month.end}
        for row in connection.execute(_DIAG_RESERVATIONS, window).all():
            (call_id, reserved_at, occurred_at, purpose, model, reserved, has_ledger, status, outcome,
             ledger_model, tokens_in, cached, tokens_out) = row
            ledger = None
            if has_ledger:
                ledger = LedgerFacts(
                    usage_status=status,
                    model=ledger_model,
                    input_tokens=None if tokens_in is None else int(tokens_in),
                    cached_tokens=None if cached is None else int(cached),
                    output_tokens=None if tokens_out is None else int(tokens_out),
                    price=None if ledger_model is None else resolve_price(heads, ledger_model, occurred_at),
                )
            counted = call_spend(reserved_usd=Decimal(reserved), ledger=ledger, config=config)
            amounts[counted.basis] += counted.amount_usd
            unknown = None
            if has_ledger and counted.basis is not SpendBasis.ACTUAL and status == "REPORTED":
                cost = call_cost_usd(
                    usage_status=status, model=ledger_model, input_tokens=ledger.input_tokens,
                    cached_tokens=ledger.cached_tokens, output_tokens=ledger.output_tokens, price=ledger.price,
                )
                unknown = cost.value if isinstance(cost, UnknownReason) else None
            facts.append(
                ReservationFacts(
                    reserved_at=reserved_at, purpose=purpose, model=model, reserved_usd=Decimal(reserved),
                    has_ledger=bool(has_ledger), usage_status=status, outcome=outcome,
                    settled=counted.basis is SpendBasis.ACTUAL, unknown_reason=unknown, call_id=call_id,
                )
            )
        for occurred_at, model, status, tokens_in, cached, tokens_out in connection.execute(
            _DIAG_UNRESERVED_ROWS, window
        ).all():
            ledger = LedgerFacts(
                usage_status=status,
                model=model,
                input_tokens=None if tokens_in is None else int(tokens_in),
                cached_tokens=None if cached is None else int(cached),
                output_tokens=None if tokens_out is None else int(tokens_out),
                price=None if model is None else resolve_price(heads, model, occurred_at),
            )
            counted = call_spend(reserved_usd=None, ledger=ledger, config=config)
            amounts[counted.basis] += counted.amount_usd

        with localcontext(Context(prec=60)):
            internal_total = sum(amounts.values(), Decimal(0))
            internal_counted = spend.internal_prefix_usd + spend.after_usd
            spent_krw_exact = spend.total_usd * rate
            remaining_krw_exact = limit_krw - spent_krw_exact
            limit_usd = usable_limit_usd(config, registered)
            remaining_usd = limit_usd - spend.total_usd
        orphans = summarize_orphans(
            facts, now=now, ttl=config.provider_wait, epoch_starts=epoch_starts, krw_per_usd=rate,
            limit_krw=limit_krw, journal_call_ids=journal,
        )

        state = StateSection(
            mode=readiness.mode.value,
            state=readiness.state.value,
            ready=readiness.ready,
            reasons=tuple(r.value for r in readiness.reasons),
            log_reasons=tuple(r.value for r in readiness.log_reasons),
            warnings=tuple(w.value for w in readiness.warnings),
            complete=readiness.complete,
            checks=tuple(sorted(c.value for c in readiness.checks)),
            status=readiness.status,
            model=readiness.model,
        )
        head = cont.head  # the first epoch of the current run
        began_in = head.guard_mode if head is not None else None
        in_run = (
            0
            if head is None
            else int(connection.execute(_DIAG_RUN_COUNT, {"head_started_at": head.started_at, "head_epoch_id": head.epoch_id}).scalar_one())
        )
        remaining_window = (
            None
            if readiness.window_end is None or readiness.state is not GuardState.SHADOW
            else max(0, int((readiness.window_end - now).total_seconds()))
        )
        window_section = WindowSection(
            opened=readiness.window_start is not None,
            started_at=readiness.window_start,
            ends_at=readiness.window_end,
            seconds_remaining=remaining_window,
            expired=readiness.state is GuardState.SHADOW_EXPIRED,
            run_began_in=began_in,
            run_started_at=report.continuity_start,
        )
        low_headroom = month == current_month and GuardWarning.LOW_HEADROOM in readiness.warnings
        budget = BudgetSection(
            monthly_budget_krw=config.monthly_budget_krw,
            usable_ratio=config.usable_ratio,
            usable_limit_krw=limit_krw,
            krw_per_usd_ceiling=config.krw_per_usd_ceiling,
            registered_krw_per_usd=registered,
            effective_krw_per_usd=rate,
            usable_limit_usd=limit_usd,
            spent_usd=spend.total_usd,
            spent_krw=money(spent_krw_exact, rounding="up"),
            remaining_usd=remaining_usd,
            remaining_krw=money(remaining_krw_exact, rounding="down"),
            percent_of_limit=None if limit_krw <= 0 else (spent_krw_exact / limit_krw * 100).quantize(Decimal("0.01")),
            exhausted=spent_krw_exact >= limit_krw,
            low_headroom=low_headroom,
        )
        spend_section = SpendSection(
            total_usd=spend.total_usd,
            prefix_usd=spend.prefix_usd,
            internal_prefix_usd=spend.internal_prefix_usd,
            after_usd=spend.after_usd,
            calls=spend.calls,
            overruns=spend.overruns,
            actual_usd=amounts[SpendBasis.ACTUAL],
            held_usd=amounts[SpendBasis.RESERVED],
            penalty_usd=amounts[SpendBasis.UNRESERVED_PENALTY],
            by_basis={basis.value: count for basis, count in spend.by_basis},
            internal_matches=internal_total == internal_counted,
            external_exceeds_internal=spend.external_exceeds_internal,
        )
        observations = connection.execute(
            text("SELECT count(*) FROM llm_budget_observations WHERE month = :month"), {"month": month.label}
        ).scalar_one()
        checkpoint = CheckpointSection(
            valid=report.checkpoint is not None,
            observation_id=None if report.checkpoint is None else report.checkpoint.observation_id,
            cutoff_at=None if report.checkpoint is None else report.checkpoint.cutoff_at,
            external_usd=None if report.checkpoint is None else report.checkpoint.external_spend_usd,
            observations=int(observations),
            ignored=tuple(
                {"observation_id": o.observation_id, "issues": sorted(i.value for i in o.issues)}
                for o in report.ignored
            ),
        )
        anchor = report.anchor
        due_at = anchor + timedelta(days=config.reconciliation_warn_days)
        stale_at = anchor + timedelta(days=config.reconciliation_block_days)
        age = report.reconciliation_age
        status = (
            "STALE"
            if age >= timedelta(days=config.reconciliation_block_days)
            else "DUE" if age >= timedelta(days=config.reconciliation_warn_days) else "OK"
        )
        reconciliation = ReconciliationSection(
            anchor=anchor,
            age_seconds=int(age.total_seconds()),
            status=status,
            warn_after_days=config.reconciliation_warn_days,
            block_after_days=config.reconciliation_block_days,
            due_at=due_at,
            stale_at=stale_at,
            seconds_until_stale=int((stale_at - now).total_seconds()),
        )
        covered = report.checkpoint is not None or (
            report.continuity_start is not None and report.continuity_start <= month.start
        )
        coverage = CoverageSection(
            continuity_start=report.continuity_start,
            covered=covered,
            gap=not covered,
            bypass_suspected=report.unreserved_rows > 0,
            unreserved_rows=report.unreserved_rows,
            unreserved_since=report.since,
        )
        models = tuple(
            self._model_section(connection, now, name, heads, source_checked, attested)
            for name in sorted({h.model for h in heads} | ({self._model} if self._model else set()))
        )
        fingerprint = config_fingerprint(config, model=self._model)
        latest = recent[-1].config_fingerprint if recent else None
        entries = _epoch_entries(recent, self._epoch_id)  # (one start before the window, so the first shown can say "changed")
        epochs = EpochSection(
            total=int(epoch_total),
            in_current_run=in_run,
            current_fingerprint=fingerprint,
            latest_epoch_fingerprint=latest,
            matches_latest_epoch=latest is not None and latest == fingerprint,
            config_changes=report.config_changes,
            history=tuple(entries[-keep:]),
        )
        anomalies, warnings = derive_signals(
            state=state, spend=spend_section, orphans=orphans, reconciliation=reconciliation,
            coverage=coverage, models=models, budget=budget,
        )
        return Diagnostics(
            schema_version=DIAGNOSTICS_SCHEMA_VERSION,
            generated_at=now,
            month=month.label,
            month_start=month.start,
            month_end=month.end,
            month_is_current=month == current_month,
            state=state,
            window=window_section,
            budget=budget,
            spend=spend_section,
            orphans=orphans,
            checkpoint=checkpoint,
            reconciliation=reconciliation,
            coverage=coverage,
            models=models,
            epochs=epochs,
            anomalies=anomalies,
            warnings=warnings,
        )

    def _model_section(self, connection, now: datetime, name: str, heads, source_checked, attested) -> ModelSection:
        config = self._config
        price = resolve_price(heads, name, now)
        evidence = None if price is None else attested[price.price_id]
        violated = (
            ()
            if price is None or evidence is None
            else self._violated_invariants(connection, name, price.effective_from)
        )
        verdict = self._readiness_in(connection, now, name)
        checked = None if price is None else source_checked[price.price_id]

        def days(since: datetime | None) -> Decimal | None:
            return None if since is None else Decimal((now - since).total_seconds() / 86400).quantize(Decimal("0.1"))

        return ModelSection(
            model=name,
            guard_model=name == self._model,
            price_id=None if price is None else price.price_id,
            price_effective_from=None if price is None else price.effective_from,
            price_checked_at=checked,
            price_age_days=days(checked),
            price_stale=None if checked is None else now - checked >= timedelta(days=config.price_max_age_days),
            attested=evidence is not None,
            assumption_set=None if evidence is None else evidence.assumption_set,
            service_tier_policy=None if evidence is None else evidence.service_tier_policy,
            regional_processing=None if evidence is None else evidence.regional_processing,
            assumption_checked_at=None if evidence is None else evidence.checked_at,
            assumption_age_days=None if evidence is None else days(evidence.checked_at),
            assumption_stale=(
                None if evidence is None else now - evidence.checked_at >= timedelta(days=config.assumption_max_age_days)
            ),
            violated_invariants=tuple(i.value for i in violated),
            ready=verdict.ready,
            reasons=tuple(r.value for r in verdict.reasons),
        )

    def log_startup(self) -> None:
        """Say at start-up what the guard is and whether it is ready (never `ready` for one that is not).

        Best effort: a guard whose readiness cannot be read still starts — each call it is asked for fails
        closed on its own — and says so.
        """
        try:
            report = self.readiness()
        except Exception as exc:  # noqa: BLE001
            _logger.error(
                "budget readiness unavailable",
                extra={"error_type": type(exc).__name__, "sqlstate": _sqlstate(exc)},
            )
            return
        message = report.startup_message()
        _logger.log(logging.INFO if message.level == "INFO" else logging.WARNING, message.text)
        if report.state is GuardState.SHADOW_EXPIRED:
            self._notice_expired()


def _epoch_entries(epoch_rows, current_epoch_id: str) -> list[EpochEntry]:
    entries: list[EpochEntry] = []
    previous = None
    for row in epoch_rows:
        entries.append(
            EpochEntry(
                epoch_id=row.epoch_id,
                started_at=row.started_at,
                mode=row.guard_mode,
                ledger_enabled=row.ledger_enabled is True,
                environment=row.environment,
                schema_revision=row.schema_revision,
                model=row.model,
                config_fingerprint=row.config_fingerprint,
                budget_krw=Decimal(row.budget_krw),
                usable_ratio=Decimal(row.usable_ratio),
                config_changed=previous is not None and previous != row.config_fingerprint,
                current=row.epoch_id == current_epoch_id,
            )
        )
        previous = row.config_fingerprint
    return entries


def open_budget_guard(
    url: str,
    *,
    environment: str,
    connect_timeout_seconds: int,
    config: BudgetConfig,
    model: str | None,
    ledger_enabled: bool = True,
    pool_size: int = BUDGET_POOL_SIZE,
    service_tier_policy: str | None = None,
    mode: GuardMode = GuardMode.ENFORCE,
    start: bool = True,
) -> PostgresBudgetGuard:
    """Open the guard's own pool, verify the database, record this start, and return the guard.

    `start=False` is the deploy preflight's form (M11-4 S11): the same three verifications and the same guard
    object, but **no epoch is written** — a rehearsal of the start that leaves the database as it found it.

    The same three checks the conversation store makes, in the same order, because the guard shares
    its database and role: the environment marker, the exact schema revision with its catalog (the
    append-only triggers included), and — in production — the least-privileged runtime role. Any
    failure, and a start that cannot be recorded, disposes the engine and raises; the guard never opens
    half-way. A configuration that is missing or invalid never reaches here: `BudgetConfig` refuses it.
    """
    if not isinstance(config, BudgetConfig):
        raise TypeError("config must be a BudgetConfig")
    engine = create_budget_engine(
        url, connect_timeout_seconds=connect_timeout_seconds, pool_size=pool_size
    )
    try:
        verify_database_environment(engine, environment)
        verify_schema_revision(engine)
        if environment == "production":
            verify_production_runtime(engine)
        if not start:
            return PostgresBudgetGuard(
                engine,
                config,
                new_call_id(),  # an id nothing is ever written under: this process starts no epoch
                mode=mode,
                model=model,
                service_tier_policy=service_tier_policy,
            )
        guard = PostgresBudgetGuard.start(
            engine,
            config,
            environment=environment,
            model=model,
            ledger_enabled=ledger_enabled,
            service_tier_policy=service_tier_policy,
            mode=mode,
        )
        guard.log_startup()
        return guard
    except BaseException:
        engine.dispose()
        raise
