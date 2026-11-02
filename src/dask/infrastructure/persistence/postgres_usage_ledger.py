"""PostgreSQL LLM usage ledger — sink and reader (M11-3, ADR-022 Proposed; M11-4 S4, ADR-023).

`PostgresUsageLedgerSink` is the `UsageSink` (`dask.usage`) that stores one row per provider
call in `llm_usage_ledger` (migration 0003; the response-verification columns, 0004). `PostgresUsageLedgerReader` is the read side a
future BudgetGuard (M11-4) will use (`dask.usage_ledger.UsageLedgerReader`). They share a
`LedgerHealthTracker`. Nothing here reserves, blocks or limits spending.

Writing
-------
`INSERT … ON CONFLICT (call_id) DO NOTHING RETURNING call_id`, in the request's own thread,
under a short statement timeout. A row that already exists is not an error: if it carries
the same facts the write is idempotent; if it carries different ones, the first row stays,
the conflict is counted and logged (call id and class only), and the health goes DEGRADED.
Nothing here updates a row — the runtime role could not (`UPDATE` is never granted).

What a response said about itself (ADR-023 P-21)
------------------------------------------------
Every row written here carries a verdict: `response_check` is `VERIFIED`, `UNVERIFIED` or
`NOT_APPLICABLE` (no response was observed), with the `response_model` and `service_tier` the
response reported and, when unverified, the reasons. A row whose verdict is NULL is therefore not
one this sink wrote: it predates revision 0004, was never verified, and is to be read as
unverified. This sink never writes NULL there and nothing backfills it.

**The sink never raises.** A failed write (outage, timeout, constraint, permission) is
counted, logged with its SQLSTATE and the call id — never a token count, URL, host or role —
and the request goes on. That is *fail-open* by design for M11-3: whether a limit must be
enforced when the ledger is unhealthy is M11-4's decision, and it must read
`LedgerHealth` to make it (ADR-022 §6). A lost write leaves **no row**, so the ledger cannot
count it; every monthly figure is a lower bound.

Reading
-------
`monthly_spend` reads one REPEATABLE READ, read-only snapshot: the month's rows grouped by
(model, usage status, the price version in force when each call started, whether cached
tokens were reported/used), the price and exchange-rate versions, and the first recorded
time (collection coverage). The arithmetic is `dask.usage_ledger`'s. A database error is
raised, never turned into an empty month.

The engine is the ledger's own small pool (not the conversation store's), so a slow ledger
cannot starve conversations of connections and the instance lock is untouched.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime
from decimal import Decimal

from sqlalchemy import text
from sqlalchemy.engine import Engine

from dask.infrastructure.persistence.postgres_conversations import (
    _DRIVER_ERRORS,
    _unreachable,
    create_conversation_engine,
    verify_database_environment,
    verify_schema_revision,
)
from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime
from dask.log import current_request_id
from dask.usage import UsageRecord
from dask.usage_ledger import (
    CalendarMonth,
    FxRate,
    LedgerHealth,
    LedgerHealthTracker,
    MonthlySpend,
    PriceVersion,
    UsageGroup,
    resolve_fx,
    resolve_heads,
    summarize_month,
)

__all__ = [
    "LEDGER_LOCK_TIMEOUT_MS",
    "LEDGER_POOL_SIZE",
    "LEDGER_POOL_TIMEOUT_SECONDS",
    "LEDGER_STATEMENT_TIMEOUT_MS",
    "PostgresUsageLedger",
    "PostgresUsageLedgerReader",
    "PostgresUsageLedgerSink",
    "open_usage_ledger",
]

_logger = logging.getLogger("dask.usage.ledger")

# Bounds on every wait the ledger can impose on a chat request (ADR-022 §4). Short on
# purpose: the write is synchronous after the provider answered, so it adds to latency.
LEDGER_STATEMENT_TIMEOUT_MS = 2000
LEDGER_LOCK_TIMEOUT_MS = 1000
LEDGER_POOL_TIMEOUT_SECONDS = 2.0
LEDGER_POOL_SIZE = 2

_SQLSTATE = re.compile(r"[0-9A-Z]{5}")
# A request id is a correlation aid, never a reason to lose a billed call: anything that is not
# a plain short token (a NUL byte the database would refuse, a very long or non-ASCII value) is
# stored as NULL instead of failing the whole row.
_REQUEST_ID = re.compile(r"[0-9A-Za-z._-]{1,64}")

_INSERT = text(
    "INSERT INTO llm_usage_ledger (call_id, occurred_at, request_id, purpose, model, outcome,"
    " usage_status, input_tokens, output_tokens, cached_tokens,"
    " response_model, service_tier, response_check, unverified_reasons)"
    " VALUES (:call_id, :occurred_at, :request_id, :purpose, :model, :outcome,"
    " :usage_status, :input_tokens, :output_tokens, :cached_tokens,"
    " :response_model, :service_tier, :response_check, CAST(:unverified_reasons AS text[]))"
    " ON CONFLICT (call_id) DO NOTHING RETURNING call_id"
)
_STORED = text(
    "SELECT occurred_at, purpose, model, outcome, usage_status, input_tokens, output_tokens,"
    " cached_tokens, response_model, service_tier, response_check, unverified_reasons"
    " FROM llm_usage_ledger WHERE call_id = :call_id"
)

_FIRST_RECORDED = text("SELECT min(recorded_at) FROM llm_usage_ledger")
_PRICES = text(
    "SELECT price_id, model, effective_from, input_usd_per_mtok, cached_input_usd_per_mtok,"
    " output_usd_per_mtok, supersedes_price_id FROM llm_price_versions"
)
_RATES = text(
    "SELECT rate_id, krw_per_usd, effective_from, supersedes_rate_id FROM fx_rate_versions"
)
# The price in force for a call is the newest head (a row nothing supersedes) that had taken
# effect when the call started. Costs are linear in the tokens, so summing tokens per group
# and pricing the sums equals pricing each call.
_GROUPS = text(
    """
    WITH heads AS (
        SELECT p.price_id, p.model, p.effective_from FROM llm_price_versions p
        WHERE NOT EXISTS (SELECT 1 FROM llm_price_versions s WHERE s.supersedes_price_id = p.price_id)
    )
    SELECT l.model, l.usage_status, h.price_id,
           (l.cached_tokens IS NULL) AS cached_null,
           (COALESCE(l.cached_tokens, 0) > 0) AS cached_used,
           count(*), sum(l.input_tokens), sum(l.cached_tokens), sum(l.output_tokens)
    FROM llm_usage_ledger l
    LEFT JOIN LATERAL (
        SELECT hh.price_id FROM heads hh
        WHERE hh.model = l.model AND hh.effective_from <= l.occurred_at
        ORDER BY hh.effective_from DESC LIMIT 1
    ) h ON true
    WHERE l.occurred_at >= :start AND l.occurred_at < :end
    GROUP BY 1, 2, 3, 4, 5
    """
)


def _sqlstate(exc: BaseException) -> str | None:
    state = getattr(getattr(exc, "orig", None), "sqlstate", None)
    return state if isinstance(state, str) and _SQLSTATE.fullmatch(state) else None


class PostgresUsageLedgerSink:
    """`UsageSink` that appends to `llm_usage_ledger`. Never raises."""

    def __init__(self, engine: Engine, health: LedgerHealthTracker | None = None) -> None:
        self._engine = engine
        self.health = LedgerHealthTracker() if health is None else health

    def record(self, record: UsageRecord) -> None:
        try:
            self._write(record)
        except Exception as exc:  # noqa: BLE001 — a ledger failure must not reach the request
            self._failed(record, "write_failed", exc)

    def _write(self, record: UsageRecord) -> None:
        usage = record.usage
        request_id = current_request_id()
        params = {
            "call_id": record.call_id,
            "occurred_at": record.occurred_at,
            # "-" is the logging default outside a request; the column holds NULL then.
            "request_id": request_id
            if isinstance(request_id, str) and _REQUEST_ID.fullmatch(request_id)
            and request_id != "-"
            else None,
            "purpose": record.purpose.value,
            "model": record.model,
            "outcome": record.outcome.value,
            "usage_status": record.usage_status.value,
            "input_tokens": None if usage is None else int(usage.input_tokens),
            "output_tokens": None if usage is None else int(usage.output_tokens),
            "cached_tokens": None
            if usage is None or usage.cached_tokens is None
            else int(usage.cached_tokens),
            "response_model": record.response_model,
            "service_tier": record.service_tier,
            "response_check": record.response_check.value,
            "unverified_reasons": [reason.value for reason in record.unverified_reasons],
        }
        try:
            with self._engine.begin() as connection:
                inserted = connection.execute(_INSERT, params).first()
                stored = (
                    None
                    if inserted is not None
                    else connection.execute(_STORED, {"call_id": record.call_id}).one_or_none()
                )
        except _DRIVER_ERRORS as exc:
            self._failed(record, "write_failed", exc)
            return
        if inserted is not None:
            self.health.success()
            return
        expected = (
            params["occurred_at"], params["purpose"], params["model"], params["outcome"],
            params["usage_status"], params["input_tokens"], params["output_tokens"],
            params["cached_tokens"], params["response_model"], params["service_tier"],
            params["response_check"], params["unverified_reasons"],
        )
        if stored is not None and tuple(stored) == expected:
            self.health.success()  # the same facts again: idempotent
            return
        self.health.conflict()
        _logger.warning(
            "llm usage ledger conflict: call_id already holds different facts",
            extra={"call_id": record.call_id},
        )

    def _failed(self, record: UsageRecord, reason: str, exc: BaseException) -> None:
        try:
            self.health.failure()
            _logger.warning(
                "llm usage ledger write failed",
                extra={
                    "call_id": record.call_id,
                    "reason": reason,
                    "error_type": type(exc).__name__,
                    "sqlstate": _sqlstate(exc),
                },
            )
        except Exception:  # noqa: BLE001
            pass


class PostgresUsageLedgerReader:
    """`UsageLedgerReader` over the same tables. Read-only; raises if it cannot read."""

    def __init__(self, engine: Engine, health: LedgerHealthTracker) -> None:
        self._engine = engine
        self._health = health

    def write_health(self) -> LedgerHealth:
        return self._health.snapshot()

    def monthly_spend(self, month: CalendarMonth) -> MonthlySpend:
        try:
            with self._engine.connect() as connection:
                connection = connection.execution_options(
                    isolation_level="REPEATABLE READ", postgresql_readonly=True
                )
                with connection.begin():
                    first = connection.execute(_FIRST_RECORDED).scalar()
                    prices = connection.execute(_PRICES).all()
                    rates = connection.execute(_RATES).all()
                    rows = connection.execute(
                        _GROUPS, {"start": month.start, "end": month.end}
                    ).all()
        except _DRIVER_ERRORS as exc:
            raise _unreachable(exc) from None
        price_by_id = {
            row.price_id: PriceVersion(
                price_id=row.price_id,
                model=row.model,
                effective_from=row.effective_from,
                input_usd_per_mtok=Decimal(row.input_usd_per_mtok),
                cached_input_usd_per_mtok=(
                    None
                    if row.cached_input_usd_per_mtok is None
                    else Decimal(row.cached_input_usd_per_mtok)
                ),
                output_usd_per_mtok=Decimal(row.output_usd_per_mtok),
                supersedes_price_id=row.supersedes_price_id,
            )
            for row in prices
        }
        groups = [
            UsageGroup(
                model=model,
                usage_status=usage_status,
                price=None if price_id is None else price_by_id.get(price_id),
                calls=int(calls),
                input_tokens=None if input_sum is None else int(input_sum),
                cached_tokens=None if cached_sum is None else int(cached_sum),
                output_tokens=None if output_sum is None else int(output_sum),
            )
            for (
                model, usage_status, price_id, _cached_null, _cached_used,
                calls, input_sum, cached_sum, output_sum,
            ) in rows
        ]
        fx_heads = resolve_heads(
            (
                FxRate(
                    rate_id=row.rate_id,
                    krw_per_usd=Decimal(row.krw_per_usd),
                    effective_from=row.effective_from,
                    supersedes_rate_id=row.supersedes_rate_id,
                )
                for row in rates
            ),
            identity="rate_id",
            supersedes="supersedes_rate_id",
        )
        first_recorded: datetime | None = first
        return summarize_month(
            month, groups, first_recorded_at=first_recorded, fx=resolve_fx(fx_heads, month)
        )


class PostgresUsageLedger:
    """The ledger's parts and what it takes to shut it down."""

    def __init__(self, engine: Engine) -> None:
        self.health = LedgerHealthTracker()
        self.sink = PostgresUsageLedgerSink(engine, self.health)
        self.reader = PostgresUsageLedgerReader(engine, self.health)
        self._engine = engine
        self._closed = False

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._engine.dispose()


def open_usage_ledger(
    url: str,
    *,
    environment: str,
    connect_timeout_seconds: int,
) -> PostgresUsageLedger:
    """Open the ledger's own pool and verify the database before any call is recorded.

    The same three checks the conversation store makes, in the same order, because the
    ledger shares its database and role: the environment marker, the exact schema revision
    with its catalog (including the append-only triggers), and — in production — the
    least-privileged runtime role (`verify_production_runtime`, which now also refuses a
    role that can change or empty the ledger). Any failure disposes the engine and raises;
    the ledger never falls back to logging only.
    """
    engine = create_conversation_engine(
        url,
        lock_timeout_ms=LEDGER_LOCK_TIMEOUT_MS,
        statement_timeout_ms=LEDGER_STATEMENT_TIMEOUT_MS,
        connect_timeout_seconds=connect_timeout_seconds,
        pool_size=LEDGER_POOL_SIZE,
        max_overflow=0,
        pool_timeout=LEDGER_POOL_TIMEOUT_SECONDS,
        connect_args={"application_name": "dask-usage-ledger"},
    )
    try:
        verify_database_environment(engine, environment)
        verify_schema_revision(engine)
        if environment == "production":
            verify_production_runtime(engine)
    except BaseException:
        engine.dispose()
        raise
    return PostgresUsageLedger(engine)
