"""The PostgreSQL budget guard — the reservation transaction (M11-4 S5, ADR-023 §3.1, §3.2, §3.7).

Runs against the disposable cluster of `DASK_TEST_DATABASE_URL` (`requires_postgres`); nothing here
touches an operating database or the OpenAI API. What is pinned, in the order the user asked for it:

  concurrency   many threads, many engines (= many processes' worth of connections) and one exact
                boundary: never more reserved than the month may spend, and the same number admitted
                whoever asks;
  the lock      it is per month (another month does not wait, the same month does), it is the budget's
                own key (the instance lock is a different one), and a request that waited sees what the
                one ahead of it committed — which is the whole reason the transaction is READ COMMITTED;
  failure       a statement that fails, a commit that fails, a dead database, a killed backend, a pool
                with no connection, a statement past its timeout, a lock that cannot be had: no
                reservation is left, the provider is not called, the caller gets `GUARD_UNAVAILABLE`,
                and the next request works;
  duplicates    one `call_id` is one reservation, however often and however concurrently it is tried;
  settlement    what the ledger says replaces the reservation only when it can say it (a priced, reported
                call); a response that failed, usage that was not reported, a model with no price, a
                ledger write that was lost: the reserved amount stays; a ledger row nobody reserved is
                charged the penalty unless it can be priced;
  months        a call counts toward the Asia/Seoul month it *started* in, and no month sees another's.

The pure policy is `test_budget_policy.py` / `test_budget_modes.py`; the wrapper is `test_budget_wrapper.py`.
"""

from __future__ import annotations

import dataclasses
import logging
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from tests_app import pg_support
from tests_app.pg_support import requires_postgres

sa = pytest.importorskip("sqlalchemy")
pytest.importorskip("psycopg")
from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.pool import NullPool  # noqa: E402

import dask.infrastructure.persistence.postgres_budget_guard as guard_module  # noqa: E402
from dask.budget import (  # noqa: E402
    BlockReason,
    BudgetBlocked,
    BudgetConfig,
    BudgetGuardedLLM,
    BudgetReserver,
    CheckGroup,
    GuardState,
    SpendBasis,
    config_fingerprint,
)
from dask.infrastructure.persistence.postgres_budget_guard import (  # noqa: E402
    BUDGET_LOCK_NAMESPACE,
    PostgresBudgetGuard,
    create_budget_engine,
    open_budget_guard,
    usable_limit_usd,
)
from dask.infrastructure.persistence.postgres_instance_lock import INSTANCE_LOCK_KEYS  # noqa: E402
from dask.infrastructure.persistence.postgres_usage_ledger import PostgresUsageLedgerSink  # noqa: E402
from dask.usage import (  # noqa: E402
    CallOutcome,
    TokenUsage,
    UsagePurpose,
    UsageRecord,
    UsageRecordingLLM,
    UsageStatus,
    new_call_id,
)
from dask.usage_ledger import CalendarMonth  # noqa: E402
from tests_app.test_budget_admission import build  # noqa: E402
from tests_app.test_budget_policy import CFG, MODEL  # noqa: E402

pytestmark = requires_postgres

UTC = timezone.utc
OCT = CalendarMonth(2026, 10)
NOV = CalendarMonth(2026, 11)
SEP = CalendarMonth(2026, 9)
T0 = datetime(2026, 10, 10, 3, 0, tzinfo=UTC)  # 2026-10-10 12:00 KST
SMALL = Decimal("0.037806")  # the reservation of a 1,000-byte prompt under CFG and the 0.75/4.50 price
PROMPT = 1000  # bytes
OCT_LAST = datetime(2026, 10, 31, 14, 59, 59, tzinfo=UTC)  # 2026-10-31 23:59:59 KST
NOV_FIRST = datetime(2026, 10, 31, 15, 0, 0, tzinfo=UTC)  # 2026-11-01 00:00:00 KST
# Ten reservations of SMALL cost exactly 567.09 KRW at 1,500 KRW/USD; an eleventh does not fit.
EXACT_TEN = dataclasses.replace(CFG, monthly_budget_krw=Decimal("567.09"), usable_ratio=Decimal(1))
GENEROUS = dict(pool_timeout=30.0, lock_timeout_ms=15000, statement_timeout_ms=15000)

# Since S7 the guard judges a month by the record of the guard itself: a month it did not see from the first
# second needs a checkpoint (COVERAGE_GAP), and the last reconciliation may not be older than 14 days. These
# tests use fixed dates, so they run on a fixed clock — the database's clock as the guard reads it — and on a
# database whose guard has been collecting since before every month they use, exactly as a guard that has been
# running for a while would be.
SIM_NOW = T0 + timedelta(hours=1)  # 2026-10-10 13:00 KST: 9.5 days into October
EARLY = datetime(2026, 8, 1, tzinfo=UTC)
EARLY_EPOCH = "e" * 32
SIM_FACTS = (
    "SELECT TIMESTAMPTZ '" + SIM_NOW.isoformat() + "', current_setting('transaction_isolation')"
)


@pytest.fixture(autouse=True)
def simulated_clock(monkeypatch):
    monkeypatch.setattr(guard_module, "_FACTS", text(SIM_FACTS))


def collect_since(engine, when: datetime = EARLY) -> None:
    """An epoch that began `when` with the guard and the ledger on: collection already under way."""
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_budget_epochs (epoch_id, started_at, environment, schema_revision, guard_mode,"
                " ledger_enabled, model, config_fingerprint, budget_krw, usable_ratio)"
                " VALUES (:id, :at, 'test', :rev, 'ENFORCE', TRUE, :model, :fp, 5000, 0.9)"
                " ON CONFLICT (epoch_id) DO NOTHING"
            ),
            {"id": EARLY_EPOCH, "at": when, "rev": pg_support.head_revision(), "model": MODEL, "fp": "ab" * 32},
        )


def real_epochs(engine) -> list:
    """The epochs the guards under test wrote (not the pre-existing one standing in for earlier running)."""
    with engine.connect() as connection:
        return connection.execute(
            text("SELECT * FROM llm_budget_epochs WHERE epoch_id <> :e ORDER BY started_at"), {"e": EARLY_EPOCH}
        ).mappings().all()


@pytest.fixture(scope="module")
def _engine():
    yield from pg_support.migrated_engine()


@pytest.fixture
def db(_engine):
    pg_support.reset_to_head(_engine)  # append-only tables cannot be truncated: every test starts anew
    return _engine


# ------------------------------------------------------------------------------ helpers


def hex32() -> str:
    return uuid.uuid4().hex


ATTESTATION = dict(
    assumption_set="budget-assumptions-v1",
    policy="PINNED_DEFAULT",
    key_attested=True,
    regional="NONE",
    urls="https://example.org/evidence",
)


def register_price(
    engine,
    *,
    model=MODEL,
    start=datetime(2026, 1, 1, tzinfo=UTC),
    checked_ago=timedelta(0),
    attested=True,
    attest_ago=timedelta(0),
    supersedes=None,
    reason=None,
    **attest,
) -> str:
    """A price row for `model`. By default it carries a valid, fresh attestation (what the guard needs
    to admit anything since S6); `attested=False` registers a bare price, `attest_ago` ages the
    attestation, and `attest` overrides one of its fields."""
    fields = {**ATTESTATION, **attest}
    price_id = hex32()
    columns = (
        ", budget_assumption_set, service_tier_policy, dedicated_key_attested, regional_processing,"
        " assumption_evidence_urls, assumption_checked_at"
        if attested
        else ""
    )
    values = (
        ", :aset, :policy, :key, :regional, :urls, CAST(:sim AS timestamptz) - CAST(:attest_ago AS interval)"
        if attested
        else ""
    )
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
                " cached_input_usd_per_mtok, output_usd_per_mtok, source_url, source_checked_at,"
                " supersedes_price_id, correction_reason" + columns + ")"
                " VALUES (:id, :model, :start, 0.75, 0.075, 4.50, 'https://example.org/pricing',"
                " CAST(:sim AS timestamptz) - CAST(:ago AS interval), :supersedes, :reason" + values + ")"
            ),
            {
                "id": price_id, "model": model, "start": start, "ago": checked_ago, "sim": SIM_NOW,
                "supersedes": supersedes, "reason": reason,
                **(
                    {
                        "aset": fields["assumption_set"], "policy": fields["policy"], "key": fields["key_attested"],
                        "regional": fields["regional"], "urls": fields["urls"], "attest_ago": attest_ago,
                    }
                    if attested
                    else {}
                ),
            },
        )
    return price_id


def register_rate(engine, *, start, rate) -> str:
    rate_id = hex32()
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO fx_rate_versions (rate_id, krw_per_usd, effective_from, source_url,"
                " source_checked_at) VALUES (:id, :rate, :start, 'https://example.org/fx', now())"
            ),
            {"id": rate_id, "rate": rate, "start": start},
        )
    return rate_id


class Guards:
    """Builds guards on the test database and disposes every engine it made."""

    def __init__(self, engine) -> None:
        self.engine = engine
        self.url = engine.url.render_as_string(hide_password=False)
        self._made: list[PostgresBudgetGuard] = []

    def make(
        self,
        config: BudgetConfig = CFG,
        *,
        pool_size: int = 4,
        service_tier_policy=None,
        history: bool = True,
        **timeouts,
    ) -> PostgresBudgetGuard:
        if history:
            collect_since(self.engine)
        budget_engine = create_budget_engine(self.url, connect_timeout_seconds=5, pool_size=pool_size, **timeouts)
        guard = PostgresBudgetGuard.start(
            budget_engine, config, environment="test", model=MODEL, service_tier_policy=service_tier_policy
        )
        self._made.append(guard)
        return guard

    def close(self) -> None:
        for guard in self._made:
            guard.close()


@pytest.fixture
def guards(db):
    made = Guards(db)
    yield made
    made.close()


@pytest.fixture
def priced(db):
    return register_price(db)


def reserve(guard, *, at=T0, prompt_bytes=PROMPT, model=MODEL, purpose=UsagePurpose.GENERATION, call_id=None):
    return guard.reserve(
        call_id=call_id or hex32(), occurred_at=at, purpose=purpose, model=model, prompt_bytes=prompt_bytes
    )


def outcome(guard, **kwargs):
    """('admitted', quote) or ('blocked', reasons) — never raises for a block."""
    try:
        return "admitted", reserve(guard, **kwargs)
    except BudgetBlocked as blocked:
        return "blocked", blocked.reasons


def reservation_rows(engine):
    with engine.connect() as connection:
        return connection.execute(text("SELECT * FROM llm_budget_reservations ORDER BY reserved_at")).mappings().all()


def reservation_count(engine) -> int:
    with engine.connect() as connection:
        return connection.execute(text("SELECT count(*) FROM llm_budget_reservations")).scalar_one()


def reserved_total(engine) -> Decimal:
    with engine.connect() as connection:
        return Decimal(connection.execute(text("SELECT COALESCE(sum(reserved_usd), 0) FROM llm_budget_reservations")).scalar_one())


_UNSET = object()


def add_ledger(
    engine,
    *,
    call_id,
    at,
    status="REPORTED",
    outcome_="SUCCEEDED",
    model=MODEL,
    tokens=(100, 0, 10),
    purpose="GENERATION",
    tier=_UNSET,
    response_model=_UNSET,
    check=_UNSET,
    reasons=_UNSET,
    legacy=False,
):
    """A ledger row as the sink writes it today. A response that came is VERIFIED on the standard tier under
    a dated snapshot of the model; no response is NOT_APPLICABLE. Each of the four verification columns can
    be overridden to write what a faulty or hostile writer might, and `legacy=True` writes a row from before
    revision 0004 (all four NULL: never verified)."""
    reported = status == "REPORTED"
    responded = status not in ("NO_RESPONSE", "NOT_SENT")  # (no request, or no response: nothing was said)
    inp, cached, out = tokens
    verification = {
        "tier": ("default" if responded else None) if tier is _UNSET else tier,
        "rmodel": (f"{model}-2026-03-17" if responded else None) if response_model is _UNSET else response_model,
        "check": ("VERIFIED" if responded else "NOT_APPLICABLE") if check is _UNSET else check,
        "reasons": ([] if reasons is _UNSET else reasons) if check is _UNSET or check != "UNVERIFIED" else reasons,
    }
    if legacy:
        verification = {"tier": None, "rmodel": None, "check": None, "reasons": None}
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_usage_ledger (call_id, occurred_at, recorded_at, purpose, model, outcome,"
                " usage_status, input_tokens, cached_tokens, output_tokens, service_tier, response_model,"
                " response_check, unverified_reasons)"
                " VALUES (:id, :at, now(), :purpose, :model, :outcome, :status, :i, :c, :o, :tier, :rmodel,"
                " :check, CAST(:reasons AS text[]))"
            ),
            {
                "id": call_id, "at": at, "purpose": purpose, "model": model, "outcome": outcome_, "status": status,
                "i": inp if reported else None, "c": cached if reported else None, "o": out if reported else None,
                **verification,
            },
        )


def usd(value: str) -> Decimal:
    return Decimal(value)


def guarded_llm(guard, provider):
    return BudgetGuardedLLM(provider, UsagePurpose.GENERATION, guard, config=guard._config, clock=lambda: T0)


class Provider:
    model = MODEL
    max_output_tokens = CFG.max_output_tokens

    def __init__(self) -> None:
        self.calls = 0

    def generate(self, prompt: str) -> str:
        self.calls += 1
        return "답"


def hold_month_lock(engine, month: CalendarMonth, *, key_namespace: int = BUDGET_LOCK_NAMESPACE):
    """An outside session holding the month's advisory lock in an open transaction. Call `.release()`."""
    ordinal = guard_module.month_ordinal(month)
    connection = engine.connect()
    transaction = connection.begin()
    connection.execute(
        text("SELECT pg_advisory_xact_lock(CAST(:a AS integer), CAST(:b AS integer))"), {"a": key_namespace, "b": ordinal}
    )

    class Held:
        def release(self_inner) -> None:
            transaction.rollback()
            connection.close()

    return Held()


# ================================================================ the reservation, in the plain


def test_an_admitted_call_is_one_row_with_everything_an_auditor_needs(db, guards, priced) -> None:
    guard = guards.make()

    quote = reserve(guard)

    assert quote.reserved_usd == SMALL
    (row,) = reservation_rows(db)
    assert row["call_id"] and len(row["call_id"]) == 32
    assert row["occurred_at"] == T0 and row["purpose"] == "GENERATION" and row["model"] == MODEL
    assert row["price_id"] == priced == quote.price_id
    assert Decimal(row["reserved_usd"]) == SMALL  # stored exactly: nothing left for the database to round
    assert (row["input_bound_tokens"], row["output_bound_tokens"]) == (PROMPT + CFG.input_overhead_tokens, CFG.max_output_tokens)
    assert row["epoch_id"] == guard.epoch_id
    assert Decimal(row["limit_usd"]) == usable_limit_usd(CFG) == Decimal(3)  # 4,500 KRW at 1,500
    assert Decimal(row["spent_before_usd"]) == 0


def test_the_second_reservation_records_what_the_first_already_spent(db, guards, priced) -> None:
    guard = guards.make()
    reserve(guard)
    reserve(guard)
    first, second = reservation_rows(db)
    assert Decimal(first["spent_before_usd"]) == 0
    assert Decimal(second["spent_before_usd"]) == SMALL


def test_a_reservation_is_never_below_the_exact_amount(db, guards, priced) -> None:
    guard = guards.make()
    for size in (1, 7, 333, 4097, 65536):
        quote = reserve(guard, prompt_bytes=size)
        exact = (
            Decimal(size + CFG.input_overhead_tokens) * Decimal("0.75") + Decimal(CFG.max_output_tokens) * Decimal("4.50")
        ) / Decimal(1_000_000)
        assert quote.reserved_usd >= exact
        assert quote.reserved_usd - exact < Decimal("1E-10")


@pytest.mark.parametrize(
    ("kwargs", "reason"),
    [
        (dict(prompt_bytes=CFG.max_prompt_bytes + 1), BlockReason.PROMPT_TOO_LARGE),
        (dict(model="no-such-model"), BlockReason.PRICE_MISSING),
    ],
)
def test_a_refused_call_writes_nothing(db, guards, priced, kwargs, reason) -> None:
    guard = guards.make()

    kind, reasons = outcome(guard, **kwargs)

    assert (kind, reason in reasons) == ("blocked", True)
    assert reservation_count(db) == 0


def test_a_stale_price_blocks_and_writes_nothing(db, guards) -> None:
    register_price(db, checked_ago=timedelta(days=CFG.price_max_age_days, seconds=1))
    guard = guards.make()

    kind, reasons = outcome(guard)

    assert (kind, BlockReason.PRICE_STALE in reasons) == ("blocked", True)
    assert reservation_count(db) == 0


def test_no_price_at_all_blocks_every_call(db, guards) -> None:
    guard = guards.make()
    assert outcome(guard) == ("blocked", (BlockReason.PRICE_MISSING,))
    assert reservation_count(db) == 0


def test_a_price_that_starts_after_the_call_is_no_price_for_it(db, guards) -> None:
    register_price(db, start=T0 + timedelta(hours=1))
    guard = guards.make()
    assert outcome(guard) == ("blocked", (BlockReason.PRICE_MISSING,))


def test_the_guard_applies_every_group_of_checks_and_the_earlier_stages_sets_are_unchanged(db, guards, priced) -> None:
    guard = guards.make()
    assert guard.checks == frozenset(CheckGroup) == guard_module.S7_CHECKS  # CORE, ASSUMPTIONS and CONTINUITY
    assert guard_module.S6_CHECKS == frozenset({CheckGroup.CORE, CheckGroup.ASSUMPTIONS})
    assert guard_module.S5_CHECKS == frozenset({CheckGroup.CORE})


def test_the_guard_is_a_reserver(db, guards, priced) -> None:
    assert isinstance(guards.make(), BudgetReserver)


def test_the_reasons_come_in_the_order_of_the_policy_and_a_big_prompt_is_not_priced(db, guards) -> None:
    guard = guards.make()
    assert outcome(guard, prompt_bytes=CFG.max_prompt_bytes + 1, model="no-such-model") == (
        "blocked",
        (BlockReason.PROMPT_TOO_LARGE, BlockReason.PRICE_MISSING),
    )


# ================================================================ the budget

@pytest.mark.parametrize("prompt_bytes", [PROMPT])
def test_exactly_the_limit_fits_and_one_unit_more_does_not(db, guards, priced, prompt_bytes) -> None:
    guard = guards.make(EXACT_TEN)
    results = [outcome(guard, prompt_bytes=prompt_bytes)[0] for _ in range(11)]
    assert results == ["admitted"] * 10 + ["blocked"]
    assert reserved_total(db) == 10 * SMALL
    assert reserved_total(db) * 1500 == Decimal("567.09")


def test_an_exhausted_month_blocks_with_the_reason_and_writes_nothing_more(db, guards, priced) -> None:
    guard = guards.make(EXACT_TEN)
    for _ in range(10):
        reserve(guard)
    assert outcome(guard) == ("blocked", (BlockReason.BUDGET_EXHAUSTED,))
    assert reservation_count(db) == 10


def test_a_smaller_call_still_fits_after_a_bigger_one_no_longer_does(db, guards, priced) -> None:
    guard = guards.make(EXACT_TEN)
    for _ in range(9):
        reserve(guard)  # 9 * 56.709 = 510.381 KRW; 56.709 KRW remain
    assert outcome(guard, prompt_bytes=CFG.max_prompt_bytes)[0] == "blocked"  # the largest no longer fits
    assert outcome(guard, prompt_bytes=PROMPT)[0] == "admitted"  # one more of the usual size does


def test_a_registered_rate_above_the_ceiling_tightens_the_limit_and_a_lower_one_does_not_loosen_it(db, guards, priced) -> None:
    register_rate(db, start=datetime(2026, 10, 1, tzinfo=UTC), rate="3000")  # twice the ceiling, in October
    guard = guards.make(EXACT_TEN)
    admitted = sum(outcome(guard)[0] == "admitted" for _ in range(12))
    assert admitted == 5  # 567.09 / (0.037806 * 3000) = 5.0


def test_a_registered_rate_below_the_ceiling_never_loosens_the_limit(db, guards, priced) -> None:
    register_rate(db, start=datetime(2026, 10, 1, tzinfo=UTC), rate="900")
    guard = guards.make(EXACT_TEN)
    assert sum(outcome(guard)[0] == "admitted" for _ in range(12)) == 10


def test_a_rate_registered_for_another_month_is_not_used(db, guards, priced) -> None:
    register_rate(db, start=datetime(2026, 9, 1, tzinfo=UTC), rate="3000")  # September's rate, not October's
    guard = guards.make(EXACT_TEN)
    assert sum(outcome(guard)[0] == "admitted" for _ in range(12)) == 10


# ============================================================ concurrency: never over-reserved


def run_threads(count, work):
    barrier = threading.Barrier(count)

    def go(index):
        barrier.wait()
        return work(index)

    with ThreadPoolExecutor(max_workers=count) as pool:
        return list(pool.map(go, range(count)))


def test_forty_threads_on_one_guard_admit_exactly_ten(db, guards, priced) -> None:
    guard = guards.make(EXACT_TEN, **GENEROUS)

    results = run_threads(40, lambda _i: outcome(guard))

    admitted = [r for r in results if r[0] == "admitted"]
    blocked = [r for r in results if r[0] == "blocked"]
    assert len(admitted) == 10 and len(blocked) == 30
    assert all(r[1] == (BlockReason.BUDGET_EXHAUSTED,) for r in blocked)  # no GUARD_UNAVAILABLE hides in there
    assert reservation_count(db) == 10
    assert reserved_total(db) * 1500 <= Decimal("567.09")


def test_forty_threads_on_four_independent_pools_admit_exactly_ten(db, guards, priced) -> None:
    # Four engines = four sets of connections, as four worker processes would hold: the lock is the
    # database's, not the process's.
    pool_of_guards = [guards.make(EXACT_TEN, pool_size=2, **GENEROUS) for _ in range(4)]

    results = run_threads(40, lambda i: outcome(pool_of_guards[i % 4]))

    assert sum(r[0] == "admitted" for r in results) == 10
    assert all(r[1] == (BlockReason.BUDGET_EXHAUSTED,) for r in results if r[0] == "blocked")
    assert reservation_count(db) == 10 and reserved_total(db) * 1500 <= Decimal("567.09")


def test_mixed_sizes_never_exceed_the_limit_whatever_the_order(db, guards, priced) -> None:
    config = dataclasses.replace(CFG, monthly_budget_krw=Decimal(900), usable_ratio=Decimal(1))
    guard = guards.make(config, **GENEROUS)
    sizes = [1, 500, 4000, 20000, 65536, 100, 2500, 40000] * 6

    results = run_threads(len(sizes), lambda i: outcome(guard, prompt_bytes=sizes[i]))

    assert not any(r[0] == "blocked" and BlockReason.GUARD_UNAVAILABLE in r[1] for r in results)
    assert reserved_total(db) * 1500 <= Decimal(900)
    assert sum(r[0] == "admitted" for r in results) == reservation_count(db) > 0
    assert any(r[0] == "blocked" for r in results)  # the limit was in play


def test_reservations_and_settlements_racing_never_over_reserve(db, guards, priced) -> None:
    guard = guards.make(EXACT_TEN, **GENEROUS)
    stop = threading.Event()

    def settle():
        while not stop.is_set():
            for row in reservation_rows(db):
                try:
                    add_ledger(db, call_id=row["call_id"], at=row["occurred_at"], tokens=(10, 0, 10))
                except Exception:  # noqa: BLE001 - already settled
                    pass
            time.sleep(0.005)

    settler = threading.Thread(target=settle)
    settler.start()
    try:
        results = run_threads(40, lambda _i: outcome(guard))
    finally:
        stop.set()
        settler.join()

    # Settling frees headroom, so more than ten may be admitted — but the month, as the guard counts it,
    # never went over, and nothing failed.
    assert not any(r[0] == "blocked" and BlockReason.GUARD_UNAVAILABLE in r[1] for r in results)
    total = guard.spend(OCT).total_usd
    assert total * 1500 <= Decimal("567.09")


def test_the_default_timeouts_hold_under_forty_threads_on_a_pool_of_four(db, guards, priced) -> None:
    # The measurement behind the provisional defaults (BUDGET_*): with a pool of four, a lock wait of one
    # second and a pool wait of two, forty simultaneous requests are all answered — none is turned away
    # for lack of a connection or a lock.
    guard = guards.make(EXACT_TEN)

    started = time.perf_counter()
    results = run_threads(40, lambda _i: outcome(guard))
    elapsed = time.perf_counter() - started

    assert sum(r[0] == "admitted" for r in results) == 10
    assert not any(r[0] == "blocked" and BlockReason.GUARD_UNAVAILABLE in r[1] for r in results)
    assert elapsed < guard_module.BUDGET_POOL_TIMEOUT_SECONDS  # all forty inside one pool wait


# ======================================================================= the lock, per month


def test_another_month_does_not_wait_for_a_held_month(db, guards, priced) -> None:
    guard = guards.make(lock_timeout_ms=300)
    held = hold_month_lock(db, OCT)
    try:
        started = time.perf_counter()
        assert outcome(guard, at=NOV_FIRST)[0] == "admitted"  # November
        assert time.perf_counter() - started < 0.25  # and did not wait out the lock timeout
        assert outcome(guard, at=datetime(2026, 12, 15, tzinfo=UTC))[0] == "admitted"  # December
    finally:
        held.release()


def test_the_same_month_waits_and_gives_up_as_guard_unavailable_leaving_nothing(db, guards, priced) -> None:
    guard = guards.make(lock_timeout_ms=300)
    held = hold_month_lock(db, OCT)
    try:
        started = time.perf_counter()
        result = outcome(guard, at=OCT_LAST)  # the last second of October
        waited = time.perf_counter() - started
    finally:
        held.release()

    assert result == ("blocked", (BlockReason.GUARD_UNAVAILABLE,))
    assert 0.25 < waited < 2.0  # it waited for the lock, up to its timeout
    assert reservation_count(db) == 0
    assert outcome(guard, at=OCT_LAST)[0] == "admitted"  # and the lock is free again


def advisory_locks(engine):
    with engine.connect() as connection:
        return sorted(
            (row.classid, row.objid, row.objsubid)
            for row in connection.execute(
                text("SELECT classid, objid, objsubid FROM pg_locks WHERE locktype = 'advisory' AND granted")
            )
        )


def test_the_guard_takes_one_lock_keyed_by_the_budget_and_the_month_and_releases_it(db, guards, priced, broken) -> None:
    # Keep the transaction open (a slow statement after the lock) and read what it holds from outside.
    guard = guards.make(statement_timeout_ms=5000)
    broken("_PRICES", "SELECT price_id, model, effective_from, input_usd_per_mtok, cached_input_usd_per_mtok,"
           " output_usd_per_mtok, supersedes_price_id, source_checked_at FROM llm_price_versions, (SELECT pg_sleep(0.8)) s")
    worker = threading.Thread(target=lambda: outcome(guard, at=NOV_FIRST))
    worker.start()
    held: list = []
    deadline = time.time() + 5
    while time.time() < deadline and not held:
        held = advisory_locks(db)
        time.sleep(0.05)
    worker.join(10)

    # two-int4 form: classid = first key, objid = second key, objsubid = 2
    assert held == [(BUDGET_LOCK_NAMESPACE, guard_module.month_ordinal(NOV), 2)]
    assert advisory_locks(db) == []  # released with the transaction


def test_the_instance_lock_is_a_different_lock_and_does_not_make_the_guard_wait(db, guards, priced) -> None:
    assert BUDGET_LOCK_NAMESPACE != INSTANCE_LOCK_KEYS[0]
    month_keys = {guard_module.month_ordinal(CalendarMonth(y, m)) for y in range(2024, 2040) for m in range(1, 13)}
    assert INSTANCE_LOCK_KEYS[1] not in month_keys
    guard = guards.make(lock_timeout_ms=300)
    instance = db.connect()
    transaction = instance.begin()
    instance.execute(
        text("SELECT pg_advisory_xact_lock(CAST(:a AS integer), CAST(:b AS integer))"),
        {"a": INSTANCE_LOCK_KEYS[0], "b": INSTANCE_LOCK_KEYS[1]},
    )
    try:
        started = time.perf_counter()
        assert outcome(guard)[0] == "admitted"
        assert time.perf_counter() - started < 0.25
    finally:
        transaction.rollback()
        instance.close()


def test_a_request_that_waited_sees_what_the_one_ahead_of_it_committed(db, guards, priced) -> None:
    # The reason the transaction is READ COMMITTED. A holds the month, reserves the whole of what is left
    # and commits while B waits for the lock; B must then read A's reservation, not the empty month it
    # would have seen had its snapshot been fixed before the wait.
    guard = guards.make(EXACT_TEN, lock_timeout_ms=5000)
    for _ in range(9):
        reserve(guard)
    epoch = guard.epoch_id
    ahead = db.connect()
    transaction = ahead.begin()
    ahead.execute(
        text("SELECT pg_advisory_xact_lock(CAST(:a AS integer), CAST(:b AS integer))"),
        {"a": BUDGET_LOCK_NAMESPACE, "b": guard_module.month_ordinal(OCT)},
    )
    ahead.execute(
        text(
            "INSERT INTO llm_budget_reservations (call_id, occurred_at, purpose, model, price_id, reserved_usd,"
            " input_bound_tokens, output_bound_tokens, epoch_id, limit_usd, spent_before_usd)"
            " VALUES (:id, :at, 'GENERATION', :model, :price, :usd, 1256, 8192, :epoch, 1, 0)"
        ),
        {"id": hex32(), "at": T0, "model": MODEL, "price": quote_price_id(db), "usd": SMALL, "epoch": epoch},
    )
    result: list = []
    waiter = threading.Thread(target=lambda: result.append(outcome(guard)))
    waiter.start()
    time.sleep(0.4)  # B is now waiting for the lock
    assert waiter.is_alive() and not result
    transaction.commit()
    ahead.close()
    waiter.join(10)

    assert result == [("blocked", (BlockReason.BUDGET_EXHAUSTED,))]
    assert reservation_count(db) == 10


def quote_price_id(db) -> str:
    with db.connect() as connection:
        return connection.execute(text("SELECT price_id FROM llm_price_versions LIMIT 1")).scalar_one()


def test_the_transaction_refuses_to_run_at_another_isolation_level(db, guards, priced, monkeypatch) -> None:
    # The check inside the transaction is what keeps a stray engine default (REPEATABLE READ) from
    # silently weakening the lock: a transaction that reports another level is refused.
    guard = guards.make()
    assert outcome(guard)[0] == "admitted"
    monkeypatch.setattr(guard_module, "_FACTS", text("SELECT clock_timestamp(), 'repeatable read'"))
    before = reservation_count(db)
    assert outcome(guard) == ("blocked", (BlockReason.GUARD_UNAVAILABLE,))
    assert reservation_count(db) == before


def test_an_engine_whose_default_is_repeatable_read_is_still_read_committed_in_the_guard(db, priced) -> None:
    engine = create_engine(
        db.url.render_as_string(hide_password=False), isolation_level="REPEATABLE READ", poolclass=NullPool
    )
    try:
        collect_since(db)
        guard = PostgresBudgetGuard.start(engine, CFG, environment="test", model=MODEL)
        assert outcome(guard)[0] == "admitted"
    finally:
        engine.dispose()


# =============================================================== failures leave nothing behind


class BrokenSql:
    """Replace one SQL statement of the guard by something that fails (or stalls)."""

    def __init__(self, monkeypatch) -> None:
        self.monkeypatch = monkeypatch

    def __call__(self, name: str, sql: str) -> None:
        self.monkeypatch.setattr(guard_module, name, text(sql))


@pytest.fixture
def broken(monkeypatch):
    return BrokenSql(monkeypatch)


def assert_unavailable_and_provider_never_called(guard, db) -> None:
    provider = Provider()
    with pytest.raises(BudgetBlocked) as caught:
        guarded_llm(guard, provider).generate("질문")
    assert caught.value.reasons == (BlockReason.GUARD_UNAVAILABLE,)
    assert provider.calls == 0
    assert reservation_count(db) == 0


def test_a_failing_insert_leaves_no_reservation_and_the_provider_is_not_called(db, guards, priced, broken) -> None:
    guard = guards.make()
    broken("_INSERT_RESERVATION", "INSERT INTO llm_budget_reservations (call_id) VALUES (:call_id) RETURNING call_id")
    assert_unavailable_and_provider_never_called(guard, db)


def test_a_failing_read_leaves_no_reservation_and_the_provider_is_not_called(db, guards, priced, broken) -> None:
    guard = guards.make()
    broken("_MONTH_ROWS", "SELECT * FROM no_such_table WHERE :start < :end")
    assert_unavailable_and_provider_never_called(guard, db)


def test_a_failing_price_read_blocks_too(db, guards, priced, broken) -> None:
    guard = guards.make()
    broken("_PRICES", "SELECT 1/0")
    assert_unavailable_and_provider_never_called(guard, db)


def test_a_failing_lock_statement_blocks_too(db, guards, priced, broken) -> None:
    guard = guards.make()
    broken("_LOCK", "SELECT 1/0 WHERE :namespace < :month")
    assert_unavailable_and_provider_never_called(guard, db)


def test_a_commit_that_fails_leaves_no_reservation(db, guards, priced) -> None:
    guard = guards.make()
    from sqlalchemy import event

    def boom(_connection):
        raise RuntimeError("commit failed")

    event.listen(guard._engine, "commit", boom)
    try:
        assert_unavailable_and_provider_never_called(guard, db)
    finally:
        event.remove(guard._engine, "commit", boom)
    assert outcome(guard)[0] == "admitted"  # the connection was not left in a broken state


def test_a_deferred_constraint_style_failure_at_the_insert_never_counts(db, guards, priced) -> None:
    # An unknown price (foreign key) cannot be reserved against: the row is refused by the database itself.
    guard = guards.make()
    with pytest.raises(Exception):
        with db.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO llm_budget_reservations (call_id, occurred_at, purpose, model, price_id, reserved_usd,"
                    " input_bound_tokens, output_bound_tokens, epoch_id, limit_usd, spent_before_usd)"
                    " VALUES (:id, :at, 'GENERATION', :m, :p, 1, 1, 1, :e, 1, 0)"
                ),
                {"id": hex32(), "at": T0, "m": MODEL, "p": "0" * 32, "e": guard.epoch_id},
            )
    assert reservation_count(db) == 0


def test_a_database_that_cannot_be_reached_blocks_quickly(db, priced) -> None:
    dead = create_budget_engine(
        db.url.set(port=54399).render_as_string(hide_password=False), connect_timeout_seconds=1
    )
    guard = PostgresBudgetGuard(dead, CFG, new_call_id())
    try:
        started = time.perf_counter()
        provider = Provider()
        with pytest.raises(BudgetBlocked) as caught:
            guarded_llm(guard, provider).generate("질문")
        assert time.perf_counter() - started < 4
        assert caught.value.reasons == (BlockReason.GUARD_UNAVAILABLE,)
        assert provider.calls == 0
    finally:
        guard.close()


def test_a_backend_killed_while_waiting_for_the_lock_blocks_and_leaves_nothing(db, guards, priced) -> None:
    guard = guards.make(lock_timeout_ms=10000)
    held = hold_month_lock(db, OCT)
    result: list = []
    provider = Provider()

    def attempt():
        try:
            guarded_llm(guard, provider).generate("질문")
            result.append("served")
        except BudgetBlocked as blocked:
            result.append(blocked.reasons)

    worker = threading.Thread(target=attempt)
    worker.start()
    try:
        deadline = time.time() + 5
        killed = 0
        while time.time() < deadline and not killed:
            with db.connect() as connection:
                killed = connection.execute(
                    text(
                        "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity"
                        " WHERE application_name = 'dask-budget-guard' AND wait_event_type = 'Lock'"
                    )
                ).scalar_one()
            time.sleep(0.05)
        assert killed == 1
        worker.join(10)
    finally:
        held.release()

    assert result == [(BlockReason.GUARD_UNAVAILABLE,)]
    assert provider.calls == 0 and reservation_count(db) == 0
    assert outcome(guard)[0] == "admitted"  # the pool replaced the dead connection


def test_a_pool_with_no_connection_to_give_blocks_instead_of_waiting(db, guards, priced) -> None:
    guard = guards.make(pool_size=1, pool_timeout=0.3, lock_timeout_ms=3000)
    held = hold_month_lock(db, OCT)
    first = threading.Thread(target=lambda: outcome(guard))
    first.start()  # takes the only connection and waits for the lock
    time.sleep(0.3)
    try:
        started = time.perf_counter()
        provider = Provider()
        with pytest.raises(BudgetBlocked) as caught:
            guarded_llm(guard, provider).generate("질문")
        assert time.perf_counter() - started < 1.5
        assert caught.value.reasons == (BlockReason.GUARD_UNAVAILABLE,)
        assert provider.calls == 0
    finally:
        held.release()
        first.join(10)
    assert reservation_count(db) == 1  # only the one that waited and then got the lock


def test_a_statement_past_its_timeout_blocks_and_leaves_nothing(db, guards, priced, broken) -> None:
    guard = guards.make(statement_timeout_ms=200)
    broken("_FACTS", "SELECT clock_timestamp(), current_setting('transaction_isolation') FROM (SELECT pg_sleep(1)) s")
    started = time.perf_counter()
    assert_unavailable_and_provider_never_called(guard, db)
    assert time.perf_counter() - started < 1.0


def test_a_blocked_request_does_not_hold_the_lock_for_the_next(db, guards, priced, broken, monkeypatch) -> None:
    guard = guards.make(lock_timeout_ms=500)
    broken("_INSERT_RESERVATION", "SELECT 1/0 WHERE :call_id IS NOT NULL")
    assert outcome(guard) == ("blocked", (BlockReason.GUARD_UNAVAILABLE,))
    monkeypatch.undo()
    monkeypatch.setattr(guard_module, "_FACTS", text(SIM_FACTS))  # undo() took the simulated clock with it
    assert outcome(guard)[0] == "admitted"
    with db.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'")).scalar_one() == 0


@pytest.mark.parametrize(
    "kwargs",
    [
        dict(call_id="not-hex"),
        dict(call_id="AB" * 16),
        dict(call_id=None),
        dict(at=datetime(2026, 10, 10, 3, 0)),  # naive: the month is unknowable
        dict(model="bad model!"),
        dict(model=None),
        dict(purpose="GENERATION"),
        dict(prompt_bytes=-1),
        dict(prompt_bytes="1000"),
        dict(prompt_bytes=True),
    ],
)
def test_malformed_input_blocks_as_guard_unavailable_and_writes_nothing(db, guards, priced, kwargs) -> None:
    guard = guards.make()
    fields = dict(call_id=hex32(), occurred_at=T0, purpose=UsagePurpose.GENERATION, model=MODEL, prompt_bytes=PROMPT)
    if "at" in kwargs:
        fields["occurred_at"] = kwargs.pop("at")
    fields.update(kwargs)
    with pytest.raises(BudgetBlocked) as caught:
        guard.reserve(**fields)
    assert caught.value.reasons == (BlockReason.GUARD_UNAVAILABLE,)
    assert reservation_count(db) == 0


def test_the_log_of_a_failure_carries_the_class_and_the_sqlstate_and_no_message(db, guards, priced, broken, caplog) -> None:
    guard = guards.make()
    broken("_PRICES", "SELECT 1/0 AS secret_marker_zq")
    with caplog.at_level(logging.DEBUG):
        with pytest.raises(BudgetBlocked):
            reserve(guard)
    records = [r for r in caplog.records if r.name == "dask.budget.guard"]
    assert len(records) == 1
    assert records[0].error_type == "DataError" and records[0].sqlstate == "22012"  # division by zero
    assert "secret_marker_zq" not in caplog.text and "division" not in caplog.text
    assert db.url.password is None or db.url.password not in caplog.text


def test_a_blocked_call_is_logged_with_its_reasons_and_without_values(db, guards, priced, caplog) -> None:
    guard = guards.make()
    with caplog.at_level(logging.DEBUG):
        outcome(guard, model="no-such-model")
    (record,) = [r for r in caplog.records if r.name == "dask.budget.guard"]
    assert record.reasons == ["PRICE_MISSING"] and record.state == "ENFORCE" and record.purpose == "GENERATION"


# ======================================================================= duplicate call ids


def test_a_call_id_reserved_twice_counts_once_and_the_second_is_refused(db, guards, priced) -> None:
    guard = guards.make()
    call_id = hex32()
    reserve(guard, call_id=call_id)

    with pytest.raises(BudgetBlocked) as caught:
        reserve(guard, call_id=call_id)

    assert caught.value.reasons == (BlockReason.GUARD_UNAVAILABLE,)
    assert reservation_count(db) == 1
    assert guard.spend(OCT).total_usd == SMALL


def test_sixteen_threads_reserving_one_call_id_make_one_reservation(db, guards, priced) -> None:
    guard = guards.make(**GENEROUS)
    call_id = hex32()

    results = run_threads(16, lambda _i: outcome(guard, call_id=call_id))

    assert sum(r[0] == "admitted" for r in results) == 1
    assert all(r[1] == (BlockReason.GUARD_UNAVAILABLE,) for r in results if r[0] == "blocked")
    assert reservation_count(db) == 1
    assert guard.spend(OCT).total_usd == SMALL


def test_a_reservation_and_its_ledger_row_are_one_call_not_two(db, guards, priced) -> None:
    guard = guards.make()
    call_id = hex32()
    reserve(guard, call_id=call_id)
    add_ledger(db, call_id=call_id, at=T0, tokens=(100, 0, 10))

    spend = guard.spend(OCT)

    assert spend.total_usd == (Decimal(100) * Decimal("0.75") + Decimal(10) * Decimal("4.50")) / 1_000_000  # the actual cost only
    assert spend.total_usd < SMALL
    assert spend.by_basis == ((SpendBasis.ACTUAL, 1),)


# ======================================================================= settlement


def test_an_unsettled_reservation_counts_at_its_full_reserved_amount(db, guards, priced) -> None:
    guard = guards.make()
    call_id = hex32()
    reserve(guard, call_id=call_id)  # the process dies here: no ledger row will ever come

    spend = guard.spend(OCT)

    assert spend.total_usd == SMALL
    assert spend.by_basis == ((SpendBasis.RESERVED, 1),)


def test_a_priced_ledger_row_settles_the_reservation_and_frees_the_difference(db, guards, priced) -> None:
    guard = guards.make(EXACT_TEN)
    ids = [hex32() for _ in range(10)]
    for call_id in ids:
        reserve(guard, call_id=call_id)
    assert outcome(guard)[0] == "blocked"  # full

    add_ledger(db, call_id=ids[0], at=T0, tokens=(100, 0, 10))  # a call that cost far less than reserved
    # One settlement frees 0.037686 USD, which is 0.00012 short of another reservation: still full.
    assert outcome(guard)[0] == "blocked"
    add_ledger(db, call_id=ids[1], at=T0, tokens=(100, 0, 10))

    assert outcome(guard)[0] == "admitted"  # two settlements gave the headroom back: 0.075372 USD freed
    assert outcome(guard)[0] == "blocked"  # ... and 0.037566 left is again short of 0.037806


def test_an_actual_cost_above_the_reservation_is_counted_not_hidden(db, guards, priced) -> None:
    guard = guards.make()
    call_id = hex32()
    reserve(guard, call_id=call_id)  # reserved 0.037806
    add_ledger(db, call_id=call_id, at=T0, tokens=(10_000_000, 0, 1_000_000))  # cost: 7.5 + 4.5 = 12 USD

    spend = guard.spend(OCT)

    assert spend.total_usd == Decimal(12)
    assert spend.overruns == 1 and spend.calls == 1


@pytest.mark.parametrize(
    ("status", "outcome_"),
    [
        ("NO_RESPONSE", "FAILED"),  # the provider never answered
        ("NO_RESPONSE", "SUCCEEDED"),
        ("UNAVAILABLE", "SUCCEEDED"),  # answered, but reported no usage
        ("UNAVAILABLE", "FAILED"),
    ],
)
def test_a_response_that_failed_or_reported_no_usage_keeps_the_reserved_amount(db, guards, priced, status, outcome_) -> None:
    guard = guards.make()
    call_id = hex32()
    reserve(guard, call_id=call_id)
    add_ledger(db, call_id=call_id, at=T0, status=status, outcome_=outcome_)

    spend = guard.spend(OCT)

    assert spend.total_usd == SMALL
    assert spend.by_basis == ((SpendBasis.RESERVED, 1),)


def test_a_ledger_row_for_a_model_with_no_price_keeps_the_reserved_amount(db, guards, priced) -> None:
    guard = guards.make()
    call_id = hex32()
    reserve(guard, call_id=call_id)
    add_ledger(db, call_id=call_id, at=T0, model="some-other-model")

    assert guard.spend(OCT).total_usd == SMALL


def test_a_ledger_row_with_no_reservation_is_charged_its_actual_cost_when_it_can_be_priced(db, guards, priced) -> None:
    guard = guards.make()
    add_ledger(db, call_id=hex32(), at=T0, tokens=(1000, 0, 100))

    spend = guard.spend(OCT)

    assert spend.total_usd == (Decimal(1000) * Decimal("0.75") + Decimal(100) * Decimal("4.50")) / 1_000_000
    assert spend.by_basis == ((SpendBasis.ACTUAL, 1),)


@pytest.mark.parametrize("status", ["NO_RESPONSE", "UNAVAILABLE"])
def test_a_ledger_row_with_no_reservation_and_no_cost_is_charged_the_penalty_never_zero(db, guards, priced, status) -> None:
    guard = guards.make()
    add_ledger(db, call_id=hex32(), at=T0, status=status)

    spend = guard.spend(OCT)

    assert spend.total_usd == CFG.unknown_call_penalty_usd > 0
    assert spend.by_basis == ((SpendBasis.UNRESERVED_PENALTY, 1),)


def test_unreserved_rows_count_against_the_limit(db, guards, priced) -> None:
    config = dataclasses.replace(CFG, monthly_budget_krw=Decimal(150), usable_ratio=Decimal(1))  # $0.10
    guard = guards.make(config)
    add_ledger(db, call_id=hex32(), at=T0, status="NO_RESPONSE")  # $0.05 penalty
    add_ledger(db, call_id=hex32(), at=T0, status="NO_RESPONSE")  # $0.05 penalty: the month is spent
    kind, reasons = outcome(guard)
    # The month is spent — and since S7 the rows nobody reserved are what they are, a suspected bypass.
    assert kind == "blocked" and BlockReason.BUDGET_EXHAUSTED in reasons and BlockReason.BYPASS_SUSPECTED in reasons


def test_a_late_ledger_row_replaces_the_reservation_without_a_second_count(db, guards, priced) -> None:
    guard = guards.make()
    call_id = hex32()
    reserve(guard, call_id=call_id)
    assert guard.spend(OCT).total_usd == SMALL
    add_ledger(db, call_id=call_id, at=T0, tokens=(100, 0, 10))
    after = guard.spend(OCT).total_usd
    assert 0 < after < SMALL
    assert guard.spend(OCT).calls == 1


# ---- the ledger write that fails: through the real chain (guard -> usage ledger -> adapter)


class ExplodingSink:
    def record(self, record) -> None:
        raise RuntimeError("the ledger is down")


def chain(guard, sink):
    adapter, client = build(max_output_tokens=guard._config.max_output_tokens)
    recording = UsageRecordingLLM(adapter, UsagePurpose.GENERATION, sink)
    return BudgetGuardedLLM(recording, UsagePurpose.GENERATION, guard, config=guard._config, clock=lambda: T0), client


def test_a_lost_ledger_write_never_makes_the_month_look_cheaper_than_it_was_reserved(db, guards, priced) -> None:
    guard = guards.make()
    llm, client = chain(guard, ExplodingSink())

    assert llm.generate("질문") == "완성"  # the user is answered; the ledger is fail-open

    assert len(client.responses.calls) == 1
    (row,) = reservation_rows(db)
    with db.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM llm_usage_ledger")).scalar_one() == 0
    assert guard.spend(OCT).total_usd == Decimal(row["reserved_usd"]) > 0


def test_a_real_ledger_row_from_the_chain_settles_the_same_call(db, guards, priced) -> None:
    guard = guards.make()
    llm, client = chain(guard, PostgresUsageLedgerSink(db))

    assert llm.generate("질문") == "완성"

    (reservation,) = reservation_rows(db)
    with db.connect() as connection:
        ledger = connection.execute(text("SELECT call_id, occurred_at, usage_status FROM llm_usage_ledger")).one()
    assert ledger.call_id == reservation["call_id"] and ledger.occurred_at == reservation["occurred_at"] == T0
    assert ledger.usage_status == "REPORTED"
    spend = guard.spend(OCT)
    assert spend.calls == 1 and spend.by_basis == ((SpendBasis.ACTUAL, 1),)


def test_a_provider_failure_keeps_the_reservation_when_the_ledger_cannot_say_otherwise(db, guards, priced) -> None:
    guard = guards.make()
    adapter, client = build(error=RuntimeError("provider down"), max_output_tokens=CFG.max_output_tokens)
    llm = BudgetGuardedLLM(
        UsageRecordingLLM(adapter, UsagePurpose.GENERATION, ExplodingSink()),
        UsagePurpose.GENERATION, guard, config=CFG, clock=lambda: T0,
    )

    with pytest.raises(Exception):
        llm.generate("질문")

    assert guard.spend(OCT).total_usd == SMALL * 0 + Decimal(reservation_rows(db)[0]["reserved_usd"])


def test_a_refused_call_through_the_chain_sends_nothing_and_records_nothing(db, guards, priced) -> None:
    guard = guards.make(dataclasses.replace(CFG, monthly_budget_krw=Decimal(0)))
    llm, client = chain(guard, PostgresUsageLedgerSink(db))

    with pytest.raises(BudgetBlocked) as caught:
        llm.generate("질문")

    assert caught.value.reasons == (BlockReason.BUDGET_EXHAUSTED,)
    assert client.responses.calls == []
    assert reservation_count(db) == 0
    with db.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM llm_usage_ledger")).scalar_one() == 0


# ============================================================================ month boundaries


def test_the_last_second_of_october_is_october_and_the_next_is_november(db, guards, priced) -> None:
    guard = guards.make(EXACT_TEN)
    for _ in range(10):
        assert outcome(guard, at=OCT_LAST)[0] == "admitted"
    assert outcome(guard, at=OCT_LAST)[0] == "blocked"  # October is spent

    assert outcome(guard, at=NOV_FIRST)[0] == "admitted"  # November starts with nothing spent
    assert guard.spend(OCT).total_usd == 10 * SMALL
    assert guard.spend(NOV).total_usd == SMALL


def test_october_spend_never_mixes_into_november_and_the_reverse(db, guards, priced) -> None:
    guard = guards.make(EXACT_TEN)
    for _ in range(10):
        reserve(guard, at=NOV_FIRST + timedelta(hours=1))
    assert outcome(guard, at=NOV_FIRST + timedelta(hours=1))[0] == "blocked"
    assert outcome(guard, at=T0)[0] == "admitted"  # October is untouched
    assert guard.spend(SEP).total_usd == 0


def test_a_call_that_started_in_october_counts_in_october_whenever_its_ledger_row_was_written(db, guards, priced) -> None:
    guard = guards.make()
    call_id = hex32()
    reserve(guard, call_id=call_id, at=OCT_LAST)
    add_ledger(db, call_id=call_id, at=OCT_LAST, tokens=(100, 0, 10))  # recorded_at (now) is far later

    assert guard.spend(OCT).calls == 1
    assert guard.spend(NOV).calls == 0


def test_a_call_exactly_at_the_start_of_a_month_belongs_to_that_month(db, guards, priced) -> None:
    guard = guards.make()
    reserve(guard, at=NOV_FIRST)  # 2026-11-01 00:00:00 KST exactly
    assert guard.spend(NOV).total_usd == SMALL
    assert guard.spend(OCT).total_usd == 0


def test_the_year_end_is_a_month_boundary_too(db, guards, priced) -> None:
    guard = guards.make(EXACT_TEN)
    dec = datetime(2026, 12, 31, 14, 59, 59, tzinfo=UTC)  # 2026-12-31 23:59:59 KST
    jan = datetime(2026, 12, 31, 15, 0, 0, tzinfo=UTC)  # 2027-01-01 00:00:00 KST
    for _ in range(10):
        reserve(guard, at=dec)
    assert outcome(guard, at=dec)[0] == "blocked"
    assert outcome(guard, at=jan)[0] == "admitted"


def test_the_month_a_row_belongs_to_is_decided_by_its_start_not_its_utc_date(db, guards, priced) -> None:
    guard = guards.make()
    late_utc_oct_31 = datetime(2026, 10, 31, 16, 0, tzinfo=UTC)  # already 2026-11-01 01:00 in Seoul
    reserve(guard, at=late_utc_oct_31)
    assert guard.spend(NOV).total_usd == SMALL and guard.spend(OCT).total_usd == 0


# ==================================================================== configuration, start-up


def test_a_configuration_without_the_three_required_values_cannot_be_built() -> None:
    with pytest.raises(TypeError):
        BudgetConfig()  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        BudgetConfig(krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192)  # type: ignore[call-arg]
    for bad in (
        dict(krw_per_usd_ceiling=Decimal(0)),
        dict(krw_per_usd_ceiling=Decimal(-1)),
        dict(krw_per_usd_ceiling=Decimal("NaN")),
        dict(max_output_tokens=0),
        dict(unknown_call_penalty_usd=Decimal(0)),
        dict(usable_ratio=Decimal("1.01")),
    ):
        with pytest.raises((ValueError, TypeError)):
            dataclasses.replace(CFG, **bad)


def test_a_guard_refuses_what_is_not_a_configuration_or_an_epoch(db) -> None:
    engine = create_budget_engine(db.url.render_as_string(hide_password=False), connect_timeout_seconds=5)
    try:
        with pytest.raises(TypeError):
            PostgresBudgetGuard(engine, {"krw_per_usd_ceiling": 1500}, new_call_id())  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            PostgresBudgetGuard(engine, CFG, "not-an-epoch")
        with pytest.raises(TypeError):
            PostgresBudgetGuard.start(engine, None, environment="test", model=MODEL)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            PostgresBudgetGuard.start(engine, CFG, environment="test", model="bad model!")
    finally:
        engine.dispose()
    with db.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM llm_budget_epochs")).scalar_one() == 0


def test_a_start_is_one_epoch_row_in_enforce_with_the_fingerprint_of_what_it_runs(db, guards, priced) -> None:
    guard = guards.make()
    (epoch,) = real_epochs(db)
    assert epoch["epoch_id"] == guard.epoch_id
    assert (epoch["environment"], epoch["guard_mode"], epoch["ledger_enabled"], epoch["model"]) == ("test", "ENFORCE", True, MODEL)
    assert epoch["schema_revision"] == pg_support.head_revision()
    assert epoch["config_fingerprint"] == config_fingerprint(CFG, model=MODEL)
    assert (Decimal(epoch["budget_krw"]), Decimal(epoch["usable_ratio"])) == (Decimal(5000), Decimal("0.9"))


def test_every_start_is_its_own_epoch_and_a_changed_setting_changes_the_fingerprint(db, guards, priced) -> None:
    first = guards.make()
    second = guards.make(dataclasses.replace(CFG, krw_per_usd_ceiling=Decimal(1600)))
    assert first.epoch_id != second.epoch_id
    prints = [e["config_fingerprint"] for e in real_epochs(db)]
    assert len(prints) == 2 and prints[0] != prints[1]


def test_a_reservation_names_the_epoch_of_the_guard_that_made_it(db, guards, priced) -> None:
    first, second = guards.make(), guards.make()
    reserve(first)
    reserve(second)
    assert [r["epoch_id"] for r in reservation_rows(db)] == [first.epoch_id, second.epoch_id]


def test_a_start_that_cannot_be_recorded_raises_rather_than_returning_a_guard(db, priced) -> None:
    dead = create_budget_engine(db.url.set(port=54399).render_as_string(hide_password=False), connect_timeout_seconds=1)
    try:
        with pytest.raises(Exception):
            PostgresBudgetGuard.start(dead, CFG, environment="test", model=MODEL)
    finally:
        dead.dispose()
    with pytest.raises(Exception):  # an environment name the table's CHECK refuses
        engine = create_budget_engine(db.url.render_as_string(hide_password=False), connect_timeout_seconds=5)
        try:
            PostgresBudgetGuard.start(engine, CFG, environment="Not Valid!", model=MODEL)
        finally:
            engine.dispose()
    with db.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM llm_budget_epochs")).scalar_one() == 0


def test_open_budget_guard_verifies_then_starts_and_reserves(db, priced) -> None:
    collect_since(db)
    guard = open_budget_guard(
        db.url.render_as_string(hide_password=False),
        environment="test", connect_timeout_seconds=5, config=CFG, model=MODEL,
    )
    try:
        assert outcome(guard)[0] == "admitted"
        with db.connect() as connection:
            applications = connection.execute(
                text("SELECT DISTINCT application_name FROM pg_stat_activity WHERE application_name = 'dask-budget-guard'")
            ).scalars().all()
        assert len(real_epochs(db)) == 1
        assert applications == ["dask-budget-guard"]  # its own pool, named so an operator can see it
    finally:
        guard.close()


def guard_connections(engine) -> int:
    with engine.connect() as connection:
        return connection.execute(
            text("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'dask-budget-guard'")
        ).scalar_one()


def test_open_budget_guard_refuses_the_wrong_environment_and_writes_no_epoch(db, priced) -> None:
    with pytest.raises(Exception):
        open_budget_guard(
            db.url.render_as_string(hide_password=False),
            environment="staging", connect_timeout_seconds=5, config=CFG, model=MODEL,
        )
    with db.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM llm_budget_epochs")).scalar_one() == 0
    assert guard_connections(db) == 0  # the pool it opened was disposed


def test_open_budget_guard_refuses_another_schema_revision_and_writes_no_epoch(db, priced) -> None:
    with db.begin() as connection:
        connection.execute(text("UPDATE alembic_version SET version_num = '0003'"))
    try:
        with pytest.raises(Exception):
            open_budget_guard(
                db.url.render_as_string(hide_password=False),
                environment="test", connect_timeout_seconds=5, config=CFG, model=MODEL,
            )
    finally:
        with db.begin() as connection:
            connection.execute(text("UPDATE alembic_version SET version_num = :v"), {"v": pg_support.head_revision()})
    with db.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM llm_budget_epochs")).scalar_one() == 0
    assert guard_connections(db) == 0


def test_open_budget_guard_refuses_a_configuration_that_is_not_one(db) -> None:
    with pytest.raises(TypeError):
        open_budget_guard(
            db.url.render_as_string(hide_password=False),
            environment="test", connect_timeout_seconds=5, config=None, model=MODEL,  # type: ignore[arg-type]
        )


def test_a_closed_guard_releases_its_connections(db, priced) -> None:
    collect_since(db)
    guard = open_budget_guard(
        db.url.render_as_string(hide_password=False),
        environment="test", connect_timeout_seconds=5, config=CFG, model=MODEL,
    )
    reserve(guard)
    guard.close()
    guard.close()  # twice is fine
    with db.connect() as connection:
        assert (
            connection.execute(text("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'dask-budget-guard'")).scalar_one()
            == 0
        )


# ============================================================ what the database refuses anyway


def test_a_reservation_cannot_be_changed_or_removed_once_written(db, guards, priced) -> None:
    guard = guards.make()
    reserve(guard)
    for sql in (
        "UPDATE llm_budget_reservations SET reserved_usd = 0",
        "DELETE FROM llm_budget_reservations",
        "TRUNCATE llm_budget_reservations",
    ):
        with pytest.raises(Exception):
            with db.begin() as connection:
                connection.execute(text(sql))
    assert reserved_total(db) == SMALL


# ============================================================================ scale


def test_a_month_of_five_thousand_calls_is_read_well_inside_the_statement_timeout(db, guards, priced) -> None:
    epoch = guards.make().epoch_id
    with db.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_budget_reservations (call_id, occurred_at, purpose, model, price_id, reserved_usd,"
                " input_bound_tokens, output_bound_tokens, epoch_id, limit_usd, spent_before_usd)"
                " SELECT md5(g::text), :t0 + (g || ' seconds')::interval, 'GENERATION', :m, :p, 0.000001,"
                " 1256, 8192, :e, 3, 0 FROM generate_series(1, 5000) g"
            ),
            {"t0": T0, "m": MODEL, "p": quote_price_id(db), "e": epoch},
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
            {"t0": T0, "m": MODEL},
        )
    guard = guards.make()  # default timeouts: statement 2 s, lock 1 s

    started = time.perf_counter()
    kind, _ = outcome(guard, at=T0 + timedelta(days=1))
    elapsed = time.perf_counter() - started

    assert kind == "admitted"
    assert elapsed < guard_module.BUDGET_STATEMENT_TIMEOUT_MS / 1000 / 2  # at least a factor two of headroom
    assert guard.spend(OCT).calls == 5001
