"""The attestation and the invariants, read from PostgreSQL (M11-4 S6, ADR-023 §3.3.2).

Runs against the disposable cluster of `DASK_TEST_DATABASE_URL` (`requires_postgres`); nothing here touches an
operating database or the OpenAI API. What is pinned:

  attestation   a price row carries its own proof that the reservation's assumptions were checked. None,
                another assumption set, another tier policy than the adapter's, dated in the future, or
                35 days old (closed boundary, tested to the microsecond): the model is blocked, and
                nothing is reserved for it. Another model is not affected, and an alias is not silently
                taken for its snapshot;
  invariants    I1..I4, each alone and in the combinations a faulty writer could produce, over the
                reservation/ledger *pairs* of the model since its head price row took effect. A boundary
                value is fine, one past it blocks; a missing verdict or tier counts against the row; a
                call with no response, a legacy ledger row nobody reserved, another model's row do not;
  clearing      only a price row with a later `effective_from` clears a violation; a CORRECTION (same
                `effective_from`) and an unattested row do not;
  restart       nothing is remembered: a guard built later, on a new pool, gives the same answer;
  concurrency   a request waiting for the month's lock reads the violation committed while it waited, every
                request that starts after a violation is committed is refused, and the only calls a
                violation cannot stop are the ones already past the check (ADR §5 R-3);
  failure       an invariant query that fails, stalls or is not permitted blocks the call (`GUARD_UNAVAILABLE`)
                and leaves nothing behind.

The earlier stage's reservation/settlement behaviour is `test_postgres_budget_guard.py`, which runs unchanged
against this guard.
"""

from __future__ import annotations

import dataclasses
import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from tests_app import pg_support
from tests_app.pg_support import requires_postgres

sa = pytest.importorskip("sqlalchemy")
pytest.importorskip("psycopg")
from sqlalchemy import text  # noqa: E402

import dask.infrastructure.persistence.postgres_budget_guard as guard_module  # noqa: E402
from dask.budget import (  # noqa: E402
    BlockReason,
    BudgetBlocked,
    BudgetGuardedLLM,
    Invariant,
)
from dask.infrastructure.persistence.postgres_budget_guard import (  # noqa: E402
    BUDGET_LOCK_NAMESPACE,
    open_budget_guard,
)
from dask.infrastructure.persistence.postgres_usage_ledger import PostgresUsageLedgerSink  # noqa: E402
from dask.usage import UsagePurpose, UsageRecordingLLM  # noqa: E402
from tests_app.test_budget_admission import answer, build  # noqa: E402
from tests_app.test_budget_policy import CFG, MODEL  # noqa: E402
from tests_app.test_postgres_budget_guard import (  # noqa: E402,F401 - fixtures are used by name
    OCT,
    PROMPT,
    T0,
    Provider,
    _engine,
    add_ledger,
    assert_unavailable_and_provider_never_called,
    SIM_FACTS,
    collect_since,
    simulated_clock,
    broken,
    db,
    guarded_llm,
    guards,
    hex32,
    hold_month_lock,
    outcome,
    priced,
    register_price,
    reservation_count,
    reservation_rows,
    reserve,
    run_threads,
)

pytestmark = requires_postgres

UTC = timezone.utc
I1, I2 = Invariant.I1_INPUT_ABOVE_BOUND, Invariant.I2_OUTPUT_ABOVE_BOUND
I3, I4 = Invariant.I3_SERVICE_TIER_NOT_VERIFIED, Invariant.I4_RESPONSE_NOT_VERIFIED
BOUND_IN = PROMPT + CFG.input_overhead_tokens  # 1256: the input bound of a 1,000-byte prompt
BOUND_OUT = CFG.max_output_tokens  # 8192
# so that only the attestation can age in a test (neither the price nor the last reconciliation does)
LONG = dataclasses.replace(
    CFG, price_max_age_days=400, reconciliation_warn_days=300, reconciliation_block_days=400
)


class PinnedProvider(Provider):
    """The stand-in provider of the earlier stage, declaring the tier policy the guard was told about."""

    service_tier_policy = "PINNED_DEFAULT"


def refusal(guard, **kwargs) -> BudgetBlocked:
    with pytest.raises(BudgetBlocked) as caught:
        reserve(guard, **kwargs)
    return caught.value


def paired(guard, engine, *, at=T0, model=MODEL, prompt_bytes=PROMPT, **ledger) -> str:
    """A reservation and the ledger row of the same call: what the invariants are read from."""
    call_id = hex32()
    reserve(guard, at=at, model=model, prompt_bytes=prompt_bytes, call_id=call_id)
    add_ledger(engine, call_id=call_id, at=at, model=model, **ledger)
    return call_id


def pin_now(monkeypatch, offset: str) -> None:
    """Make the guard's clock `<the attestation's time> + offset`, to hit a boundary exactly."""
    monkeypatch.setattr(
        guard_module,
        "_FACTS",
        text(
            "SELECT (SELECT max(assumption_checked_at) FROM llm_price_versions) + " + offset
            + ", current_setting('transaction_isolation')"
        ),
    )


# ======================================================================== the attestation


def test_a_price_without_an_attestation_blocks_and_reserves_nothing(db, guards) -> None:
    register_price(db, attested=False)
    guard = guards.make()

    assert refusal(guard).reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)
    assert reservation_count(db) == 0


@pytest.mark.parametrize("other_set", ["budget-assumptions-v0", "budget-assumptions-v2", "x"])
def test_an_attestation_for_another_assumption_set_blocks(db, guards, other_set) -> None:
    register_price(db, assumption_set=other_set)
    assert refusal(guards.make()).reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)
    assert reservation_count(db) == 0


def test_the_regional_uplift_acceptance_is_an_attestation_too(db, guards) -> None:
    register_price(db, regional="UPLIFT_ACCEPTED")
    assert outcome(guards.make())[0] == "admitted"


def test_an_attestation_a_little_short_of_the_limit_admits_and_one_past_it_is_stale(db, guards) -> None:
    register_price(db, attest_ago=timedelta(days=34, hours=23))
    assert outcome(guards.make())[0] == "admitted"


def test_a_stale_attestation_blocks_and_reserves_nothing(db, guards) -> None:
    register_price(db, attest_ago=timedelta(days=36))
    assert refusal(guards.make()).reasons == (BlockReason.ASSUMPTION_STALE,)
    assert reservation_count(db) == 0


@pytest.mark.parametrize(
    ("offset", "expected"),
    [
        ("interval '35 days' - interval '1 microsecond'", "admitted"),
        ("interval '35 days'", (BlockReason.ASSUMPTION_STALE,)),  # exactly 35 days is already stale
        ("interval '35 days' + interval '1 microsecond'", (BlockReason.ASSUMPTION_STALE,)),
        ("interval '0'", "admitted"),  # checked this very instant
        ("- interval '1 microsecond'", (BlockReason.ASSUMPTION_UNVERIFIED,)),  # checked in the future: not believed
        ("interval '34 days 23 hours 59 minutes 59 seconds'", "admitted"),
    ],
)
def test_the_35_day_boundary_to_the_microsecond(db, guards, monkeypatch, offset, expected) -> None:
    register_price(db)
    guard = guards.make(LONG)
    pin_now(monkeypatch, offset)

    kind, detail = outcome(guard)

    if expected == "admitted":
        assert kind == "admitted"
    else:
        assert (kind, detail) == ("blocked", expected)
        assert reservation_count(db) == 0


def test_a_new_attested_price_row_renews_a_stale_attestation_from_its_own_date(db, guards) -> None:
    register_price(db, attest_ago=timedelta(days=40), start=datetime(2026, 1, 1, tzinfo=UTC))
    guard = guards.make(LONG)
    assert refusal(guard).reasons == (BlockReason.ASSUMPTION_STALE,)

    register_price(db, start=datetime(2026, 10, 5, tzinfo=UTC))  # re-checked: a CHANGE with a fresh attestation

    assert outcome(guard, at=T0)[0] == "admitted"
    # ... but a call that started before the new row took effect is still under the old, stale one
    assert refusal(guard, at=datetime(2026, 10, 3, tzinfo=UTC)).reasons == (BlockReason.ASSUMPTION_STALE,)


def test_another_model_is_neither_blocked_by_nor_covered_by_the_attestation_of_this_one(db, guards) -> None:
    register_price(db)  # MODEL: attested
    register_price(db, model="model-b", attested=False)
    guard = guards.make()

    assert outcome(guard)[0] == "admitted"
    assert refusal(guard, model="model-b").reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)
    assert refusal(guard, model="model-c").reasons == (BlockReason.PRICE_MISSING,)  # no price at all
    assert reservation_count(db) == 1


def test_an_alias_is_not_silently_taken_for_its_snapshot_and_each_needs_its_own_evidence(db, guards) -> None:
    snapshot = f"{MODEL}-2026-03-17"
    register_price(db)  # the alias, as the provider publishes it
    guard = guards.make()

    assert refusal(guard, model=snapshot).reasons == (BlockReason.PRICE_MISSING,)  # no price for that name

    register_price(db, model=snapshot, attested=False)  # priced, but not attested
    assert refusal(guard, model=snapshot).reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)

    register_price(db, model=snapshot, start=datetime(2026, 10, 1, tzinfo=UTC))  # now attested in its own right
    assert outcome(guard, model=snapshot)[0] == "admitted"
    assert outcome(guard)[0] == "admitted"  # the alias is as it was


@pytest.mark.parametrize(
    ("attests", "guard_policy", "admitted"),
    [
        ("PINNED_DEFAULT", "PINNED_DEFAULT", True),
        ("PROJECT_ATTESTED_DEFAULT", "PROJECT_ATTESTED_DEFAULT", True),
        ("PINNED_DEFAULT", "PROJECT_ATTESTED_DEFAULT", False),
        ("PROJECT_ATTESTED_DEFAULT", "PINNED_DEFAULT", False),
        ("PINNED_DEFAULT", None, True),  # the guard was not told the adapter's policy: nothing to compare
    ],
)
def test_the_row_must_attest_the_policy_the_adapter_uses(db, attests, guard_policy, admitted) -> None:
    register_price(db, policy=attests)
    collect_since(db)
    guard = guard_module.PostgresBudgetGuard.start(
        guard_module.create_budget_engine(db.url.render_as_string(hide_password=False), connect_timeout_seconds=5),
        CFG, environment="test", model=MODEL, service_tier_policy=guard_policy,
    )
    try:
        if admitted:
            assert outcome(guard)[0] == "admitted"
        else:
            assert refusal(guard).reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)
            assert reservation_count(db) == 0
    finally:
        guard.close()


def test_a_guard_refuses_a_policy_that_is_not_one() -> None:
    for bad in ("UNSPECIFIED", "auto", "", 3):
        with pytest.raises(ValueError):
            guard_module.PostgresBudgetGuard(None, CFG, hex32(), service_tier_policy=bad)  # type: ignore[arg-type]


def test_the_wrapper_refuses_an_adapter_whose_policy_the_guard_did_not_check(db, guards) -> None:
    register_price(db)
    guard = guards.make(service_tier_policy="PINNED_DEFAULT")
    adapter, _ = build(max_output_tokens=CFG.max_output_tokens)  # PINNED_DEFAULT
    BudgetGuardedLLM(adapter, UsagePurpose.GENERATION, guard, config=CFG, clock=lambda: T0)  # accepted

    other = guards.make(service_tier_policy="PROJECT_ATTESTED_DEFAULT")
    with pytest.raises(ValueError, match="service tier policy"):
        BudgetGuardedLLM(adapter, UsagePurpose.GENERATION, other, config=CFG, clock=lambda: T0)


# ======================================================================== the invariants

CASES = [
    # (id, ledger kwargs, invariants found)
    ("ordinary verified call", {}, ()),
    ("input exactly at the bound", dict(tokens=(BOUND_IN, 0, 10)), ()),
    ("output exactly at the bound", dict(tokens=(100, 0, BOUND_OUT)), ()),
    ("I1: one input token past the bound", dict(tokens=(BOUND_IN + 1, 0, 10)), (I1,)),
    ("I2: one output token past the bound", dict(tokens=(100, 0, BOUND_OUT + 1)), (I2,)),
    ("I1 and I2 together", dict(tokens=(BOUND_IN + 1, 0, BOUND_OUT + 1)), (I1, I2)),
    ("I3: flex tier on a row marked verified", dict(tier="flex"), (I3,)),
    ("I3: priority tier on a row marked verified", dict(tier="priority"), (I3,)),
    ("I3: auto tier on a row marked verified", dict(tier="auto"), (I3,)),
    (
        "I3+I4: no tier reported",
        dict(tier=None, check="UNVERIFIED", reasons=["SERVICE_TIER"]),
        (I3, I4),
    ),
    (
        "I3+I4: flex tier, honestly marked unverified",
        dict(tier="flex", check="UNVERIFIED", reasons=["SERVICE_TIER"]),
        (I3, I4),
    ),
    (
        "I4: another model answered",
        dict(response_model="some-other-model", check="UNVERIFIED", reasons=["RESPONSE_MODEL"]),
        (I4,),
    ),
    (
        "I3+I4: wrong tier and wrong model",
        dict(tier="flex", response_model="x-1", check="UNVERIFIED", reasons=["SERVICE_TIER", "RESPONSE_MODEL"]),
        (I3, I4),
    ),
    ("I3+I4: a paired row with no verdict at all", dict(legacy=True), (I3, I4)),
    ("a call that got no response", dict(status="NO_RESPONSE", outcome_="FAILED"), ()),
    ("a response with no usage, verified", dict(status="UNAVAILABLE"), ()),
    ("a response with no usage, but the wrong tier", dict(status="UNAVAILABLE", tier="flex"), (I3,)),
    ("an alias answered by a dated snapshot", dict(response_model=f"{MODEL}-2026-03-17"), ()),
]


@pytest.mark.parametrize(("ledger", "found"), [pytest.param(c[1], c[2], id=c[0]) for c in CASES])
def test_each_invariant_alone_and_in_combination(db, guards, priced, ledger, found) -> None:
    guard = guards.make()
    paired(guard, db, **ledger)

    kind, detail = outcome(guard)

    if not found:
        assert kind == "admitted"
        return
    assert (kind, detail) == ("blocked", (BlockReason.ASSUMPTION_VIOLATED,))
    assert refusal(guard).invariants == found  # named in the order I1..I4
    assert reservation_count(db) == 1  # the paired call's own; nothing new was reserved


def test_a_violation_is_logged_by_name_and_without_values(db, guards, priced, caplog) -> None:
    guard = guards.make()
    paired(guard, db, tier="flex", check="UNVERIFIED", reasons=["SERVICE_TIER"])

    with caplog.at_level(logging.DEBUG):
        refusal(guard)

    (record,) = [r for r in caplog.records if r.name == "dask.budget.guard"]
    assert record.reasons == ["ASSUMPTION_VIOLATED"]
    assert record.invariants == ["I3_SERVICE_TIER_NOT_VERIFIED", "I4_RESPONSE_NOT_VERIFIED"]
    assert "flex" not in caplog.text


def test_many_ordinary_calls_never_violate_anything(db, guards, priced) -> None:
    guard = guards.make()
    for _ in range(15):
        paired(guard, db)
    assert outcome(guard)[0] == "admitted"


def test_a_reservation_whose_ledger_row_never_came_is_not_an_invariant_violation(db, guards, priced) -> None:
    guard = guards.make()
    reserve(guard)  # the process died: held at its reserved amount, nothing to check against
    assert outcome(guard)[0] == "admitted"


def test_a_ledger_row_nobody_reserved_is_not_a_pair_and_is_not_checked(db, guards, priced) -> None:
    # A row with no verdict, no tier and no reservation is not an I3/I4 violation: no invariant is read from
    # it. It is what it is — a call that did not go through the guard — and since S7 that blocks, as a
    # suspected bypass and for no other reason.
    guard = guards.make()
    add_ledger(db, call_id=hex32(), at=T0, legacy=True)
    add_ledger(db, call_id=hex32(), at=T0, tier="flex")  # even an odd row, if no reservation points at it
    assert outcome(guard) == ("blocked", (BlockReason.BYPASS_SUSPECTED,))


def test_another_models_violation_does_not_block_this_one(db, guards) -> None:
    register_price(db)
    register_price(db, model="model-b")
    guard = guards.make()
    paired(guard, db, model="model-b", tier="flex")

    assert refusal(guard, model="model-b").reasons == (BlockReason.ASSUMPTION_VIOLATED,)
    assert outcome(guard)[0] == "admitted"


def test_a_violation_in_an_earlier_month_still_blocks_the_model(db, guards, priced) -> None:
    guard = guards.make()
    # September's call, recorded as it would have been (a September reservation is not one this clock
    # could make: September is long reconciled-stale by October 10)
    insert_pair_in_one_transaction(db, guard, priced, at=datetime(2026, 9, 3, 3, 0, tzinfo=UTC), tier="flex")

    assert refusal(guard, at=T0).reasons == (BlockReason.ASSUMPTION_VIOLATED,)  # October's call, September's finding


# ---- what clears a violation, and what does not


def violated_model(db, guards, *, start=datetime(2026, 1, 1, tzinfo=UTC)):
    price = register_price(db, start=start)
    guard = guards.make()
    paired(guard, db, at=T0, tier="flex")
    assert refusal(guard, at=T0 + timedelta(hours=1)).reasons == (BlockReason.ASSUMPTION_VIOLATED,)
    return price, guard


def test_a_later_attested_price_row_clears_the_violation_for_calls_after_it_only(db, guards) -> None:
    _, guard = violated_model(db, guards)

    register_price(db, start=T0 + timedelta(days=1))  # re-checked after the violating call

    assert outcome(guard, at=T0 + timedelta(days=1, hours=1))[0] == "admitted"
    # a call that started before the new row took effect is under the old row: the violation stands
    assert refusal(guard, at=T0 + timedelta(hours=2)).reasons == (BlockReason.ASSUMPTION_VIOLATED,)


def test_a_correction_does_not_clear_a_violation(db, guards) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    price, guard = violated_model(db, guards, start=start)

    register_price(db, start=start, supersedes=price, reason="entry error in the evidence url")

    assert refusal(guard, at=T0 + timedelta(hours=1)).reasons == (BlockReason.ASSUMPTION_VIOLATED,)


def test_a_later_row_without_an_attestation_does_not_clear_it_it_makes_the_model_unverified(db, guards) -> None:
    _, guard = violated_model(db, guards)

    register_price(db, start=T0 + timedelta(days=1), attested=False)

    assert refusal(guard, at=T0 + timedelta(days=1, hours=1)).reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)


def test_a_violation_found_after_a_clearing_row_blocks_again(db, guards) -> None:
    _, guard = violated_model(db, guards)
    register_price(db, start=T0 + timedelta(days=1))
    later = T0 + timedelta(days=2)
    paired(guard, db, at=later, response_model="x", check="UNVERIFIED", reasons=["RESPONSE_MODEL"])

    assert refusal(guard, at=later + timedelta(hours=1)).invariants == (I4,)


# ================================================================================ restarts


def test_a_violation_survives_a_restart_on_a_new_pool_and_a_new_epoch(db, guards, priced) -> None:
    first = guards.make()
    paired(first, db, tier="flex")
    first.close()

    second = guards.make()  # a new pool and a new epoch row: no memory of the first
    collect_since(db)
    third = open_budget_guard(
        db.url.render_as_string(hide_password=False),
        environment="test", connect_timeout_seconds=5, config=CFG, model=MODEL,
    )
    try:
        assert second.epoch_id != first.epoch_id
        for guard in (second, third):
            blocked = refusal(guard)
            assert blocked.reasons == (BlockReason.ASSUMPTION_VIOLATED,) and blocked.invariants == (I3,)
    finally:
        third.close()
    assert reservation_count(db) == 1


@pytest.mark.parametrize(
    "price",
    [
        dict(attested=False),
        dict(assumption_set="budget-assumptions-v0"),
        dict(attest_ago=timedelta(days=36)),
        dict(policy="PROJECT_ATTESTED_DEFAULT"),
    ],
    ids=["unattested", "other set", "stale", "other policy"],
)
def test_every_unverified_state_is_the_same_after_a_restart(db, guards, price) -> None:
    register_price(db, **price)
    before = refusal(guards.make(service_tier_policy="PINNED_DEFAULT")).reasons
    after = refusal(guards.make(service_tier_policy="PINNED_DEFAULT")).reasons
    assert before == after and before[0] in (BlockReason.ASSUMPTION_UNVERIFIED, BlockReason.ASSUMPTION_STALE)


def test_a_model_that_was_never_violated_is_admitted_after_a_restart_too(db, guards, priced) -> None:
    paired(guards.make(), db)
    assert outcome(guards.make())[0] == "admitted"


# ============================================================================ concurrency


def insert_pair_in_one_transaction(engine, guard, price_id: str, *, at=T0, **ledger) -> str:
    """A reservation and its ledger row committed together, as a call that completed would leave them."""
    call_id = hex32()
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_budget_reservations (call_id, occurred_at, purpose, model, price_id, reserved_usd,"
                " input_bound_tokens, output_bound_tokens, epoch_id, limit_usd, spent_before_usd)"
                " VALUES (:id, :at, 'GENERATION', :model, :price, 0.037806, :bi, :bo, :epoch, 3, 0)"
            ),
            {"id": call_id, "at": at, "model": MODEL, "price": price_id, "bi": BOUND_IN, "bo": BOUND_OUT, "epoch": guard.epoch_id},
        )
    add_ledger(engine, call_id=call_id, at=at, **ledger)
    return call_id


def test_a_request_waiting_for_the_lock_reads_the_violation_committed_while_it_waited(db, guards, priced) -> None:
    guard = guards.make(lock_timeout_ms=5000)
    held = hold_month_lock(db, OCT)
    result: list = []
    waiter = threading.Thread(target=lambda: result.append(outcome(guard)))
    waiter.start()
    time.sleep(0.4)  # it has its connection and is waiting for the month's lock
    assert waiter.is_alive() and not result

    insert_pair_in_one_transaction(db, guard, priced, tier="flex")  # the violation lands, committed
    held.release()
    waiter.join(10)

    assert result == [("blocked", (BlockReason.ASSUMPTION_VIOLATED,))]
    assert reservation_count(db) == 1  # only the pair's own reservation


def test_every_reservation_that_starts_after_a_violation_is_committed_is_refused(db, guards, priced) -> None:
    # a budget the stream cannot exhaust, so that the only reason to refuse is the violation
    roomy = dataclasses.replace(CFG, monthly_budget_krw=Decimal(10**8))
    guard = guards.make(roomy, pool_timeout=30.0, lock_timeout_ms=15000, statement_timeout_ms=15000)
    stop = threading.Event()
    results: list = []
    lock = threading.Lock()

    def storm():
        while not stop.is_set():
            r = outcome(guard)
            with lock:
                results.append(r)

    threads = [threading.Thread(target=storm) for _ in range(8)]
    for t in threads:
        t.start()
    time.sleep(0.6)  # a stream of ordinary reservations
    insert_pair_in_one_transaction(db, guard, priced, tier="flex")
    with db.connect() as connection:
        committed_by = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
    time.sleep(0.8)  # and the stream goes on after it
    stop.set()
    for t in threads:
        t.join(10)

    admitted = [r for r in results if r[0] == "admitted"]
    refused = [r for r in results if r[0] == "blocked"]
    assert admitted, "the stream never reserved anything before the violation"
    assert refused and all(r[1] == (BlockReason.ASSUMPTION_VIOLATED,) for r in refused)  # none for want of a connection
    # A transaction's `reserved_at` is when it began. One that began after the violation was committed
    # read it under the lock and cannot have reserved; one that began before may have (it was in flight).
    late = [r for r in reservation_rows(db) if r["reserved_at"] > committed_by]
    assert late == []
    assert outcome(guard) == ("blocked", (BlockReason.ASSUMPTION_VIOLATED,))


def test_concurrent_reservations_of_a_clean_model_are_all_admitted_with_the_checks_on(db, guards, priced) -> None:
    guard = guards.make(pool_timeout=30.0, lock_timeout_ms=15000, statement_timeout_ms=15000)
    results = run_threads(32, lambda _i: outcome(guard))
    assert all(r[0] == "admitted" for r in results)
    assert reservation_count(db) == 32


# ================================================================================= failure


def test_an_invariant_query_that_fails_blocks_and_leaves_nothing(db, guards, priced, broken) -> None:
    guard = guards.make()
    broken("_INVARIANTS", "SELECT 1/0, false, false, false WHERE :model IS NOT NULL AND CAST(:since AS timestamptz) IS NOT NULL")
    assert_unavailable_and_provider_never_called(guard, db)


def test_an_invariant_query_past_its_timeout_blocks_quickly(db, guards, priced, broken) -> None:
    guard = guards.make(statement_timeout_ms=200)
    broken(
        "_INVARIANTS",
        "SELECT false, false, false, false FROM (SELECT pg_sleep(1)) s"
        " WHERE :model IS NOT NULL AND CAST(:since AS timestamptz) IS NOT NULL",
    )
    started = time.perf_counter()
    assert_unavailable_and_provider_never_called(guard, db)
    assert time.perf_counter() - started < 1.0


def test_an_invariant_query_returning_an_unreadable_row_blocks(db, guards, priced, broken) -> None:
    guard = guards.make()
    broken("_INVARIANTS", "SELECT false WHERE :model IS NOT NULL AND CAST(:since AS timestamptz) IS NOT NULL")
    assert_unavailable_and_provider_never_called(guard, db)


def test_an_attestation_column_the_guard_cannot_read_blocks(db, guards, priced, broken) -> None:
    guard = guards.make()
    broken(
        "_PRICES",
        "SELECT price_id, model, effective_from, input_usd_per_mtok, cached_input_usd_per_mtok, output_usd_per_mtok,"
        " supersedes_price_id, source_checked_at, no_such_column FROM llm_price_versions",
    )
    assert_unavailable_and_provider_never_called(guard, db)


def test_a_failure_in_the_invariants_does_not_hold_the_lock_for_the_next_request(db, guards, priced, broken, monkeypatch) -> None:
    guard = guards.make(lock_timeout_ms=500)
    broken("_INVARIANTS", "SELECT 1/0, false, false, false WHERE :model IS NOT NULL AND CAST(:since AS timestamptz) IS NOT NULL")
    assert outcome(guard) == ("blocked", (BlockReason.GUARD_UNAVAILABLE,))
    monkeypatch.undo()
    monkeypatch.setattr(guard_module, "_FACTS", text(SIM_FACTS))  # undo() took the simulated clock with it
    assert outcome(guard)[0] == "admitted"
    with db.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'")).scalar_one() == 0


def test_a_model_without_an_attestation_does_not_need_the_invariant_query_to_be_blocked(db, guards, broken) -> None:
    register_price(db, attested=False)
    guard = guards.make()
    broken("_INVARIANTS", "SELECT 1/0, false, false, false WHERE :model IS NOT NULL AND CAST(:since AS timestamptz) IS NOT NULL")
    assert refusal(guard).reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)  # refused for the stronger reason


# ================================================== through the real chain (guard → ledger → adapter)


def chain(db, guard, response):
    adapter, client = build(response, max_output_tokens=guard._config.max_output_tokens)  # PINNED_DEFAULT
    llm = BudgetGuardedLLM(
        UsageRecordingLLM(adapter, UsagePurpose.GENERATION, PostgresUsageLedgerSink(db)),
        UsagePurpose.GENERATION, guard, config=guard._config, clock=lambda: T0,
    )
    return llm, client


@pytest.mark.parametrize(
    ("response", "found"),
    [
        (answer(), ()),
        (answer(model=f"{MODEL}-2026-03-17"), ()),  # the alias, answered by its snapshot
        (answer(model=f"{MODEL}-2027-01-01"), ()),  # the alias moved to a newer snapshot: allowed (ADR A7; the
        #                                              35-day re-check is what follows the move)
        (answer(tier="flex"), (I3, I4)),
        (answer(tier="priority"), (I3, I4)),
        (answer(tier="auto"), (I3, I4)),
        (answer(tier="absent"), (I3, I4)),  # the response named no tier at all
        (answer(model="gpt-5.4"), (I4,)),  # another family
        (answer(model=f"{MODEL}-high"), (I4,)),  # not a dated snapshot of the configured model
        (answer(model="absent"), (I4,)),  # the response named no model
    ],
    ids=["verified", "snapshot", "newer snapshot", "flex", "priority", "auto", "no tier", "other model", "suffix", "no model"],
)
def test_what_the_provider_said_of_itself_decides_the_models_next_call(db, guards, priced, response, found) -> None:
    guard = guards.make(service_tier_policy="PINNED_DEFAULT")
    llm, client = chain(db, guard, response)
    assert llm.generate("질문") == "완성"  # the user is answered whatever the verdict

    follow_up = PinnedProvider()
    again = guarded_llm(guard, follow_up)
    if not found:
        assert again.generate("질문") == "답" and follow_up.calls == 1
        return
    with pytest.raises(BudgetBlocked) as caught:
        again.generate("질문")
    assert caught.value.reasons == (BlockReason.ASSUMPTION_VIOLATED,)
    assert caught.value.invariants == found
    assert follow_up.calls == 0  # the provider is not reached
    assert len(client.responses.calls) == 1


def test_a_response_with_no_usage_and_a_wrong_tier_still_blocks_the_model(db, guards, priced) -> None:
    guard = guards.make(service_tier_policy="PINNED_DEFAULT")
    llm, _ = chain(db, guard, answer(tier="flex", usage=False))
    llm.generate("질문")
    assert refusal(guard).invariants == (I3, I4)


def test_a_call_that_got_no_response_is_not_a_violation(db, guards, priced) -> None:
    guard = guards.make(service_tier_policy="PINNED_DEFAULT")
    adapter, _ = build(error=RuntimeError("provider down"), max_output_tokens=CFG.max_output_tokens)
    llm = BudgetGuardedLLM(
        UsageRecordingLLM(adapter, UsagePurpose.GENERATION, PostgresUsageLedgerSink(db)),
        UsagePurpose.GENERATION, guard, config=CFG, clock=lambda: T0,
    )
    with pytest.raises(Exception):
        llm.generate("질문")
    (row,) = reservation_rows(db)
    assert guard.spend(OCT).total_usd == Decimal(row["reserved_usd"]) > 0  # the failed call stays held, in full
    assert outcome(guard)[0] == "admitted"


# ================================== a moved alias, and what pinning the dated snapshot makes of it (ADR A7)

SNAPSHOT = f"{MODEL}-2026-03-17"


@pytest.mark.parametrize(
    ("served", "found"),
    [
        (SNAPSHOT, ()),  # the pinned snapshot, as expected
        (f"{MODEL}-2027-01-01", (I4,)),  # the provider moved the alias on: a snapshot nobody priced
        (MODEL, (I4,)),  # the bare alias answered: not the snapshot that was pinned
        ("gpt-5.4", (I4,)),
    ],
    ids=["same snapshot", "alias moved", "alias name", "other family"],
)
def test_pinning_the_dated_snapshot_makes_a_moved_alias_visible_where_the_alias_alone_hides_it(db, guards, served, found) -> None:
    register_price(db, model=SNAPSHOT)  # the snapshot has its own price row and its own attestation
    guard = guards.make(service_tier_policy="PINNED_DEFAULT")
    adapter, _ = build(answer(model=served), model=SNAPSHOT, max_output_tokens=guard._config.max_output_tokens)
    llm = BudgetGuardedLLM(
        UsageRecordingLLM(adapter, UsagePurpose.GENERATION, PostgresUsageLedgerSink(db)),
        UsagePurpose.GENERATION, guard, config=guard._config, clock=lambda: T0,
    )
    assert llm.generate("질문") == "완성"

    kind, detail = outcome(guard, model=SNAPSHOT)

    if not found:
        assert kind == "admitted"
    else:
        assert (kind, detail) == ("blocked", (BlockReason.ASSUMPTION_VIOLATED,))
        assert refusal(guard, model=SNAPSHOT).invariants == found
