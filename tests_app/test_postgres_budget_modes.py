"""The modes, the SHADOW window and `readiness()`, against PostgreSQL (M11-4 S8, ADR-023 §3.6).

Runs against the disposable cluster of `DASK_TEST_DATABASE_URL` (`requires_postgres`); nothing here touches an
operating database or the OpenAI API. The pure state rules are `test_budget_modes.py`; what is pinned here is
that the guard derives its state from the **database** — the epochs and the database clock, never the process —
and acts on it:

  states        OFF -> SHADOW -> ENFORCE across process starts; the window opens only for a run that began in
                SHADOW, from its first epoch, once, and ends at exactly seven days; going back from ENFORCE
                opens none; a restart (SHADOW again, or later) cannot reset it;
  SHADOW        nothing is refused for what the checks found — the budget, a gap, a bypass — and it is
                observed (`budget would block`); a call that cannot be priced goes out unreserved and is
                counted; but a reservation that cannot be recorded, a failing database, a call id taken, a
                call without its admission: blocked, as in every mode;
  ENFORCE       every check refuses, the budget included;
  SHADOW_EXPIRED  the ENFORCE rule, with `SHADOW_EXPIRED_NOT_READY` first when not ready; ready or not it is
                never displayed as ENFORCE; a reminder at most once an hour;
  readiness()   state and readiness as two facts with the reasons; independent of any call or of what is left
                of the month; and read-only — a READ ONLY transaction, no lock, no write, a SELECT-only role
                is enough;
  concurrency   40 SHADOW requests over the limit are all served; a window that ends in the middle of a stream
                of requests ends it for the requests that start after.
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
from sqlalchemy import event, text  # noqa: E402

import dask.infrastructure.persistence.postgres_budget_guard as guard_module  # noqa: E402
from dask.budget import (  # noqa: E402
    BlockReason,
    BudgetBlocked,
    BudgetGuardedLLM,
    GuardMode,
    GuardState,
    GuardWarning,
)
from dask.infrastructure.persistence.postgres_budget_guard import (  # noqa: E402
    EXPIRED_NOTICE_SECONDS,
    PostgresBudgetGuard,
    Readiness,
    create_budget_engine,
    open_budget_guard,
)
from dask.infrastructure.persistence.postgres_usage_ledger import PostgresUsageLedgerSink  # noqa: E402
from dask.usage import UsagePurpose, UsageRecordingLLM  # noqa: E402
from tests_app.test_budget_admission import answer, build  # noqa: E402
from tests_app.test_budget_policy import CFG, MODEL  # noqa: E402
from tests_app.test_postgres_budget_continuity import (  # noqa: E402,F401 - fixtures are used by name
    ACTIVATED,
    M0,
    World,
    add_reservation,
    add_unreserved,
    pin,
    refusal,
    since_august,
    world,
)
from tests_app.test_postgres_budget_guard import (  # noqa: E402,F401
    OCT,
    SIM_FACTS,
    SIM_NOW,
    SMALL,
    T0,
    Provider,
    _engine,
    assert_unavailable_and_provider_never_called,
    broken,
    collect_since,
    db,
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
    simulated_clock,
)

pytestmark = requires_postgres

UTC = timezone.utc
TICK = timedelta(microseconds=1)
WINDOW = timedelta(days=CFG.shadow_max_days)  # 7 days
S0 = datetime(2026, 10, 5, tzinfo=UTC)  # a SHADOW run that began on 5 October: its window ends 12 October 00:00Z
OVER = dataclasses.replace(CFG, monthly_budget_krw=Decimal(50))  # 0.0333 USD: not even one call fits
EXACT_TEN = dataclasses.replace(CFG, monthly_budget_krw=Decimal("567.09"), usable_ratio=Decimal(1))
SHADOW, ENFORCE, OFF = GuardMode.SHADOW, GuardMode.ENFORCE, GuardMode.OFF


# ------------------------------------------------------------------------------ helpers


@pytest.fixture
def bare_world(db, guards):
    """A database with no price at all."""
    return World(db, guards)


def state_of(guard) -> GuardState:
    return guard.readiness().state


def shadow_guard(world, *, at=S0, config=CFG, **kw):
    world.epoch(at, mode="SHADOW")
    return world.guard(config, mode=SHADOW, **kw)


def checkpoint(world, *, cutoff=datetime(2026, 10, 6, tzinfo=UTC), external="0.10"):
    return world.observe(cutoff=cutoff, external=external)


def logged(caplog, message):
    return [r for r in caplog.records if r.getMessage() == message]


# ======================================================================== the states


def test_off_to_shadow_to_enforce_across_three_process_starts(world) -> None:
    world.epoch(datetime(2026, 10, 1, tzinfo=UTC), mode="OFF")
    off = world.guard(mode=OFF)
    world.epoch(S0, mode="SHADOW")  # switched on: the run begins here
    shadow = world.guard(mode=SHADOW)
    world.epoch(datetime(2026, 10, 8, tzinfo=UTC), mode="ENFORCE")  # confirmed
    enforce = world.guard(mode=ENFORCE)

    assert [state_of(g) for g in (off, shadow, enforce)] == [GuardState.OFF, GuardState.SHADOW, GuardState.ENFORCE]
    assert shadow.readiness().window_start == S0 and shadow.readiness().window_end == S0 + WINDOW
    assert enforce.readiness().window_start == S0  # the same run: the window it has, over or not


def test_a_start_records_the_mode_it_was_configured_in(db, guards) -> None:
    collect_since(db)
    for mode in GuardMode:
        engine = create_budget_engine(db.url.render_as_string(hide_password=False), connect_timeout_seconds=5)
        guard = PostgresBudgetGuard.start(engine, CFG, environment="test", model=MODEL, mode=mode)
        guards._made.append(guard)
        with db.connect() as connection:
            recorded = connection.execute(
                text("SELECT guard_mode FROM llm_budget_epochs WHERE epoch_id = :e"), {"e": guard.epoch_id}
            ).scalar_one()
        assert recorded == mode.value


def test_a_mode_that_is_not_one_is_refused(db) -> None:
    with pytest.raises(TypeError):
        PostgresBudgetGuard(None, CFG, hex32(), mode="SHADOW")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        PostgresBudgetGuard.start(None, CFG, environment="test", model=MODEL, mode="OFF")  # type: ignore[arg-type]


def test_the_first_shadow_epoch_is_what_the_window_is_measured_from_however_often_it_restarts(world) -> None:
    world.epoch(S0, mode="SHADOW")
    world.epoch(S0 + timedelta(days=2), mode="SHADOW")
    world.epoch(S0 + timedelta(days=4), mode="SHADOW")
    latest = world.guard(mode=SHADOW)

    report = latest.readiness()

    assert (report.window_start, report.window_end) == (S0, S0 + WINDOW)  # not 4 October + 7 days


def test_the_first_epoch_cannot_be_rewritten_so_the_window_cannot_be_moved(world) -> None:
    first = world.epoch(S0, mode="SHADOW")
    for sql in (
        "UPDATE llm_budget_epochs SET started_at = started_at + interval '30 days' WHERE epoch_id = :e",
        "DELETE FROM llm_budget_epochs WHERE epoch_id = :e",
    ):
        with pytest.raises(Exception):
            with world.engine.begin() as connection:
                connection.execute(text(sql), {"e": first})
    assert world.guard(mode=SHADOW).readiness().window_start == S0


@pytest.mark.parametrize(
    ("offset", "expected"),
    [
        (WINDOW - timedelta(seconds=1), GuardState.SHADOW),
        (WINDOW - TICK, GuardState.SHADOW),
        (WINDOW, GuardState.SHADOW_EXPIRED),  # exactly seven days is over
        (WINDOW + TICK, GuardState.SHADOW_EXPIRED),
        (timedelta(0), GuardState.SHADOW),
    ],
)
def test_the_window_ends_at_exactly_seven_days(world, monkeypatch, offset, expected) -> None:
    guard = shadow_guard(world)
    pin(monkeypatch, S0 + offset)
    assert state_of(guard) is expected


def test_going_back_from_enforce_to_shadow_does_not_open_a_new_window(world, monkeypatch) -> None:
    world.epoch(S0, mode="SHADOW")
    world.epoch(S0 + timedelta(days=1), mode="ENFORCE")
    world.epoch(S0 + timedelta(days=4), mode="SHADOW")  # back down, three days into the window
    guard = world.guard(mode=SHADOW)

    assert state_of(guard) is GuardState.SHADOW and guard.readiness().window_end == S0 + WINDOW
    pin(monkeypatch, S0 + WINDOW)
    assert state_of(guard) is GuardState.SHADOW_EXPIRED  # at the original seven days, not seven from the return


def test_going_back_to_shadow_after_the_window_is_over_is_expired_at_once(world) -> None:
    world.epoch(datetime(2026, 10, 1, tzinfo=UTC), mode="SHADOW")  # a window that ended on the 8th
    world.epoch(datetime(2026, 10, 2, tzinfo=UTC), mode="ENFORCE")
    world.epoch(datetime(2026, 10, 9, tzinfo=UTC), mode="SHADOW")
    guard = world.guard(mode=SHADOW)

    assert state_of(guard) is GuardState.SHADOW_EXPIRED


def test_a_run_that_began_in_enforce_has_no_window_so_shadow_in_it_is_expired_at_once(world) -> None:
    world.epoch(datetime(2026, 10, 8, tzinfo=UTC), mode="ENFORCE")
    world.epoch(datetime(2026, 10, 9, tzinfo=UTC), mode="SHADOW")  # one day later: ENFORCE -> SHADOW buys no week
    guard = world.guard(mode=SHADOW)

    report = guard.readiness()

    assert report.state is GuardState.SHADOW_EXPIRED and report.window_start is None and report.window_end is None


def test_a_run_that_is_broken_by_an_off_start_opens_a_fresh_window_when_it_begins_in_shadow(world) -> None:
    world.epoch(datetime(2026, 9, 20, tzinfo=UTC), mode="SHADOW")  # long expired
    world.epoch(datetime(2026, 10, 3, tzinfo=UTC), mode="OFF")
    world.epoch(S0, mode="SHADOW")  # a new run: a new window
    guard = world.guard(mode=SHADOW)
    assert state_of(guard) is GuardState.SHADOW and guard.readiness().window_start == S0


def test_a_ledger_that_was_off_breaks_the_run_and_a_shadow_after_it_begins_a_new_window(world) -> None:
    world.epoch(datetime(2026, 9, 20, tzinfo=UTC), mode="SHADOW")
    world.epoch(datetime(2026, 10, 3, tzinfo=UTC), mode="SHADOW", ledger=False)
    world.epoch(S0, mode="SHADOW")
    assert world.guard(mode=SHADOW).readiness().window_start == S0


def test_the_window_survives_restarts_and_a_restart_cannot_reset_an_expired_one(world, monkeypatch) -> None:
    world.epoch(S0, mode="SHADOW")
    before = world.guard(mode=SHADOW)
    world.epoch(S0 + timedelta(days=6, hours=23), mode="SHADOW")  # restarted an hour before it ends
    assert world.guard(mode=SHADOW).readiness().window_end == S0 + WINDOW

    pin(monkeypatch, S0 + WINDOW + timedelta(seconds=1))
    world.epoch(S0 + WINDOW + timedelta(seconds=1), mode="SHADOW")  # restarted again, just after: no reset
    after = world.guard(mode=SHADOW)
    assert [state_of(before), state_of(after)] == [GuardState.SHADOW_EXPIRED] * 2

    world.epoch(S0 + WINDOW + timedelta(seconds=2), mode="ENFORCE")  # the explicit confirmation
    assert state_of(world.guard(mode=ENFORCE)) is GuardState.ENFORCE


def test_the_state_comes_from_the_database_clock_and_not_from_the_process(world, monkeypatch) -> None:
    guard = shadow_guard(world)
    # a process whose own clock says it is long after the window is still inside it
    monkeypatch.setattr(guard_module, "_monotonic", lambda: 9e9)
    assert state_of(guard) is GuardState.SHADOW
    # and the call's own time, however far away, does not move it either
    assert outcome(guard, at=datetime(2026, 12, 20, tzinfo=UTC))[0] == "admitted"
    assert state_of(guard) is GuardState.SHADOW


def test_a_shadow_whose_ledger_is_off_has_no_window_and_is_expired(world) -> None:
    world.epoch(S0, mode="SHADOW", ledger=False)
    assert state_of(world.guard(mode=SHADOW)) is GuardState.SHADOW_EXPIRED  # no window can be shown


# ======================================================================== OFF


def test_off_reserves_nothing_and_uses_no_connection(db, guards) -> None:
    dead = create_budget_engine(db.url.set(port=54399).render_as_string(hide_password=False), connect_timeout_seconds=1)
    guard = PostgresBudgetGuard(dead, CFG, hex32(), mode=OFF)
    guards._made.append(guard)

    started = time.perf_counter()
    assert guard.reserve(
        call_id=hex32(), occurred_at=T0, purpose=UsagePurpose.GENERATION, model=MODEL, prompt_bytes=10**9
    ) is None
    assert time.perf_counter() - started < 0.5  # no connection attempt: a dead database is nothing to it


def test_off_still_refuses_what_is_malformed(db, guards) -> None:
    guard = PostgresBudgetGuard(
        create_budget_engine(db.url.render_as_string(hide_password=False), connect_timeout_seconds=1),
        CFG, hex32(), mode=OFF,
    )
    guards._made.append(guard)
    with pytest.raises(BudgetBlocked) as caught:
        guard.reserve(call_id="nope", occurred_at=T0, purpose=UsagePurpose.GENERATION, model=MODEL, prompt_bytes=1)
    assert caught.value.reasons == (BlockReason.GUARD_UNAVAILABLE,) and caught.value.state is GuardState.OFF


def test_an_off_guard_reports_off_and_never_ready(world) -> None:
    world.epoch(S0, mode="OFF")
    report = world.guard(mode=OFF).readiness()
    assert (report.state, report.ready, report.reasons, report.status) == (GuardState.OFF, False, (), "OFF")


# ======================================================================== SHADOW


def test_shadow_serves_a_call_the_budget_would_have_refused_and_says_so(world, priced, caplog) -> None:
    guard = shadow_guard(world, config=OVER)  # nothing fits, and the month has a gap besides

    with caplog.at_level(logging.DEBUG):
        quote = reserve(guard)

    assert quote.reserved_usd == SMALL and reservation_count(world.engine) == 1  # it is reserved, and counted
    assert guard.shadow_would_block == 1 and guard.shadow_unreserved == 0
    (record,) = logged(caplog, "budget would block")
    assert record.reasons == ["COVERAGE_GAP", "BUDGET_EXHAUSTED"] and record.state == "SHADOW"
    assert logged(caplog, "budget blocked") == []


def test_the_same_facts_block_in_enforce_and_pass_in_shadow(world, priced) -> None:
    shadow = shadow_guard(world, config=OVER)
    world.epoch(S0 + timedelta(days=1), mode="ENFORCE")
    enforce = world.guard(OVER, mode=ENFORCE)

    assert refusal(enforce).reasons == (BlockReason.COVERAGE_GAP, BlockReason.BUDGET_EXHAUSTED)
    assert reservation_count(world.engine) == 0
    assert outcome(shadow)[0] == "admitted" and reservation_count(world.engine) == 1


def test_shadow_does_not_enforce_the_limit_however_far_over_it_goes_and_enforce_does_at_once(world, priced) -> None:
    shadow = shadow_guard(world, config=EXACT_TEN)
    results = [outcome(shadow)[0] for _ in range(20)]  # twice what the limit allows
    assert results == ["admitted"] * 20 and shadow.shadow_would_block >= 10
    assert shadow.spend(OCT).total_usd == 20 * SMALL  # every one is counted: the limit is not enforced, the record is kept

    world.epoch(S0 + timedelta(days=1), mode="ENFORCE")
    enforce = world.guard(EXACT_TEN, mode=ENFORCE)
    kind, reasons = outcome(enforce)
    assert kind == "blocked" and BlockReason.BUDGET_EXHAUSTED in reasons


def test_shadow_also_lets_out_a_gap_a_bypass_and_an_unverified_model_and_logs_each(world, priced, caplog) -> None:
    guard = shadow_guard(world)  # COVERAGE_GAP: no checkpoint, the run began mid-month
    add_unreserved(world, at=datetime(2026, 10, 7, tzinfo=UTC))  # BYPASS_SUSPECTED too
    register_price(world.engine, model="bare-model", attested=False)

    with caplog.at_level(logging.DEBUG):
        assert outcome(guard)[0] == "admitted"
        assert outcome(guard, model="bare-model")[0] == "admitted"  # ASSUMPTION_UNVERIFIED

    first, second = logged(caplog, "budget would block")
    assert first.reasons == ["COVERAGE_GAP", "BYPASS_SUSPECTED"]
    assert second.reasons == ["ASSUMPTION_UNVERIFIED", "COVERAGE_GAP", "BYPASS_SUSPECTED"]


def test_shadow_lets_out_a_call_it_cannot_price_unreserved_and_counts_it(world, priced, caplog) -> None:
    guard = shadow_guard(world)

    with caplog.at_level(logging.DEBUG):
        none_for_unknown = guard.reserve(
            call_id=hex32(), occurred_at=T0, purpose=UsagePurpose.GENERATION, model="no-such-model", prompt_bytes=10
        )
        none_for_big = guard.reserve(
            call_id=hex32(), occurred_at=T0, purpose=UsagePurpose.GENERATION, model=MODEL,
            prompt_bytes=CFG.max_prompt_bytes + 1,
        )

    assert none_for_unknown is None and none_for_big is None
    assert reservation_count(world.engine) == 0 and guard.shadow_unreserved == 2
    reasons = [r.reasons for r in logged(caplog, "budget shadow unreserved")]
    assert reasons[0][0] == "PRICE_MISSING" and "PROMPT_TOO_LARGE" in reasons[1]


def test_the_same_unpriceable_calls_are_refused_in_enforce_and_in_the_expired_window(world, priced) -> None:
    world.epoch(S0, mode="ENFORCE")
    enforce = world.guard(mode=ENFORCE)
    assert BlockReason.PRICE_MISSING in refusal(enforce, model="no-such-model").reasons
    assert BlockReason.PROMPT_TOO_LARGE in refusal(enforce, prompt_bytes=CFG.max_prompt_bytes + 1).reasons


def test_a_shadow_call_without_a_reservation_leaves_a_ledger_row_that_a_checkpoint_later_explains(world, priced) -> None:
    guard = shadow_guard(world)

    class Unpriced(Provider):
        model = "no-such-model"  # a model the guard has no price for: it goes out, unreserved

    llm = BudgetGuardedLLM(
        Unpriced(), UsagePurpose.GENERATION, guard, config=CFG, clock=lambda: datetime(2026, 10, 7, tzinfo=UTC)
    )
    assert llm.generate("질문") == "답" and guard.shadow_unreserved == 1
    add_unreserved(world, at=datetime(2026, 10, 7, tzinfo=UTC))  # the ledger row such a call leaves
    assert guard.continuity(OCT).unreserved_rows == 1 and guard.readiness().reasons[-1] is BlockReason.BYPASS_SUSPECTED

    checkpoint(world, cutoff=datetime(2026, 10, 8, tzinfo=UTC))  # the provider's figure now covers it

    assert guard.continuity(OCT).unreserved_rows == 0 and guard.readiness().ready is True


# ---- what SHADOW does not relax


def test_shadow_blocks_when_the_database_fails_and_the_provider_is_not_called(world, priced, broken) -> None:
    guard = shadow_guard(world)
    broken("_MONTH_ROWS", "SELECT * FROM no_such_table WHERE :start < :end")
    provider = Provider()
    with pytest.raises(BudgetBlocked) as caught:
        guarded(guard, provider).generate("질문")
    assert caught.value.reasons == (BlockReason.GUARD_UNAVAILABLE,) and caught.value.state is GuardState.SHADOW
    assert provider.calls == 0 and reservation_count(world.engine) == 0


@pytest.mark.parametrize(
    "name",
    ["_INSERT_RESERVATION", "_EPOCHS", "_OBSERVATIONS", "_UNRESERVED", "_PRICES", "_LOCK"],
)
def test_every_recording_or_reading_failure_blocks_in_shadow_too(world, priced, broken, name) -> None:
    guard = shadow_guard(world)
    params = {
        "_INSERT_RESERVATION": "SELECT 1/0 WHERE :call_id IS NOT NULL",
        "_EPOCHS": "SELECT 1/0 AS started_at, 'SHADOW' AS guard_mode, TRUE AS ledger_enabled, 'x' AS config_fingerprint",
        "_OBSERVATIONS": "SELECT 1/0 WHERE :month IS NOT NULL",
        "_UNRESERVED": "SELECT 1/0 WHERE :since IS NOT NULL AND :end IS NOT NULL",
        "_PRICES": "SELECT 1/0",
        "_LOCK": "SELECT 1/0 WHERE :namespace < :month",
    }
    broken(name, params[name])
    assert outcome(guard) == ("blocked", (BlockReason.GUARD_UNAVAILABLE,))
    assert reservation_count(world.engine) == 0


def test_a_call_id_that_is_already_reserved_is_refused_in_shadow_too(world, priced) -> None:
    guard = shadow_guard(world)
    call_id = hex32()
    reserve(guard, call_id=call_id)
    with pytest.raises(BudgetBlocked) as caught:
        reserve(guard, call_id=call_id)
    assert caught.value.reasons == (BlockReason.GUARD_UNAVAILABLE,) and reservation_count(world.engine) == 1


def test_a_lock_that_cannot_be_had_blocks_in_shadow_too(world, priced) -> None:
    guard = shadow_guard(world, lock_timeout_ms=300)
    held = hold_month_lock(world.engine, OCT)
    try:
        assert outcome(guard) == ("blocked", (BlockReason.GUARD_UNAVAILABLE,))
    finally:
        held.release()
    assert reservation_count(world.engine) == 0


def test_shadow_with_a_dead_database_blocks_quickly(db, guards) -> None:
    dead = create_budget_engine(db.url.set(port=54399).render_as_string(hide_password=False), connect_timeout_seconds=1)
    guard = PostgresBudgetGuard(dead, CFG, hex32(), mode=SHADOW)
    guards._made.append(guard)
    started = time.perf_counter()
    provider = Provider()
    with pytest.raises(BudgetBlocked) as caught:
        guarded(guard, provider).generate("질문")
    assert caught.value.reasons == (BlockReason.GUARD_UNAVAILABLE,) and provider.calls == 0
    assert time.perf_counter() - started < 4


def test_an_adapter_without_an_admission_does_not_send_in_shadow_either(world, priced) -> None:
    guard = shadow_guard(world)  # noqa: F841 - the guard exists; the call below does not go through it
    adapter, client = build(max_output_tokens=CFG.max_output_tokens)  # admission_required
    with pytest.raises(Exception):
        adapter.generate("질문")  # no binding: refused before a request is made
    assert client.responses.calls == []


def guarded(guard, provider):
    return BudgetGuardedLLM(provider, UsagePurpose.GENERATION, guard, config=guard._config, clock=lambda: T0)


# ======================================================================== ENFORCE


def test_enforce_applies_every_group_and_the_budget(world, priced) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    guard = world.guard(EXACT_TEN, mode=ENFORCE)
    assert [outcome(guard)[0] for _ in range(11)] == ["admitted"] * 10 + ["blocked"]
    add_unreserved(world, at=datetime(2026, 10, 4, tzinfo=UTC))
    assert BlockReason.BYPASS_SUSPECTED in refusal(guard).reasons


def test_enforce_without_a_checkpoint_in_a_month_it_did_not_see_is_a_coverage_gap(world, priced) -> None:
    world.epoch(S0, mode="ENFORCE")
    assert refusal(world.guard(mode=ENFORCE)).reasons == (BlockReason.COVERAGE_GAP,)


# ======================================================================== SHADOW_EXPIRED


@pytest.fixture
def expired(world, priced, monkeypatch):
    """A SHADOW run that began on the 5th, seen on the 12th: the window is over, October has a gap."""
    guard = shadow_guard(world)
    pin(monkeypatch, S0 + WINDOW)
    return guard


def test_an_expired_window_that_is_not_ready_blocks_the_call_and_names_why_first(world, expired) -> None:
    provider = Provider()
    with pytest.raises(BudgetBlocked) as caught:
        guarded(expired, provider).generate("질문")

    assert caught.value.reasons == (BlockReason.SHADOW_EXPIRED_NOT_READY, BlockReason.COVERAGE_GAP)
    assert caught.value.state is GuardState.SHADOW_EXPIRED
    assert provider.calls == 0 and reservation_count(world.engine) == 0


def test_an_expired_window_applies_the_enforce_rule_to_everything_unpriceable_too(world, expired) -> None:
    assert BlockReason.PRICE_MISSING in refusal(expired, model="no-such-model").reasons
    assert BlockReason.PROMPT_TOO_LARGE in refusal(expired, prompt_bytes=CFG.max_prompt_bytes + 1).reasons


def test_an_expired_window_that_is_ready_enforces_the_budget_and_is_still_not_enforce(world, expired, monkeypatch) -> None:
    checkpoint(world, cutoff=datetime(2026, 10, 6, tzinfo=UTC))  # now the month is covered
    assert expired.readiness().ready is True

    assert outcome(expired)[0] == "admitted"
    over = world.guard(OVER, mode=SHADOW)  # the same run, a configuration with no room
    kind, reasons = outcome(over)
    assert (kind, reasons) == ("blocked", (BlockReason.BUDGET_EXHAUSTED,))  # the budget is enforced ...

    report = expired.readiness()
    assert report.state is GuardState.SHADOW_EXPIRED and report.ready is True  # ... and it is still SHADOW_EXPIRED
    assert "SHADOW_EXPIRED" in report.status and "ENFORCE ready" not in report.status
    assert "budget guard ready" not in report.startup_message().text
    assert "state=ENFORCE" not in report.startup_message().text


def test_an_expired_window_is_never_displayed_as_enforce_or_ready_when_it_is_not(world, expired) -> None:
    report = expired.readiness()

    assert (report.state, report.ready) == (GuardState.SHADOW_EXPIRED, False)
    assert report.reasons == (BlockReason.COVERAGE_GAP,)
    assert report.log_reasons == (BlockReason.SHADOW_EXPIRED_NOT_READY, BlockReason.COVERAGE_GAP)
    text_ = report.status + " " + report.startup_message().text
    assert "SHADOW_EXPIRED" in text_ and "ready=false" in text_ and "COVERAGE_GAP" in text_
    assert "ready=true" not in text_ and "state=ENFORCE" not in text_ and "budget guard ready" not in text_
    assert report.startup_message().level == "WARNING"


def test_the_expiry_reminder_comes_at_most_once_an_hour_per_process(world, expired, monkeypatch, caplog) -> None:
    clock = [1000.0]
    monkeypatch.setattr(guard_module, "_monotonic", lambda: clock[0])

    with caplog.at_level(logging.DEBUG):
        for _ in range(3):
            refusal(expired)
        assert len(logged(caplog, "budget shadow window ended; set the mode to ENFORCE to confirm it")) == 1
        clock[0] += EXPIRED_NOTICE_SECONDS - 1
        refusal(expired)
        assert len(logged(caplog, "budget shadow window ended; set the mode to ENFORCE to confirm it")) == 1
        clock[0] += 1  # exactly an hour since the last
        refusal(expired)
        assert len(logged(caplog, "budget shadow window ended; set the mode to ENFORCE to confirm it")) == 2


def test_the_expiry_reminder_comes_with_an_admitted_call_too_and_at_start_up(world, expired, monkeypatch, caplog) -> None:
    checkpoint(world)
    clock = [5000.0]
    monkeypatch.setattr(guard_module, "_monotonic", lambda: clock[0])
    with caplog.at_level(logging.DEBUG):
        expired.log_startup()
        assert outcome(expired)[0] == "admitted"
    assert len(logged(caplog, "budget shadow window ended; set the mode to ENFORCE to confirm it")) == 1  # one an hour
    (startup,) = [r for r in caplog.records if "SHADOW_EXPIRED" in r.getMessage() and r.name == "dask.budget.guard"]
    assert "ready=true" in startup.getMessage() and "set the mode explicitly" in startup.getMessage()


def test_an_explicit_enforce_start_after_the_expiry_is_enforce(world, expired) -> None:
    world.epoch(S0 + WINDOW + timedelta(minutes=1), mode="ENFORCE")
    guard = world.guard(mode=ENFORCE)
    assert state_of(guard) is GuardState.ENFORCE
    assert refusal(guard).state is GuardState.ENFORCE  # not covered: refused as ENFORCE, with no expiry headline
    assert BlockReason.SHADOW_EXPIRED_NOT_READY not in refusal(guard).reasons


# ======================================================================== SHADOW -> ENFORCE, no 503


def test_the_whole_transition_serves_every_call_from_switch_on_to_confirmation(world, priced, monkeypatch) -> None:
    shadow = shadow_guard(world)  # D0: switched on mid-month, no checkpoint, a gap
    assert all(outcome(shadow)[0] == "admitted" for _ in range(5))  # not one refusal while it is not ready
    assert shadow.readiness().ready is False and shadow.readiness().reasons == (BlockReason.COVERAGE_GAP,)

    checkpoint(world, cutoff=datetime(2026, 10, 6, tzinfo=UTC))  # D1: the provider's figure is registered
    assert shadow.readiness().ready is True and shadow.readiness().reasons == ()
    assert outcome(shadow)[0] == "admitted"

    world.epoch(datetime(2026, 10, 10, 3, tzinfo=UTC), mode="ENFORCE")  # the restart that confirms it
    enforce = world.guard(mode=ENFORCE)
    report = enforce.readiness()
    assert (report.state, report.ready) == (GuardState.ENFORCE, True) and report.status == "ENFORCE ready=true"
    assert outcome(enforce)[0] == "admitted"  # the first call after the switch passes


def test_enforce_confirmed_without_a_checkpoint_refuses_and_says_it_is_not_ready(world, priced) -> None:
    shadow_guard(world)
    world.epoch(datetime(2026, 10, 9, tzinfo=UTC), mode="ENFORCE")
    enforce = world.guard(mode=ENFORCE)

    report = enforce.readiness()

    assert (report.state, report.ready) == (GuardState.ENFORCE, False)
    assert report.status.startswith("ENFORCE ready=false NOT READY") and "COVERAGE_GAP" in report.status
    assert "ready=true" not in report.status and "budget guard ready" not in report.startup_message().text
    assert refusal(enforce).reasons == (BlockReason.COVERAGE_GAP,)


# ======================================================================== readiness()


def test_readiness_in_shadow_reports_enforce_readiness_and_the_window(world, priced) -> None:
    guard = shadow_guard(world)

    before = guard.readiness()
    assert (before.state, before.ready, before.reasons) == (GuardState.SHADOW, False, (BlockReason.COVERAGE_GAP,))
    assert before.status == "SHADOW (limit not enforced) enforce_ready=false blocking=COVERAGE_GAP"
    assert (before.window_start, before.window_end, before.mode) == (S0, S0 + WINDOW, SHADOW)
    assert before.complete is True and before.model == MODEL and before.month == OCT and before.now == SIM_NOW

    checkpoint(world)
    after = guard.readiness()
    assert (after.ready, after.reasons) == (True, ()) and after.status == "SHADOW (limit not enforced) enforce_ready=true"


def test_readiness_is_the_same_whatever_is_left_of_the_month_and_whatever_a_call_would_be(world, priced) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    guard = world.guard(EXACT_TEN, mode=ENFORCE)
    full = guard.readiness()
    for _ in range(10):
        reserve(guard)  # the month is spent
    assert refusal(guard).reasons == (BlockReason.BUDGET_EXHAUSTED,)

    spent = guard.readiness()

    assert (full.ready, spent.ready, spent.reasons) == (True, True, ())  # a spent month is a working guard
    assert GuardWarning.LOW_HEADROOM in spent.warnings and GuardWarning.LOW_HEADROOM not in full.warnings
    assert spent.status == "ENFORCE ready=true"


@pytest.mark.parametrize(
    ("setup", "reason"),
    [
        ("no price", BlockReason.PRICE_MISSING),
        ("unattested", BlockReason.ASSUMPTION_UNVERIFIED),
        ("stale attestation", BlockReason.ASSUMPTION_STALE),
        ("stale price", BlockReason.PRICE_STALE),
        ("violated", BlockReason.ASSUMPTION_VIOLATED),
        ("bypass", BlockReason.BYPASS_SUSPECTED),
        ("gap", BlockReason.COVERAGE_GAP),
        ("stale reconciliation", BlockReason.RECONCILIATION_STALE),
    ],
)
def test_each_reason_the_guard_cannot_enforce_is_reported_and_then_clears(bare_world, monkeypatch, setup, reason) -> None:
    from tests_app.test_postgres_budget_guard import add_ledger

    world = bare_world
    world.epoch(ACTIVATED if setup == "gap" else datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    guard = world.guard(mode=ENFORCE)
    february = datetime(2026, 2, 1, tzinfo=UTC)  # a later row for the same model, effective before the clock

    if setup == "no price":
        pass
    elif setup == "unattested":
        register_price(world.engine, attested=False)
    elif setup == "stale attestation":
        register_price(world.engine, attest_ago=timedelta(days=40))
    elif setup == "stale price":
        register_price(world.engine, checked_ago=timedelta(days=40))
    else:
        register_price(world.engine)
    if setup == "violated":
        call_id = hex32()
        reserve(guard, call_id=call_id)
        add_ledger(world.engine, call_id=call_id, at=T0, tier="flex")
    if setup == "bypass":
        add_unreserved(world, at=datetime(2026, 10, 4, tzinfo=UTC))
    if setup == "stale reconciliation":
        pin(monkeypatch, M0 + timedelta(days=14))

    report = guard.readiness()

    assert report.ready is False and reason in report.reasons and report.state is GuardState.ENFORCE
    assert reason.value in report.status and "ready=true" not in report.status

    if setup in {"no price"}:
        register_price(world.engine)
    elif setup in {"unattested", "stale attestation", "stale price"}:
        register_price(world.engine, start=february)
    elif setup == "violated":
        register_price(world.engine, start=T0 + timedelta(minutes=30))  # re-checked after the violating call
    elif setup == "bypass":
        world.observe(cutoff=datetime(2026, 10, 5, tzinfo=UTC), external="0")
    elif setup == "gap":
        world.observe(cutoff=ACTIVATED + timedelta(days=1), external="0")
    elif setup == "stale reconciliation":
        world.observe(cutoff=M0 + timedelta(days=13), external="0", observed_at=M0 + timedelta(days=14))  # read at "now"

    cleared = guard.readiness()
    assert cleared.ready is True and cleared.reasons == () and cleared.status == "ENFORCE ready=true"


def test_all_the_reasons_are_reported_together_in_the_order_of_the_policy(bare_world) -> None:
    world = bare_world
    world.epoch(ACTIVATED, mode="ENFORCE")  # a gap, no price
    add_unreserved(world, at=datetime(2026, 10, 6, tzinfo=UTC))
    report = world.guard(mode=ENFORCE).readiness()
    assert report.reasons == (BlockReason.PRICE_MISSING, BlockReason.COVERAGE_GAP, BlockReason.BYPASS_SUSPECTED)


def test_a_guard_that_does_not_know_its_model_is_not_ready(world, priced) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    guard = world.guard(mode=ENFORCE, model=None)
    assert guard.readiness().reasons == (BlockReason.PRICE_MISSING,)
    assert guard.readiness(MODEL).ready is True  # asked about a model, it answers for that one


def test_readiness_rejects_a_model_name_that_is_not_one(world, priced) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    with pytest.raises(ValueError):
        world.guard(mode=ENFORCE).readiness("bad model!")


# ---- read-only


def counts(engine) -> dict[str, int]:
    names = ("llm_budget_epochs", "llm_budget_reservations", "llm_budget_observations", "llm_usage_ledger",
             "llm_price_versions", "fx_rate_versions")
    with engine.connect() as connection:
        return {n: connection.execute(text(f"SELECT count(*) FROM {n}")).scalar_one() for n in names}


def record_statements(guard):
    seen: list[str] = []

    @event.listens_for(guard._engine, "before_cursor_execute")
    def capture(connection, cursor, statement, parameters, context, executemany):
        seen.append(statement)

    return seen


@pytest.mark.parametrize("call", ["readiness", "continuity", "spend"])
def test_the_reads_run_in_a_read_only_transaction_and_write_nothing_and_lock_nothing(world, priced, call) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    guard = world.guard(mode=ENFORCE)
    reserve(guard)
    before = counts(world.engine)
    statements = record_statements(guard)

    {"readiness": guard.readiness, "continuity": lambda: guard.continuity(OCT), "spend": lambda: guard.spend(OCT)}[call]()

    assert counts(world.engine) == before
    assert statements[0].strip().upper() == "SET TRANSACTION READ ONLY"
    lowered = " ".join(statements).lower()
    for forbidden in ("insert ", "update ", "delete ", "truncate", "pg_advisory", "for update", "lock table"):
        assert forbidden not in lowered, forbidden


def test_readiness_is_enough_for_a_role_that_can_only_select(world, priced) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    role = f"ro_{hex32()[:10]}"
    with world.engine.begin() as connection:
        connection.execute(text(f'CREATE ROLE "{role}" LOGIN'))
        connection.execute(text(f'GRANT USAGE ON SCHEMA public TO "{role}"'))
        connection.execute(text(f'GRANT SELECT ON ALL TABLES IN SCHEMA public TO "{role}"'))
    try:
        url = world.engine.url.set(username=role).render_as_string(hide_password=False)
        engine = create_budget_engine(url, connect_timeout_seconds=5, pool_size=2)
        guard = PostgresBudgetGuard(engine, CFG, world.last_epoch, mode=ENFORCE, model=MODEL)
        world.guards._made.append(guard)
        before = counts(world.engine)

        report = guard.readiness()

        assert report.ready is True and counts(world.engine) == before
        assert guard.continuity(OCT).continuity_start == datetime(2026, 8, 1, tzinfo=UTC)
        with pytest.raises(BudgetBlocked):  # ... and a reservation, which writes, is not something it can do
            reserve(guard)
    finally:
        world.guards.close()
        with world.engine.begin() as connection:
            connection.execute(text(f'DROP OWNED BY "{role}"'))
            connection.execute(text(f'DROP ROLE "{role}"'))


def test_readiness_does_not_wait_for_the_months_lock(world, priced) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    guard = world.guard(mode=ENFORCE, lock_timeout_ms=300)
    held = hold_month_lock(world.engine, OCT)
    try:
        started = time.perf_counter()
        assert guard.readiness().ready is True
        assert time.perf_counter() - started < 0.25
    finally:
        held.release()


def test_readiness_beside_a_stream_of_reservations_blocks_none_and_changes_none(world, priced) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    guard = world.guard(
        dataclasses.replace(CFG, monthly_budget_krw=Decimal(10**8)),
        mode=ENFORCE, pool_timeout=30.0, lock_timeout_ms=15000, statement_timeout_ms=15000,
    )

    def work(i):
        return guard.readiness().ready if i % 4 == 0 else outcome(guard)[0]

    results = run_threads(40, work)

    assert all(r is True or r == "admitted" for r in results)
    assert reservation_count(world.engine) == 30  # 40 requests, a quarter of them readiness checks
    assert guard.readiness().ready is True


def test_readiness_raises_when_it_cannot_read_and_start_up_logging_survives_it(db, guards, caplog) -> None:
    dead = create_budget_engine(db.url.set(port=54399).render_as_string(hide_password=False), connect_timeout_seconds=1)
    guard = PostgresBudgetGuard(dead, CFG, hex32(), mode=ENFORCE, model=MODEL)
    guards._made.append(guard)

    with pytest.raises(Exception):
        guard.readiness()  # an unreadable guard is not "ready" by omission
    with caplog.at_level(logging.DEBUG):
        guard.log_startup()  # ... and saying so at start-up does not stop the process from starting
    (record,) = logged(caplog, "budget readiness unavailable")
    assert record.error_type and "54399" not in caplog.text


@pytest.mark.parametrize("name", ["_EPOCHS", "_PRICES", "_UNRESERVED", "_INVARIANTS"])
def test_a_failing_read_makes_readiness_raise_not_report_ready(world, priced, broken, name) -> None:
    world.epoch(datetime(2026, 8, 1, tzinfo=UTC), mode="ENFORCE")
    guard = world.guard(mode=ENFORCE)
    sql = {
        "_EPOCHS": "SELECT 1/0 AS started_at, 'ENFORCE' AS guard_mode, TRUE AS ledger_enabled, 'x' AS config_fingerprint",
        "_PRICES": "SELECT 1/0",
        "_UNRESERVED": "SELECT 1/0 WHERE :since IS NOT NULL AND :end IS NOT NULL",
        "_INVARIANTS": "SELECT 1/0, false, false, false WHERE :model IS NOT NULL AND CAST(:since AS timestamptz) IS NOT NULL",
    }[name]
    broken(name, sql)
    with pytest.raises(Exception):
        guard.readiness()


# ---- start-up messages through the real entry


def test_open_budget_guard_says_at_start_up_what_it_is_and_never_ready_when_it_is_not(db, priced, caplog) -> None:
    collect_since(db)
    url = db.url.render_as_string(hide_password=False)
    with caplog.at_level(logging.DEBUG):
        ready = open_budget_guard(url, environment="test", connect_timeout_seconds=5, config=CFG, model=MODEL, mode=ENFORCE)
        ready.close()
        gap = open_budget_guard(url, environment="test", connect_timeout_seconds=5, config=CFG, model="no-such-model", mode=ENFORCE)
        gap.close()
    messages = [r.getMessage() for r in caplog.records if r.name == "dask.budget.guard"]
    assert "budget guard ready: state=ENFORCE ready=true" in messages
    assert any(m.startswith("budget guard NOT READY: state=ENFORCE ready=false blocking=") and "PRICE_MISSING" in m for m in messages)


def test_open_budget_guard_in_shadow_says_the_limit_is_not_enforced_and_that_it_is_not_ready(db, priced, caplog) -> None:
    url = db.url.render_as_string(hide_password=False)
    with caplog.at_level(logging.DEBUG):
        guard = open_budget_guard(url, environment="test", connect_timeout_seconds=5, config=CFG, model=MODEL, mode=SHADOW)
        guard.close()
    messages = [r.getMessage() for r in caplog.records if r.name == "dask.budget.guard"]
    assert any(
        m.startswith("budget guard SHADOW: the monthly limit is NOT enforced; enforce_ready=false blocking=COVERAGE_GAP")
        for m in messages
    )
    assert not any("ready=true" in m or "budget guard ready" in m or "state=ENFORCE" in m for m in messages)


def test_open_budget_guard_in_shadow_after_an_enforce_run_is_expired_at_once(db, priced, caplog) -> None:
    collect_since(db)  # the run began in ENFORCE on 1 August
    url = db.url.render_as_string(hide_password=False)
    with caplog.at_level(logging.DEBUG):
        guard = open_budget_guard(url, environment="test", connect_timeout_seconds=5, config=CFG, model=MODEL, mode=SHADOW)
        guard.close()
    text_ = " ".join(r.getMessage() for r in caplog.records if r.name == "dask.budget.guard")
    assert "SHADOW_EXPIRED" in text_ and "NOT enforced" not in text_ and "state=ENFORCE" not in text_


# ======================================================================== concurrency


def test_forty_requests_over_the_limit_are_all_served_in_shadow(world, priced) -> None:
    guard = shadow_guard(
        world, config=EXACT_TEN, pool_timeout=30.0, lock_timeout_ms=15000, statement_timeout_ms=15000
    )

    results = run_threads(40, lambda _i: outcome(guard))

    assert all(r[0] == "admitted" for r in results)
    assert reservation_count(world.engine) == 40 and guard.shadow_would_block >= 30
    assert guard.spend(OCT).total_usd == 40 * SMALL


def test_a_window_that_ends_in_the_middle_of_a_stream_ends_it_for_the_requests_that_start_after(bare_world, monkeypatch) -> None:
    world = bare_world
    # the real database clock here, not the fixed one: a window that closes about 1.5 s into the stream
    monkeypatch.setattr(guard_module, "_FACTS", text("SELECT clock_timestamp(), current_setting('transaction_isolation')"))
    with world.engine.begin() as connection:  # a price and an attestation valid at the real clock, whatever day it is
        connection.execute(
            text(
                "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
                " cached_input_usd_per_mtok, output_usd_per_mtok, source_url, source_checked_at,"
                " budget_assumption_set, service_tier_policy, dedicated_key_attested, regional_processing,"
                " assumption_evidence_urls, assumption_checked_at)"
                " VALUES (:id, :m, '2026-01-01T00:00:00Z', 0.75, 0.075, 4.50, 'https://example.org/p', now(),"
                " 'budget-assumptions-v1', 'PINNED_DEFAULT', TRUE, 'NONE', 'https://example.org/e', now())"
            ),
            {"id": hex32(), "m": MODEL},
        )
    now = datetime.now(UTC)
    started_at = now - WINDOW + timedelta(seconds=1.5)
    world.epoch(started_at, mode="SHADOW")
    add_unreserved(world, at=now)  # a bypass: whatever day it is, the guard is not ready once the window ends
    guard = world.guard(
        dataclasses.replace(CFG, monthly_budget_krw=Decimal(10**8)),
        mode=SHADOW, pool_timeout=30.0, lock_timeout_ms=15000, statement_timeout_ms=15000,
    )
    stop = threading.Event()
    results: list = []
    lock = threading.Lock()

    def storm():
        while not stop.is_set():
            r = outcome(guard, at=now)
            with lock:
                results.append(r)

    threads = [threading.Thread(target=storm) for _ in range(4)]
    for t in threads:
        t.start()
    time.sleep(3.5)
    stop.set()
    for t in threads:
        t.join(10)

    end = started_at + WINDOW
    rows = reservation_rows(world.engine)
    admitted = [r for r in results if r[0] == "admitted"]
    refused = [r for r in results if r[0] == "blocked"]
    assert admitted and refused
    # A transaction's `reserved_at` is when it began: none began after the window ended and got through.
    assert all(row["reserved_at"] < end for row in rows)
    # (the headline first, then why: always the bypass, and a coverage gap too on most days of the month)
    assert all(r[1][0] is BlockReason.SHADOW_EXPIRED_NOT_READY and BlockReason.BYPASS_SUSPECTED in r[1] for r in refused)
