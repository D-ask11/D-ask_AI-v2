"""The epoch history is read as one row, not as a table (M11-4 R4, review F-B, ADR-023 §3.5 / §3.6).

What the guard needs from the history. Only the **first epoch of the current run** decides anything: `C` (where the unbroken,
guarded, ledgered collection began) is its `started_at`, and the SHADOW window opens at it if it was a SHADOW start. The run is
the epochs after the last one that broke it (a guard that was OFF, a ledger that was off). Everything before the break, and
everything after the first epoch of the run, enters no decision. The reservation, `readiness()` and `spend()` therefore read
that one row (`_EPOCHS`), through two index probes, and the cost no longer grows with the number of starts a guard has made —
a restart loop wrote one epoch per attempt and at 100,000 of them each reservation took a quarter of a second inside the month
lock, and at a million the old read could not finish within the statement timeout.

What is pinned here is that nothing else changed:

    the run         the one row equals what the old whole-history algorithm (`dask.budget.continuity_start` /
                    `shadow_window_start` over every epoch) gives, on 300 random histories with ties, breaks and every mode;
    the states      SHADOW, SHADOW_EXPIRED, a run begun in ENFORCE, SHADOW → ENFORCE → SHADOW, OFF and ledger-off breaks, a
                    break as the latest epoch, at the exact window boundary — on small histories and on large ones;
    the work        the query returns one row and touches a handful of pages at 100,000 epochs, through index scans only;
    the reports     diagnostics report the same totals, run size, history window and configuration changes as the full read,
                    and agree with `readiness()` and with the reservation on the state;
    the indexes     are performance only: without them the answers are the same.

Disposable PostgreSQL only; the database clock is the pinned one of the other budget tests.
"""

from __future__ import annotations

import random
import re
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import text

import dask.infrastructure.persistence.postgres_budget_guard as guard_module
from dask.budget import (
    BlockReason,
    BudgetBlocked,
    EpochFact,
    GuardMode,
    GuardState,
    continuity_start,
    shadow_window_start,
)
from tests_app import pg_support
from tests_app.pg_support import requires_postgres
from tests_app.test_postgres_budget_continuity import World, pin, refusal
from tests_app.test_postgres_budget_guard import (  # noqa: F401 - fixtures are used by name
    OCT,
    SIM_NOW,
    T0,
    _engine,
    db,
    guards,
    hex32,
    outcome,
    register_price,
    reservation_rows,
    reserve,
    simulated_clock,
)

pytestmark = requires_postgres

UTC = timezone.utc
AUG = datetime(2026, 8, 1, tzinfo=UTC)
EPOCH_INSERT = text(
    "INSERT INTO llm_budget_epochs (epoch_id, started_at, environment, schema_revision, guard_mode, ledger_enabled, model,"
    " config_fingerprint, budget_krw, usable_ratio)"
    " VALUES (:id, :at, 'test', :rev, :mode, :ledger, 'm', :fp, 5000, 0.9)"
)


def put(engine, rows) -> None:
    """Insert epochs `(epoch_id, started_at, mode, ledger_enabled, fingerprint)` in one go."""
    if not rows:
        return
    rev = pg_support.head_revision()
    with engine.begin() as connection:
        connection.execute(
            EPOCH_INSERT,
            [{"id": i, "at": at, "mode": mode, "ledger": ledger, "fp": fp, "rev": rev} for i, at, mode, ledger, fp in rows],
        )


def bulk(engine, n: int, *, start=AUG, end=datetime(2026, 10, 9, tzinfo=UTC), mode="ENFORCE", fp="ab" * 32) -> None:
    """`n` epochs spread over [start, end), one SQL statement (hex ids from md5), then ANALYZE as a deployment would have."""
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_budget_epochs (epoch_id, started_at, environment, schema_revision, guard_mode, ledger_enabled,"
                " model, config_fingerprint, budget_krw, usable_ratio)"
                " SELECT md5(:salt || g::text), CAST(:s AS timestamptz) + (g * (CAST(:e AS timestamptz) - CAST(:s AS timestamptz)) / :n),"
                " 'test', :rev, :mode, TRUE, 'm', :fp, 5000, 0.9 FROM generate_series(1, :n) g"
            ),
            {"salt": uuid.uuid4().hex, "s": start, "e": end, "n": n, "rev": pg_support.head_revision(), "mode": mode, "fp": fp},
        )
        connection.execute(text("ANALYZE llm_budget_epochs"))


def all_epochs(engine):
    with engine.connect() as connection:
        return connection.execute(
            text("SELECT epoch_id, started_at, guard_mode, ledger_enabled, config_fingerprint FROM llm_budget_epochs"
                 " ORDER BY started_at, epoch_id")
        ).all()


def reference(engine) -> tuple[datetime | None, datetime | None]:
    """`(C, SHADOW window start)` by the OLD algorithm: every epoch, in order, through the pure functions."""
    facts = [EpochFact(r.started_at, GuardMode(r.guard_mode), r.ledger_enabled is True) for r in all_epochs(engine)]
    return continuity_start(facts), shadow_window_start(facts)


def from_the_guard(guard, now=SIM_NOW):
    """`(C, SHADOW window start, rows read)` as the reservation path reads them."""
    with guard._engine.connect() as connection:
        cont = guard._read_continuity(connection, OCT, now)
        _state, window = guard._state(cont.epochs, now)
    return cont.c_start, window, len(cont.epochs)


def guard_for(db, guards, mode="ENFORCE"):
    """A guard bound to the newest epoch of the history (the one a reservation of its own would be recorded under)."""
    rows = all_epochs(db)
    world = World(db, guards)
    return world.guard(
        mode=GuardMode(mode), service_tier_policy="PINNED_DEFAULT", epoch_id=rows[-1].epoch_id if rows else hex32()
    )


# ================================================================== the run equals the old algorithm


def random_history(rng: random.Random):
    n = rng.randint(0, 30)
    base = datetime(2026, 8, 1, tzinfo=UTC)
    rows = []
    for _ in range(n):
        at = base + timedelta(minutes=rng.randint(0, 40))  # few distinct instants: many ties
        mode = rng.choices(["OFF", "SHADOW", "ENFORCE"], weights=[1, 3, 3])[0]
        ledger = rng.random() > 0.15
        rows.append((uuid.uuid4().hex, at, mode, ledger, rng.choice(["aa" * 32, "bb" * 32])))
    return rows


def test_the_one_row_gives_what_the_whole_history_gave_on_random_histories(db, guards) -> None:
    rng = random.Random(20261102)
    world = World(db, guards)
    guard = world.guard(mode=GuardMode.ENFORCE, service_tier_policy="PINNED_DEFAULT", epoch_id=hex32())  # (reads only)
    agreements = {"none": 0, "run": 0, "shadow": 0}
    for _ in range(300):
        pg_support.reset_to_head(db)
        rows = random_history(rng)
        put(db, rows)
        expected_c, expected_window = reference(db)
        got_c, got_window, read = from_the_guard(guard)
        assert (got_c, got_window) == (expected_c, expected_window), rows
        assert read == (1 if expected_c is not None else 0)  # one epoch, or none when the newest start is itself a break
        agreements["shadow" if expected_window else "run" if expected_c else "none"] += 1
    assert min(agreements.values()) > 10, agreements  # the generator really covered all three kinds of history


def test_an_empty_history_has_no_run(db, guards) -> None:
    guard = guard_for(db, guards)
    assert reference(db) == (None, None) and from_the_guard(guard) == (None, None, 0)


# ================================================================== the states, exactly as before


def state_of(guard, now=SIM_NOW):
    with guard._engine.connect() as connection:
        cont = guard._read_continuity(connection, OCT, now)
        return guard._state(cont.epochs, now)


WINDOW = timedelta(days=7)
S0 = datetime(2026, 10, 3, tzinfo=UTC)


@pytest.mark.parametrize("filler", [0, 5000], ids=["short history", "5,000 starts in the run"])
def test_a_long_shadow_run_keeps_the_window_it_opened_with_however_many_starts_it_made(db, guards, filler) -> None:
    put(db, [(hex32(), S0, "SHADOW", True, "aa" * 32)])
    if filler:
        bulk(db, filler, start=S0 + timedelta(seconds=1), end=S0 + timedelta(days=4), mode="SHADOW")  # a restart loop in SHADOW
    guard = guard_for(db, guards, "SHADOW")

    state, window = state_of(guard, S0 + WINDOW - timedelta(microseconds=1))
    assert (state, window) == (GuardState.SHADOW, S0)  # the first start, not a recent one
    state, window = state_of(guard, S0 + WINDOW)
    assert (state, window) == (GuardState.SHADOW_EXPIRED, S0)  # exactly seven days: over


def test_a_run_that_began_in_enforce_has_no_window_so_shadow_in_it_is_expired_at_once(db, guards) -> None:
    put(db, [(hex32(), S0, "ENFORCE", True, "aa" * 32), (hex32(), S0 + timedelta(hours=1), "SHADOW", True, "aa" * 32)])
    bulk(db, 3000, start=S0 + timedelta(hours=2), end=S0 + timedelta(days=1), mode="SHADOW")
    guard = guard_for(db, guards, "SHADOW")
    assert state_of(guard, S0 + timedelta(days=2)) == (GuardState.SHADOW_EXPIRED, None)


def test_shadow_then_enforce_then_shadow_is_still_one_window_from_the_first(db, guards) -> None:
    put(db, [(hex32(), S0, "SHADOW", True, "aa" * 32), (hex32(), S0 + timedelta(days=1), "ENFORCE", True, "aa" * 32)])
    bulk(db, 2000, start=S0 + timedelta(days=1, seconds=1), end=S0 + timedelta(days=2), mode="ENFORCE")
    put(db, [(hex32(), S0 + timedelta(days=3), "SHADOW", True, "aa" * 32)])
    guard = guard_for(db, guards, "SHADOW")
    assert state_of(guard, S0 + timedelta(days=4)) == (GuardState.SHADOW, S0)  # not a new week from the last SHADOW start
    assert state_of(guard, S0 + WINDOW)[0] is GuardState.SHADOW_EXPIRED


@pytest.mark.parametrize("breaker", [("OFF", True), ("SHADOW", False), ("ENFORCE", False)], ids=["guard off", "ledger off (shadow)", "ledger off (enforce)"])
def test_a_break_ends_the_run_and_a_new_shadow_window_starts_after_it(db, guards, breaker) -> None:
    mode, ledger = breaker
    put(db, [(hex32(), S0, "SHADOW", True, "aa" * 32)])
    bulk(db, 4000, start=S0 + timedelta(seconds=1), end=S0 + timedelta(days=2), mode="ENFORCE")
    put(db, [(hex32(), S0 + timedelta(days=3), mode, ledger, "aa" * 32)])  # the break
    after = S0 + timedelta(days=3, hours=1)
    put(db, [(hex32(), after, "SHADOW", True, "aa" * 32)])
    bulk(db, 1000, start=after + timedelta(seconds=1), end=after + timedelta(days=1), mode="SHADOW")
    guard = guard_for(db, guards, "SHADOW")

    assert from_the_guard(guard)[:2] == (after, after) == reference(db)  # C and the window moved to the first start after it
    assert state_of(guard, after + WINDOW - timedelta(microseconds=1))[0] is GuardState.SHADOW  # a fresh week
    assert state_of(guard, after + WINDOW)[0] is GuardState.SHADOW_EXPIRED


@pytest.mark.parametrize("breaker", [("OFF", True), ("SHADOW", False)])
def test_a_break_as_the_newest_start_leaves_no_run_and_an_expired_shadow(db, guards, breaker) -> None:
    mode, ledger = breaker
    bulk(db, 2500, start=S0, end=S0 + timedelta(days=1))
    put(db, [(hex32(), S0 + timedelta(days=2), mode, ledger, "aa" * 32)])
    guard = guard_for(db, guards, "SHADOW")
    assert from_the_guard(guard) == (None, None, 0) and reference(db) == (None, None)
    assert state_of(guard, S0 + timedelta(days=2, hours=1))[0] is GuardState.SHADOW_EXPIRED  # no window to be inside of


def test_starts_at_the_same_instant_are_ordered_by_epoch_id_as_they_always_were(db, guards) -> None:
    same = S0
    put(db, [("00" * 16, same, "OFF", True, "aa" * 32), ("ff" * 16, same, "SHADOW", True, "aa" * 32)])  # break sorts first
    assert from_the_guard(guard_for(db, guards))[:2] == reference(db) == (same, same)
    pg_support.reset_to_head(db)
    put(db, [("00" * 16, same, "SHADOW", True, "aa" * 32), ("ff" * 16, same, "OFF", True, "aa" * 32)])  # break sorts last
    assert from_the_guard(guard_for(db, guards))[:2] == reference(db) == (None, None)


# ================================================================== the month boundary and the reservation, on a big history


def test_a_run_that_began_exactly_at_the_months_start_covers_it_and_one_tick_later_does_not(db, guards) -> None:
    for offset, covered in ((timedelta(0), True), (timedelta(microseconds=1), False)):
        pg_support.reset_to_head(db)
        register_price(db)
        put(db, [(hex32(), OCT.start + offset, "ENFORCE", True, "aa" * 32)])
        bulk(db, 20000, start=OCT.start + offset + timedelta(seconds=1), end=OCT.start + timedelta(days=9))
        guard = guard_for(db, guards)
        result = outcome(guard)
        assert (result[0] == "admitted") is covered, (offset, result)
        if not covered:
            assert result[1] == (BlockReason.COVERAGE_GAP,)  # (until a checkpoint exists)


def test_concurrent_reservations_over_a_large_history_all_see_one_run_and_stay_inside_the_limit(db, guards) -> None:
    register_price(db)
    put(db, [(hex32(), AUG, "ENFORCE", True, "aa" * 32)])
    bulk(db, 100000, start=AUG + timedelta(seconds=1), end=datetime(2026, 10, 9, tzinfo=UTC))
    guard = guard_for(db, guards)
    seen: list[str] = []
    lock = threading.Lock()

    def work(_n: int) -> None:
        for _ in range(6):
            kind, detail = outcome(guard)
            with lock:
                seen.append(kind if kind == "admitted" else "blocked:" + ",".join(r.value for r in detail))

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(work, range(8)))

    admitted = [s for s in seen if s == "admitted"]
    assert len(seen) == 48 and len(admitted) == len(reservation_rows(db)) > 0
    assert set(seen) <= {"admitted", "blocked:BUDGET_EXHAUSTED"}  # nothing is blocked for the history
    for row in reservation_rows(db):
        assert row.spent_before_usd + row.reserved_usd <= row.limit_usd


def test_a_new_pool_after_a_restart_reads_the_same_run(db, guards) -> None:
    put(db, [(hex32(), S0, "SHADOW", True, "aa" * 32)])
    bulk(db, 3000, start=S0 + timedelta(seconds=1), end=S0 + timedelta(days=3), mode="SHADOW")
    first = guard_for(db, guards, "SHADOW")
    before = from_the_guard(first)
    first.close()
    put(db, [(hex32(), S0 + timedelta(days=3, hours=1), "SHADOW", True, "aa" * 32)])  # the restart: one more start
    second = guard_for(db, guards, "SHADOW")
    assert from_the_guard(second)[:2] == before[:2] == (S0, S0) == reference(db)


# ================================================================== the work does not grow with the history


def explain(engine, sql: str) -> tuple[list[str], int, float]:
    with engine.connect() as connection:
        lines = connection.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) " + sql)).scalars().all()
    plan = "\n".join(lines)
    buffers = sum(int(m.group(1)) for m in re.finditer(r"shared hit=(\d+)", plan))
    ms = float(re.search(r"Execution Time: ([\d.]+) ms", plan).group(1))
    return lines, buffers, ms


@pytest.mark.parametrize("n", [1, 10000, 100000])
def test_the_run_query_returns_one_row_through_index_scans_and_a_handful_of_pages(db, guards, n) -> None:
    put(db, [(hex32(), AUG, "ENFORCE", True, "aa" * 32)])
    if n > 1:
        bulk(db, n - 1, start=AUG + timedelta(seconds=1))
    with db.connect() as connection:
        assert len(connection.execute(guard_module._EPOCHS).all()) == 1
    lines, buffers, ms = explain(db, guard_module._EPOCHS.text)
    plan = "\n".join(lines)
    if n >= 10000:  # (on a one-row table the planner is right to read the table)
        assert "Seq Scan" not in plan, plan
        assert "ix_llm_budget_epochs_breaks" in plan and "ix_llm_budget_epochs_started_at" in plan, plan
        assert buffers < 200, (n, buffers)  # B-tree descents, not a table: a few dozen pages at a million epochs too
    assert ms < 50


def test_the_pages_touched_do_not_grow_with_the_history_by_orders_of_magnitude(db, guards) -> None:
    put(db, [(hex32(), AUG, "ENFORCE", True, "aa" * 32)])
    bulk(db, 9999, start=AUG + timedelta(seconds=1))
    small = explain(db, guard_module._EPOCHS.text)[1]
    bulk(db, 190000, start=AUG + timedelta(seconds=2))
    large = explain(db, guard_module._EPOCHS.text)[1]
    assert large <= small * 3 + 20, (small, large)  # 20x the rows, a couple more B-tree levels at most


def test_the_answers_are_the_same_without_the_indexes_only_slower(db, guards) -> None:
    put(db, [(hex32(), S0, "SHADOW", True, "aa" * 32)])
    bulk(db, 2000, start=S0 + timedelta(seconds=1), end=S0 + timedelta(days=1), mode="ENFORCE")
    put(db, [(hex32(), S0 + timedelta(days=2), "OFF", True, "aa" * 32), (hex32(), S0 + timedelta(days=3), "SHADOW", True, "aa" * 32)])
    guard = guard_for(db, guards, "SHADOW")
    indexed = from_the_guard(guard)
    with db.begin() as connection:  # a database made from an earlier draft of 0004 has neither
        connection.execute(text("DROP INDEX ix_llm_budget_epochs_breaks"))
        connection.execute(text("DROP INDEX ix_llm_budget_epochs_started_at"))
    try:
        assert from_the_guard(guard) == indexed == (S0 + timedelta(days=3), S0 + timedelta(days=3), 1)
    finally:
        pg_support.reset_to_head(db)


# ================================================================== the reports read the same facts


def configured(db, guards):
    """A history with configuration changes inside the run and before it, large enough that a full read was the old way."""
    put(db, [(hex32(), AUG, "OFF", True, "00" * 32)])  # before the run: ignored by everything
    rows = []
    t = AUG + timedelta(hours=1)
    for i in range(4000):
        rows.append((hex32(), t + timedelta(seconds=i), "ENFORCE", True, "aa" * 32 if i < 1500 else "bb" * 32 if i < 3000 else "aa" * 32))
    put(db, rows)
    return guard_for(db, guards)


def test_the_report_has_the_totals_the_run_the_window_and_the_changes_the_full_read_gave(db, guards) -> None:
    guard = configured(db, guards)
    rows = all_epochs(db)
    changed = [b.started_at for a, b in zip(rows[1:], rows[2:]) if a.config_fingerprint != b.config_fingerprint]

    epochs = guard.diagnostics(OCT, epoch_history=3).epochs

    assert epochs.total == len(rows) == 4001
    assert epochs.in_current_run == 4000  # the OFF start before it is not in the run
    assert tuple(epochs.config_changes) == tuple(changed) and len(changed) == 2
    assert epochs.latest_epoch_fingerprint == rows[-1].config_fingerprint
    assert [e.epoch_id for e in epochs.history] == [r.epoch_id for r in rows[-3:]]
    assert epochs.history[0].config_changed is False and epochs.history[-1].config_changed is False
    wider = guard.diagnostics(OCT, epoch_history=4000).epochs
    # (the window is cut from the full list of entries, as it always was: its first entry still says it changed the
    # configuration of the OFF start before it, so three — the two inside the run and that one)
    assert len(wider.history) == 4000 and [e.config_changed for e in wider.history].count(True) == 3


def test_the_history_window_is_not_cut_short_at_the_start_of_the_table(db, guards) -> None:
    put(db, [(hex32(), AUG + timedelta(seconds=i), "ENFORCE", True, "aa" * 32 if i != 2 else "bb" * 32) for i in range(3)])
    guard = guard_for(db, guards)
    for asked in (1, 2, 3, 50):
        history = guard.diagnostics(OCT, epoch_history=asked).epochs.history
        assert len(history) == min(asked, 3)
    full = guard.diagnostics(OCT, epoch_history=50).epochs.history
    assert [e.config_changed for e in full] == [False, False, True]  # the first has nothing before it; the third changed


def test_diagnostics_readiness_and_the_reservation_agree_on_the_state(db, guards) -> None:
    register_price(db)
    put(db, [(hex32(), S0, "SHADOW", True, "aa" * 32)])
    bulk(db, 6000, start=S0 + timedelta(seconds=1), end=S0 + timedelta(days=2), mode="SHADOW")
    guard = guard_for(db, guards, "SHADOW")
    for now, state in ((S0 + timedelta(days=6), GuardState.SHADOW), (S0 + WINDOW + timedelta(hours=1), GuardState.SHADOW_EXPIRED)):
        import dask.infrastructure.persistence.postgres_budget_guard as gm

        gm._FACTS = text("SELECT TIMESTAMPTZ '" + now.isoformat() + "', current_setting('transaction_isolation')")
        try:
            report = guard.diagnostics(OCT)
            ready = guard.readiness()
            assert report.state.state == ready.state.value == state.value
            assert report.window.started_at == ready.window_start == S0
            assert report.window.run_began_in == "SHADOW" and report.window.run_started_at == S0
            blocked = state is GuardState.SHADOW_EXPIRED
            try:
                reserve(guard, at=now)
                reserved = True
            except BudgetBlocked as exc:
                reserved, why = False, exc.state
            assert reserved is not blocked or not blocked  # (an expired window that is not ready blocks; ready here or not, below)
            if not reserved:
                assert why is GuardState.SHADOW_EXPIRED
        finally:
            gm._FACTS = text("SELECT TIMESTAMPTZ '" + SIM_NOW.isoformat() + "', current_setting('transaction_isolation')")


def test_an_orphan_is_classified_by_whether_any_start_came_after_it(db, guards) -> None:
    register_price(db)
    put(db, [(hex32(), AUG, "ENFORCE", True, "aa" * 32)])
    guard = guard_for(db, guards)
    from tests_app.test_postgres_budget_diagnostics import held

    world = World(db, guards)
    world.last_epoch = all_epochs(db)[0].epoch_id
    before_restart = held(world, reserved_at=datetime(2026, 10, 9, tzinfo=UTC))
    bulk(db, 5000, start=datetime(2026, 10, 9, 12, tzinfo=UTC), end=datetime(2026, 10, 10, tzinfo=UTC))  # later starts
    after_restart = held(world, reserved_at=datetime(2026, 10, 10, 2, tzinfo=UTC))  # (the clock is 04:00)

    causes = dict(guard.diagnostics(OCT).orphans.by_cause)
    assert causes["NO_ROW_AFTER_RESTART"]["count"] == 1 and causes["NO_ROW_SAME_EPOCH"]["count"] == 1
    assert before_restart != after_restart


def test_every_epoch_query_is_a_read(db) -> None:
    for name in ("_EPOCHS", "_RUN_CONFIG_CHANGES", "_DIAG_EPOCHS", "_DIAG_EPOCH_TOTAL", "_DIAG_RUN_COUNT"):
        statement = getattr(guard_module, name).text.strip().upper()
        assert statement.startswith(("SELECT", "WITH")), name
        assert not re.search(r"\b(INSERT|UPDATE|DELETE|TRUNCATE|DROP|ALTER|CREATE)\b", statement), name
