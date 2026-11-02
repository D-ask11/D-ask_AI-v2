"""The PostgreSQL usage ledger — revision 0003, the sink, the reader and the wiring (M11-3, ADR-022).

Runs against the disposable cluster of `DASK_TEST_DATABASE_URL` (`requires_postgres`); nothing here
touches an operating database or the OpenAI API. Roles and grants (the runtime role holding only
SELECT/INSERT on the ledger) are exercised in `test_postgres_production_guard.py`, which provisions
real roles; here the connection is the cluster's superuser, so what is pinned is what the *database*
refuses whoever asks:

  structure     the three tables, their constraints, the absence of any seed, the append-only
                triggers (UPDATE / DELETE / TRUNCATE refused even for a superuser), `schema_problems`
                noticing a dropped or disabled trigger, and the downgrade rule;
  sink          one row per call, NULL (never 0) for tokens that were not reported, idempotent
                duplicates, a conflicting duplicate that keeps the first row, 16 concurrent writers of
                one call id, and a dead database that changes nothing for the caller;
  reader        Asia/Seoul month boundaries, the price in force at each call's start, CHANGE vs
                CORRECTION, unknown spend that is counted and not priced, coverage, KRW only from a
                rate registered for the month, and an unreadable ledger that raises instead of
                returning an empty month;
  wiring        the flag, the settings rule, the revision the database must hold.
"""

from __future__ import annotations

import logging
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from tests_app import pg_support
from tests_app.pg_support import requires_postgres

sa = pytest.importorskip("sqlalchemy")
pytest.importorskip("psycopg")
from sqlalchemy import text  # noqa: E402
from sqlalchemy.exc import DBAPIError  # noqa: E402

from dask.composition_root import Settings  # noqa: E402
from dask.errors import SystemFailure  # noqa: E402
from dask.infrastructure.persistence.postgres_schema import schema_problems  # noqa: E402
from dask.infrastructure.persistence.postgres_usage_ledger import (  # noqa: E402
    PostgresUsageLedger,
    PostgresUsageLedgerReader,
    PostgresUsageLedgerSink,
)
from dask.log import bind_request_id  # noqa: E402
from dask.usage import (  # noqa: E402
    CallOutcome,
    CompositeUsageSink,
    TokenUsage,
    UsagePurpose,
    UsageRecord,
    UsageRecordingLLM,
    UsageSink,
    UsageStatus,
    report_usage,
)
from dask.usage_ledger import (  # noqa: E402
    CalendarMonth,
    Coverage,
    LedgerHealthState,
    UnknownReason,
    UsageLedgerReader,
)

pytestmark = requires_postgres

UTC = timezone.utc
OCT = CalendarMonth(2026, 10)
LEDGER = "llm_usage_ledger"
PRICES = "llm_price_versions"
RATES = "fx_rate_versions"


@pytest.fixture(scope="module")
def _engine():
    yield from pg_support.migrated_engine()


@pytest.fixture
def db(_engine):
    pg_support.reset_to_head(_engine)  # the ledger cannot be truncated, so each test starts anew
    return _engine


def hex32() -> str:
    return uuid.uuid4().hex


def record(
    *,
    status=UsageStatus.REPORTED,
    outcome=CallOutcome.SUCCEEDED,
    purpose=UsagePurpose.GENERATION,
    model="model-a",
    usage=TokenUsage(100, 20, 40),
    occurred_at=None,
    call_id=None,
) -> UsageRecord:
    kwargs = {} if occurred_at is None else {"occurred_at": occurred_at}
    if call_id is not None:
        kwargs["call_id"] = call_id
    return UsageRecord(
        purpose=purpose, outcome=outcome, usage_status=status,
        usage=usage if status is UsageStatus.REPORTED else None, model=model, **kwargs,
    )


def rows(engine, table=LEDGER):
    with engine.connect() as connection:
        return connection.execute(text(f"SELECT * FROM {table} ORDER BY 1")).mappings().all()


def count(engine, table=LEDGER) -> int:
    with engine.connect() as connection:
        return connection.execute(text(f"SELECT count(*) FROM {table}")).scalar_one()


def sqlstate(raised) -> str | None:
    return getattr(raised.value.orig, "sqlstate", None)


def insert_call(engine, *, at, status="REPORTED", model="model-a", i=100, c=0, o=10, recorded_at=None, n=1):
    reported = status == "REPORTED"
    with engine.begin() as connection:
        for _ in range(n):
            connection.execute(
                text(
                    "INSERT INTO llm_usage_ledger (call_id, occurred_at, recorded_at, purpose, model,"
                    " outcome, usage_status, input_tokens, output_tokens, cached_tokens)"
                    " VALUES (:id, :at, COALESCE(:rec, now()), 'GENERATION', :model, 'SUCCEEDED',"
                    " :status, :i, :o, :c)"
                ),
                {
                    "id": hex32(), "at": at, "rec": recorded_at, "model": model, "status": status,
                    "i": i if reported else None, "o": o if reported else None,
                    "c": c if reported and c is not None else None,
                },
            )


def add_price(
    engine, *, model="model-a", start=datetime(2026, 1, 1, tzinfo=UTC), in_="2", cached="1", out="8",
    supersedes=None, reason=None, price_id=None,
) -> str:
    price_id = price_id or hex32()
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
                " cached_input_usd_per_mtok, output_usd_per_mtok, supersedes_price_id,"
                " correction_reason, source_url, source_checked_at)"
                " VALUES (:id, :model, :start, :i, :c, :o, :sup, :why,"
                " 'https://example.org/pricing', now())"
            ),
            {"id": price_id, "model": model, "start": start, "i": in_, "c": cached, "o": out,
             "sup": supersedes, "why": reason},
        )
    return price_id


def add_rate(engine, *, start, rate="1400", supersedes=None, reason=None) -> str:
    rate_id = hex32()
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO fx_rate_versions (rate_id, krw_per_usd, effective_from, supersedes_rate_id,"
                " correction_reason, source_url, source_checked_at)"
                " VALUES (:id, :rate, :start, :sup, :why, 'https://example.org/fx', now())"
            ),
            {"id": rate_id, "rate": rate, "start": start, "sup": supersedes, "why": reason},
        )
    return rate_id


def refused(engine, sql, params=None, *, state=None):
    with pytest.raises(DBAPIError) as raised, engine.begin() as connection:
        connection.execute(text(sql), params or {})
    if state is not None:
        assert sqlstate(raised) == state, (sql, sqlstate(raised))


# ============================================================== structure


def test_head_has_the_three_tables_no_seed_and_no_sequence(db) -> None:
    with db.connect() as connection:
        tables = set(connection.execute(text("SELECT tablename FROM pg_tables WHERE schemaname='public'")).scalars())
        sequences = connection.execute(text("SELECT count(*) FROM pg_class WHERE relkind='S' AND relnamespace='public'::regnamespace")).scalar_one()
    assert {LEDGER, PRICES, RATES} <= tables
    assert (count(db, LEDGER), count(db, PRICES), count(db, RATES)) == (0, 0, 0)  # nothing is seeded
    assert sequences == 0  # the key is call_id, so the runtime role needs no sequence grant


def test_the_catalog_check_passes_at_head(db) -> None:
    with db.connect() as connection:
        assert schema_problems(connection) == []


@pytest.mark.parametrize("table", [LEDGER, PRICES, RATES])
def test_a_dropped_or_disabled_append_only_trigger_is_found_at_start_up(db, table) -> None:
    with db.begin() as connection:
        connection.execute(text(f"ALTER TABLE {table} DISABLE TRIGGER trg_{table}_no_modify"))
    with db.connect() as connection:
        found = schema_problems(connection)
    assert any(f"trg_{table}_no_modify" in p and "disabled" in p for p in found), found
    with db.begin() as connection:
        connection.execute(text(f"DROP TRIGGER trg_{table}_no_truncate ON {table}"))
    with db.connect() as connection:
        found = schema_problems(connection)
    assert any(f"trg_{table}_no_truncate" in p and "missing" in p for p in found), found


def test_a_trigger_that_calls_another_function_is_found(db) -> None:
    with db.begin() as connection:
        connection.execute(text("CREATE FUNCTION noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$"))
        connection.execute(text(f"DROP TRIGGER trg_{LEDGER}_no_modify ON {LEDGER}"))
        connection.execute(text(f"CREATE TRIGGER trg_{LEDGER}_no_modify BEFORE UPDATE OR DELETE ON {LEDGER} FOR EACH ROW EXECUTE FUNCTION noop()"))
    with db.connect() as connection:
        assert any("calls another function" in p for p in schema_problems(connection))


@pytest.mark.parametrize(
    "bad",
    [
        dict(call_id="not-hex"),
        dict(call_id="A" * 32),                      # upper case
        dict(purpose="OTHER"),
        dict(outcome="MAYBE"),
        dict(usage_status="UNKNOWN"),
        dict(model="has space"),
        dict(model=""),
        dict(request_id="  "),
        # tokens exist exactly under REPORTED
        dict(usage_status="REPORTED", input_tokens=None, output_tokens=None),
        dict(usage_status="REPORTED", input_tokens=1, output_tokens=None),
        dict(usage_status="UNAVAILABLE", input_tokens=1, output_tokens=1),
        dict(usage_status="NO_RESPONSE", input_tokens=0, output_tokens=0),  # 0 is a count, not "unknown"
        dict(usage_status="UNAVAILABLE", input_tokens=None, output_tokens=None, cached_tokens=0),
        dict(usage_status="REPORTED", input_tokens=-1, output_tokens=1),
        dict(usage_status="REPORTED", input_tokens=10, output_tokens=1, cached_tokens=11),
        dict(usage_status="REPORTED", input_tokens=10, output_tokens=1, cached_tokens=-1),
        dict(occurred_at=None),
    ],
    ids=lambda d: ",".join(f"{k}={v!r}" for k, v in d.items())[:60],
)
def test_the_ledger_refuses_a_row_that_is_not_a_fact(db, bad) -> None:
    row = dict(
        call_id=hex32(), occurred_at=datetime(2026, 10, 5, tzinfo=UTC), request_id=None,
        purpose="GENERATION", model="model-a", outcome="SUCCEEDED", usage_status="UNAVAILABLE",
        input_tokens=None, output_tokens=None, cached_tokens=None,
    )
    row.update(bad)
    refused(
        db,
        "INSERT INTO llm_usage_ledger (call_id, occurred_at, request_id, purpose, model, outcome,"
        " usage_status, input_tokens, output_tokens, cached_tokens) VALUES (:call_id, :occurred_at,"
        " :request_id, :purpose, :model, :outcome, :usage_status, :input_tokens, :output_tokens,"
        " :cached_tokens)",
        row,
    )
    assert count(db) == 0


def test_the_ledger_accepts_every_legitimate_shape(db) -> None:
    at = datetime(2026, 10, 5, tzinfo=UTC)
    insert_call(db, at=at, status="REPORTED", i=0, o=0, c=0)          # zero is a count
    insert_call(db, at=at, status="REPORTED", i=5, o=1, c=None)       # cached not reported
    insert_call(db, at=at, status="UNAVAILABLE")
    insert_call(db, at=at, status="NO_RESPONSE", model=None)
    assert count(db) == 4


@pytest.mark.parametrize("table", [LEDGER, PRICES, RATES])
def test_nobody_can_update_delete_or_truncate_an_append_only_table_not_even_a_superuser(db, table) -> None:
    at = datetime(2026, 10, 5, tzinfo=UTC)
    insert_call(db, at=at)
    add_price(db)
    add_rate(db, start=OCT.start)
    column = {LEDGER: "model", PRICES: "model", RATES: "source_url"}[table]
    refused(db, f"UPDATE {table} SET {column} = 'x'", state="23001")          # restrict_violation
    refused(db, f"DELETE FROM {table}", state="23001")
    # A price table is referenced by the budget guard's reservations (0004), and PostgreSQL refuses to
    # truncate a referenced table (0A000) before it reaches the trigger. Either way it is refused;
    # with CASCADE the trigger is what refuses.
    refused(db, f"TRUNCATE {table}", state="0A000" if table == PRICES else "23001")
    refused(db, f"TRUNCATE {table} CASCADE", state="23001")
    refused(db, f"INSERT INTO {LEDGER} (call_id) VALUES ('x')")               # a plain insert of junk still fails
    assert count(db, table) == 1


def test_the_ledger_has_no_cost_and_no_content_column(db) -> None:
    with db.connect() as connection:
        names = set(
            connection.execute(text(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'llm_usage_ledger'"
            )).scalars()
        )
    assert names == {
        "call_id", "occurred_at", "recorded_at", "request_id", "purpose", "model", "outcome",
        "usage_status", "input_tokens", "output_tokens", "cached_tokens",
        # 0004 (ADR-023 P-21): what the response said about itself, and whether that was verified
        "response_model", "service_tier", "response_check", "unverified_reasons",
    }


# ---------------------------------------------------------- price / rate chains


def test_a_price_correction_needs_a_reason_the_same_model_and_the_same_window(db) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    first = add_price(db, start=start)
    ins = (
        "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
        " output_usd_per_mtok, supersedes_price_id, correction_reason, source_url, source_checked_at)"
        " VALUES (:id, :model, :start, 1, 1, :sup, :why, 'https://example.org', now())"
    )
    base = dict(id=hex32(), model="model-a", start=start, sup=first, why="typo")
    refused(db, ins, {**base, "why": None})                                   # correction without a reason
    refused(db, ins, {**base, "why": "   "})
    refused(db, ins, {**base, "sup": None, "why": "typo"})                    # a reason without a target
    refused(db, ins, {**base, "model": "model-b"})                            # another model
    refused(db, ins, {**base, "start": start + timedelta(days=1)})            # another window
    refused(db, ins, {**base, "sup": hex32()})                                # a target that does not exist
    with db.begin() as connection:
        connection.execute(text(ins), base)                                   # the legitimate one
    refused(db, ins, {**base, "id": hex32()})                                 # a second correction of the same row: no fork
    assert count(db, PRICES) == 2


def test_two_real_changes_cannot_start_at_the_same_instant_for_one_model(db) -> None:
    start = datetime(2026, 1, 1, tzinfo=UTC)
    add_price(db, start=start)
    with pytest.raises(DBAPIError):
        add_price(db, start=start)
    add_price(db, start=start, model="model-b")  # another model is fine
    add_price(db, start=start + timedelta(days=1))


@pytest.mark.parametrize(
    "bad",
    [dict(in_="-1"), dict(out="-0.01"), dict(cached="-1")],
)
def test_a_price_cannot_be_negative(db, bad) -> None:
    with pytest.raises(DBAPIError):
        add_price(db, **bad)


def test_a_source_must_be_an_https_url(db) -> None:
    for url in ("http://example.org", "example.org", "", "https://", "ftp://example.org/x"):
        refused(
            db,
            "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
            " output_usd_per_mtok, source_url, source_checked_at)"
            " VALUES (:id, 'm', now(), 1, 1, :url, now())",
            {"id": hex32(), "url": url},
        )


def test_an_fx_rate_is_positive_and_corrected_the_same_way(db) -> None:
    first = add_rate(db, start=OCT.start)
    with pytest.raises(DBAPIError):
        add_rate(db, start=OCT.start, rate="0")
    with pytest.raises(DBAPIError):
        add_rate(db, start=OCT.start)                                          # two changes for one start
    with pytest.raises(DBAPIError):
        add_rate(db, start=OCT.start, supersedes=first)                        # no reason
    add_rate(db, start=OCT.start, supersedes=first, reason="typo")
    with pytest.raises(DBAPIError):
        add_rate(db, start=OCT.start, supersedes=first, reason="again")        # no fork


# --------------------------------------------------------------- downgrade


def _run_alembic(engine, command_name, target):
    from alembic import command
    from alembic.config import Config

    config = Config(str(pg_support.ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(pg_support.ROOT / "migrations"))
    with engine.connect() as connection:
        config.attributes["connection"] = connection
        getattr(command, command_name)(config, target)
        connection.commit()


@pytest.mark.parametrize("fill", ["ledger", "price", "rate"])
def test_downgrade_is_refused_while_any_ledger_data_exists_and_changes_nothing(db, fill) -> None:
    if fill == "ledger":
        insert_call(db, at=datetime(2026, 10, 5, tzinfo=UTC))
    elif fill == "price":
        add_price(db)
    else:
        add_rate(db, start=OCT.start)
    with pytest.raises(DBAPIError, match="cannot downgrade 0003"):
        _run_alembic(db, "downgrade", "0002")
    with db.connect() as connection:
        # the whole downgrade is one transaction: 0004's step, which succeeded, is rolled back too
        assert connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one() == pg_support.head_revision()
        assert connection.execute(text("SELECT to_regclass('public.llm_usage_ledger')")).scalar() is not None
        assert connection.execute(text("SELECT to_regclass('public.llm_budget_epochs')")).scalar() is not None


def test_an_empty_ledger_downgrades_and_upgrades_again(db) -> None:
    _run_alembic(db, "downgrade", "0002")
    with db.connect() as connection:
        assert connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one() == "0002"
        assert connection.execute(text("SELECT to_regclass('public.llm_usage_ledger')")).scalar() is None
        assert connection.execute(text("SELECT to_regproc('dask_forbid_modify')")).scalar() is None
    _run_alembic(db, "upgrade", "head")
    with db.connect() as connection:
        assert schema_problems(connection) == []


# ================================================================== the sink


@pytest.fixture
def ledger(db):
    made = PostgresUsageLedger(db)  # shares the test engine; `close` is not called
    return made


def test_a_reported_call_becomes_one_row_with_its_facts(db, ledger) -> None:
    at = datetime(2026, 10, 5, 3, 2, 1, 123456, tzinfo=UTC)
    token = bind_request_id("req-abc")
    try:
        ledger.sink.record(record(occurred_at=at))
    finally:
        from dask.log import _request_id

        _request_id.reset(token)
    (row,) = rows(db)
    assert row["occurred_at"] == at and row["purpose"] == "GENERATION" and row["model"] == "model-a"
    assert (row["outcome"], row["usage_status"]) == ("SUCCEEDED", "REPORTED")
    assert (row["input_tokens"], row["output_tokens"], row["cached_tokens"]) == (100, 20, 40)
    assert row["request_id"] == "req-abc" and row["recorded_at"] is not None
    assert ledger.health.snapshot().state is LedgerHealthState.OK


@pytest.mark.parametrize(
    "odd", ["a\x00b", "x" * 500, "  ", "한글-id", "id with space", "line\nbreak", ""],
    ids=["nul", "long", "blank", "non-ascii", "space", "newline", "empty"],
)
def test_an_odd_request_id_never_costs_the_row(db, ledger, odd) -> None:
    from dask.log import _request_id

    token = bind_request_id(odd)
    try:
        ledger.sink.record(record())
    finally:
        _request_id.reset(token)
    (row,) = rows(db)
    assert row["request_id"] is None and row["input_tokens"] == 100   # the billed call is on the ledger
    assert ledger.health.snapshot().state is LedgerHealthState.OK


def test_outside_a_request_the_request_id_is_null_not_a_dash(db, ledger) -> None:
    ledger.sink.record(record())
    assert rows(db)[0]["request_id"] is None


@pytest.mark.parametrize(
    "status", [UsageStatus.UNAVAILABLE, UsageStatus.NO_RESPONSE]
)
def test_unknown_usage_is_stored_as_null_tokens_never_zero(db, ledger, status) -> None:
    ledger.sink.record(record(status=status, outcome=CallOutcome.FAILED))
    (row,) = rows(db)
    assert row["usage_status"] == status.value and row["outcome"] == "FAILED"
    assert (row["input_tokens"], row["output_tokens"], row["cached_tokens"]) == (None, None, None)


def test_cached_tokens_not_reported_stay_null_and_zero_stays_zero(db, ledger) -> None:
    ledger.sink.record(record(usage=TokenUsage(10, 2, None)))
    ledger.sink.record(record(usage=TokenUsage(10, 2, 0)))
    by_cached = sorted((r["cached_tokens"] is None, r["cached_tokens"]) for r in rows(db))
    assert by_cached == [(False, 0), (True, None)]


def test_the_same_record_twice_is_one_row_and_not_a_failure(db, ledger) -> None:
    same = record()
    ledger.sink.record(same)
    ledger.sink.record(same)
    assert count(db) == 1
    health = ledger.health.snapshot()
    assert (health.state, health.failed_writes, health.conflicts) == (LedgerHealthState.OK, 0, 0)


def test_a_different_record_under_a_used_call_id_keeps_the_first_row_and_is_counted(db, ledger, caplog) -> None:
    first = record(usage=TokenUsage(100, 20, 40))
    ledger.sink.record(first)
    other = record(usage=TokenUsage(999_999, 1, 0), call_id=first.call_id)
    with caplog.at_level(logging.WARNING, logger="dask.usage.ledger"):
        ledger.sink.record(other)
    (row,) = rows(db)
    assert (row["input_tokens"], row["output_tokens"]) == (100, 20)             # the original, unchanged
    health = ledger.health.snapshot()
    assert health.conflicts == 1 and health.state is LedgerHealthState.DEGRADED
    text_logged = " ".join(r.getMessage() + str(r.__dict__) for r in caplog.records)
    assert first.call_id in text_logged and "999999" not in text_logged


def test_sixteen_concurrent_writers_of_one_call_id_leave_exactly_one_row(db, ledger) -> None:
    same = record()
    barrier = threading.Barrier(16)

    def write(_):
        barrier.wait()
        ledger.sink.record(same)

    with ThreadPoolExecutor(16) as pool:
        list(pool.map(write, range(16)))
    assert count(db) == 1
    assert ledger.health.snapshot().state is LedgerHealthState.OK


def test_many_distinct_calls_all_land(db, ledger) -> None:
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda _: ledger.sink.record(record()), range(100)))
    assert count(db) == 100


def test_a_dead_database_changes_nothing_for_the_caller_and_degrades_the_health(caplog) -> None:
    from dask.infrastructure.persistence.postgres_conversations import create_conversation_engine

    dead = create_conversation_engine(
        "postgresql+psycopg://nobody:secret-pw@127.0.0.1:1/ghost",
        connect_timeout_seconds=1, pool_size=1, max_overflow=0,
    )
    sink = PostgresUsageLedgerSink(dead)
    with caplog.at_level(logging.WARNING, logger="dask.usage.ledger"):
        sink.record(record(usage=TokenUsage(4242, 4343, 0)))          # does not raise
    health = sink.health.snapshot()
    assert health.state is LedgerHealthState.DEGRADED and health.failed_writes == 1
    logged = " ".join(r.getMessage() + repr(r.__dict__) for r in caplog.records)
    for secret in ("secret-pw", "nobody", "ghost", "127.0.0.1", "4242", "4343"):
        assert secret not in logged, secret                              # NFR-S05: nothing but names
    assert "llm usage ledger write failed" in logged
    dead.dispose()


def test_a_constraint_failure_is_a_counted_loss_not_an_exception(db, ledger, monkeypatch) -> None:
    bad = record()
    object.__setattr__(bad, "model", "has space")                        # not a model name: the CHECK refuses
    ledger.sink.record(bad)
    assert count(db) == 0
    health = ledger.health.snapshot()
    assert health.state is LedgerHealthState.DEGRADED and health.failed_writes == 1


def test_the_wrapper_and_the_ledger_record_a_real_call_end_to_end(db, ledger) -> None:
    class Provider:
        model = "model-a"

        def generate(self, prompt: str) -> str:
            report_usage(TokenUsage(70, 7, 10))
            return "답변"

    llm = UsageRecordingLLM(Provider(), UsagePurpose.CONTEXTUALIZE, ledger.sink)
    assert llm.generate("질문") == "답변"
    (row,) = rows(db)
    assert (row["purpose"], row["model"], row["input_tokens"]) == ("CONTEXTUALIZE", "model-a", 70)
    # No prompt, question or answer text exists anywhere in the row.
    assert "질문" not in repr(dict(row)) and "답변" not in repr(dict(row))


def test_the_composite_sink_survives_one_member_failing(db, ledger) -> None:
    seen: list[UsageRecord] = []

    class Boom:
        def record(self, r):
            raise RuntimeError("boom")

    class Keep:
        def record(self, r):
            seen.append(r)

    CompositeUsageSink((Boom(), ledger.sink, Keep())).record(record())
    assert count(db) == 1 and len(seen) == 1
    assert isinstance(CompositeUsageSink(()), UsageSink)


# ================================================================ the reader


def reader(ledger) -> PostgresUsageLedgerReader:
    return ledger.reader


def test_the_reader_is_the_budget_guard_seam(ledger) -> None:
    assert isinstance(ledger.reader, UsageLedgerReader)


def test_an_empty_ledger_is_not_collected_not_zero_spend(db, ledger) -> None:
    spend = ledger.reader.monthly_spend(OCT)
    assert spend.coverage is Coverage.NOT_COLLECTED and spend.calls_total == 0
    assert spend.is_exact_for_known_calls is False and spend.lower_bound is True


def test_a_month_is_the_asia_seoul_calendar_month(db, ledger) -> None:
    add_price(db)
    old = datetime(2026, 1, 1, tzinfo=UTC)
    for at in (
        datetime(2026, 9, 30, 14, 59, 59, 999999, tzinfo=UTC),   # 23:59:59.999999 KST on 30 Sep
        datetime(2026, 9, 30, 15, 0, 0, tzinfo=UTC),             # 00:00 KST on 1 Oct  -> October
        datetime(2026, 10, 31, 14, 59, 59, 999999, tzinfo=UTC),  # last instant of October KST
        datetime(2026, 10, 31, 15, 0, 0, tzinfo=UTC),            # 00:00 KST on 1 Nov
    ):
        insert_call(db, at=at, recorded_at=old)
    assert ledger.reader.monthly_spend(OCT).calls_total == 2
    assert ledger.reader.monthly_spend(CalendarMonth(2026, 9)).calls_total == 1
    assert ledger.reader.monthly_spend(CalendarMonth(2026, 11)).calls_total == 1


def test_the_price_in_force_when_each_call_started_prices_it(db, ledger) -> None:
    old = datetime(2026, 1, 1, tzinfo=UTC)
    change = datetime(2026, 10, 15, tzinfo=UTC)
    p_old = add_price(db, start=old, in_="2", cached="1", out="8")
    p_new = add_price(db, start=change, in_="4", cached="2", out="16")
    insert_call(db, at=change - timedelta(seconds=1), i=1_000_000, o=1_000_000, c=0, recorded_at=old)  # old price
    insert_call(db, at=change, i=1_000_000, o=1_000_000, c=0, recorded_at=old)                          # new price, inclusive
    spend = ledger.reader.monthly_spend(OCT)
    assert spend.known_cost_usd == Decimal(2 + 8) + Decimal(4 + 16)
    assert spend.price_ids_used == tuple(sorted((p_old, p_new)))
    assert spend.unknown_calls == 0 and spend.priced_calls == 2 and spend.coverage is Coverage.FULL


def test_a_real_price_change_does_not_rewrite_earlier_months_but_a_correction_does(db, ledger) -> None:
    old = datetime(2026, 1, 1, tzinfo=UTC)
    sep, october = datetime(2026, 9, 10, tzinfo=UTC), datetime(2026, 10, 10, tzinfo=UTC)
    first = add_price(db, start=old, in_="2", cached="1", out="8")
    insert_call(db, at=sep, i=1_000_000, o=1_000_000, c=0, recorded_at=old)
    insert_call(db, at=october, i=1_000_000, o=1_000_000, c=0, recorded_at=old)
    before_sep = ledger.reader.monthly_spend(CalendarMonth(2026, 9)).known_cost_usd
    # A CHANGE effective on 1 Oct 00:00 KST: September keeps the old price.
    add_price(db, start=OCT.start, in_="10", cached="5", out="40")
    assert ledger.reader.monthly_spend(CalendarMonth(2026, 9)).known_cost_usd == before_sep == Decimal(10)
    assert ledger.reader.monthly_spend(OCT).known_cost_usd == Decimal(50)
    # The first row was entered wrongly: a CORRECTION of it re-prices *its* window, September included.
    add_price(db, start=old, in_="1", cached="1", out="1", supersedes=first, reason="typo in input rate")
    assert ledger.reader.monthly_spend(CalendarMonth(2026, 9)).known_cost_usd == Decimal(2)
    assert ledger.reader.monthly_spend(OCT).known_cost_usd == Decimal(50)        # October's own price untouched


def test_unknown_spend_is_counted_with_a_reason_and_never_priced_at_zero(db, ledger) -> None:
    old = datetime(2026, 1, 1, tzinfo=UTC)
    at = datetime(2026, 10, 10, tzinfo=UTC)
    add_price(db, model="priced", in_="2", cached=None, out="8")                      # no cached rate
    insert_call(db, at=at, model="priced", i=1_000_000, o=1_000_000, c=0, recorded_at=old)  # priced: 10
    insert_call(db, at=at, model="priced", i=10, o=1, c=5, recorded_at=old)           # cached tokens, no cached rate
    insert_call(db, at=at, model="priced", i=10, o=1, c=None, recorded_at=old)        # cached not reported
    insert_call(db, at=at, model="unpriced", recorded_at=old, n=2)                    # no price registered
    insert_call(db, at=at, model=None, recorded_at=old)                               # no model name
    insert_call(db, at=at, status="NO_RESPONSE", recorded_at=old, n=3)
    insert_call(db, at=at, status="UNAVAILABLE", recorded_at=old)
    spend = ledger.reader.monthly_spend(OCT)
    assert spend.known_cost_usd == Decimal(10)
    assert spend.priced_calls == 1 and spend.unknown_calls == 9 and spend.calls_total == 10
    assert dict(spend.unknown_by_reason) == {
        UnknownReason.CACHED_PRICE_MISSING: 1,
        UnknownReason.CACHED_UNKNOWN: 1,
        UnknownReason.PRICE_MISSING: 2,
        UnknownReason.MODEL_UNKNOWN: 1,
        UnknownReason.NO_RESPONSE: 3,
        UnknownReason.USAGE_UNAVAILABLE: 1,
    }
    assert (spend.calls_reported, spend.calls_unavailable, spend.calls_no_response) == (6, 1, 3)


def test_a_ledger_with_no_registered_price_prices_nothing(db, ledger) -> None:
    insert_call(db, at=datetime(2026, 10, 10, tzinfo=UTC), recorded_at=datetime(2026, 1, 1, tzinfo=UTC), n=4)
    spend = ledger.reader.monthly_spend(OCT)
    assert spend.known_cost_usd == 0 and spend.unknown_calls == 4 and spend.priced_calls == 0
    assert dict(spend.unknown_by_reason) == {UnknownReason.PRICE_MISSING: 4}


def test_a_price_dated_after_a_call_does_not_price_it(db, ledger) -> None:
    add_price(db, start=datetime(2026, 10, 20, tzinfo=UTC))
    insert_call(db, at=datetime(2026, 10, 10, tzinfo=UTC), recorded_at=datetime(2026, 1, 1, tzinfo=UTC))
    spend = ledger.reader.monthly_spend(OCT)
    assert spend.priced_calls == 0 and dict(spend.unknown_by_reason) == {UnknownReason.PRICE_MISSING: 1}


def test_coverage_follows_the_first_recorded_row(db, ledger) -> None:
    add_price(db)
    insert_call(db, at=datetime(2026, 10, 20, tzinfo=UTC), recorded_at=datetime(2026, 10, 20, tzinfo=UTC))
    assert ledger.reader.monthly_spend(OCT).coverage is Coverage.PARTIAL                 # began mid-month
    assert ledger.reader.monthly_spend(CalendarMonth(2026, 9)).coverage is Coverage.NOT_COLLECTED
    assert ledger.reader.monthly_spend(CalendarMonth(2026, 12)).coverage is Coverage.FULL  # collecting throughout


def test_krw_exists_only_for_a_month_with_a_registered_rate(db, ledger) -> None:
    add_price(db)
    insert_call(db, at=datetime(2026, 10, 10, tzinfo=UTC), i=1_000_000, o=0, c=0,
                recorded_at=datetime(2026, 1, 1, tzinfo=UTC))
    spend = ledger.reader.monthly_spend(OCT)
    assert spend.known_cost_usd == 2 and spend.known_cost_krw is None and spend.fx_rate_id is None
    wrong = add_rate(db, start=OCT.start, rate="14000")
    add_rate(db, start=OCT.start, rate="1400", supersedes=wrong, reason="extra zero")
    add_rate(db, start=CalendarMonth(2026, 9).start, rate="1")                            # another month's
    spend = ledger.reader.monthly_spend(OCT)
    assert spend.known_cost_krw == Decimal(2800) and spend.fx_rate_id is not None
    assert ledger.reader.monthly_spend(CalendarMonth(2026, 11)).known_cost_krw is None   # no stale carry-over


def test_the_health_is_the_sinks_health(db, ledger) -> None:
    assert ledger.reader.write_health().state is LedgerHealthState.OK
    ledger.health.failure()
    assert ledger.reader.write_health().state is LedgerHealthState.DEGRADED


def test_an_unreadable_ledger_raises_instead_of_reporting_an_empty_month() -> None:
    from dask.infrastructure.persistence.postgres_conversations import create_conversation_engine

    dead = create_conversation_engine(
        "postgresql+psycopg://nobody@127.0.0.1:1/ghost", connect_timeout_seconds=1, pool_size=1, max_overflow=0
    )
    with pytest.raises(SystemFailure) as raised:
        PostgresUsageLedger(dead).reader.monthly_spend(OCT)
    for secret in ("nobody", "ghost", "127.0.0.1"):
        assert secret not in str(raised.value)
    dead.dispose()


def test_reading_is_a_read_only_snapshot(db, ledger) -> None:
    # The reader must not be able to write even through a bug: it runs READ ONLY.
    import dask.infrastructure.persistence.postgres_usage_ledger as mod

    for statement in (mod._FIRST_RECORDED, mod._PRICES, mod._RATES, mod._GROUPS):
        sql = str(statement).strip().upper()
        assert not sql.startswith(("INSERT", "UPDATE", "DELETE", "TRUNCATE")), sql
    ledger.reader.monthly_spend(OCT)
    assert count(db) == 0


# ================================================================== wiring


def _settings(**overrides) -> Settings:
    base = dict(
        environment="test", conversation_store="postgres", database_url=pg_support.URL,
        usage_ledger_enabled=True,
    )
    base.update(overrides)
    return Settings(**base)


def test_the_ledger_needs_the_postgres_store() -> None:
    with pytest.raises(ValueError, match="conversation_store=postgres"):
        Settings(usage_ledger_enabled=True)
    assert Settings().usage_ledger_enabled is False


@pytest.mark.parametrize(("raw", "expected"), [("true", True), ("1", True), ("false", False), ("0", False)])
def test_the_flag_reads_the_environment(raw, expected) -> None:
    from dask.composition_root import load_settings

    env = {"DASK_USAGE_LEDGER_ENABLED": raw}
    if expected:
        env.update(DASK_ENVIRONMENT="test", DASK_CONVERSATION_STORE="postgres", DASK_DATABASE_URL="postgresql+psycopg://u@127.0.0.1:1/x_test")
    assert load_settings(env).usage_ledger_enabled is expected


def test_off_builds_nothing() -> None:
    from dask.composition_root.wiring import build_usage_ledger

    assert build_usage_ledger(Settings()) is None


def test_on_opens_its_own_pool_and_records_through_the_sink(db) -> None:
    from dask.composition_root.wiring import build_usage_ledger

    handle = build_usage_ledger(_settings())
    try:
        assert handle is not None and isinstance(handle.reader, UsageLedgerReader)
        handle.sink.record(record())
        assert count(db) == 1
        assert handle.reader.write_health().state is LedgerHealthState.OK
    finally:
        handle.close()
        handle.close()  # idempotent


def test_with_the_log_flag_too_the_sink_fans_out_to_the_log(db, caplog) -> None:
    from dask.composition_root.wiring import build_usage_ledger

    handle = build_usage_ledger(_settings(usage_log_enabled=True))
    try:
        assert isinstance(handle.sink, CompositeUsageSink)
        with caplog.at_level(logging.INFO, logger="dask.usage"):
            handle.sink.record(record())
        assert count(db) == 1
        assert any(r.name == "dask.usage" and r.getMessage() == "llm token usage" for r in caplog.records)
    finally:
        handle.close()


@pytest.mark.parametrize("revision", ["0001", "0002", "0003", "0005"])
def test_a_database_not_at_the_supported_revision_stops_the_start(db, revision) -> None:
    from dask.composition_root.wiring import build_usage_ledger

    with db.begin() as connection:
        connection.execute(text("UPDATE alembic_version SET version_num = :r"), {"r": revision})
    with pytest.raises(SystemFailure, match="revision"):
        build_usage_ledger(_settings())


def test_a_database_with_a_disabled_trigger_stops_the_start(db) -> None:
    from dask.composition_root.wiring import build_usage_ledger

    with db.begin() as connection:
        connection.execute(text(f"ALTER TABLE {LEDGER} DISABLE TRIGGER trg_{LEDGER}_no_modify"))
    with pytest.raises(SystemFailure, match="trigger"):
        build_usage_ledger(_settings())


def test_an_unmarked_database_stops_the_start(db) -> None:
    from dask.composition_root.wiring import build_usage_ledger

    pg_support.mark_database(db, None)
    try:
        with pytest.raises(SystemFailure):
            build_usage_ledger(_settings())
    finally:
        pg_support.mark_database(db, "test")


def test_the_ledger_flag_without_a_sink_never_falls_back_to_the_log() -> None:
    from dask.composition_root.wiring import build_stack
    from tests_app.test_api_v1 import HashEmbedding, ScriptedLLM

    with pytest.raises(ValueError, match="needs a usage_sink"):
        build_stack(_settings(), embedding=HashEmbedding(), llm=ScriptedLLM())


def test_with_a_sink_the_stages_are_wrapped_with_it(db, ledger) -> None:
    from dask.composition_root.wiring import build_stack
    from tests_app.test_api_v1 import HashEmbedding, ScriptedLLM

    stack = build_stack(_settings(), embedding=HashEmbedding(), llm=ScriptedLLM(), usage_sink=ledger.sink)
    for llm, purpose in (
        (stack.pipeline._generation._llm, UsagePurpose.GENERATION),
        (stack.pipeline._contextualizer._llm, UsagePurpose.CONTEXTUALIZE),
    ):
        assert type(llm) is UsageRecordingLLM and llm._purpose is purpose and llm._sink is ledger.sink


# ================================== what a response said about itself (revision 0004, ADR-023 P-21)


def _verdict_record(*, call_id=None, occurred_at=None, **over):
    from dask.usage import ResponseCheck

    fields = dict(
        purpose=UsagePurpose.GENERATION, outcome=CallOutcome.SUCCEEDED, usage_status=UsageStatus.REPORTED,
        usage=TokenUsage(100, 20, 40), model="model-a", service_tier="default",
        response_check=ResponseCheck.VERIFIED, response_model="model-a-2026-03-17",
    )
    fields.update(over)
    if call_id is not None:
        fields["call_id"] = call_id
    if occurred_at is not None:
        fields["occurred_at"] = occurred_at
    return UsageRecord(**fields)


def _verdict(row):
    return (row["response_check"], row["response_model"], row["service_tier"], row["unverified_reasons"])


def test_a_verified_response_is_stored_with_its_model_and_tier(db, ledger) -> None:
    ledger.sink.record(_verdict_record())
    (row,) = rows(db)
    assert _verdict(row) == ("VERIFIED", "model-a-2026-03-17", "default", [])  # an empty list, not NULL


def test_an_unverified_response_is_stored_with_what_it_said_and_why_it_does_not_count(db, ledger) -> None:
    from dask.usage import ResponseCheck, UnverifiedReason

    ledger.sink.record(_verdict_record(
        service_tier="priority", response_model="gpt-5.4", response_check=ResponseCheck.UNVERIFIED,
        unverified_reasons=(UnverifiedReason.SERVICE_TIER, UnverifiedReason.RESPONSE_MODEL),
    ))
    (row,) = rows(db)
    assert _verdict(row) == ("UNVERIFIED", "gpt-5.4", "priority", ["SERVICE_TIER", "RESPONSE_MODEL"])
    assert ledger.health.snapshot().state is LedgerHealthState.OK  # unverified is a fact, not a write failure


def test_a_call_with_no_response_is_not_applicable_and_keeps_its_reservation_semantics(db, ledger) -> None:
    ledger.sink.record(record(status=UsageStatus.NO_RESPONSE, outcome=CallOutcome.FAILED))
    (row,) = rows(db)
    assert _verdict(row) == ("NOT_APPLICABLE", None, None, [])
    assert (row["usage_status"], row["input_tokens"]) == ("NO_RESPONSE", None)  # unknown spend, as before


def test_a_record_built_without_a_verdict_is_stored_as_unverified_never_as_null(db, ledger) -> None:
    ledger.sink.record(record())  # the pre-0004 way of building a record
    (row,) = rows(db)
    assert row["response_check"] == "UNVERIFIED"
    assert row["unverified_reasons"] == ["SERVICE_TIER", "RESPONSE_MODEL"]
    assert row["response_model"] is None and row["service_tier"] is None


def test_every_row_the_sink_writes_has_a_verdict(db, ledger) -> None:
    ledger.sink.record(_verdict_record())
    ledger.sink.record(record())
    ledger.sink.record(record(status=UsageStatus.UNAVAILABLE))
    ledger.sink.record(record(status=UsageStatus.NO_RESPONSE, outcome=CallOutcome.FAILED))
    with db.connect() as connection:
        total, with_verdict = connection.execute(text(f"SELECT count(*), count(response_check) FROM {LEDGER}")).one()
    assert (total, with_verdict) == (4, 4)  # only a row from before 0004 can lack one


def test_the_same_verdict_twice_is_one_row_and_a_different_verdict_is_a_conflict(db, ledger) -> None:
    from dask.usage import ResponseCheck, UnverifiedReason

    first = _verdict_record()
    ledger.sink.record(first)
    ledger.sink.record(first)
    assert count(db) == 1 and ledger.health.snapshot().conflicts == 0
    # the same call, the same tokens, but a response that said it ran on another tier: not the same fact
    ledger.sink.record(_verdict_record(
        call_id=first.call_id, occurred_at=first.occurred_at, service_tier="flex",
        response_check=ResponseCheck.UNVERIFIED, unverified_reasons=(UnverifiedReason.SERVICE_TIER,),
    ))
    (row,) = rows(db)
    assert _verdict(row)[0] == "VERIFIED"  # the first row stays
    health = ledger.health.snapshot()
    assert health.conflicts == 1 and health.state is LedgerHealthState.DEGRADED


def test_the_wrapper_stores_what_the_provider_reported_under_the_admitted_call(db, ledger) -> None:
    from dask.usage import ResponseMeta, bind_call

    class Provider:
        model = "model-a"
        meta = ResponseMeta("default", "model-a-2026-03-17")

        def generate(self, prompt: str) -> str:
            report_usage(TokenUsage(70, 7, 10), meta=self.meta)
            return "ok"

    provider = Provider()
    llm = UsageRecordingLLM(provider, UsagePurpose.GENERATION, ledger.sink)
    call_id, started = hex32(), datetime(2026, 10, 7, 1, 2, 3, tzinfo=UTC)
    with bind_call(call_id, started):
        llm.generate("q")
    provider.meta = ResponseMeta("flex", "gpt-5.4")  # a later call whose response ran somewhere else
    llm.generate("q")
    admitted, other = rows(db)[0], rows(db)[1]
    first, second = sorted((admitted, other), key=lambda r: r["call_id"] != call_id)
    assert (first["call_id"], first["occurred_at"]) == (call_id, started)  # the reservation's key and start
    assert _verdict(first) == ("VERIFIED", "model-a-2026-03-17", "default", [])
    assert _verdict(second) == ("UNVERIFIED", "gpt-5.4", "flex", ["SERVICE_TIER", "RESPONSE_MODEL"])
