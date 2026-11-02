"""NOT_SENT over a real PostgreSQL (M11-4 R3, review F-D): a call the adapter refused before any request existed is settled
at nothing, and everything that might have reached the provider stays held at its worst case.

The chain is the production one — `BudgetGuardedLLM` → `UsageRecordingLLM` → the real adapter — over the real guard and the real
ledger sink, with a stub client in place of the provider (it counts the requests it is handed; no network, no OpenAI). The
database clock is the pinned one of the other budget tests, so months, windows and boundaries are exact.

    settlement      the ledger row of the call is the settlement; NOT_SENT is a status of that row, written once, never
                    changed: the ledger and the reservation are append-only, and a row that already exists wins;
    held            what counts toward the month is the actual cost of settled calls and the worst case of the rest —
                    a NOT_SENT call is settled and holds nothing, a call that may have been sent holds its reservation;
    nothing else    the guard's other judgements (bypass, assumptions, coverage, limits) are as before.
"""

from __future__ import annotations

import json
import logging
import random
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from dask.budget import BlockReason, BudgetBlocked, BudgetGuardedLLM, GuardMode, SpendBasis
from dask.errors import SystemFailure
from dask.infrastructure.persistence.postgres_usage_ledger import PostgresUsageLedgerSink
from dask.usage import CallOutcome, UsagePurpose, UsageRecord, UsageRecordingLLM, UsageStatus
from tests_app.pg_support import requires_postgres
from tests_app.test_budget_admission import ATTESTED, START, attestation, build
from tests_app.test_budget_policy import CFG
from tests_app.test_budget_report_cli import environment, run
from tests_app.test_budget_not_sent import WithStatus
from tests_app.test_postgres_budget_continuity import World, pin, refusal
from tests_app.test_postgres_budget_guard import (  # noqa: F401
    NOV_FIRST,
    OCT,
    OCT_LAST,
    SIM_NOW,
    SMALL,
    T0,
    _engine,
    add_ledger,
    db,
    guards,
    hex32,
    outcome,
    register_price,
    reservation_count,
    reservation_rows,
    reserve,
    simulated_clock,
)

pytestmark = requires_postgres

UTC = timezone.utc
AUGUST = datetime(2026, 8, 1, tzinfo=UTC)
ATTESTED_NAME = "PROJECT_ATTESTED_DEFAULT"


@pytest.fixture
def attested_world(db, guards):
    """A guard that has collected since August, a price that attests the *project-attested* tier policy, ENFORCE."""
    world = World(db, guards)
    world.epoch(AUGUST, mode="ENFORCE")
    register_price(db, policy=ATTESTED_NAME)
    return world


@pytest.fixture
def world(db, guards):
    """The pinned-tier world of the other budget tests (the control cases): collecting since August, ENFORCE."""
    world = World(db, guards)
    world.epoch(AUGUST, mode="ENFORCE")
    register_price(db)
    return world


def chain(db, guard, adapter, *, at=T0):
    """What the service builds around the provider: reserve first, then record under the same call id."""
    return BudgetGuardedLLM(
        UsageRecordingLLM(adapter, UsagePurpose.GENERATION, PostgresUsageLedgerSink(db)),
        UsagePurpose.GENERATION,
        guard,
        config=guard._config,
        clock=lambda: at,
    )


def expired(**over):
    """An adapter whose attestation was made 36 days before the calls: every call is refused locally."""
    return build(
        policy=ATTESTED, tier_attestation=attestation(START - timedelta(days=36)), now=lambda: START,
        max_output_tokens=CFG.max_output_tokens, **over,
    )


def usable(**over):
    return build(policy=ATTESTED, now=lambda: START, max_output_tokens=CFG.max_output_tokens, **over)


def ledger_rows(db):
    with db.connect() as connection:
        return connection.execute(
            text("SELECT call_id, usage_status, outcome, response_check, service_tier FROM llm_usage_ledger ORDER BY recorded_at")
        ).all()


def spend_of(guard, month=OCT):
    return guard.spend(month)


# ================================================================== the whole chain, once


def test_a_call_refused_for_an_expired_attestation_is_reserved_then_settled_at_nothing(db, attested_world) -> None:
    guard = attested_world.guard(service_tier_policy=ATTESTED_NAME)
    adapter, client = expired()

    with pytest.raises(SystemFailure):
        chain(db, guard, adapter).generate("질문")

    assert client.responses.calls == []  # not one request reached the provider
    (reservation,) = reservation_rows(db)
    (row,) = ledger_rows(db)
    assert reservation.call_id == row.call_id  # the ledger row is the settlement of this reservation
    assert (row.usage_status, row.outcome, row.response_check, row.service_tier) == ("NOT_SENT", "FAILED", "NOT_APPLICABLE", None)
    spend = spend_of(guard)
    assert spend.total_usd == Decimal(0) and spend.by_basis == ((SpendBasis.ACTUAL, 1),)  # settled, holding nothing


def test_the_same_call_before_its_settlement_is_held_at_the_worst_case(db, attested_world) -> None:
    """The reservation is committed first; until the ledger row exists the call is in flight and counts in full."""
    guard = attested_world.guard(service_tier_policy=ATTESTED_NAME)
    reserve(guard)
    assert spend_of(guard).total_usd == SMALL  # held


# ================================================================== the budget is no longer burnt by refusals


def test_a_stream_of_refused_calls_never_exhausts_the_month(db, attested_world) -> None:
    tight = attested_world.guard(dataclass_replace_budget(Decimal(150)), service_tier_policy=ATTESTED_NAME)  # two worst cases fit
    adapter, client = expired()
    llm = chain(db, tight, adapter)

    for _ in range(30):  # far more than the budget holds at the worst case
        with pytest.raises(SystemFailure):  # (the adapter's own refusal, not a block)
            llm.generate("질문")

    assert client.responses.calls == [] and reservation_count(db) == 30
    assert spend_of(tight).total_usd == Decimal(0)
    good, good_client = usable()
    assert chain(db, tight, good).generate("질문") == "완성"  # and the month is as open as it was
    assert len(good_client.responses.calls) == 1


def test_calls_that_may_have_been_sent_still_exhaust_it_as_before(db, world) -> None:
    """The control: a provider that fails *after* a request left is uncertain, so its reservation stays and the month fills."""
    tight = world.guard(dataclass_replace_budget(Decimal(150)), service_tier_policy="PINNED_DEFAULT")
    adapter, client = build(error=RuntimeError("provider down"), max_output_tokens=CFG.max_output_tokens, now=lambda: START)
    llm = chain(db, tight, adapter)

    admitted, blocked = 0, None
    for _ in range(10):
        try:
            llm.generate("질문")
        except BudgetBlocked as exc:  # (a SystemFailure too: it must be told from the provider's failure)
            blocked = exc
            break
        except SystemFailure:
            admitted += 1

    assert admitted == 2 and blocked is not None and blocked.reasons == (BlockReason.BUDGET_EXHAUSTED,)
    assert len(client.responses.calls) == 2  # each of the two went out, failed, and is still held in full
    held = sum(r.reserved_usd for r in reservation_rows(db))
    assert spend_of(tight).total_usd == held > 0


def dataclass_replace_budget(krw: Decimal):
    import dataclasses

    return dataclasses.replace(CFG, monthly_budget_krw=krw)


# ================================================================== what might have been sent is held


@pytest.mark.parametrize(
    "error",
    [WithStatus(400), WithStatus(401), WithStatus(429), WithStatus(500), WithStatus(503), TimeoutError("t"), ConnectionError("c")],
    ids=lambda e: type(e).__name__ + str(getattr(e, "status_code", "")),
)
def test_a_failure_after_the_request_left_keeps_its_reservation_and_is_an_orphan_not_a_free_call(db, world, error) -> None:
    guard = world.guard(service_tier_policy="PINNED_DEFAULT")
    adapter, client = build(error=error, max_output_tokens=CFG.max_output_tokens, now=lambda: START)

    with pytest.raises(SystemFailure):
        chain(db, guard, adapter).generate("질문")

    assert len(client.responses.calls) == 1
    (row,) = ledger_rows(db)
    assert row.usage_status == "NO_RESPONSE"  # not NOT_SENT
    spend = spend_of(guard)
    (reservation,) = reservation_rows(db)
    assert spend.total_usd == reservation.reserved_usd > 0 and spend.by_basis == ((SpendBasis.RESERVED, 1),)
    section = guard.diagnostics(OCT).orphans
    assert (section.orphans, section.not_sent, dict(section.by_cause)["LEDGER_NO_RESPONSE_FAILED"]["count"]) == (1, 0, 1)


# ================================================================== duplicate, late and conflicting settlement


def record_of(call_id: str, status: UsageStatus, *, occurred_at=T0, **extra) -> UsageRecord:
    return UsageRecord(
        purpose=UsagePurpose.GENERATION, outcome=CallOutcome.FAILED, usage_status=status, model="gpt-5.4-mini",
        call_id=call_id, occurred_at=occurred_at, **extra,
    )


def test_settling_the_same_call_as_not_sent_twice_is_one_row_and_the_budget_counts_it_once(db, attested_world, caplog) -> None:
    guard = attested_world.guard(service_tier_policy=ATTESTED_NAME)
    quote = reserve(guard, call_id="a1" * 16)
    sink = PostgresUsageLedgerSink(db)
    row = record_of("a1" * 16, UsageStatus.NOT_SENT)

    sink.record(row)
    sink.record(row)  # the same facts again: idempotent

    assert [r.usage_status for r in ledger_rows(db)] == ["NOT_SENT"]
    assert spend_of(guard).total_usd == Decimal(0) and sink.health.snapshot().state.value == "OK"
    assert quote is not None


def test_a_call_already_settled_for_real_cannot_be_turned_into_not_sent(db, attested_world) -> None:
    guard = attested_world.guard(service_tier_policy=ATTESTED_NAME)
    adapter, client = usable()
    assert chain(db, guard, adapter).generate("질문") == "완성"
    (reservation,) = reservation_rows(db)
    before = spend_of(guard)
    assert [r.usage_status for r in ledger_rows(db)] == ["REPORTED"]

    PostgresUsageLedgerSink(db).record(record_of(reservation.call_id, UsageStatus.NOT_SENT))  # a late, wrong claim

    assert [r.usage_status for r in ledger_rows(db)] == ["REPORTED"]  # the settled row stands
    assert spend_of(guard).total_usd == before.total_usd and before.total_usd > 0
    with pytest.raises(DBAPIError), db.begin() as connection:  # and nobody can rewrite it: the table refuses it
        connection.execute(text("UPDATE llm_usage_ledger SET usage_status = 'NOT_SENT', input_tokens = NULL,"
                                " output_tokens = NULL, cached_tokens = NULL, response_check = 'NOT_APPLICABLE',"
                                " service_tier = NULL, response_model = NULL, unverified_reasons = ARRAY[]::text[]"))


def test_a_call_settled_as_not_sent_is_final_a_later_report_cannot_make_it_cost_something(db, attested_world) -> None:
    """NOT_SENT is only written when no request was begun, so there is no later truth to record; and the first row wins."""
    guard = attested_world.guard(service_tier_policy=ATTESTED_NAME)
    reserve(guard, call_id="b2" * 16)
    sink = PostgresUsageLedgerSink(db)
    sink.record(record_of("b2" * 16, UsageStatus.NOT_SENT))

    from dask.usage import TokenUsage

    sink.record(
        UsageRecord(purpose=UsagePurpose.GENERATION, outcome=CallOutcome.SUCCEEDED, usage_status=UsageStatus.REPORTED,
                    usage=TokenUsage(100, 10, 0), model="gpt-5.4-mini", service_tier="default",
                    response_model="gpt-5.4-mini-2026-03-17", call_id="b2" * 16, occurred_at=T0)
    )

    assert [r.usage_status for r in ledger_rows(db)] == ["NOT_SENT"] and spend_of(guard).total_usd == Decimal(0)


# ================================================================== concurrency


def test_settling_at_nothing_while_others_reserve_never_admits_past_the_limit(db, world) -> None:
    """Reservations and NOT_SENT settlements race. A settlement frees headroom for the *next* reservation; it must never let
    one in that did not fit when it was made: every reservation's own audit columns stay inside the limit, and what is
    settled at nothing stops being held."""
    guard = world.guard(dataclass_replace_budget(Decimal(150)), service_tier_policy="PINNED_DEFAULT")  # two worst cases fit
    stop = threading.Event()
    # Two calls are in flight before any worker starts: the limit is full, so the workers are refused until the late
    # settlements below arrive (deterministic, not a matter of timing).
    in_flight = [hex32(), hex32()]
    for call_id in in_flight:
        reserve(guard, call_id=call_id)
    assert refusal(guard).reasons == (BlockReason.BUDGET_EXHAUSTED,)

    def settle_late() -> None:
        stop.wait(0.05)
        for call_id in in_flight:
            add_ledger(db, call_id=call_id, at=T0, status="NOT_SENT", outcome_="FAILED")

    def worker(_n: int) -> tuple[int, int]:
        admitted = blocked = 0
        while admitted < 12:
            call_id = hex32()
            try:
                reserve(guard, call_id=call_id)
            except BudgetBlocked:
                blocked += 1  # full: everyone else's reservations are in flight; try again once something settles
                stop.wait(0.002)
                continue
            admitted += 1
            stop.wait(random.random() * 0.003)  # the call "runs"
            add_ledger(db, call_id=call_id, at=T0, status="NOT_SENT", outcome_="FAILED")  # and is settled at nothing
        return admitted, blocked

    with ThreadPoolExecutor(7) as pool:
        late = pool.submit(settle_late)
        results = list(pool.map(worker, range(6)))
        late.result(timeout=60)

    rows = reservation_rows(db)
    assert len(rows) == sum(a for a, _ in results) + 2 == 74
    assert sum(b for _, b in results) > 0  # the limit really did bite while reservations were in flight
    for r in rows:
        assert r.spent_before_usd + r.reserved_usd <= r.limit_usd  # nobody was let in past the limit
    assert spend_of(guard).total_usd == Decimal(0)  # and everything is settled at nothing
    assert {r.usage_status for r in ledger_rows(db)} == {"NOT_SENT"} and len(ledger_rows(db)) == 74


def test_many_refusals_and_many_calls_through_the_chain_at_once_settle_exactly(db, attested_world) -> None:
    guard = attested_world.guard(service_tier_policy=ATTESTED_NAME)
    bad, bad_client = expired()
    good, good_client = usable()

    def work(n: int) -> str:
        llm = chain(db, guard, bad if n % 2 else good)
        try:
            llm.generate(f"질문 {n}")
            return "ok"
        except SystemFailure:
            return "refused"

    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(work, range(60)))

    assert results.count("ok") == 30 and results.count("refused") == 30
    assert bad_client.responses.calls == [] and len(good_client.responses.calls) == 30
    statuses = [r.usage_status for r in ledger_rows(db)]
    assert statuses.count("NOT_SENT") == 30 and statuses.count("REPORTED") == 30
    spend = spend_of(guard)
    assert dict(spend.by_basis) == {SpendBasis.ACTUAL: 60}  # all settled; none held
    assert spend.total_usd == guard.spend(OCT).after_usd + guard.spend(OCT).prefix_usd  # no double count
    for r in reservation_rows(db):
        assert r.spent_before_usd + r.reserved_usd <= r.limit_usd


# ================================================================== late settlement, months, restarts


def test_a_late_settlement_frees_the_month_for_the_next_call(db, world) -> None:
    guard = world.guard(dataclass_replace_budget(Decimal(150)), service_tier_policy="PINNED_DEFAULT")
    first, second = hex32(), hex32()
    reserve(guard, call_id=first)
    reserve(guard, call_id=second)
    assert refusal(guard).reasons == (BlockReason.BUDGET_EXHAUSTED,)  # two are held in flight: the third does not fit

    add_ledger(db, call_id=first, at=T0, status="NOT_SENT", outcome_="FAILED")  # the settlement arrives late

    assert spend_of(guard).total_usd == SMALL  # one still held
    assert outcome(guard)[0] == "admitted"


def test_a_not_sent_settlement_is_counted_in_the_month_of_its_reservation_even_when_it_arrives_in_the_next(db, world, monkeypatch) -> None:
    guard = world.guard(service_tier_policy="PINNED_DEFAULT")
    last, first = hex32(), hex32()
    reserve(guard, call_id=last, at=OCT_LAST)  # 23:59:59 KST on 31 October
    reserve(guard, call_id=first, at=NOV_FIRST)  # 00:00:00 KST on 1 November
    pin(monkeypatch, NOV_FIRST + timedelta(days=2))  # the settlements are written in November, two days on

    add_ledger(db, call_id=last, at=OCT_LAST, status="NOT_SENT", outcome_="FAILED")

    from dask.usage_ledger import CalendarMonth

    nov = CalendarMonth(2026, 11)
    assert spend_of(guard, OCT).total_usd == Decimal(0)  # October's reservation settled at nothing
    assert spend_of(guard, nov).total_usd == SMALL  # November's is still held, unaffected by October's settlement
    add_ledger(db, call_id=first, at=NOV_FIRST, status="NOT_SENT", outcome_="FAILED")
    assert spend_of(guard, nov).total_usd == Decimal(0)


def test_the_settlement_survives_a_restart_of_the_process_and_of_its_pool(db, world, guards) -> None:
    guard = world.guard(service_tier_policy="PINNED_DEFAULT")
    call_id = hex32()
    reserve(guard, call_id=call_id)
    add_ledger(db, call_id=call_id, at=T0, status="NOT_SENT", outcome_="FAILED")
    before = spend_of(guard)

    guard.close()
    world.epoch(datetime(2026, 10, 10, 5, tzinfo=UTC), mode="ENFORCE")  # a new process: new epoch, new pool
    after_restart = world.guard(service_tier_policy="PINNED_DEFAULT")

    assert spend_of(after_restart).total_usd == before.total_usd == Decimal(0)
    assert [r.usage_status for r in ledger_rows(db)] == ["NOT_SENT"]


# ================================================================== the rest of the guard is as it was


def test_an_unreserved_not_sent_row_is_not_a_bypass_and_an_unreserved_no_response_row_still_is(db, world) -> None:
    guard = world.guard(service_tier_policy="PINNED_DEFAULT")
    add_ledger(db, call_id=hex32(), at=datetime(2026, 10, 6, tzinfo=UTC), status="NOT_SENT", outcome_="FAILED")
    assert outcome(guard)[0] == "admitted" and guard.continuity(OCT).unreserved_rows == 0  # nothing reached the provider

    add_ledger(db, call_id=hex32(), at=datetime(2026, 10, 6, tzinfo=UTC), status="NO_RESPONSE", outcome_="FAILED")
    assert refusal(guard).reasons == (BlockReason.BYPASS_SUSPECTED,)  # a call that may have gone out unreserved: still a signal


def test_a_not_sent_row_cannot_violate_the_assumptions_it_has_no_response_to_judge(db, world) -> None:
    guard = world.guard(service_tier_policy="PINNED_DEFAULT")
    call_id = hex32()
    reserve(guard, call_id=call_id)
    add_ledger(db, call_id=call_id, at=T0, status="NOT_SENT", outcome_="FAILED")  # no tier, no model, NOT_APPLICABLE
    assert outcome(guard)[0] == "admitted" and guard.readiness().ready is True  # I3 and I4 look at responses only


@pytest.mark.parametrize("mode", [GuardMode.SHADOW, GuardMode.ENFORCE])
def test_the_same_refusal_settles_at_nothing_in_both_modes(db, attested_world, mode) -> None:
    guard = attested_world.guard(service_tier_policy=ATTESTED_NAME, mode=mode)
    adapter, client = expired()
    for _ in range(3):
        with pytest.raises(SystemFailure):
            chain(db, guard, adapter).generate("질문")
    assert client.responses.calls == [] and spend_of(guard).total_usd == Decimal(0)
    assert {r.usage_status for r in ledger_rows(db)} == {"NOT_SENT"}


def test_the_report_counts_refused_calls_apart_names_them_and_asks_for_a_look(db, attested_world) -> None:
    guard = attested_world.guard(service_tier_policy=ATTESTED_NAME)
    adapter, _ = expired()
    for _ in range(4):
        with pytest.raises(SystemFailure):
            chain(db, guard, adapter).generate("질문")

    code, out, err = run(["--json"], environment(db, DASK_BUDGET_SERVICE_TIER_POLICY=ATTESTED_NAME,
                                                 DASK_BUDGET_TIER_ATTESTATION_BY="r",
                                                 DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT=datetime.now(UTC).isoformat(),
                                                 DASK_BUDGET_TIER_ATTESTATION_EVIDENCE_URLS="https://example.test/e"))
    data = json.loads(out)
    assert err == "" and code == 10  # worth a look, not an anomaly
    assert data["orphans"]["reservations"] == 4 and data["orphans"]["orphans"] == 0 and data["orphans"]["not_sent"] == 4
    assert "NOT_SENT_CALLS" in data["warnings"] and data["anomalies"] == []
    assert data["spend"]["total_usd"] == "0" or Decimal(data["spend"]["total_usd"]) == 0
    text_code, text_out, _ = run([], environment(db, DASK_BUDGET_SERVICE_TIER_POLICY=ATTESTED_NAME,
                                                  DASK_BUDGET_TIER_ATTESTATION_BY="r",
                                                  DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT=datetime.now(UTC).isoformat(),
                                                  DASK_BUDGET_TIER_ATTESTATION_EVIDENCE_URLS="https://example.test/e"))
    assert "4 settled at nothing (refused before any request)" in text_out and text_code == code


# ================================================================== the scenario of the review, through the running application
#
# The real adapter (its client replaced by a stub that counts requests), the real `build_openai_llm`, the real
# `create_openai_app`, the real guard and ledger. Review finding F-D: a PROJECT_ATTESTED_DEFAULT statement that has expired
# used to start, answer every chat with 500 and reserve ~58 KRW for each of them, so ~80 requests emptied the month.

from fastapi.testclient import TestClient  # noqa: E402

from dask.api.app import create_openai_app  # noqa: E402
from dask.composition_root import wiring  # noqa: E402
from dask.infrastructure.llm import openai_responses  # noqa: E402
from dask.infrastructure.llm.openai_responses import OpenAIResponsesLLM  # noqa: E402
from tests_app.conftest import TEST_ADMIN_HEADER  # noqa: E402
from tests_app.test_m2_e2e import (  # noqa: E402,F401 - pdftotext is a fixture, used by name
    CURFEW,
    FIRST_QUESTION,
    RecordingEmbedding,
    ask,
    assert_error,
    pdftotext,
    register,
    start_conversation,
)
from tests_app.test_openai_adapter import StubClient  # noqa: E402
from tests_app.test_postgres_budget_guard import collect_since  # noqa: E402
from tests_app.test_postgres_budget_wiring import budget_settings, count, guard_connections  # noqa: E402


def attested(db, mode: str, age: timedelta, **over):
    return budget_settings(
        db, mode,
        budget_service_tier_policy=ATTESTED_NAME,
        budget_tier_attestation_by="operator",
        budget_tier_attestation_checked_at=datetime.now(UTC) - age,
        budget_tier_attestation_evidence_urls=("https://example.test/e",),
        **over,
    )


@pytest.fixture
def stubbed_provider(monkeypatch, pdftotext):  # noqa: F811
    """The real adapter built by the real factory, with a stub where the OpenAI client would be."""
    from tests_app.test_budget_admission import answer

    client = StubClient(answer())
    monkeypatch.setattr(wiring, "build_embedding", lambda settings: RecordingEmbedding())
    monkeypatch.setattr(OpenAIResponsesLLM, "_build_client", lambda self: client)
    return client


def serving(settings):
    return TestClient(create_openai_app(settings), raise_server_exceptions=False)


@pytest.mark.parametrize("age", [timedelta(days=35), timedelta(days=90), timedelta(days=-1)], ids=["35 days", "90 days", "future"])
def test_an_attestation_that_cannot_back_a_call_stops_the_start_before_anything_is_opened(db, stubbed_provider, age) -> None:
    with pytest.raises(ValueError, match="DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT"):
        create_openai_app(attested(db, "ENFORCE", age))
    assert count(db, "llm_budget_epochs") == 0 and guard_connections(db) == 0  # no epoch for a start that was refused
    assert stubbed_provider.responses.calls == []


@pytest.mark.parametrize("mode", ["ENFORCE", "SHADOW"])
def test_an_attestation_that_runs_out_while_serving_refuses_calls_without_spending_the_month(
    db, stubbed_provider, monkeypatch, mode
) -> None:
    register_price(db, policy=ATTESTED_NAME)
    collect_since(db)
    settings = attested(db, mode, timedelta(days=34, hours=23))  # usable now, with an hour to run
    with serving(settings) as client:
        client.headers.update(TEST_ADMIN_HEADER)
        register(client, CURFEW)
        conversation = start_conversation(client)

        class TwoHoursLater(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(tz) + timedelta(hours=2)

        monkeypatch.setattr(openai_responses, "datetime", TwoHoursLater)  # the statement is now 35 days old for the adapter
        codes = [ask(client, conversation, FIRST_QUESTION).status_code for _ in range(5)]

    assert codes == [500] * 5  # the adapter's own refusal, as before (INTERNAL_ERROR), not BUDGET_BLOCKED
    assert stubbed_provider.responses.calls == []  # no request reached the provider
    assert count(db, "llm_budget_reservations") == 5 and count(db, "llm_usage_ledger") == 5
    assert {r.usage_status for r in ledger_rows(db)} == {"NOT_SENT"}  # each reservation settled at nothing
    from dask.usage_ledger import CalendarMonth

    month = CalendarMonth.containing(datetime.now(UTC)).label  # (the calls carry the process clock's month)
    code, out, err = run(["--json", "--month", month], environment(db, mode, DASK_BUDGET_SERVICE_TIER_POLICY=ATTESTED_NAME,
                                                 DASK_BUDGET_TIER_ATTESTATION_BY="operator",
                                                 DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT=(datetime.now(UTC) - timedelta(days=1)).isoformat(),
                                                 DASK_BUDGET_TIER_ATTESTATION_EVIDENCE_URLS="https://example.test/e"))
    data = json.loads(out)
    assert err == "" and Decimal(data["spend"]["total_usd"]) == 0  # the month is untouched
    assert data["budget"]["remaining_krw"] == "4500.00" and data["orphans"]["not_sent"] == 5
