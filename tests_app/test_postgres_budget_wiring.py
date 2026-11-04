"""The budget guard in the running application, over a real PostgreSQL (M11-4 S9, ADR-023 §3.1, §3.6, §3.9).

Runs against the disposable cluster of `DASK_TEST_DATABASE_URL` (`requires_postgres`); nothing here touches an
operating database or the OpenAI API. The application is started the way a deployment starts it
(`create_openai_app`, through its lifespan) with the two external boundaries replaced at their production factories
— the embedding by a hash encoder, the provider by a double that refuses to answer without an admission — and
everything else production code: the store, the ledger, the guard, the wrappers, the error handlers.

    start-up      OFF builds nothing and writes nothing; SHADOW and ENFORCE open the guard, write their mode to the
                  database and declare the adapter's service-tier policy to it; a database that is not what the
                  guard requires stops the start and leaves no connection behind;
    SHADOW        a call goes out and is reserved while the guard is not ready and while the budget is spent —
                  but a reservation that cannot be recorded stops the call, and the provider is not reached;
    ENFORCE       a guard that is ready serves, a spent month or a gap is a 503 `BUDGET_BLOCKED`, the answers that
                  need no model are still 200; a restart changes none of it;
    the pair      what was reserved is what the ledger settles: one `call_id`, in both tables.
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Iterator
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

import dask.infrastructure.persistence.postgres_budget_guard as guard_module
from dask.api import app as app_module
from dask.api.app import create_openai_app
from dask.api.schemas import ErrorCode
from dask.budget import GuardMode
from dask.composition_root import wiring
from dask.composition_root.wiring import build_budget_guard
from tests_app import pg_support
from tests_app.conftest import TEST_ADMIN_HEADER
from tests_app.pg_support import requires_postgres
from tests_app.test_budget_wiring import AdmittedLLM
from tests_app.test_m2_e2e import (
    CURFEW,
    FIRST_QUESTION,
    RecordingEmbedding,
    ask,
    assert_error,
    e2e_settings,
    pdftotext,  # noqa: F401 - a fixture, used by name
    register,
    start_conversation,
)
from tests_app.test_budget_policy import MODEL
from tests_app.test_postgres_budget_guard import (  # noqa: F401 - fixtures are used by name
    _engine,
    collect_since,
    db,
    register_price,
    simulated_clock,
)

pytestmark = requires_postgres


class Provider(AdmittedLLM):
    model = MODEL  # the model the price in the database is registered for


@pytest.fixture
def providers(monkeypatch, pdftotext):  # noqa: F811
    state = {"embedding": RecordingEmbedding(), "llm": Provider()}
    monkeypatch.setattr(wiring, "build_embedding", lambda settings: state["embedding"])
    monkeypatch.setattr(app_module, "build_openai_llm", lambda settings: state["llm"])
    return state


def budget_settings(db, mode: str = "ENFORCE", **over):
    return e2e_settings(
        **{
            "conversation_store": "postgres",
            "database_url": db.url.render_as_string(hide_password=False),
            "usage_ledger_enabled": True,
            "generation_model": MODEL,
            "budget_guard_mode": mode,
            "budget_krw_per_usd_ceiling": Decimal(1500),
            "budget_unknown_call_penalty_usd": Decimal("0.05"),
            "budget_service_tier_policy": "PINNED_DEFAULT",
            **over,
        }
    )


@contextlib.contextmanager
def running(settings) -> Iterator[TestClient]:
    with TestClient(create_openai_app(settings), raise_server_exceptions=False) as client:
        client.headers.update(TEST_ADMIN_HEADER)
        yield client


def rows(engine, sql: str, **params):
    with engine.connect() as connection:
        return connection.execute(text(sql), params).all()


def count(engine, table: str) -> int:
    return rows(engine, f"SELECT count(*) FROM {table}")[0][0]


def guard_connections(engine, *, settle_seconds: float = 0.0) -> int:
    """How many backends the guard's pool holds right now.

    `engine.dispose()` closes the client sockets, but each server backend exits on its own a few
    milliseconds later (measured: up to ~13 ms on a loaded host), so a count taken the instant a
    guard was closed can still see one. After a close, pass `settle_seconds` to wait — up to that
    long, and only while the count is not 0 — for the backends to leave. A connection that is really
    leaked is still reported: the last count seen is returned when the time is up.
    """
    sql = "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'dask-budget-guard'"
    deadline = time.monotonic() + settle_seconds
    while True:
        seen = rows(engine, sql)[0][0]
        if seen == 0 or time.monotonic() >= deadline:
            return seen
        time.sleep(0.01)


CLOSED = 5.0  # seconds a closed guard's backends get to leave pg_stat_activity (see guard_connections)


def ready_database(db) -> None:
    """A guard that has been collecting since August and a price that is attested: ENFORCE can serve."""
    register_price(db)
    collect_since(db)


# ================================================================================ start-up


def test_off_builds_nothing_and_writes_nothing(db, providers) -> None:
    from tests_app.test_api_v1 import ScriptedLLM

    plain = providers["llm"] = ScriptedLLM()  # (with the guard off nobody binds an admission: the provider is the plain one)
    with running(budget_settings(db, "OFF", usage_ledger_enabled=True)) as client:
        conversation = start_conversation(client)
        assert register(client, CURFEW).status_code == 201
        assert ask(client, conversation, FIRST_QUESTION).status_code == 200
    assert count(db, "llm_budget_epochs") == 0 and count(db, "llm_budget_reservations") == 0
    assert guard_connections(db) == 0 and plain.calls == 1
    assert count(db, "llm_usage_ledger") == 1  # (the ledger is its own switch)


@pytest.mark.parametrize("mode", ["SHADOW", "ENFORCE"])
def test_building_the_guard_writes_the_mode_and_declares_the_policy(db, mode) -> None:
    settings = budget_settings(db, mode)

    handle = build_budget_guard(settings)

    try:
        (epoch,) = rows(db, "SELECT guard_mode, ledger_enabled, model, environment FROM llm_budget_epochs")
        assert tuple(epoch) == (mode, True, MODEL, "test")
        assert handle.mode is GuardMode(mode) and handle.guard.service_tier_policy == "PINNED_DEFAULT"
        assert handle.config.max_output_tokens == settings.generation_max_output_tokens
        assert guard_connections(db) <= 4 and handle.guard.readiness().mode is GuardMode(mode)
    finally:
        handle.close()
    assert guard_connections(db, settle_seconds=CLOSED) == 0


def test_the_application_closes_the_guard_with_the_rest_when_it_stops(db, providers) -> None:
    with running(budget_settings(db, "ENFORCE")):
        assert count(db, "llm_budget_epochs") == 1
    assert guard_connections(db, settle_seconds=CLOSED) == 0


@pytest.mark.parametrize("revision", ["0003", "0001", "9999"])
def test_a_database_at_another_schema_revision_stops_the_start_and_leaves_nothing_behind(db, providers, revision) -> None:
    with db.begin() as connection:
        connection.execute(text("UPDATE alembic_version SET version_num = :v"), {"v": revision})
    try:
        with pytest.raises(Exception):
            create_openai_app(budget_settings(db, "ENFORCE"))
    finally:
        with db.begin() as connection:
            connection.execute(text("UPDATE alembic_version SET version_num = :v"), {"v": pg_support.head_revision()})
    assert guard_connections(db, settle_seconds=CLOSED) == 0 and count(db, "llm_budget_epochs") == 0


def test_a_database_marked_for_another_environment_stops_the_start(db, providers) -> None:
    pg_support.mark_database(db, "local")
    try:
        with pytest.raises(Exception):
            create_openai_app(budget_settings(db, "ENFORCE"))
    finally:
        pg_support.mark_database(db, "test")
    assert guard_connections(db, settle_seconds=CLOSED) == 0 and count(db, "llm_budget_epochs") == 0


def test_a_provider_that_could_be_called_without_an_admission_stops_the_start_and_closes_the_guard(db, providers) -> None:
    class Open(Provider):
        admission_required = False

    providers["llm"] = Open()
    with pytest.raises(ValueError, match="admission_required"):
        create_openai_app(budget_settings(db, "ENFORCE"))
    assert guard_connections(db, settle_seconds=CLOSED) == 0


def test_a_provider_whose_policy_is_not_the_declared_one_stops_the_start(db, providers) -> None:
    class Attested(Provider):
        service_tier_policy = "PROJECT_ATTESTED_DEFAULT"

    providers["llm"] = Attested()
    with pytest.raises(ValueError, match="service tier policy"):
        create_openai_app(budget_settings(db, "ENFORCE"))
    assert guard_connections(db, settle_seconds=CLOSED) == 0


# ==================================================================================== SHADOW


def test_shadow_serves_a_call_the_guard_is_not_ready_for_and_pairs_the_reservation_with_the_ledger(db, providers) -> None:
    # No price, no attestation, no earlier collection: ENFORCE would refuse everything. SHADOW serves it all.
    with running(budget_settings(db, "SHADOW")) as client:
        assert register(client, CURFEW).status_code == 201
        conversation = start_conversation(client)
        response = ask(client, conversation, FIRST_QUESTION)

    assert response.status_code == 200 and response.json()["result_type"] == "GROUNDED_ANSWER"
    assert providers["llm"].sent == 1
    # No price for the model: the call went out unreserved (counted, not refused) ...
    assert count(db, "llm_budget_reservations") == 0 and count(db, "llm_usage_ledger") == 1


def test_shadow_reserves_what_it_can_price_and_the_ledger_settles_the_same_call(db, providers) -> None:
    register_price(db)  # attested: the call can be priced, so it is reserved
    with running(budget_settings(db, "SHADOW")) as client:
        register(client, CURFEW)
        conversation = start_conversation(client)
        assert ask(client, conversation, FIRST_QUESTION).status_code == 200

    (reservation,) = rows(db, "SELECT call_id, purpose, model FROM llm_budget_reservations")
    (ledger,) = rows(db, "SELECT call_id, purpose, model FROM llm_usage_ledger")
    assert reservation.call_id == ledger.call_id and reservation.purpose == ledger.purpose == "GENERATION"


def test_shadow_serves_a_call_over_the_budget_and_counts_it(db, providers) -> None:
    register_price(db)
    with running(budget_settings(db, "SHADOW", budget_monthly_krw=Decimal(1))) as client:  # 1 KRW: nothing fits
        register(client, CURFEW)
        conversation = start_conversation(client)
        assert ask(client, conversation, FIRST_QUESTION).status_code == 200
        assert client.app.state.settings.budget_guard_mode == "SHADOW"
    assert count(db, "llm_budget_reservations") == 1 and providers["llm"].sent == 1


@pytest.mark.parametrize("name", ["_INSERT_RESERVATION", "_MONTH_ROWS", "_EPOCHS", "_PRICES"])
def test_shadow_does_not_send_when_the_reservation_cannot_be_recorded(db, providers, monkeypatch, name) -> None:
    register_price(db)
    sql = {
        "_INSERT_RESERVATION": "SELECT 1/0 WHERE :call_id IS NOT NULL",
        "_MONTH_ROWS": "SELECT * FROM no_such_table WHERE :start < :end",
        "_EPOCHS": "SELECT 1/0 AS started_at, 'SHADOW' AS guard_mode, TRUE AS ledger_enabled, 'x' AS config_fingerprint",
        "_PRICES": "SELECT 1/0",
    }[name]
    with running(budget_settings(db, "SHADOW")) as client:
        register(client, CURFEW)
        conversation = start_conversation(client)
        monkeypatch.setattr(guard_module, name, text(sql))  # after the start-up: the database fails afterwards

        response = ask(client, conversation, FIRST_QUESTION)

    assert_error(response, 503, ErrorCode.BUDGET_BLOCKED)
    assert providers["llm"].sent == 0  # the provider was never reached
    assert count(db, "llm_budget_reservations") == 0 and count(db, "llm_usage_ledger") == 0


def test_shadow_never_sends_a_call_it_did_not_record_when_its_connections_are_killed(db, providers) -> None:
    register_price(db)
    with running(budget_settings(db, "SHADOW")) as client:
        register(client, CURFEW)
        conversation = start_conversation(client)
        with db.begin() as connection:  # the guard's pool is killed from the outside
            connection.execute(
                text("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'dask-budget-guard'")
            )

        response = ask(client, conversation, FIRST_QUESTION)

    # The pool replaces a dead connection, so the call may well be served; what must never happen is a call that
    # went out without its reservation having been recorded. The invariant is the pair, not the outcome.
    assert response.status_code in (200, 503)
    assert count(db, "llm_budget_reservations") == providers["llm"].sent


# ==================================================================================== ENFORCE


def test_enforce_refuses_with_a_503_while_the_guard_is_not_ready_and_still_answers_what_needs_no_model(db, providers) -> None:
    register_price(db)  # attested, but this guard did not see October from its first second and has no checkpoint
    with running(budget_settings(db, "ENFORCE")) as client:
        register(client, CURFEW)
        conversation = start_conversation(client)

        blocked = ask(client, conversation, FIRST_QUESTION)
        health = client.get("/health")

    assert_error(blocked, 503, ErrorCode.BUDGET_BLOCKED)
    assert health.status_code == 200
    assert providers["llm"].sent == 0 and count(db, "llm_budget_reservations") == 0


def test_enforce_with_no_evidence_is_a_200_while_it_is_not_ready(db, providers) -> None:
    register_price(db)
    with running(budget_settings(db, "ENFORCE")) as client:
        conversation = start_conversation(client)  # an empty Knowledge Base
        response = ask(client, conversation, FIRST_QUESTION)
    assert response.status_code == 200 and response.json()["result_type"] == "INSUFFICIENT_EVIDENCE"
    assert providers["llm"].sent == 0 and count(db, "llm_budget_reservations") == 0


def test_enforce_serves_when_the_guard_is_ready_and_pairs_the_reservation_with_the_ledger(db, providers) -> None:
    ready_database(db)
    with running(budget_settings(db, "ENFORCE")) as client:
        register(client, CURFEW)
        conversation = start_conversation(client)
        response = ask(client, conversation, FIRST_QUESTION)

    assert response.status_code == 200 and providers["llm"].sent == 1
    (reservation,) = rows(db, "SELECT call_id, epoch_id FROM llm_budget_reservations")
    (ledger,) = rows(db, "SELECT call_id FROM llm_usage_ledger")
    assert reservation.call_id == ledger.call_id


def test_enforce_refuses_the_call_that_does_not_fit_and_still_replays_the_one_that_did(db, providers) -> None:
    ready_database(db)
    from tests_app.test_m2_e2e import headers
    from tests_app.turns import new_turn_id

    # 100 KRW a month, 90 usable: one reservation (about 58 KRW) fits, a second does not.
    with running(budget_settings(db, "ENFORCE", budget_monthly_krw=Decimal(100))) as client:
        register(client, CURFEW)
        conversation = start_conversation(client)
        turn = new_turn_id()
        payload = {"conversation_id": conversation, "turn_id": turn, "query": FIRST_QUESTION}
        first = client.post("/api/v1/chat", headers=headers(), json=payload)
        assert first.status_code == 200 and count(db, "llm_budget_reservations") == 1

        second = ask(client, conversation, FIRST_QUESTION)  # a new turn: it needs the model, and the month is spent
        replay = client.post("/api/v1/chat", headers=headers(), json=payload)  # the first turn again: no model

    assert_error(second, 503, ErrorCode.BUDGET_BLOCKED)
    assert replay.status_code == 200 and replay.json()["answer"] == first.json()["answer"]
    assert count(db, "llm_budget_reservations") == 1 and providers["llm"].sent == 1


def test_a_tiny_budget_makes_enforce_refuse_every_model_call(db, providers) -> None:
    ready_database(db)
    with running(budget_settings(db, "ENFORCE", budget_monthly_krw=Decimal(1))) as client:
        register(client, CURFEW)
        conversation = start_conversation(client)
        response = ask(client, conversation, FIRST_QUESTION)
    assert_error(response, 503, ErrorCode.BUDGET_BLOCKED)
    assert providers["llm"].sent == 0 and count(db, "llm_budget_reservations") == 0


def test_a_restart_changes_nothing_about_what_is_refused_or_served(db, providers) -> None:
    register_price(db)  # not ready: no earlier collection
    for _ in range(2):  # the same database, a new process each time
        with running(budget_settings(db, "ENFORCE")) as client:
            register(client, CURFEW)  # (the index is in the process: each start loads its own)
            conversation = start_conversation(client)
            assert_error(ask(client, conversation, FIRST_QUESTION), 503, ErrorCode.BUDGET_BLOCKED)
    assert count(db, "llm_budget_epochs") == 2 and providers["llm"].sent == 0


def test_every_process_start_is_an_epoch_in_the_mode_it_was_configured_in(db, providers) -> None:
    for mode in ("SHADOW", "ENFORCE", "SHADOW"):
        with running(budget_settings(db, mode)):
            pass
    modes = [r[0] for r in rows(db, "SELECT guard_mode FROM llm_budget_epochs ORDER BY started_at")]
    assert modes == ["SHADOW", "ENFORCE", "SHADOW"]
