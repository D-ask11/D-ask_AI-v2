"""The activation rehearsal (M11-4 S11, ADR-023 §3.6): settings to a blocked month, through the running application.

Everything here is a rehearsal on a **disposable** PostgreSQL (`DASK_TEST_DATABASE_URL`) with a **Fake LLM**: the real
`create_openai_app`, the real store, ledger and guard, the real error handlers and the real `scripts/budget_report.py`;
only the two external boundaries (the embedding and the provider) are replaced at their production factories. No value
below is a production value: the exchange-rate ceiling, the penalty, the budget and the model name are test values, and
nothing here stands for what the G-1 probe will decide.

The rehearsal runs on a timeline the test controls — the database clock the guard reads, the instant an epoch is
written, and the process clock that stamps a call — so that the 24-hour settling period of an external observation and
the seven-day SHADOW window are crossed without waiting:

    T_a   2026-10-12 01:00Z   settings, schema, price and evidence, SHADOW starts, a call is reserved and settled
    T_b   2026-10-14 01:00Z   the provider's figure is registered, ENFORCE is switched on, a call is admitted, the
                              next one is over the budget (503), what needs no model still answers, a restart
                              changes nothing, the report says so.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import text

import dask.infrastructure.persistence.postgres_budget_guard as guard_module
from dask.api.schemas import ErrorCode
from dask.composition_root import wiring
from dask.composition_root.config import load_settings
from dask.composition_root.wiring import build_budget_guard
from dask.infrastructure.persistence.postgres_conversations import EXPECTED_SCHEMA_REVISION
from dask.usage import ResponseMeta, TokenUsage, report_usage
from tests_app import pg_support
from tests_app.pg_support import requires_postgres
from tests_app.test_budget_report_cli import assert_clean, environment, run
from tests_app.test_m2_e2e import (  # noqa: F401 - pdftotext is a fixture, used by name
    CONVERSATIONS,
    CURFEW,
    FIRST_QUESTION,
    ask,
    assert_error,
    headers,
    pdftotext,
    register,
    start_conversation,
)
from tests_app.test_budget_policy import MODEL
from tests_app.test_postgres_budget_guard import _engine, db, register_price  # noqa: F401 - fixtures are used by name
from tests_app.test_postgres_budget_wiring import (  # noqa: F401
    Provider,
    budget_settings,
    count,
    guard_connections,
    providers,
    rows,
    running,
)

pytestmark = requires_postgres

UTC = timezone.utc
T_A = datetime(2026, 10, 12, 1, 0, tzinfo=UTC)
T_B = datetime(2026, 10, 14, 1, 0, tzinfo=UTC)
CUTOFF = datetime(2026, 10, 13, 0, 0, tzinfo=UTC)  # after the guard's first epoch: the provider's figure covers before it


class ReportingProvider(Provider):
    """The Fake LLM, answering the way the real adapter does: it reports the counts and the tier the response carried
    (1,200 input and 300 output tokens at the registered 0.75 / 4.50 USD per Mtok = 0.00225 USD a call)."""

    def generate(self, prompt: str) -> str:
        answer = super().generate(prompt)
        report_usage(TokenUsage(1200, 300, 0), meta=ResponseMeta("default", MODEL))
        return answer


ONE_CALL_USD = "0.00225"


def travel(monkeypatch, instant: datetime) -> None:
    """The three clocks of the rehearsal, set to one instant: the database's, an epoch's, and the process's."""
    iso = instant.isoformat()
    monkeypatch.setattr(
        guard_module, "_FACTS", text("SELECT TIMESTAMPTZ '" + iso + "', current_setting('transaction_isolation')")
    )
    monkeypatch.setattr(
        guard_module,
        "_INSERT_EPOCH",
        text(
            "INSERT INTO llm_budget_epochs (epoch_id, started_at, environment, schema_revision, guard_mode,"
            " ledger_enabled, model, config_fingerprint, budget_krw, usable_ratio)"
            " VALUES (:epoch_id, TIMESTAMPTZ '" + iso + "', :environment, :schema_revision, :guard_mode,"
            " :ledger_enabled, :model, :config_fingerprint, :budget_krw, :usable_ratio)"
        ),
    )
    monkeypatch.setattr(wiring, "_utcnow", lambda: instant)


def register_checkpoint(engine, *, cutoff: datetime, observed_at: datetime, external: str = "0.10", month="2026-10"):
    """What `deploy/postgres/06_register_budget_observation.sql` writes, as the owner role would (a test value)."""
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO llm_budget_observations (observation_id, month, purpose, cutoff_at, external_spend_usd,"
                " observed_at, provider_view, scope_description, evidence_ref, source_note, key_scope_attested, entered_at)"
                " VALUES (:id, :month, 'BASELINE', :cutoff, :ext, :obs, 'usage dashboard', 'the service key',"
                " 'evidence/rehearsal.txt', 'read for the rehearsal', TRUE, :obs)"  # (written down when read: a simulated clock)
            ),
            {"id": uuid.uuid4().hex, "month": month, "cutoff": cutoff, "ext": external, "obs": observed_at},
        )


def report(db, mode, *args, **over):
    code, out, err = run(list(args), environment(db, mode, **over))
    return code, out, err


def reasons_of(db, mode, **over) -> tuple[int, list[str], dict]:
    code, out, err = run(["--json"], environment(db, mode, **over))
    assert err == "", err
    data = json.loads(out)
    return code, data["state"]["reasons"], data


def test_the_whole_activation_is_rehearsed_from_settings_to_a_blocked_month_and_survives_restarts(
    db, providers, monkeypatch
) -> None:
    providers["llm"] = ReportingProvider()
    # ---------------------------------------------------------------- 1. settings loading and start-up checks
    env = environment(db, "SHADOW")
    loaded = load_settings(env)  # the service's own loader: every value stated, none defaulted into existence
    assert loaded.budget_guard_mode == "SHADOW" and loaded.budget_config().monthly_budget_krw == Decimal(5000)
    assert loaded.budget_krw_per_usd_ceiling == Decimal(1500)  # (a test value)

    # ---------------------------------------------------------------- 2. the PostgreSQL schema
    assert pg_support.head_revision() == EXPECTED_SCHEMA_REVISION == "0004"
    travel(monkeypatch, T_A)
    probe = build_budget_guard(budget_settings(db, "SHADOW"), start=False)  # the preflight's rehearsal of the start
    try:
        assert probe is not None and count(db, "llm_budget_epochs") == 0  # (it wrote nothing)
    finally:
        probe.close()
    assert guard_connections(db) == 0

    # ---------------------------------------------------------------- 3. price and assumption evidence
    code, out, _ = report(db, "SHADOW", "--readiness")
    assert code == 11 and "PRICE_MISSING" in out  # nothing is registered: the report says what is missing
    register_price(db)  # the 04_register_price.sql step: a price row that carries its attestation
    _, reasons, _ = reasons_of(db, "SHADOW")
    assert "PRICE_MISSING" not in reasons and "ASSUMPTION_UNVERIFIED" not in reasons

    # ---------------------------------------------------------------- 4. SHADOW starts
    with running(budget_settings(db, "SHADOW")) as client:
        assert [tuple(r) for r in rows(db, "SELECT guard_mode, started_at FROM llm_budget_epochs")] == [("SHADOW", T_A)]
        assert register(client, CURFEW).status_code == 201
        conversation = start_conversation(client)

        # ------------------------------------------------------------ 5. reservation and the LLM call
        first = ask(client, conversation, FIRST_QUESTION)
        assert first.status_code == 200 and first.json()["result_type"] == "GROUNDED_ANSWER"
        assert providers["llm"].sent == 1
        (reservation,) = rows(db, "SELECT call_id, reserved_usd FROM llm_budget_reservations")

        # ------------------------------------------------------------ 6. the ledger settles the same call
        (ledger,) = rows(db, "SELECT call_id FROM llm_usage_ledger")
        assert reservation.call_id == ledger.call_id

        # SHADOW says what ENFORCE would do: the month has no checkpoint yet, so the guard is not ready.
        code, out, _ = report(db, "SHADOW", "--readiness")
        assert code == 11 and "COVERAGE_GAP" in out and "SHADOW" in out.splitlines()[0]
    assert guard_connections(db) == 0

    # ---------------------------------------------------------------- 7. the external checkpoint is registered
    travel(monkeypatch, T_B)
    register_checkpoint(db, cutoff=CUTOFF, observed_at=T_B, external=ONE_CALL_USD)  # 25 hours after the cutoff: settled; the figure equals the one call before it
    code, out, _ = report(db, "SHADOW", "--readiness")
    assert code == 0 and out.splitlines()[0] == "SHADOW (limit not enforced) enforce_ready=true"

    # ---------------------------------------------------------------- 8. ENFORCE is switched on
    with running(budget_settings(db, "ENFORCE")) as client:
        assert [r[0] for r in rows(db, "SELECT guard_mode FROM llm_budget_epochs ORDER BY started_at, guard_mode")] == [
            "SHADOW",
            "ENFORCE",
        ]
        code, out, _ = report(db, "ENFORCE", "--readiness")
        assert code == 0 and out.splitlines()[0] == "ENFORCE ready=true"

        # -------------------------------------------------------- 9. an ordinary request is approved
        second = ask(client, conversation, FIRST_QUESTION)
        assert second.status_code == 200 and providers["llm"].sent == 2
        assert count(db, "llm_budget_reservations") == 2 and count(db, "llm_usage_ledger") == 2

    # ---------------------------------------------------------------- 10-12. the month runs out (a restart with a
    # budget of 1 KRW: the same database, the same history; a lower budget never blocks the start, it blocks the calls)
    with running(budget_settings(db, "ENFORCE", budget_monthly_krw=Decimal(1))) as client:
        blocked = ask(client, conversation, FIRST_QUESTION)

        # -------------------------------------------------------- 11. HTTP 503, and the provider was not reached
        assert_error(blocked, 503, ErrorCode.BUDGET_BLOCKED)
        assert "retry-after" not in {k.lower() for k in blocked.headers}
        assert providers["llm"].sent == 2 and count(db, "llm_budget_reservations") == 2  # (nothing written, nothing sent)

        # -------------------------------------------------------- 12. what needs no model still works
        assert client.get("/health").status_code == 200
        assert client.get(CONVERSATIONS, headers=headers()).status_code == 200
        assert client.get(f"{CONVERSATIONS}/{conversation}", headers=headers()).status_code == 200  # (history readable)
        _, blocked_reasons, _ = reasons_of(db, "ENFORCE", DASK_BUDGET_MONTHLY_KRW="1")
        assert "BUDGET_EXHAUSTED" not in blocked_reasons  # (readiness is independent of the size of a call)

    # ---------------------------------------------------------------- 13. state and budget persist over a restart
    travel(monkeypatch, T_B + timedelta(hours=1))
    spent_before = rows(db, "SELECT sum(reserved_usd) FROM llm_budget_reservations")[0][0]
    with running(budget_settings(db, "ENFORCE")) as client:
        assert [r[0] for r in rows(db, "SELECT guard_mode FROM llm_budget_epochs ORDER BY started_at, guard_mode")][-1] == "ENFORCE"
        third = ask(client, conversation, FIRST_QUESTION)
        assert third.status_code == 200 and providers["llm"].sent == 3
    assert rows(db, "SELECT sum(reserved_usd) FROM llm_budget_reservations")[0][0] > spent_before  # (history carried over)
    assert count(db, "llm_budget_reservations") == 3 and count(db, "llm_usage_ledger") == 3

    # ---------------------------------------------------------------- 14. diagnostics() and budget_report.py
    code, out, err = run(["--json"], environment(db, "ENFORCE"))
    data = json.loads(out)
    assert (code, err, data["exit_code"]) == (0, "", 0)
    assert data["state"]["mode"] == "ENFORCE" and data["state"]["ready"] is True and data["state"]["reasons"] == []
    assert data["orphans"]["reservations"] == 3 and data["orphans"]["orphans"] == 0  # every reservation was settled
    assert data["anomalies"] == [] and data["warnings"] == []  # a rehearsal that ends with a clean report
    assert_clean(out)
    code, text_out, _ = run([], environment(db, "ENFORCE"))
    assert code == 0 and "ENFORCE" in text_out
    assert guard_connections(db) == 0  # no connection is left behind by any start, stop or report
