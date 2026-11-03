"""The deploy preflight's budget check against a production-shaped database (M11-4 S11, ADR-023 P-1, §3.6).

The unit tests of `test_deploy_preflight.py` stub the database. Here the check is the real one: `build_budget_guard(start=False)`
over a freshly provisioned `production` database and its **real runtime role**, with the price registered by the real
`04_register_price.sql` run as the owner. What is pinned:

    the same refusals   a model with no price, or a price without its attestation, stops the production start with the
                        message of the start itself — and the preflight reports exactly that;
    no side effect      the preflight writes no epoch, leaves no connection behind, and a database it cannot use is a failed
                        check that names the cause and never the address, the role or the password;
    the same acceptance a database the preflight accepts is one the start accepts (and the start then writes its epoch).

Test values only; nothing here is a production value.
"""

from __future__ import annotations

import secrets
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import text

from dask.composition_root.wiring import build_budget_guard
from tests_app.pg_support import requires_postgres
from tests_app.test_deploy_preflight import preflight  # noqa: F401 - the script, loaded as a module
from tests_app.test_postgres_production_guard import (  # noqa: F401 - fixtures are used by name
    ATTESTATION,
    PRICE_VALUES,
    _production_settings,
    cluster,
    requires_psql,
)

pytestmark = [requires_postgres, requires_psql]

BUDGET = dict(
    usage_ledger_enabled=True,
    budget_guard_mode="SHADOW",
    budget_monthly_krw=Decimal(5000),
    budget_krw_per_usd_ceiling=Decimal(1500),  # (test values: not a decision of the G-1 probe)
    budget_unknown_call_penalty_usd=Decimal("0.05"),
    budget_service_tier_policy="PINNED_DEFAULT",
)


def fresh_model(label: str) -> str:
    """The cluster is shared by the module and a price row cannot be registered twice: one model per test."""
    return f"pf-{label}-{secrets.token_hex(3)}"


def register(cluster, model: str, *, attested: bool = True):
    checked = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    values = {**PRICE_VALUES, "effective_from": "2026-01-01T00:00:00+09:00", "source_checked_at": checked}
    if attested:
        values.update({**ATTESTATION, "assumption_checked_at": checked})
    done = cluster.psql("04_register_price.sql", as_user=cluster.migrator, model=model, **values)
    assert done.returncode == 0, done.stderr


def counts(cluster) -> tuple[int, int]:
    engine = cluster.engine(cluster.runtime)
    try:
        with engine.connect() as connection:
            epochs = connection.execute(text("SELECT count(*) FROM llm_budget_epochs")).scalar_one()
            held = connection.execute(
                text("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'dask-budget-guard'")
            ).scalar_one()
            return epochs, held
    finally:
        engine.dispose()


def settings_for(cluster, model: str, mode: str = "SHADOW", user: str | None = None):
    return _production_settings(
        cluster, user or cluster.runtime, **{**BUDGET, "generation_model": model, "budget_guard_mode": mode}
    )


def test_a_model_without_a_price_stops_the_production_start_and_the_preflight_writes_nothing(cluster) -> None:
    epochs, _ = counts(cluster)
    settings = settings_for(cluster, fresh_model("noprice"))

    with pytest.raises(ValueError, match=r"production start refused.*PRICE_MISSING.*04_register_price\.sql") as via_preflight:
        build_budget_guard(settings, start=False)
    assert counts(cluster) == (epochs, 0)  # the preflight recorded nothing and held nothing open
    with pytest.raises(ValueError, match=r"production start refused.*PRICE_MISSING.*04_register_price\.sql") as via_start:
        build_budget_guard(settings)

    assert str(via_preflight.value) == str(via_start.value)  # one rule, one message
    # (the start itself does record its epoch before it reads the readiness: one more reason to refuse in the preflight,
    # which the unit under `ExecStartPre` does first, so a refused deployment does not write one epoch per restart)
    assert counts(cluster) == (epochs + 1, 0)
    assert cluster.database not in str(via_preflight.value) and cluster.runtime not in str(via_preflight.value)


def test_a_price_without_its_attestation_is_the_same_refusal_in_the_preflight_and_the_start(cluster) -> None:
    model = fresh_model("unattested")
    register(cluster, model, attested=False)
    settings = settings_for(cluster, model)

    with pytest.raises(ValueError, match=r"ASSUMPTION_UNVERIFIED") as via_preflight:
        build_budget_guard(settings, start=False)
    with pytest.raises(ValueError, match=r"ASSUMPTION_UNVERIFIED") as via_start:
        build_budget_guard(settings)
    assert str(via_preflight.value) == str(via_start.value)


@pytest.mark.parametrize("mode", ["SHADOW", "ENFORCE"])
def test_a_prepared_database_is_accepted_by_the_preflight_without_an_epoch_and_then_by_the_start(cluster, mode) -> None:
    model = fresh_model(mode.lower())
    register(cluster, model)
    epochs, _ = counts(cluster)

    probe = build_budget_guard(settings_for(cluster, model, mode), start=False)
    assert probe is not None
    assert probe.guard.readiness().mode.value == mode  # the guard it rehearses is the one the settings name
    probe.close()
    assert counts(cluster) == (epochs, 0)  # nothing recorded, nothing held open

    started = build_budget_guard(settings_for(cluster, model, mode))  # and the same settings start
    try:
        assert counts(cluster)[0] == epochs + 1
    finally:
        started.close()
    assert counts(cluster)[1] == 0


@pytest.mark.parametrize("who", ["migrator", "superuser"])
def test_the_preflight_refuses_a_role_the_service_would_refuse(cluster, who) -> None:
    model = fresh_model(who)
    register(cluster, model)
    user = cluster.migrator if who == "migrator" else cluster.superuser.url.username
    with pytest.raises(Exception) as refused:
        build_budget_guard(settings_for(cluster, model, user=user), start=False)
    assert cluster.database not in str(refused.value) and "password" not in str(refused.value).lower()
    assert counts(cluster)[1] == 0


def test_the_whole_preflight_check_reports_the_database_failure_and_the_gate(cluster, tmp_path, monkeypatch) -> None:
    """The check as `run_preflight` records it, with its default probe (not a stub)."""
    model = fresh_model("whole")
    env = {
        "DASK_ENVIRONMENT": "production",
        "DASK_ADMIN_BEARER_SECRET": "A" * 43,
        "DASK_CORS_ALLOW_ORIGINS": "https://app.example.test",
        "DASK_CONVERSATION_STORE": "postgres",
        "DASK_DATABASE_URL": cluster.url(cluster.runtime),
        "DASK_USAGE_LEDGER_ENABLED": "true",
        "DASK_GENERATION_MODEL": model,  # nothing is registered for it yet
        "DASK_BUDGET_GUARD_MODE": "SHADOW",
        "DASK_BUDGET_MONTHLY_KRW": "5000",
        "DASK_BUDGET_KRW_PER_USD_CEILING": "1500",
        "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD": "0.05",
        "DASK_BUDGET_SERVICE_TIER_POLICY": "PINNED_DEFAULT",
    }
    check = _only_the_budget_check(preflight, env)
    assert not check.passed
    assert "PRICE_MISSING" in check.detail and "G-1" in check.detail and "G-2" in check.detail
    assert cluster.runtime not in check.detail and cluster.database not in check.detail
    assert counts(cluster)[1] == 0

    register(cluster, model)
    check = _only_the_budget_check(preflight, env)
    assert check.passed, check.detail
    assert "no epoch recorded" in check.detail


def _only_the_budget_check(module, env):
    """Run the preflight with everything else stubbed out; return just the budget check."""
    import subprocess
    from types import SimpleNamespace

    checks = module.run_preflight(
        env,
        python_version=(3, 12),
        run_command=lambda command, **_: subprocess.CompletedProcess(command, 1, b"", b""),
        import_module=lambda _name: SimpleNamespace(),
        corpus_loader=lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("not under test")),
        snapshot_resolver=lambda *_a, **_k: "",
    )
    [check] = [c for c in checks if c.component == "monthly budget guard"]
    return check
