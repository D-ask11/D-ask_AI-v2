"""The budget guard's settings (M11-4 S9, ADR-023): what is required, what has no default, and what refuses to start.

No database here: `Settings` is validated as code, and `load_settings` reads a mapping. What is pinned:

    OFF         the default; nothing is required, nothing is read, `Settings()` is what it was;
    SHADOW /    every value the guard cannot be safe without must be stated — the model, the ledger, the
    ENFORCE     PostgreSQL store, the exchange-rate ceiling, the unpriced-call penalty, and the declaration of the
                adapter's service-tier policy. None of the last three has a default, and each missing one is
                named in the refusal (a variable, never a value);
    production  states its monthly budget too; outside it the ADR's 5,000 KRW applies;
    the tier    `PROJECT_ATTESTED_DEFAULT` is a person's dated statement with evidence (all three values), not a
                switch; `PINNED_DEFAULT` carries none;
    the loader  parses decimals and instants strictly, an explicitly empty variable clears, and a malformed value
                is refused at start-up rather than mid-request.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from dask.budget import BudgetConfig
from dask.composition_root.config import (
    BUDGET_GUARD_MODES,
    DEFAULT_BUDGET_MONTHLY_KRW,
    DEFAULT_BUDGET_USABLE_RATIO,
    Settings,
    load_settings,
)

UTC = timezone.utc
DATABASE_URL = "postgresql+psycopg://dask_app:s3cret-pw@127.0.0.1:5433/dask"

# Everything a SHADOW / ENFORCE guard needs, outside production (where a monthly budget is stated too).
BASE = dict(
    environment="test",
    generation_model="gpt-test-model",
    usage_ledger_enabled=True,
    conversation_store="postgres",
    database_url=DATABASE_URL,
    budget_guard_mode="ENFORCE",
    budget_krw_per_usd_ceiling=Decimal(1500),
    budget_unknown_call_penalty_usd=Decimal("0.05"),
    budget_service_tier_policy="PINNED_DEFAULT",
)


def guarded(**over) -> Settings:
    return Settings(**{**BASE, **over})


# ------------------------------------------------------------------------------------------- OFF


def test_the_guard_is_off_by_default_and_nothing_about_it_is_required_or_decided() -> None:
    settings = Settings()
    assert settings.budget_guard_mode == "OFF"
    assert settings.budget_krw_per_usd_ceiling is None  # no default: nobody has confirmed a rate
    assert settings.budget_unknown_call_penalty_usd is None  # ... nor a penalty
    assert settings.budget_service_tier_policy is None  # ... nor how the standard tier is reached
    assert settings.budget_monthly_krw is None and settings.budget_usable_ratio == DEFAULT_BUDGET_USABLE_RATIO
    assert load_settings({}) == settings


def test_off_has_no_budget_configuration_to_build() -> None:
    with pytest.raises(ValueError, match="OFF"):
        Settings().budget_config()


def test_off_tolerates_values_left_over_from_a_time_the_guard_was_on() -> None:
    settings = Settings(budget_guard_mode="OFF", budget_krw_per_usd_ceiling=Decimal(1500))
    assert settings.budget_guard_mode == "OFF"


@pytest.mark.parametrize("production", [False, True])
def test_off_is_a_valid_setting_everywhere_the_refusal_for_production_is_made_where_a_provider_is_connected(production) -> None:
    # (`require_budget_guard_for_serving` is tested with the wiring; Settings alone does not know a provider is connected.)
    Settings(environment="production" if production else "local", admin_bearer_secret="A" * 43,
             cors_allow_origins=("https://example.org",))


# ------------------------------------------------------------------------- SHADOW / ENFORCE


@pytest.mark.parametrize("mode", ["SHADOW", "ENFORCE"])
def test_a_complete_configuration_is_accepted_in_both_modes(mode) -> None:
    settings = guarded(budget_guard_mode=mode)
    config = settings.budget_config()
    assert isinstance(config, BudgetConfig)
    assert config.max_output_tokens == settings.generation_max_output_tokens  # the reservation assumes the adapter's whole cap
    assert config.monthly_budget_krw == DEFAULT_BUDGET_MONTHLY_KRW == Decimal(5000)  # the ADR's budget outside production
    assert (config.krw_per_usd_ceiling, config.unknown_call_penalty_usd) == (Decimal(1500), Decimal("0.05"))
    assert config.usable_ratio == Decimal("0.9")


@pytest.mark.parametrize(
    ("field", "value", "named"),
    [
        ("generation_model", None, "DASK_GENERATION_MODEL"),
        ("usage_ledger_enabled", False, "DASK_USAGE_LEDGER_ENABLED"),
        ("budget_krw_per_usd_ceiling", None, "DASK_BUDGET_KRW_PER_USD_CEILING"),
        ("budget_unknown_call_penalty_usd", None, "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD"),
        ("budget_service_tier_policy", None, "DASK_BUDGET_SERVICE_TIER_POLICY"),
    ],
)
@pytest.mark.parametrize("mode", ["SHADOW", "ENFORCE"])
def test_each_missing_required_value_stops_the_start_and_is_named(mode, field, value, named) -> None:
    with pytest.raises(ValueError) as caught:
        guarded(budget_guard_mode=mode, **{field: value})
    message = str(caught.value)
    assert named in message and mode in message
    assert "s3cret-pw" not in message and DATABASE_URL not in message  # a variable is named, never a value


@pytest.mark.parametrize("store", [dict(conversation_store="memory"), dict(database_url=None, conversation_store="memory")])
def test_the_guard_never_falls_back_to_the_in_process_store(store) -> None:
    # (the ledger's own rule is met first when the ledger is on; either way the in-process store is refused)
    with pytest.raises(ValueError, match="conversation_store=postgres|DASK_CONVERSATION_STORE=postgres"):
        guarded(**store)
    with pytest.raises(ValueError, match="DASK_CONVERSATION_STORE=postgres"):
        guarded(usage_ledger_enabled=False, **store)  # ... and when it is the guard's rule that is the first to fail


def test_every_missing_value_is_reported_together_so_a_deployment_is_fixed_once() -> None:
    with pytest.raises(ValueError) as caught:
        Settings(budget_guard_mode="ENFORCE")
    message = str(caught.value)
    for name in (
        "DASK_GENERATION_MODEL", "DASK_USAGE_LEDGER_ENABLED", "DASK_CONVERSATION_STORE",
        "DASK_BUDGET_KRW_PER_USD_CEILING", "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD", "DASK_BUDGET_SERVICE_TIER_POLICY",
    ):
        assert name in message


@pytest.mark.parametrize("mode", ["", "on", "enforce", "Shadow", "DISABLED", "1"])
def test_a_mode_that_is_not_one_is_refused(mode) -> None:
    with pytest.raises(ValueError, match="budget_guard_mode must be one of"):
        Settings(budget_guard_mode=mode)


def test_the_modes_are_exactly_these_three() -> None:
    assert BUDGET_GUARD_MODES == ("OFF", "SHADOW", "ENFORCE")


# ------------------------------------------------------------------------------- production


def test_production_must_state_its_monthly_budget_and_other_environments_need_not() -> None:
    production = dict(
        environment="production", admin_bearer_secret="A" * 43, cors_allow_origins=("https://example.org",),
    )
    with pytest.raises(ValueError, match="DASK_BUDGET_MONTHLY_KRW"):
        guarded(**production)
    stated = guarded(**production, budget_monthly_krw=Decimal(5000))
    assert stated.budget_config().monthly_budget_krw == Decimal(5000)
    for environment in ("test", "local"):
        assert guarded(environment=environment).budget_config().monthly_budget_krw == Decimal(5000)


def test_a_stated_monthly_budget_is_used_as_stated() -> None:
    assert guarded(budget_monthly_krw=Decimal(3000)).budget_config().monthly_budget_krw == Decimal(3000)


# --------------------------------------------------------------------------------- numbers


@pytest.mark.parametrize(
    "bad",
    [
        dict(budget_krw_per_usd_ceiling=Decimal(0)),
        dict(budget_krw_per_usd_ceiling=Decimal(-1)),
        dict(budget_krw_per_usd_ceiling=Decimal("NaN")),
        dict(budget_krw_per_usd_ceiling=Decimal("Infinity")),
        dict(budget_unknown_call_penalty_usd=Decimal(0)),
        dict(budget_unknown_call_penalty_usd=Decimal("-0.01")),
        dict(budget_usable_ratio=Decimal("1.01")),
        dict(budget_usable_ratio=Decimal(0)),
        dict(budget_monthly_krw=Decimal(-1)),
        dict(budget_krw_per_usd_ceiling=1500),  # an int is not a Decimal: no silent coercion
        dict(budget_krw_per_usd_ceiling=1500.0),
    ],
)
def test_a_number_the_policy_cannot_use_is_refused_at_start_up(bad) -> None:
    with pytest.raises(ValueError):
        guarded(**bad)


def test_a_zero_monthly_budget_is_allowed_it_blocks_every_paid_call() -> None:
    assert guarded(budget_monthly_krw=Decimal(0)).budget_config().usable_limit_krw == 0


# ----------------------------------------------------------------------------- tier policy


@pytest.mark.parametrize("policy", ["UNSPECIFIED", "AUTO", "pinned_default", "", " ", "DEFAULT"])
def test_only_the_two_declarable_policies_are_accepted(policy) -> None:
    with pytest.raises(ValueError):
        guarded(budget_service_tier_policy=policy)


ATTESTATION = dict(
    budget_service_tier_policy="PROJECT_ATTESTED_DEFAULT",
    budget_tier_attestation_by="operator",
    budget_tier_attestation_checked_at=datetime(2026, 10, 1, tzinfo=UTC),
    budget_tier_attestation_evidence_urls=("https://example.org/evidence",),
)


def test_an_attested_policy_carries_the_whole_attestation() -> None:
    assert guarded(**ATTESTATION).budget_service_tier_policy == "PROJECT_ATTESTED_DEFAULT"


@pytest.mark.parametrize(
    "missing",
    ["budget_tier_attestation_by", "budget_tier_attestation_checked_at", "budget_tier_attestation_evidence_urls"],
)
def test_an_attested_policy_without_any_part_of_the_attestation_is_refused(missing) -> None:
    empty = () if missing.endswith("urls") else None
    with pytest.raises(ValueError, match="not a switch"):
        guarded(**{**ATTESTATION, missing: empty})


@pytest.mark.parametrize(
    "bad",
    [
        dict(budget_tier_attestation_checked_at=datetime(2026, 10, 1)),  # no offset
        dict(budget_tier_attestation_evidence_urls=("http://example.org/e",)),
        dict(budget_tier_attestation_evidence_urls=("https://",)),
        dict(budget_tier_attestation_evidence_urls=("https://example.org/a b",)),
        dict(budget_tier_attestation_evidence_urls=("https://example.org/e", "ftp://x")),
        dict(budget_tier_attestation_by="  "),
    ],
)
def test_a_malformed_attestation_is_refused(bad) -> None:
    with pytest.raises(ValueError):
        guarded(**{**ATTESTATION, **bad})


@pytest.mark.parametrize(
    "extra",
    [
        dict(budget_tier_attestation_by="operator"),
        dict(budget_tier_attestation_checked_at=datetime(2026, 10, 1, tzinfo=UTC)),
        dict(budget_tier_attestation_evidence_urls=("https://example.org/e",)),
    ],
)
def test_a_pinned_policy_carries_no_attestation(extra) -> None:
    with pytest.raises(ValueError, match="PROJECT_ATTESTED_DEFAULT only"):
        guarded(**extra)


# -------------------------------------------------------------------------------- the loader

ENV = {
    "DASK_ENVIRONMENT": "test",
    "DASK_GENERATION_MODEL": "gpt-test-model",
    "DASK_USAGE_LEDGER_ENABLED": "true",
    "DASK_CONVERSATION_STORE": "postgres",
    "DASK_DATABASE_URL": DATABASE_URL,
    "DASK_BUDGET_GUARD_MODE": "shadow",
    "DASK_BUDGET_KRW_PER_USD_CEILING": "1500",
    "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD": "0.05",
    "DASK_BUDGET_SERVICE_TIER_POLICY": "pinned_default",
}


def test_the_environment_is_read_into_the_settings() -> None:
    settings = load_settings(ENV)
    assert settings.budget_guard_mode == "SHADOW"  # case-insensitive, stored upper
    assert settings.budget_service_tier_policy == "PINNED_DEFAULT"
    assert settings.budget_krw_per_usd_ceiling == Decimal(1500)
    assert settings.budget_unknown_call_penalty_usd == Decimal("0.05")
    assert settings.budget_monthly_krw is None and settings.budget_usable_ratio == Decimal("0.9")


def test_decimals_are_read_exactly_not_through_a_float() -> None:
    settings = load_settings({**ENV, "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD": "0.1", "DASK_BUDGET_USABLE_RATIO": "0.85"})
    assert settings.budget_unknown_call_penalty_usd == Decimal("0.1") and settings.budget_usable_ratio == Decimal("0.85")


NUMBER_VARIABLES = [
    "DASK_BUDGET_KRW_PER_USD_CEILING", "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD", "DASK_BUDGET_MONTHLY_KRW", "DASK_BUDGET_USABLE_RATIO",
]


@pytest.mark.parametrize("name", NUMBER_VARIABLES)
@pytest.mark.parametrize("raw", ["abc", "1,5", "NaN", "inf", "-Infinity", "0x10", "1 500"])
def test_a_value_that_is_not_a_finite_number_is_refused_with_the_variable_named_and_not_the_value(name, raw) -> None:
    with pytest.raises(ValueError) as caught:
        load_settings({**ENV, name: raw})
    assert name in str(caught.value) and f"'{raw}'" not in str(caught.value)


@pytest.mark.parametrize("name", NUMBER_VARIABLES[:3])
@pytest.mark.parametrize("raw", ["1e999999999999", "1e12", "1000000000000", "0.00000000001", "1" + "0" * 40])
def test_a_number_that_is_absurdly_large_or_precise_is_refused_at_start_up(name, raw) -> None:
    with pytest.raises(ValueError, match="below 1e12"):
        load_settings({**ENV, name: raw})


def test_the_largest_number_it_accepts_is_still_accepted() -> None:
    settings = load_settings({**ENV, "DASK_BUDGET_MONTHLY_KRW": "999999999999.9999999999"})
    assert settings.budget_monthly_krw == Decimal("999999999999.9999999999")


def test_an_explicitly_empty_variable_clears_it_and_the_requirement_is_then_enforced() -> None:
    with pytest.raises(ValueError, match="DASK_BUDGET_KRW_PER_USD_CEILING"):
        load_settings({**ENV, "DASK_BUDGET_KRW_PER_USD_CEILING": ""})
    with pytest.raises(ValueError, match="DASK_BUDGET_SERVICE_TIER_POLICY"):
        load_settings({**ENV, "DASK_BUDGET_SERVICE_TIER_POLICY": ""})


def test_a_deployment_that_lost_every_budget_variable_is_off_not_half_configured() -> None:
    lost = {k: v for k, v in ENV.items() if not k.startswith("DASK_BUDGET_")}
    assert load_settings(lost).budget_guard_mode == "OFF"


def test_a_mode_set_without_the_rest_does_not_start() -> None:
    only_mode = {k: v for k, v in ENV.items() if k == "DASK_ENVIRONMENT"} | {"DASK_BUDGET_GUARD_MODE": "ENFORCE"}
    with pytest.raises(ValueError, match="missing"):
        load_settings(only_mode)


def test_the_attestation_is_read_from_the_environment() -> None:
    settings = load_settings(
        {
            **ENV,
            "DASK_BUDGET_SERVICE_TIER_POLICY": "PROJECT_ATTESTED_DEFAULT",
            "DASK_BUDGET_TIER_ATTESTATION_BY": "operator",
            "DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT": "2026-10-01T09:00:00+09:00",
            "DASK_BUDGET_TIER_ATTESTATION_EVIDENCE_URLS": "https://example.org/a, https://example.org/b",
        }
    )
    assert settings.budget_tier_attestation_checked_at == datetime(2026, 10, 1, 0, 0, tzinfo=UTC)
    assert settings.budget_tier_attestation_evidence_urls == ("https://example.org/a", "https://example.org/b")


@pytest.mark.parametrize("raw", ["2026-10-01T09:00:00", "yesterday", "2026-13-01T00:00:00+00:00"])
def test_an_attestation_time_without_an_offset_or_unreadable_is_refused(raw) -> None:
    with pytest.raises(ValueError, match="DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT"):
        load_settings(
            {
                **ENV,
                "DASK_BUDGET_SERVICE_TIER_POLICY": "PROJECT_ATTESTED_DEFAULT",
                "DASK_BUDGET_TIER_ATTESTATION_BY": "operator",
                "DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT": raw,
                "DASK_BUDGET_TIER_ATTESTATION_EVIDENCE_URLS": "https://example.org/a",
            }
        )


def test_the_production_loader_requires_the_monthly_budget_and_the_rest() -> None:
    production = {
        **ENV, "DASK_ENVIRONMENT": "production", "DASK_ADMIN_BEARER_SECRET": "A" * 43,
        "DASK_CORS_ALLOW_ORIGINS": "https://example.org",
        "DASK_DATABASE_URL": "postgresql+psycopg://dask_app@127.0.0.1:5433/dask",
    }
    with pytest.raises(ValueError, match="DASK_BUDGET_MONTHLY_KRW"):
        load_settings(production)
    assert load_settings({**production, "DASK_BUDGET_MONTHLY_KRW": "5000"}).budget_monthly_krw == Decimal(5000)


def test_the_repr_of_the_settings_never_carries_the_database_url() -> None:
    assert "s3cret-pw" not in repr(load_settings(ENV))
