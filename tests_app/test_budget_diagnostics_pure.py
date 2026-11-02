"""The diagnostics' own logic without a database (M11-4 S10, ADR-023 §3.8): classes, causes, amounts, signals, JSON,
and how a failure is named. What reads the rows is `test_postgres_budget_diagnostics.py`; what prints is
`test_budget_report_cli.py`.
"""

from __future__ import annotations

import dataclasses
import importlib.util
import json
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.persistence.postgres_budget_diagnostics import (
    ANOMALY_EXIT_CODE,
    ORPHAN_WARN_RATIO,
    WARNING_EXIT_CODE,
    BudgetSection,
    CoverageSection,
    ModelSection,
    OrphanClass,
    OrphanSection,
    ReconciliationSection,
    ReservationFacts,
    SpendSection,
    StateSection,
    classify_reservation,
    derive_signals,
    jsonable,
    summarize_orphans,
)

UTC = timezone.utc
NOW = datetime(2026, 10, 10, 4, 0, tzinfo=UTC)
TTL = timedelta(seconds=90)
LONG_AGO = NOW - timedelta(hours=3)
RATE = Decimal(1500)


def row(**over) -> ReservationFacts:
    fields = dict(
        reserved_at=LONG_AGO, purpose="GENERATION", model="m", reserved_usd=Decimal("0.037806"), has_ledger=False,
        usage_status=None, outcome=None, settled=False, unknown_reason=None, call_id="a" * 32,
    )
    fields.update(over)
    return ReservationFacts(**fields)


def classify(r, *, starts=()):
    return classify_reservation(r, now=NOW, ttl=TTL, epoch_starts=starts)


# --------------------------------------------------------------------------------- the classes


def test_a_reservation_the_ledger_prices_is_settled_whatever_its_age() -> None:
    assert classify(row(has_ledger=True, settled=True, usage_status="REPORTED", outcome="SUCCEEDED")) == (
        OrphanClass.SETTLED, None,
    )


@pytest.mark.parametrize(
    ("age", "expected"),
    [
        (timedelta(0), OrphanClass.IN_FLIGHT),
        (TTL - timedelta(microseconds=1), OrphanClass.IN_FLIGHT),
        (TTL, OrphanClass.IN_FLIGHT),  # exactly the provider's wait is still in flight (closed)
        (TTL + timedelta(microseconds=1), OrphanClass.ORPHAN),
        (timedelta(days=3), OrphanClass.ORPHAN),
    ],
)
def test_the_in_flight_boundary_is_the_providers_wait_inclusive(age, expected) -> None:
    assert classify(row(reserved_at=NOW - age))[0] is expected


def test_a_reservation_dated_after_now_is_in_flight_not_a_negative_age() -> None:
    assert classify(row(reserved_at=NOW + timedelta(seconds=5)))[0] is OrphanClass.IN_FLIGHT


@pytest.mark.parametrize(
    ("facts", "cause"),
    [
        (dict(has_ledger=True, usage_status="NO_RESPONSE", outcome="FAILED"), "LEDGER_NO_RESPONSE_FAILED"),
        (dict(has_ledger=True, usage_status="NO_RESPONSE", outcome="SUCCEEDED"), "LEDGER_NO_RESPONSE_SUCCEEDED"),
        (dict(has_ledger=True, usage_status="UNAVAILABLE", outcome="SUCCEEDED"), "LEDGER_USAGE_UNAVAILABLE"),
        (dict(has_ledger=True, usage_status="UNAVAILABLE", outcome="FAILED"), "LEDGER_USAGE_UNAVAILABLE"),
        (dict(has_ledger=True, usage_status="REPORTED", unknown_reason="PRICE_MISSING"), "LEDGER_UNPRICEABLE:PRICE_MISSING"),
        (dict(has_ledger=True, usage_status="REPORTED", unknown_reason="MODEL_UNKNOWN"), "LEDGER_UNPRICEABLE:MODEL_UNKNOWN"),
        (dict(has_ledger=True, usage_status="REPORTED", unknown_reason="CACHED_UNKNOWN"), "LEDGER_UNPRICEABLE:CACHED_UNKNOWN"),
        (dict(has_ledger=True, usage_status="REPORTED"), "LEDGER_UNPRICEABLE:UNKNOWN"),
    ],
)
def test_every_cause_with_a_ledger_row_is_read_from_the_row(facts, cause) -> None:
    assert classify(row(**facts)) == (OrphanClass.ORPHAN, cause)


def test_a_missing_ledger_row_is_after_a_restart_only_when_a_later_epoch_exists() -> None:
    reserved = LONG_AGO
    assert classify(row(), starts=[reserved - timedelta(days=1)]) == (OrphanClass.ORPHAN, "NO_ROW_SAME_EPOCH")
    assert classify(row(), starts=[reserved]) == (OrphanClass.ORPHAN, "NO_ROW_SAME_EPOCH")  # the very epoch it was made in
    assert classify(row(), starts=[reserved + timedelta(microseconds=1)]) == (OrphanClass.ORPHAN, "NO_ROW_AFTER_RESTART")
    assert classify(row(), starts=[]) == (OrphanClass.ORPHAN, "NO_ROW_SAME_EPOCH")


@pytest.mark.parametrize(
    "facts",
    [
        dict(has_ledger=True, usage_status="NO_RESPONSE", outcome="FAILED"),
        dict(has_ledger=True, usage_status="UNAVAILABLE", outcome="SUCCEEDED"),
        dict(has_ledger=True, usage_status="REPORTED", unknown_reason="PRICE_MISSING"),
    ],
)
def test_a_call_the_ledger_has_already_answered_is_never_in_flight_however_new_it_is(facts) -> None:
    # It ended (its ledger row says how); what is left unsettled about it is an orphan from the first second.
    klass, cause = classify(row(reserved_at=NOW, **facts))
    assert klass is OrphanClass.ORPHAN and cause is not None and cause.startswith("LEDGER_")


def test_a_reservation_cannot_be_settled_without_a_ledger_row() -> None:
    with pytest.raises(ValueError, match="without a ledger row"):
        row(settled=True, has_ledger=False)


def test_a_late_ledger_row_is_not_an_orphan_cause_it_settles() -> None:
    assert classify(row(has_ledger=True, settled=True, usage_status="REPORTED"))[0] is OrphanClass.SETTLED


# ------------------------------------------------------------------------------------ the sums


def summary(rows, **over):
    base = dict(now=NOW, ttl=TTL, epoch_starts=[LONG_AGO - timedelta(days=1)], krw_per_usd=RATE, limit_krw=Decimal(4500))
    base.update(over)
    return summarize_orphans(rows, **base)


def test_amounts_are_the_reserved_amounts_of_what_is_unsettled_and_add_up() -> None:
    rows = [
        row(has_ledger=True, settled=True, usage_status="REPORTED"),
        row(reserved_at=NOW),  # in flight
        row(),  # orphan, no row
        row(has_ledger=True, usage_status="NO_RESPONSE", outcome="FAILED", reserved_usd=Decimal("0.1")),
    ]
    section = summary(rows)

    assert (section.reservations, section.settled, section.in_flight, section.orphans) == (4, 1, 1, 2)
    assert section.unsettled_usd == Decimal("0.037806") + Decimal("0.037806") + Decimal("0.1")  # in flight + orphans
    assert section.orphan_usd == Decimal("0.037806") + Decimal("0.1")
    assert sum(entry["usd"] for entry in section.by_cause.values()) == section.orphan_usd
    assert sum(entry["count"] for entry in section.by_cause.values()) == section.orphans
    assert section.orphan_krw == (section.orphan_usd * RATE).quantize(Decimal("0.01"))
    assert section.orphan_ratio == Decimal(2) / Decimal(4)


def test_the_percentage_of_the_limit_and_the_krw_figure_round_up_never_down() -> None:
    section = summary([row(reserved_usd=Decimal("0.0000001"))], limit_krw=Decimal(3))
    assert section.orphan_krw == Decimal("0.01")  # 0.00015 KRW is shown as a cent, not as nothing
    assert section.orphan_percent_of_limit == Decimal("0.33")


def test_an_empty_month_has_no_ratio_and_no_oldest() -> None:
    section = summary([])
    assert (section.reservations, section.orphan_ratio, section.oldest_orphan_age_seconds) == (0, None, None)
    assert section.orphan_usd == 0 and section.by_cause == {} and section.orphan_percent_of_limit == Decimal("0.00")


def test_a_zero_limit_has_no_percentage() -> None:
    assert summary([row()], limit_krw=Decimal(0)).orphan_percent_of_limit is None


def test_the_oldest_orphan_is_the_oldest_and_whole_seconds() -> None:
    rows = [row(reserved_at=NOW - timedelta(hours=1)), row(reserved_at=NOW - timedelta(days=2, seconds=7.9))]
    assert summary(rows).oldest_orphan_age_seconds == 2 * 86400 + 7


def test_distributions_by_purpose_and_model_count_orphans_only() -> None:
    rows = [row(purpose="GENERATION", model="a"), row(purpose="CONTEXTUALIZE", model="a"), row(purpose="GENERATION", model="b"),
            row(has_ledger=True, settled=True, purpose="GENERATION", model="a")]
    section = summary(rows)
    assert section.by_purpose == {"CONTEXTUALIZE": 1, "GENERATION": 2} and section.by_model == {"a": 2, "b": 1}


def test_the_journal_is_matched_by_call_id_and_the_ids_are_only_counted() -> None:
    rows = [row(call_id="1" * 32), row(call_id="2" * 32), row(call_id="3" * 32, reserved_at=NOW)]  # the last is in flight
    section = summary(rows, journal_call_ids=frozenset({"1" * 32, "3" * 32, "9" * 32}))
    assert (section.journal_ids_given, section.orphans_in_journal) == (3, 1)  # an in-flight call is not an orphan
    text = json.dumps(jsonable(section))
    assert "1" * 32 not in text and "2" * 32 not in text  # no call id ever leaves


def test_without_a_journal_the_journal_fields_are_none_not_zero() -> None:
    section = summary([row()])
    assert (section.journal_ids_given, section.orphans_in_journal) == (None, None)


def test_the_call_id_is_not_part_of_the_reservations_representation() -> None:
    assert "a" * 32 not in repr(row())
    assert "call_id" not in json.dumps(jsonable(row()))


# -------------------------------------------------------------------------------------- signals


def sections(**over):
    state = StateSection("ENFORCE", "ENFORCE", True, (), (), (), True, ("CORE",), "ENFORCE ready=true", "m")
    spend = SpendSection(Decimal(1), Decimal(0), Decimal(0), Decimal(1), 3, 0, Decimal(1), Decimal(0), Decimal(0), {}, True, False)
    orphans = summary([])
    reconciliation = ReconciliationSection(NOW, 0, "OK", 10, 14, NOW, NOW, 100)
    coverage = CoverageSection(NOW, True, False, False, 0, NOW)
    budget = BudgetSection(
        monthly_budget_krw=Decimal(5000), usable_ratio=Decimal("0.9"), usable_limit_krw=Decimal(4500), krw_per_usd_ceiling=Decimal(1500),
        registered_krw_per_usd=None, effective_krw_per_usd=Decimal(1500), usable_limit_usd=Decimal(3), spent_usd=Decimal(1),
        spent_krw=Decimal(1500), remaining_usd=Decimal(2), remaining_krw=Decimal(3000), percent_of_limit=Decimal("33.33"),
        exhausted=False, low_headroom=False,
    )
    values = dict(state=state, spend=spend, orphans=orphans, reconciliation=reconciliation, coverage=coverage, models=(), budget=budget)
    values.update(over)
    return values


def model(**over) -> ModelSection:
    fields = dict(
        model="m", guard_model=True, price_id="p", price_effective_from=NOW, price_checked_at=NOW, price_age_days=Decimal(0),
        price_stale=False, attested=True, assumption_set="s", service_tier_policy="PINNED_DEFAULT", regional_processing="NONE",
        assumption_checked_at=NOW, assumption_age_days=Decimal(0), assumption_stale=False, violated_invariants=(), ready=True,
        reasons=(),
    )
    fields.update(over)
    return ModelSection(**fields)


def test_nothing_to_report_is_exit_zero() -> None:
    anomalies, warnings = derive_signals(**sections())
    assert (anomalies, warnings) == ((), ())


def test_each_anomaly_is_named_and_each_is_exit_twenty() -> None:
    cases = {
        "BYPASS_SUSPECTED": dict(coverage=CoverageSection(NOW, True, False, True, 2, NOW)),
        "EXTERNAL_EXCEEDS_INTERNAL": dict(spend=dataclasses.replace(sections()["spend"], external_exceeds_internal=True)),
        "ACTUAL_EXCEEDS_RESERVED": dict(spend=dataclasses.replace(sections()["spend"], overruns=1)),
        "SPEND_BREAKDOWN_MISMATCH": dict(spend=dataclasses.replace(sections()["spend"], internal_matches=False)),
        "INVARIANT_VIOLATED:m:I3": dict(models=(model(violated_invariants=("I3_SERVICE_TIER_NOT_VERIFIED",)),)),
        "LEDGER_NO_RESPONSE_SUCCEEDED": dict(
            orphans=dataclasses.replace(summary([]), by_cause={"LEDGER_NO_RESPONSE_SUCCEEDED": {"count": 1, "usd": Decimal(1)}})
        ),
    }
    for name, over in cases.items():
        anomalies, _ = derive_signals(**sections(**over))
        assert name in anomalies, name


def test_each_warning_is_named() -> None:
    base = sections()
    cases = {
        "RECONCILIATION_DUE": dict(reconciliation=dataclasses.replace(base["reconciliation"], status="DUE")),
        "RECONCILIATION_STALE": dict(reconciliation=dataclasses.replace(base["reconciliation"], status="STALE")),
        "LOW_HEADROOM": dict(budget=dataclasses.replace(base["budget"], low_headroom=True)),
        "BUDGET_EXHAUSTED": dict(budget=dataclasses.replace(base["budget"], exhausted=True)),
        "SHADOW_EXPIRED_UNCONFIRMED": dict(state=dataclasses.replace(base["state"], state="SHADOW_EXPIRED")),
    }
    for name, over in cases.items():
        _, warnings = derive_signals(**sections(**over))
        assert name in warnings, name


@pytest.mark.parametrize(
    ("orphans", "total", "warned"),
    [(0, 20, False), (1, 25, False), (1, 21, False), (1, 20, True), (2, 20, True), (20, 20, True)],
)
def test_the_orphan_warning_starts_at_exactly_five_percent(orphans, total, warned) -> None:
    rows = [row() for _ in range(orphans)] + [row(has_ledger=True, settled=True) for _ in range(total - orphans)]
    _, warnings = derive_signals(**sections(orphans=summary(rows)))
    assert ("ORPHAN_RATIO_HIGH" in warnings) is warned
    assert ORPHAN_WARN_RATIO == Decimal("0.05")


def test_not_ready_is_a_state_not_an_anomaly_and_not_a_warning() -> None:
    state = StateSection("ENFORCE", "ENFORCE", False, ("COVERAGE_GAP",), ("COVERAGE_GAP",), (), True, ("CORE",), "ENFORCE ready=false NOT READY blocking=COVERAGE_GAP", "m")
    assert derive_signals(**sections(state=state)) == ((), ())


def test_the_exit_code_is_the_worst_signal() -> None:
    from dask.infrastructure.persistence.postgres_budget_diagnostics import Diagnostics

    def diag(anomalies, warnings):
        placeholder = None
        return Diagnostics(1, NOW, "2026-10", NOW, NOW, True, *([placeholder] * 10), anomalies, warnings)

    assert diag((), ()).exit_code == 0
    assert diag((), ("LOW_HEADROOM",)).exit_code == WARNING_EXIT_CODE == 10
    assert diag(("BYPASS_SUSPECTED",), ()).exit_code == ANOMALY_EXIT_CODE == 20
    assert diag(("BYPASS_SUSPECTED",), ("LOW_HEADROOM",)).exit_code == 20


# ----------------------------------------------------------------------------------------- JSON


def test_money_and_rates_are_strings_times_are_utc_iso_and_nothing_is_a_float() -> None:
    kst = timezone(timedelta(hours=9))
    data = jsonable(
        {"usd": Decimal("0.0378060000"), "at": datetime(2026, 10, 10, 13, 0, tzinfo=kst), "tuple": (Decimal(1), "x"),
         "set": frozenset({"b", "a"}), "none": None, "flag": True, "n": 3}
    )
    assert data == {"usd": "0.0378060000", "at": "2026-10-10T04:00:00Z", "tuple": ["1", "x"], "set": ["a", "b"], "none": None, "flag": True, "n": 3}
    assert json.loads(json.dumps(data)) == data
    assert not any(isinstance(v, float) for v in data.values())


def test_a_large_exact_decimal_survives_unrounded() -> None:
    assert jsonable(Decimal("12345678901234567890.0123456789")) == "12345678901234567890.0123456789"


# ------------------------------------------------------------------------ how a failure is named


@pytest.fixture(scope="module")
def cli():
    path = Path(__file__).resolve().parents[1] / "scripts" / "budget_report.py"
    spec = importlib.util.spec_from_file_location("budget_report_pure", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class Orig(Exception):
    def __init__(self, sqlstate=None, text="postgresql://user:pw-SECRET@10.0.0.9/dask refused"):
        super().__init__(text)
        self.sqlstate = sqlstate


class DriverError(Exception):
    def __init__(self, sqlstate=None, name="OperationalError"):
        super().__init__("(psycopg.OperationalError) connection to server at 10.0.0.9 failed: password=pw-SECRET")
        self.orig = Orig(sqlstate)
        self.__class__ = type(name, (DriverError,), {})


@pytest.mark.parametrize(
    ("sqlstate", "name", "kind", "code"),
    [
        ("42501", "ProgrammingError", "PERMISSION_DENIED", 41),
        ("57014", "OperationalError", "TIMEOUT", 43),
        ("55P03", "OperationalError", "TIMEOUT", 43),
        ("08006", "OperationalError", "DATABASE_UNAVAILABLE", 40),
        ("28P01", "OperationalError", "DATABASE_UNAVAILABLE", 40),
        (None, "OperationalError", "DATABASE_UNAVAILABLE", 40),
        (None, "TimeoutError", "TIMEOUT", 43),
        ("22012", "DataError", "INTERNAL_ERROR", 50),
    ],
)
def test_a_driver_failure_is_named_by_its_state_and_class_and_its_text_is_never_used(cli, sqlstate, name, kind, code) -> None:
    failure = cli.classify_failure(DriverError(sqlstate, name))
    assert (failure.kind, failure.code) == (kind, code)
    for secret in ("pw-SECRET", "10.0.0.9", "postgresql://", "password"):
        assert secret not in failure.message


@pytest.mark.parametrize(
    ("message", "kind"),
    [
        ("conversation store error: OperationalError; the conversation database is unreachable or refused the start-up check (verify …)", "DATABASE_UNAVAILABLE"),
        ("conversation store error: ProgrammingError (SQLSTATE 42501); the conversation database is unreachable or refused …", "PERMISSION_DENIED"),
        ("conversation store error: QueryCanceled (SQLSTATE 57014); the conversation database is unreachable or refused …", "TIMEOUT"),
        ("database carries no 'dask.environment' marker, so it is not declared as a 'test' database", "DATABASE_MISMATCH"),
        ("database schema revision is not the one this release supports", "DATABASE_MISMATCH"),
    ],
)
def test_a_start_up_check_failure_is_told_apart_by_what_it_says_of_itself(cli, message, kind) -> None:
    assert cli.classify_failure(SystemFailure(FailedComponent.DATABASE, message)).kind == kind


def test_a_settings_error_is_config_invalid_with_urls_and_credentials_redacted(cli) -> None:
    failure = cli.classify_failure(ValueError("database_url postgresql+psycopg://u:pw-SECRET@h/db is bad; password=pw-SECRET"))
    assert (failure.kind, failure.code) == ("CONFIG_INVALID", 30)
    assert "pw-SECRET" not in failure.message and "postgresql+psycopg://" not in failure.message


def test_anything_else_is_internal_error_by_class_name_only(cli) -> None:
    failure = cli.classify_failure(RuntimeError("secret-xyz postgresql://u:pw@h/db"))
    assert (failure.kind, failure.code, failure.message) == ("INTERNAL_ERROR", 50, "unexpected failure (RuntimeError)")


def test_redact_takes_out_urls_and_credential_looking_pairs(cli) -> None:
    text = "failed on postgresql+psycopg://u:p@h:5/d with token=abc API_KEY: sk-123 and password = hunter2"
    redacted = cli.redact(text)
    for secret in ("u:p@h", "abc", "sk-123", "hunter2", "postgresql+psycopg://"):
        assert secret not in redacted


def test_the_failure_codes_are_distinct_and_documented(cli) -> None:
    kinds = {"CONFIG_INVALID": 30, "GUARD_OFF": 31, "DATABASE_UNAVAILABLE": 40, "PERMISSION_DENIED": 41,
             "DATABASE_MISMATCH": 42, "TIMEOUT": 43, "INTERNAL_ERROR": 50}
    assert len(set(kinds.values())) == len(kinds)
    assert {20, 10, 11, 2}.isdisjoint(kinds.values())
    docstring = cli.__doc__
    for kind, code in kinds.items():
        assert f"{code}" in docstring and kind in docstring


def test_the_journal_reader_reads_hex_ids_only_and_refuses_what_it_cannot_read(cli, tmp_path) -> None:
    file = tmp_path / "journal.txt"
    file.write_text(
        'Oct 10 llm usage ledger write failed call_id=' + "a" * 32 + " x\n" + "b" * 32 + "c" + " (33 hex: not an id)\n"
        + "0123456789abcdef" * 2 + " and " + "A" * 32 + " uppercase is not one\n"
    )
    assert cli.read_journal_call_ids(str(file)) == frozenset({"a" * 32, "0123456789abcdef" * 2})
    with pytest.raises(cli.Failure) as missing:
        cli.read_journal_call_ids(str(tmp_path / "nope"))
    assert missing.value.code == 2 and str(tmp_path) not in missing.value.message
    big = tmp_path / "big.txt"
    big.write_bytes(b"x")
    cli.JOURNAL_MAX_BYTES, original = 0, cli.JOURNAL_MAX_BYTES
    try:
        with pytest.raises(cli.Failure) as large:
            cli.read_journal_call_ids(str(big))
        assert large.value.code == 2
    finally:
        cli.JOURNAL_MAX_BYTES = original


# =============================================================== the source itself, and the tool as a process

import ast  # noqa: E402
import re  # noqa: E402
import subprocess  # noqa: E402

import dask.infrastructure.persistence.postgres_budget_guard as guard_module  # noqa: E402

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "budget_report.py"


def test_the_tool_and_the_diagnostics_hold_no_write_statement_and_no_provider() -> None:
    sources = {
        "script": SCRIPT.read_text(),
        "diagnostics": (SCRIPT.parents[1] / "src/dask/infrastructure/persistence/postgres_budget_diagnostics.py").read_text(),
    }
    for name, source in sources.items():
        assert not re.search(r"(?i)\b(insert\s+into|update\s+\w+\s+set|delete\s+from|truncate|drop\s+table|create\s+table)\b", source), name
        for node in ast.walk(ast.parse(source)):
            names = (
                [a.name for a in node.names] if isinstance(node, ast.Import)
                else [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            )
            assert not any(n == "openai" or n.startswith("openai.") for n in names), name
        assert "OPENAI_API_KEY" not in source, name


def test_every_statement_diagnostics_adds_is_a_select_or_the_read_only_marker() -> None:
    for name in ("_DIAG_RESERVATIONS", "_DIAG_UNRESERVED_ROWS", "_DIAG_EPOCHS", "_READ_ONLY"):
        statement = str(getattr(guard_module, name)).strip().upper()
        assert statement.startswith("SELECT") or statement == "SET TRANSACTION READ ONLY", name


def test_the_script_runs_as_a_process_and_names_a_missing_guard_without_a_database() -> None:
    env = {"PATH": "/usr/bin:/bin", "HOME": "/nonexistent"}
    done = subprocess.run([sys.executable, str(SCRIPT)], capture_output=True, text=True, env=env, timeout=60, check=False)
    assert done.returncode == 31 and "GUARD_OFF" in done.stderr and done.stdout == ""


def test_the_script_help_runs_as_a_process() -> None:
    done = subprocess.run(
        [sys.executable, str(SCRIPT), "--help"], capture_output=True, text=True, timeout=60, check=False,
        env={"PATH": "/usr/bin:/bin"},
    )
    assert done.returncode == 0 and "--readiness" in done.stdout and "Exit codes" in done.stdout
