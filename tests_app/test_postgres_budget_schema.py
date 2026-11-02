"""Revision 0004 — the budget guard's schema and the response-verification columns (M11-4 S4, ADR-023).

Runs against the disposable cluster of `DASK_TEST_DATABASE_URL` (`requires_postgres`); nothing here
touches an operating database or the OpenAI API. The connection is the cluster's superuser, so what
is pinned is what the *database* refuses whoever asks. The roles and grants (what the runtime role
may and may not do to these tables) are exercised with real roles in
`test_postgres_production_guard.py`; the sink that writes the verification columns, in
`test_postgres_usage_ledger.py`.

    structure     the three new tables, the ten new columns on 0003's tables, their types and
                  nullability, the indexes, the twelve append-only triggers, no seed, no sequence;
    append-only   UPDATE / DELETE / TRUNCATE refused on every new table, even for a superuser;
    constraints   each CHECK, key and foreign key, with a row that passes and rows that do not;
    precision     `NUMERIC(20,10)` rounds to nearest — which is why the caller rounds the reservation
                  *up* first (`dask.budget.round_up_usd`);
    attestation   the six price-version columns are all set or all NULL;
    verification  the ledger's four columns: a legacy row (all NULL), a response that was not
                  observed, one that was verified, one that was not;
    compatibility an upgrade from 0003 with data in it keeps every row, gives none a verdict, and the
                  ledger reader says the same thing before and after; a failed upgrade changes nothing;
    downgrade     refused while anything the guard recorded would be lost, allowed for legacy data.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from tests_app import pg_support
from tests_app.pg_support import requires_postgres

pytest.importorskip("sqlalchemy")
pytest.importorskip("psycopg")
pytest.importorskip("alembic")
from alembic import command  # noqa: E402
from alembic.config import Config  # noqa: E402
from sqlalchemy import text  # noqa: E402
from sqlalchemy.exc import DBAPIError  # noqa: E402

from dask.budget import round_up_usd  # noqa: E402
from dask.infrastructure.persistence.postgres_schema import (  # noqa: E402
    APPEND_ONLY_TABLES,
    READ_ONLY_TABLES,
    REQUIRED_TABLES,
    schema_problems,
)
from dask.infrastructure.persistence.postgres_usage_ledger import PostgresUsageLedgerReader  # noqa: E402
from dask.usage_ledger import CalendarMonth, LedgerHealthTracker  # noqa: E402

pytestmark = requires_postgres

UTC = timezone.utc
EPOCHS, RESERVATIONS, OBSERVATIONS = "llm_budget_epochs", "llm_budget_reservations", "llm_budget_observations"
NEW_TABLES = (EPOCHS, RESERVATIONS, OBSERVATIONS)
LEDGER, PRICES = "llm_usage_ledger", "llm_price_versions"
NOON = datetime(2026, 10, 12, 3, 0, tzinfo=UTC)
CHECK, NOT_NULL, FOREIGN_KEY, UNIQUE, OUT_OF_RANGE, RESTRICT = "23514", "23502", "23503", "23505", "22003", "23001"


# ------------------------------------------------------------------------------ fixtures


@pytest.fixture(scope="module")
def _engine():
    yield from pg_support.migrated_engine()


@pytest.fixture
def db(_engine):
    """A database reset to head for this test (append-only tables cannot be emptied any other way)."""
    pg_support.reset_to_head(_engine)
    return _engine


@pytest.fixture(scope="module")
def shared(_engine):
    """One database at head for the tests that only try rows (random keys; they never count rows)."""
    pg_support.reset_to_head(_engine)
    return _engine


@pytest.fixture
def restore_head(_engine):
    yield _engine
    pg_support.reset_to_head(_engine)


def alembic(engine, action, target):
    config = Config(str(pg_support.ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(pg_support.ROOT / "migrations"))
    with engine.connect() as connection:
        config.attributes["connection"] = connection
        getattr(command, action)(config, target)
        connection.commit()


# ------------------------------------------------------------------------------- helpers


def hex32() -> str:
    return uuid.uuid4().hex


def insert(engine, table, **values):
    columns = ", ".join(values)
    marks = ", ".join(
        f"CAST(:{k} AS text[])" if k == "unverified_reasons" else f":{k}" for k in values
    )
    with engine.begin() as connection:
        connection.execute(text(f"INSERT INTO {table} ({columns}) VALUES ({marks})"), values)


def refuse(engine, table, expected, **values):
    with pytest.raises(DBAPIError) as raised:
        insert(engine, table, **values)
    assert getattr(raised.value.orig, "sqlstate", None) == expected, (table, values, raised.value.orig)


def add_price(engine, *, model="model-a", start=None, **extra) -> str:
    # a price row is unique per (model, start) for a CHANGE: give each its own start unless told
    start = start or datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=uuid.uuid4().int % 10**8)
    price_id = hex32()
    insert(
        engine, PRICES, price_id=price_id, model=model, effective_from=start, input_usd_per_mtok=Decimal("0.75"),
        output_usd_per_mtok=Decimal("4.5"), source_url="https://example.org/pricing",
        source_checked_at=NOON, **extra,
    )
    return price_id


def epoch_values(**over):
    base = dict(
        epoch_id=hex32(), environment="test", schema_revision="0004", guard_mode="SHADOW", ledger_enabled=True,
        model="model-a", config_fingerprint="ab" * 32, budget_krw=Decimal("5000"), usable_ratio=Decimal("0.9"),
    )
    base.update(over)
    return base


def add_epoch(engine, **over) -> str:
    values = epoch_values(**over)
    insert(engine, EPOCHS, **values)
    return values["epoch_id"]


def reservation_values(price_id, epoch_id, **over):
    base = dict(
        call_id=hex32(), occurred_at=NOON, purpose="GENERATION", model="model-a", price_id=price_id,
        reserved_usd=Decimal("0.037806"), input_bound_tokens=1256, output_bound_tokens=8192, epoch_id=epoch_id,
        limit_usd=Decimal("3"), spent_before_usd=Decimal("0"),
    )
    base.update(over)
    return base


def add_reservation(engine, price_id, epoch_id, **over) -> str:
    values = reservation_values(price_id, epoch_id, **over)
    insert(engine, RESERVATIONS, **values)
    return values["call_id"]


def observation_values(**over):
    cutoff = NOON + timedelta(seconds=uuid.uuid4().int % 10**6)  # a distinct cutoff each time
    base = dict(
        observation_id=hex32(), month="2026-10", purpose="BASELINE", cutoff_at=cutoff,
        external_spend_usd=Decimal("1.20"), observed_at=cutoff + timedelta(days=1), provider_view="usage dashboard",
        scope_description="the service key and the key it replaced", evidence_ref="evidence/2026-10.txt",
        source_note="read by a test", key_scope_attested=True,
    )
    base.update(over)
    return base


def add_observation(engine, **over) -> str:
    values = observation_values(**over)
    insert(engine, OBSERVATIONS, **values)
    return values["observation_id"]


def ledger_values(**over):
    base = dict(
        call_id=hex32(), occurred_at=NOON, purpose="GENERATION", model="model-a", outcome="SUCCEEDED",
        usage_status="REPORTED", input_tokens=100, output_tokens=20, cached_tokens=0,
    )
    base.update(over)
    return base


def add_ledger(engine, **over) -> str:
    values = ledger_values(**over)
    insert(engine, LEDGER, **values)
    return values["call_id"]


VERIFIED = dict(response_check="VERIFIED", response_model="model-a-2026-03-17", service_tier="default",
                unverified_reasons=[])
NOT_OBSERVED = dict(response_check="NOT_APPLICABLE", response_model=None, service_tier=None, unverified_reasons=[],
                    usage_status="NO_RESPONSE", input_tokens=None, output_tokens=None, cached_tokens=None)


def one(engine, sql, **params):
    with engine.connect() as connection:
        return connection.execute(text(sql), params).scalar_one()


def column_types(engine, table):
    with engine.connect() as connection:
        rows = connection.execute(
            text(
                "SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull"
                " FROM pg_attribute a WHERE a.attrelid = to_regclass(:t) AND a.attnum > 0 AND NOT a.attisdropped"
            ),
            {"t": f"public.{table}"},
        ).all()
    return {name: (type_, not_null) for name, type_, not_null in rows}


def signature(engine):
    """Every table, column and constraint name: what an unchanged schema must still show."""
    with engine.connect() as connection:
        tables = connection.execute(text("SELECT tablename FROM pg_tables WHERE schemaname='public' ORDER BY 1")).scalars().all()
        columns = connection.execute(text(
            "SELECT table_name, column_name, data_type FROM information_schema.columns"
            " WHERE table_schema='public' ORDER BY 1, 2")).all()
        constraints = connection.execute(text(
            "SELECT conrelid::regclass::text, conname FROM pg_constraint WHERE connamespace='public'::regnamespace ORDER BY 1, 2")).all()
    return tables, columns, constraints


# ==================================================================== structure


def test_head_is_0004_and_the_catalog_check_has_nothing_to_report(db) -> None:
    assert one(db, "SELECT version_num FROM alembic_version") == "0004"
    with db.connect() as connection:
        assert schema_problems(connection) == []
    assert set(NEW_TABLES) <= set(REQUIRED_TABLES) and len(REQUIRED_TABLES) == 11


def test_the_new_tables_have_exactly_the_documented_columns_and_types(db) -> None:
    assert column_types(db, EPOCHS) == {
        "epoch_id": ("text", True), "started_at": ("timestamp with time zone", True),
        "environment": ("text", True), "schema_revision": ("text", True), "guard_mode": ("text", True),
        "ledger_enabled": ("boolean", True), "model": ("text", False), "config_fingerprint": ("text", True),
        "budget_krw": ("numeric(20,4)", True), "usable_ratio": ("numeric(6,4)", True),
    }
    assert column_types(db, RESERVATIONS) == {
        "call_id": ("text", True), "occurred_at": ("timestamp with time zone", True),
        "reserved_at": ("timestamp with time zone", True), "purpose": ("text", True), "model": ("text", True),
        "price_id": ("text", True), "reserved_usd": ("numeric(20,10)", True),
        "input_bound_tokens": ("bigint", True), "output_bound_tokens": ("bigint", True),
        "epoch_id": ("text", True), "limit_usd": ("numeric(20,10)", True),
        "spent_before_usd": ("numeric(20,10)", True),
    }
    assert column_types(db, OBSERVATIONS) == {
        "observation_id": ("text", True), "month": ("text", True), "purpose": ("text", True),
        "cutoff_at": ("timestamp with time zone", True), "external_spend_usd": ("numeric(20,10)", True),
        "observed_at": ("timestamp with time zone", True), "provider_view": ("text", True),
        "scope_description": ("text", True), "evidence_ref": ("text", True), "source_note": ("text", True),
        "key_scope_attested": ("boolean", True), "entered_at": ("timestamp with time zone", True),
    }


def test_the_added_columns_are_nullable_so_that_no_existing_row_has_to_be_filled(db) -> None:
    ledger = column_types(db, LEDGER)
    for name, type_ in (("response_model", "text"), ("service_tier", "text"), ("response_check", "text"),
                        ("unverified_reasons", "text[]")):
        assert ledger[name] == (type_, False), name
    prices = column_types(db, PRICES)
    for name, type_ in (("budget_assumption_set", "text"), ("service_tier_policy", "text"),
                        ("dedicated_key_attested", "boolean"), ("regional_processing", "text"),
                        ("assumption_evidence_urls", "text"), ("assumption_checked_at", "timestamp with time zone")):
        assert prices[name] == (type_, False), name


def test_the_documented_indexes_and_keys_exist(db) -> None:
    with db.connect() as connection:
        names = set(connection.execute(text("SELECT indexname FROM pg_indexes WHERE schemaname='public'")).scalars())
    assert {
        "pk_llm_budget_epochs", "pk_llm_budget_reservations", "pk_llm_budget_observations",
        "uq_llm_budget_observations_cutoff", "ix_llm_budget_epochs_started_at", "ix_llm_budget_epochs_breaks",
        "ix_llm_budget_reservations_occurred_at", "ix_llm_budget_reservations_model_occurred_at",
    } <= names


def test_every_new_table_carries_its_two_enabled_append_only_triggers(db) -> None:
    with db.connect() as connection:
        rows = connection.execute(text(
            "SELECT c.relname, t.tgname, t.tgenabled::text, p.proname FROM pg_trigger t"
            " JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_proc p ON p.oid = t.tgfoid"
            " WHERE NOT t.tgisinternal AND c.relname LIKE 'llm_budget_%' ORDER BY 1, 2")).all()
        total = connection.execute(text(
            "SELECT count(*) FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid"
            " WHERE NOT t.tgisinternal AND p.proname = 'dask_forbid_modify'")).scalar_one()
    assert rows == sorted(
        (table, f"trg_{table}_{suffix}", "O", "dask_forbid_modify")
        for table in NEW_TABLES for suffix in ("no_modify", "no_truncate")
    )
    assert total == 12  # the three tables of 0003 and these three, two each


def test_nothing_is_seeded_and_no_sequence_is_created(db) -> None:
    for table in NEW_TABLES:
        assert one(db, f"SELECT count(*) FROM {table}") == 0
    assert one(db, "SELECT count(*) FROM pg_class WHERE relkind='S' AND relnamespace='public'::regnamespace") == 0


def test_the_runtime_privilege_classes_are_the_documented_ones() -> None:
    assert set(APPEND_ONLY_TABLES) == {LEDGER, EPOCHS, RESERVATIONS}  # the runtime role: SELECT, INSERT
    assert set(READ_ONLY_TABLES) == {PRICES, "fx_rate_versions", OBSERVATIONS}  # the runtime role: SELECT


# ================================================================= append-only


@pytest.mark.parametrize("table", NEW_TABLES)
def test_nobody_can_update_delete_or_truncate_a_new_table_not_even_a_superuser(db, table) -> None:
    price, epoch = add_price(db), add_epoch(db)
    add_reservation(db, price, epoch)
    add_observation(db)
    column = {EPOCHS: "environment", RESERVATIONS: "model", OBSERVATIONS: "source_note"}[table]
    for statement, state in (
        (f"UPDATE {table} SET {column} = 'x'", RESTRICT),
        (f"DELETE FROM {table}", RESTRICT),
        # the epochs are referenced by the reservations: PostgreSQL refuses a plain TRUNCATE (0A000)
        # before the trigger, and CASCADE reaches the trigger
        (f"TRUNCATE {table}", "0A000" if table == EPOCHS else RESTRICT),
        (f"TRUNCATE {table} CASCADE", RESTRICT),
    ):
        with pytest.raises(DBAPIError) as raised, db.begin() as connection:
            connection.execute(text(statement))
        assert raised.value.orig.sqlstate == state, statement
    assert one(db, f"SELECT count(*) FROM {table}") == 1


# =================================================================== constraints


def test_a_valid_row_is_accepted_by_every_new_table(shared) -> None:
    price, epoch = add_price(shared), add_epoch(shared)
    add_reservation(shared, price, epoch)
    add_observation(shared)
    add_observation(shared, purpose="RECONCILIATION")
    for mode in ("OFF", "SHADOW", "ENFORCE"):
        add_epoch(shared, guard_mode=mode, ledger_enabled=mode != "OFF", model=None)
    add_reservation(shared, price, epoch, purpose="CONTEXTUALIZE", reserved_usd=Decimal(0), input_bound_tokens=0,
                    output_bound_tokens=1, limit_usd=Decimal(0))


EPOCH_BAD = [
    ("epoch id not hex", dict(epoch_id="G" * 32), CHECK),
    ("epoch id too short", dict(epoch_id="ab" * 15), CHECK),
    ("environment upper case", dict(environment="Production"), CHECK),
    ("environment blank", dict(environment=""), CHECK),
    ("revision not four digits", dict(schema_revision="4"), CHECK),
    ("mode unknown", dict(guard_mode="ON"), CHECK),
    ("mode lower case", dict(guard_mode="shadow"), CHECK),
    ("model not a name", dict(model="a b"), CHECK),
    ("fingerprint 63 chars", dict(config_fingerprint="a" * 63), CHECK),
    ("fingerprint upper case", dict(config_fingerprint="A" * 64), CHECK),
    ("negative budget", dict(budget_krw=Decimal(-1)), CHECK),
    ("ratio zero", dict(usable_ratio=Decimal(0)), CHECK),
    ("ratio above one", dict(usable_ratio=Decimal("1.0001")), CHECK),
    ("ledger flag missing", dict(ledger_enabled=None), NOT_NULL),
    ("environment missing", dict(environment=None), NOT_NULL),
    ("ratio too large for the column", dict(usable_ratio=Decimal(100)), OUT_OF_RANGE),
]


@pytest.mark.parametrize(("why", "over", "state"), EPOCH_BAD, ids=[c[0] for c in EPOCH_BAD])
def test_a_malformed_epoch_is_refused(shared, why, over, state) -> None:
    refuse(shared, EPOCHS, state, **epoch_values(**over))


def test_an_epoch_id_cannot_be_used_twice(shared) -> None:
    values = epoch_values()
    insert(shared, EPOCHS, **values)
    refuse(shared, EPOCHS, UNIQUE, **values)


RESERVATION_BAD = [
    ("call id not hex", dict(call_id="not-hex"), CHECK),
    ("purpose unknown", dict(purpose="OTHER"), CHECK),
    ("model not a name", dict(model=" "), CHECK),
    ("negative reservation", dict(reserved_usd=Decimal("-0.0000000001")), CHECK),
    ("negative limit", dict(limit_usd=Decimal(-1)), CHECK),
    ("negative spent", dict(spent_before_usd=Decimal(-1)), CHECK),
    ("negative input bound", dict(input_bound_tokens=-1), CHECK),
    ("output bound zero", dict(output_bound_tokens=0), CHECK),
    ("amount beyond the column", dict(reserved_usd=Decimal(10) ** 10), OUT_OF_RANGE),
    ("occurred_at missing", dict(occurred_at=None), NOT_NULL),
    ("unknown price", dict(price_id="0" * 32), FOREIGN_KEY),
    ("unknown epoch", dict(epoch_id="0" * 32), FOREIGN_KEY),
]


@pytest.mark.parametrize(("why", "over", "state"), RESERVATION_BAD, ids=[c[0] for c in RESERVATION_BAD])
def test_a_malformed_reservation_is_refused(shared, why, over, state) -> None:
    price, epoch = add_price(shared), add_epoch(shared)
    refuse(shared, RESERVATIONS, state, **{**reservation_values(price, epoch), **over})  # `over` may name price_id/epoch_id


def test_a_call_is_reserved_once(shared) -> None:
    price, epoch = add_price(shared), add_epoch(shared)
    values = reservation_values(price, epoch)
    insert(shared, RESERVATIONS, **values)
    refuse(shared, RESERVATIONS, UNIQUE, **{**values, "limit_usd": Decimal(4)})  # same call, different facts


OBSERVATION_BAD = [
    ("id not hex", dict(observation_id="x" * 32), CHECK),
    ("month 13", dict(month="2026-13"), CHECK),
    ("month 00", dict(month="2026-00"), CHECK),
    ("month with day", dict(month="2026-10-01"), CHECK),
    ("purpose unknown", dict(purpose="CORRECTION"), CHECK),
    ("negative amount", dict(external_spend_usd=Decimal("-0.01")), CHECK),
    ("observed before the cutoff", dict(observed_at=NOON - timedelta(seconds=1), cutoff_at=NOON), CHECK),
    ("provider view blank", dict(provider_view="  "), CHECK),
    ("scope blank", dict(scope_description="\t"), CHECK),
    ("evidence blank", dict(evidence_ref=""), CHECK),
    ("note blank", dict(source_note="\n"), CHECK),
    ("key scope not attested", dict(key_scope_attested=False), CHECK),
    ("key scope missing", dict(key_scope_attested=None), NOT_NULL),
    ("amount beyond the column", dict(external_spend_usd=Decimal(10) ** 10), OUT_OF_RANGE),
]


@pytest.mark.parametrize(("why", "over", "state"), OBSERVATION_BAD, ids=[c[0] for c in OBSERVATION_BAD])
def test_a_malformed_observation_is_refused(shared, why, over, state) -> None:
    refuse(shared, OBSERVATIONS, state, **observation_values(**over))


def test_a_cutoff_equal_to_the_observation_time_is_allowed_and_one_month_cannot_have_it_twice(shared) -> None:
    cutoff = NOON + timedelta(days=200)
    add_observation(shared, cutoff_at=cutoff, observed_at=cutoff)
    refuse(shared, OBSERVATIONS, UNIQUE, **observation_values(cutoff_at=cutoff, observed_at=cutoff + timedelta(days=1)))
    add_observation(shared, month="2026-11", cutoff_at=cutoff, observed_at=cutoff)  # another month may share it


# ===================================================================== precision


def test_numeric_20_10_rounds_to_nearest_so_the_caller_rounds_up_first(db) -> None:
    price, epoch = add_price(db), add_epoch(db)

    def stored(value: Decimal) -> Decimal:
        call = add_reservation(db, price, epoch, reserved_usd=value)
        return one(db, f"SELECT reserved_usd FROM {RESERVATIONS} WHERE call_id = :c", c=call)

    below = Decimal("0.00000000014")  # 14 in the eleventh decimal place
    assert stored(below) == Decimal("0.0000000001") < below  # the database rounded DOWN: an under-reservation
    assert stored(Decimal("0.00000000015")) == Decimal("0.0000000002")
    values = [below, Decimal("0.00000000011"), Decimal("0.037806"), Decimal("1.00000000004"), Decimal("0.123456789049")]
    for value in values:
        rounded = round_up_usd(value)
        assert stored(rounded) == rounded >= value  # what the code rounds up to is exactly what is kept


def test_other_amount_columns_keep_their_declared_scales(db) -> None:
    epoch = add_epoch(db, budget_krw=Decimal("4999.99995"), usable_ratio=Decimal("0.90005"))
    row = db.connect().execute(text(f"SELECT budget_krw, usable_ratio FROM {EPOCHS} WHERE epoch_id = :e"), {"e": epoch}).one()
    assert row == (Decimal("5000.0000"), Decimal("0.9001"))  # (20,4) and (6,4): nearest, as documented


# ================================================================= the attestation

ATTESTATION = dict(
    budget_assumption_set="budget-assumptions-v1", service_tier_policy="PINNED_DEFAULT", dedicated_key_attested=True,
    regional_processing="NONE", assumption_evidence_urls="https://example.org/a\nhttps://example.org/b",
    assumption_checked_at=NOON,
)


def test_a_price_row_without_an_attestation_is_the_old_row_and_stays_unverified(shared) -> None:
    price = add_price(shared)
    row = shared.connect().execute(text(f"SELECT {', '.join(ATTESTATION)} FROM {PRICES} WHERE price_id = :p"), {"p": price}).one()
    assert row == (None,) * 6


def test_a_complete_attestation_is_stored_as_given(shared) -> None:
    price = add_price(shared, start=datetime(2026, 2, 1, tzinfo=UTC), **ATTESTATION)
    row = shared.connect().execute(text(f"SELECT {', '.join(ATTESTATION)} FROM {PRICES} WHERE price_id = :p"), {"p": price}).mappings().one()
    assert dict(row) == ATTESTATION
    add_price(shared, start=datetime(2026, 3, 1, tzinfo=UTC), **{**ATTESTATION, "service_tier_policy": "PROJECT_ATTESTED_DEFAULT",
                                                                  "regional_processing": "UPLIFT_ACCEPTED",
                                                                  "assumption_evidence_urls": "https://example.org/only"})


@pytest.mark.parametrize("dropped", list(ATTESTATION))
def test_an_attestation_is_all_six_values_or_none(shared, dropped) -> None:
    partial = {k: v for k, v in ATTESTATION.items() if k != dropped}
    with pytest.raises(DBAPIError) as raised:
        add_price(shared, start=datetime(2026, 4, 1, tzinfo=UTC), model=f"partial-{dropped}"[:40], **partial)
    assert raised.value.orig.sqlstate == CHECK


@pytest.mark.parametrize(
    "bad",
    [
        dict(service_tier_policy="AUTO"), dict(service_tier_policy="pinned_default"), dict(dedicated_key_attested=False),
        dict(regional_processing="EU"), dict(budget_assumption_set="Budget"), dict(budget_assumption_set=""),
        dict(assumption_evidence_urls="http://example.org/a"), dict(assumption_evidence_urls="https://"),
        dict(assumption_evidence_urls="https://example.org/a b"),
        dict(assumption_evidence_urls="https://example.org/a\nhttp://example.org/b"),
        dict(assumption_evidence_urls="https://example.org/a\n"), dict(assumption_evidence_urls="\nhttps://example.org/a"),
    ],
)
def test_an_attestation_with_a_bad_value_is_refused(shared, bad) -> None:
    with pytest.raises(DBAPIError) as raised:
        add_price(shared, start=datetime(2026, 5, 1, tzinfo=UTC), model="bad-attestation", **{**ATTESTATION, **bad})
    assert raised.value.orig.sqlstate == CHECK


# ================================================== what a response said about itself

LEGACY = dict(response_check=None, response_model=None, service_tier=None, unverified_reasons=None)


def test_a_row_with_no_verdict_is_still_accepted_it_is_the_shape_of_every_old_row(shared) -> None:
    call = add_ledger(shared, **LEGACY)
    row = shared.connect().execute(text(f"SELECT response_check, unverified_reasons FROM {LEDGER} WHERE call_id = :c"), {"c": call}).one()
    assert row == (None, None)


@pytest.mark.parametrize(
    "good",
    [
        dict(VERIFIED),
        {**VERIFIED, "usage_status": "UNAVAILABLE", "input_tokens": None, "output_tokens": None, "cached_tokens": None},
        dict(NOT_OBSERVED),
        dict(response_check="UNVERIFIED", response_model="other-model", service_tier="priority", unverified_reasons=["SERVICE_TIER", "RESPONSE_MODEL"]),
        dict(response_check="UNVERIFIED", response_model=None, service_tier=None, unverified_reasons=["SERVICE_TIER"]),
        dict(response_check="UNVERIFIED", response_model="gpt-5.4", service_tier="default", unverified_reasons=["RESPONSE_MODEL"]),
        dict(response_check="UNVERIFIED", response_model=None, service_tier="flex", unverified_reasons=["SERVICE_TIER"],
             usage_status="UNAVAILABLE", input_tokens=None, output_tokens=None, cached_tokens=None),
    ],
    ids=["verified", "verified-unavailable-usage", "not-observed", "unverified-both", "unverified-tier-unseen",
         "unverified-model", "unverified-unavailable"],
)
def test_each_honest_verdict_is_accepted(shared, good) -> None:
    add_ledger(shared, **good)


@pytest.mark.parametrize(
    ("why", "bad"),
    [
        ("verified without a model", {**VERIFIED, "response_model": None}),
        ("verified without a tier", {**VERIFIED, "service_tier": None}),
        ("verified with a reason", {**VERIFIED, "unverified_reasons": ["SERVICE_TIER"]}),
        ("verified without the empty list", {**VERIFIED, "unverified_reasons": None}),
        ("verified with nothing observed", {**VERIFIED, **{k: v for k, v in NOT_OBSERVED.items() if k.startswith(("usage", "input", "output", "cached"))}}),
        ("not observed but the response was", {**NOT_OBSERVED, "usage_status": "REPORTED", "input_tokens": 1, "output_tokens": 1, "cached_tokens": 0}),
        ("not observed with a model", {**NOT_OBSERVED, "response_model": "model-a"}),
        ("not observed with a tier", {**NOT_OBSERVED, "service_tier": "default"}),
        ("not observed with a reason", {**NOT_OBSERVED, "unverified_reasons": ["SERVICE_TIER"]}),
        ("not observed without the empty list", {**NOT_OBSERVED, "unverified_reasons": None}),
        ("unverified without a reason", dict(response_check="UNVERIFIED", response_model="m", service_tier="flex", unverified_reasons=[])),
        ("unverified without the list", dict(response_check="UNVERIFIED", response_model="m", service_tier="flex", unverified_reasons=None)),
        ("unverified with an unknown reason", dict(response_check="UNVERIFIED", unverified_reasons=["OTHER"])),
        ("unverified, nothing observed", dict(response_check="UNVERIFIED", unverified_reasons=["SERVICE_TIER"], usage_status="NO_RESPONSE", input_tokens=None, output_tokens=None, cached_tokens=None)),
        ("a tier without a verdict", dict(LEGACY, service_tier="default")),
        ("a model without a verdict", dict(LEGACY, response_model="model-a")),
        ("reasons without a verdict", dict(LEGACY, unverified_reasons=["SERVICE_TIER"])),
        ("an empty list without a verdict", dict(LEGACY, unverified_reasons=[])),
        ("a verdict word that does not exist", dict(VERIFIED, response_check="MAYBE")),
        ("a tier the SDK does not name", dict(VERIFIED, service_tier="turbo")),
        ("a model that is not a name", dict(VERIFIED, response_model="a b")),
        ("a duplicate-free list with a null element", dict(response_check="UNVERIFIED", unverified_reasons=[None])),
    ],
)
def test_a_contradictory_verdict_is_refused(shared, why, bad) -> None:
    with pytest.raises(DBAPIError) as raised:
        add_ledger(shared, **bad)
    assert raised.value.orig.sqlstate == CHECK, why


# ------------------------------------------------------------------- NOT_SENT (M11-4 R3, review F-D)

NOT_SENT = dict(NOT_OBSERVED, usage_status="NOT_SENT", outcome="FAILED")


def test_a_call_the_adapter_refused_before_any_request_is_storable_as_not_sent(shared) -> None:
    add_ledger(shared, **NOT_SENT)  # no tokens, nothing verified: NOT_APPLICABLE, like a call with no response


@pytest.mark.parametrize(
    ("why", "bad"),
    [
        ("tokens under NOT_SENT", dict(NOT_SENT, input_tokens=1, output_tokens=1, cached_tokens=0)),
        ("a verified response that was never sent", dict(NOT_SENT, **VERIFIED)),
        ("a tier under NOT_SENT", dict(NOT_SENT, service_tier="default")),
        ("a model the response said, never sent", dict(NOT_SENT, response_model="model-a")),
        ("an unverified verdict, never sent", dict(NOT_SENT, response_check="UNVERIFIED", unverified_reasons=["SERVICE_TIER"])),
        ("a status that does not exist", dict(NOT_OBSERVED, usage_status="MAYBE_SENT")),
    ],
)
def test_a_contradictory_not_sent_row_is_refused(shared, why, bad) -> None:
    with pytest.raises(DBAPIError) as raised:
        add_ledger(shared, **bad)
    assert raised.value.orig.sqlstate == CHECK, why


def test_the_status_check_has_a_new_name_so_a_database_from_before_the_word_fails_the_catalog_check(db) -> None:
    names = {
        row[0]
        for row in db.connect().execute(
            text("SELECT conname FROM pg_constraint WHERE conrelid = 'public.llm_usage_ledger'::regclass AND contype = 'c'")
        )
    }
    assert "ck_llm_usage_ledger_usage_status_0004" in names and "ck_llm_usage_ledger_usage_status" not in names
    with db.begin() as connection:  # a database that still has 0003's constraint (an earlier draft of 0004)
        connection.execute(text("ALTER TABLE llm_usage_ledger DROP CONSTRAINT ck_llm_usage_ledger_usage_status_0004"))
        connection.execute(text(
            "ALTER TABLE llm_usage_ledger ADD CONSTRAINT ck_llm_usage_ledger_usage_status"
            " CHECK (usage_status IN ('REPORTED', 'UNAVAILABLE', 'NO_RESPONSE'))"))
    try:
        with db.connect() as connection:
            assert schema_problems(connection) != []  # found at start-up, not when the first settlement fails to write
    finally:
        pg_support.reset_to_head(db)


def test_the_0003_constraint_comes_back_on_downgrade_and_refuses_the_new_word(db, restore_head) -> None:
    alembic(db, "downgrade", "0003")
    with pytest.raises(DBAPIError) as raised:
        with db.begin() as connection:
            connection.execute(text(
                "INSERT INTO llm_usage_ledger (call_id, occurred_at, purpose, model, outcome, usage_status)"
                " VALUES (:id, :at, 'GENERATION', 'model-a', 'FAILED', 'NOT_SENT')"), {"id": hex32(), "at": NOON})
    assert raised.value.orig.sqlstate == CHECK and "ck_llm_usage_ledger_usage_status" in str(raised.value.orig)
    alembic(db, "upgrade", "head")
    add_ledger(db, **NOT_SENT)


def test_every_sdk_tier_word_is_storable(shared) -> None:
    for tier in ("auto", "default", "flex", "scale", "priority", "fast"):
        add_ledger(shared, **{**VERIFIED, "service_tier": tier} if tier == "default" else
                   dict(response_check="UNVERIFIED", response_model="m", service_tier=tier, unverified_reasons=["SERVICE_TIER"]))


# ======================================================= compatibility with old data


def seed_0003(engine):
    """A 0003 database with data in it: ledger rows of every status, a price chain, a rate."""
    pg_support.reset_to_head(engine, "0003")
    for status, i, o, c in (("REPORTED", 100, 20, 40), ("REPORTED", 2000, 90, 0), ("UNAVAILABLE", None, None, None),
                            ("NO_RESPONSE", None, None, None)):
        with engine.begin() as connection:
            connection.execute(text(
                "INSERT INTO llm_usage_ledger (call_id, occurred_at, recorded_at, request_id, purpose, model,"
                " outcome, usage_status, input_tokens, output_tokens, cached_tokens)"
                " VALUES (:id, :at, :at, 'req-1', 'GENERATION', 'model-a', 'SUCCEEDED', :s, :i, :o, :c)"),
                {"id": hex32(), "at": datetime(2026, 10, 5, tzinfo=UTC), "s": status, "i": i, "o": o, "c": c})
    with engine.begin() as connection:
        connection.execute(text(
            "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
            " cached_input_usd_per_mtok, output_usd_per_mtok, source_url, source_checked_at)"
            " VALUES (:id, 'model-a', '2026-01-01+00', 2, 1, 8, 'https://example.org/p', now())"), {"id": hex32()})
        connection.execute(text(
            "INSERT INTO fx_rate_versions (rate_id, krw_per_usd, effective_from, source_url, source_checked_at)"
            " VALUES (:id, 1400, '2026-10-01+09', 'https://example.org/fx', now())"), {"id": hex32()})


OLD_COLUMNS = {
    LEDGER: "call_id, occurred_at, recorded_at, request_id, purpose, model, outcome, usage_status, input_tokens, output_tokens, cached_tokens",
    PRICES: "price_id, model, effective_from, input_usd_per_mtok, cached_input_usd_per_mtok, output_usd_per_mtok, supersedes_price_id, correction_reason, source_url, source_checked_at, entered_at",
    "fx_rate_versions": "rate_id, krw_per_usd, effective_from, supersedes_rate_id, correction_reason, source_url, source_checked_at, entered_at",
}


def old_rows(engine):
    with engine.connect() as connection:
        return {t: connection.execute(text(f"SELECT {cols} FROM {t} ORDER BY 1")).all() for t, cols in OLD_COLUMNS.items()}


def test_an_upgrade_from_0003_keeps_every_row_and_gives_none_a_verdict(db, restore_head) -> None:
    seed_0003(db)
    before = old_rows(db)
    reader = PostgresUsageLedgerReader(db, LedgerHealthTracker())
    spend_before = reader.monthly_spend(CalendarMonth(2026, 10))
    assert sum(len(rows) for rows in before.values()) == 6
    alembic(db, "upgrade", "head")
    assert one(db, "SELECT version_num FROM alembic_version") == "0004"
    assert old_rows(db) == before  # every old column of every old row, value for value
    with db.connect() as connection:
        assert schema_problems(connection) == []
        legacy = connection.execute(text(
            f"SELECT count(*), count(response_check), count(response_model), count(service_tier), count(unverified_reasons) FROM {LEDGER}")).one()
        priced = connection.execute(text(f"SELECT count(*) FROM {PRICES} WHERE budget_assumption_set IS NOT NULL")).scalar_one()
    assert legacy == (4, 0, 0, 0, 0)  # no verdict was made up for a row that was never verified
    assert priced == 0  # and the price that was registered is not attested by the upgrade
    assert reader.monthly_spend(CalendarMonth(2026, 10)) == spend_before  # the ledger says the same thing
    for table in NEW_TABLES:
        assert one(db, f"SELECT count(*) FROM {table}") == 0


def test_old_and_new_rows_live_together_and_the_reader_counts_both(db, restore_head) -> None:
    seed_0003(db)
    alembic(db, "upgrade", "head")
    add_ledger(db, occurred_at=datetime(2026, 10, 6, tzinfo=UTC), **VERIFIED)
    reader = PostgresUsageLedgerReader(db, LedgerHealthTracker())
    spend = reader.monthly_spend(CalendarMonth(2026, 10))
    assert spend.calls_total == 5 and spend.calls_reported == 3


def test_a_failed_upgrade_changes_nothing_and_loses_no_row(db, restore_head) -> None:
    seed_0003(db)
    before, rows = signature(db), old_rows(db)
    with db.begin() as connection:  # the last table of the revision is already there
        connection.execute(text(f"CREATE TABLE {OBSERVATIONS} (blocker INTEGER)"))
    blocked = signature(db)
    with pytest.raises(DBAPIError):
        alembic(db, "upgrade", "head")
    assert one(db, "SELECT version_num FROM alembic_version") == "0003"
    assert signature(db) == blocked  # not one column or constraint of 0004 was left behind
    assert old_rows(db) == rows
    with db.begin() as connection:
        connection.execute(text(f"DROP TABLE {OBSERVATIONS}"))
    assert signature(db) == before
    alembic(db, "upgrade", "head")  # and with the blocker gone the same revision applies
    assert one(db, "SELECT version_num FROM alembic_version") == "0004"


def test_upgrading_twice_is_a_no_op(db) -> None:
    before = signature(db)
    alembic(db, "upgrade", "head")
    assert signature(db) == before


# ======================================================================= downgrade


def test_a_downgrade_with_only_old_data_is_allowed_and_loses_nothing(db, restore_head) -> None:
    seed_0003(db)
    alembic(db, "upgrade", "head")
    rows = old_rows(db)
    alembic(db, "downgrade", "0003")
    assert one(db, "SELECT version_num FROM alembic_version") == "0003"
    assert old_rows(db) == rows
    for table in NEW_TABLES:
        assert one(db, "SELECT to_regclass(:t) IS NULL", t=f"public.{table}")
    assert column_types(db, LEDGER).keys().isdisjoint({"response_check", "response_model", "service_tier", "unverified_reasons"})
    assert column_types(db, PRICES).keys().isdisjoint(ATTESTATION)


def test_a_round_trip_leaves_the_schema_exactly_as_it_was(db, restore_head) -> None:
    before = signature(db)
    alembic(db, "downgrade", "0003")
    alembic(db, "upgrade", "head")
    assert signature(db) == before
    with db.connect() as connection:
        assert schema_problems(connection) == []


def _fill_epoch(db):
    add_epoch(db)


def _fill_reservation(db):
    add_reservation(db, add_price(db), add_epoch(db))


def _fill_observation(db):
    add_observation(db)


def _fill_attestation(db):
    add_price(db, **ATTESTATION)


def _fill_verified_ledger_row(db):
    add_ledger(db, **VERIFIED)


def _fill_unobserved_ledger_row(db):
    add_ledger(db, **NOT_OBSERVED)


def _fill_not_sent_ledger_row(db):
    add_ledger(db, **NOT_SENT)


@pytest.mark.parametrize(
    ("fill", "message"),
    [
        (_fill_epoch, "budget epoch, reservation or observation"),
        (_fill_reservation, "budget epoch, reservation or observation"),
        (_fill_observation, "budget epoch, reservation or observation"),
        (_fill_attestation, "assumption attestation"),
        (_fill_verified_ledger_row, "response verification"),
        (_fill_unobserved_ledger_row, "response verification"),
        (_fill_not_sent_ledger_row, "a call that was not sent"),
    ],
    ids=["epoch", "reservation", "observation", "attestation", "verified-row", "unobserved-row", "not-sent-row"],
)
def test_a_downgrade_is_refused_while_anything_the_guard_recorded_would_be_lost(db, restore_head, fill, message) -> None:
    fill(db)
    before = signature(db)
    with pytest.raises(DBAPIError) as raised:
        alembic(db, "downgrade", "0003")
    # (the database's own message, not the statement text the wrapper prints: that holds every message at once)
    primary = str(raised.value.orig)
    assert "cannot downgrade 0004" in primary and message in primary, primary
    assert raised.value.orig.sqlstate == RESTRICT
    assert one(db, "SELECT version_num FROM alembic_version") == "0004"
    assert signature(db) == before  # the whole transaction rolled back


# ============================== the start-up catalog check notices what 0004 added, if it is undone

NEW_LEDGER_CHECKS = (
    "ck_llm_usage_ledger_response_model_name", "ck_llm_usage_ledger_service_tier",
    "ck_llm_usage_ledger_response_check", "ck_llm_usage_ledger_unverified_reasons",
    "ck_llm_usage_ledger_verification_shape",
)
NEW_PRICE_CHECKS = ("ck_llm_price_versions_assumption_all_or_none", "ck_llm_price_versions_assumption_values")


def _problems_after(engine, statement: str) -> list[str]:
    """What the catalog check says once `statement` has run — and then the transaction is rolled back."""
    connection = engine.connect()
    transaction = connection.begin()
    try:
        connection.execute(text(statement))
        return schema_problems(connection)
    finally:
        transaction.rollback()
        connection.close()


def test_a_dropped_check_constraint_of_0004_is_reported(db) -> None:
    from dask.infrastructure.persistence import postgres_schema

    names = {n: t for n, t in postgres_schema._CHECKS.items() if t in NEW_TABLES}
    names.update({n: LEDGER for n in NEW_LEDGER_CHECKS})
    names.update({n: PRICES for n in NEW_PRICE_CHECKS})
    # 8 on the epochs, 5 on the reservations, 7 on the observations, 5 on the ledger, 2 on the prices:
    # a number that shrinks would mean the catalog check forgot something 0004 added
    assert len(names) == 27 and set(NEW_LEDGER_CHECKS + NEW_PRICE_CHECKS) <= set(postgres_schema._CHECKS)
    for name, table in names.items():
        problems = _problems_after(db, f"ALTER TABLE {table} DROP CONSTRAINT {name}")
        assert any(f"check constraint {name} on {table} is missing" in p for p in problems), name
    with db.connect() as connection:
        assert schema_problems(connection) == []  # nothing was left changed


@pytest.mark.parametrize(
    ("statement", "expected"),
    [
        (f"ALTER TABLE {RESERVATIONS} DROP CONSTRAINT pk_llm_budget_reservations CASCADE", "primary key constraint pk_llm_budget_reservations"),
        (f"ALTER TABLE {EPOCHS} DROP CONSTRAINT pk_llm_budget_epochs CASCADE", "primary key constraint pk_llm_budget_epochs"),
        (f"ALTER TABLE {OBSERVATIONS} DROP CONSTRAINT pk_llm_budget_observations", "primary key constraint pk_llm_budget_observations"),
        (f"ALTER TABLE {OBSERVATIONS} DROP CONSTRAINT uq_llm_budget_observations_cutoff", "unique constraint uq_llm_budget_observations_cutoff"),
        (f"ALTER TABLE {RESERVATIONS} DROP CONSTRAINT fk_llm_budget_reservations_price", "foreign key fk_llm_budget_reservations_price"),
        (f"ALTER TABLE {RESERVATIONS} DROP CONSTRAINT fk_llm_budget_reservations_epoch", "foreign key fk_llm_budget_reservations_epoch"),
        (f"ALTER TABLE {RESERVATIONS} DROP COLUMN spent_before_usd", "column llm_budget_reservations.spent_before_usd is missing"),
        (f"ALTER TABLE {LEDGER} DROP COLUMN response_check CASCADE", "column llm_usage_ledger.response_check is missing"),
        (f"ALTER TABLE {LEDGER} DROP COLUMN unverified_reasons CASCADE", "column llm_usage_ledger.unverified_reasons is missing"),
        (f"ALTER TABLE {PRICES} DROP COLUMN assumption_checked_at CASCADE", "column llm_price_versions.assumption_checked_at is missing"),
        (f"ALTER TABLE {RESERVATIONS} ALTER COLUMN reserved_usd TYPE numeric(20,6)", "llm_budget_reservations.reserved_usd has type numeric(20,6)"),
        (f"ALTER TABLE {EPOCHS} ALTER COLUMN usable_ratio TYPE numeric(10,4)", "llm_budget_epochs.usable_ratio has type numeric(10,4)"),
        (f"ALTER TABLE {LEDGER} ALTER COLUMN response_model TYPE varchar(200)", "llm_usage_ledger.response_model has type character varying(200)"),
        (f"ALTER TABLE {EPOCHS} ALTER COLUMN ledger_enabled DROP NOT NULL", "llm_budget_epochs.ledger_enabled should be NOT NULL"),
        (f"ALTER TABLE {LEDGER} ALTER COLUMN response_check SET NOT NULL", "llm_usage_ledger.response_check should be nullable"),
        (f"DROP TABLE {OBSERVATIONS}", f"table {OBSERVATIONS} is missing"),
        (f"DROP TABLE {RESERVATIONS}", f"table {RESERVATIONS} is missing"),
    ],
)
def test_a_dropped_or_changed_key_column_or_table_of_0004_is_reported(db, statement, expected) -> None:
    problems = _problems_after(db, statement)
    assert any(expected in p for p in problems), (statement, problems)
