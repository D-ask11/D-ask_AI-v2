"""Going back to the previous release (M11-4 S11, ADR-023 §3.6; `deploy/README.md` "Rolling back").

Which release is "the previous one" matters. The release in production is `e124beb`, which serves exactly schema revision
`0002` (the production database itself was never contacted, so `0002` there is a presumption). The way back is `0004 → 0003 →
0002`, and the database decides it:

    nothing recorded                                              -> `alembic downgrade 0002` is allowed, loses nothing,
                                                                    and the previous release starts;
    a price or rate, a ledger row, or any record of the guard      -> `alembic downgrade` is REFUSED (0003 refuses price,
                                                                    rate and ledger rows; 0004 refuses the guard's records
                                                                    and verified ledger rows), and the previous release
                                                                    refuses the 0004 database.

A refused downgrade is not worked around: there is no force option, no way to switch the guard off in the new release, and no
way to teach the previous release a 0004 schema. What is left is a backup taken before the upgrade **and before the first price
registration** (which already closes the way back) or going forward with the levers of the failure runbook — a product
decision (ADR-023 D-S11-4). The revision check of a release built for 0003 is modelled below with the constant it reads; the
real code of `e124beb` was also run against such databases (`git archive`, a disposable cluster) and refused / accepted them
exactly so.
"""

from __future__ import annotations

import pytest
from sqlalchemy.exc import DBAPIError

import dask.infrastructure.persistence.postgres_conversations as store_module
from dask.errors import SystemFailure
from tests_app import pg_support
from tests_app.pg_support import requires_postgres
from tests_app.test_postgres_budget_schema import (  # noqa: F401 - fixtures are used by name
    _engine,
    _fill_attestation,
    _fill_epoch,
    _fill_observation,
    _fill_reservation,
    _fill_unobserved_ledger_row,
    _fill_verified_ledger_row,
    add_price,
    alembic,
    db,
    one,
    restore_head,
    signature,
)

pytestmark = requires_postgres

FILLS = [
    pytest.param(_fill_epoch, id="a start of the guard"),
    pytest.param(_fill_reservation, id="a reservation"),
    pytest.param(_fill_observation, id="an external observation"),
    pytest.param(_fill_attestation, id="an attested price row"),
    pytest.param(_fill_verified_ledger_row, id="a verified ledger row (any provider call after the upgrade)"),
    pytest.param(_fill_unobserved_ledger_row, id="a ledger row with the verification columns written"),
]


def previous_release_checks_the_database(engine, monkeypatch) -> None:
    """The start-up check of the release without the guard: the revision it was written for is `0003`. (Its revision test
    comes first and is exact, so it refuses a 0004 database before it looks at a table.)"""
    monkeypatch.setattr(store_module, "EXPECTED_SCHEMA_REVISION", "0003")
    store_module.verify_schema_revision(engine)


def test_the_previous_release_refuses_a_database_at_the_guards_revision(db, monkeypatch) -> None:
    assert one(db, "SELECT version_num FROM alembic_version") == pg_support.head_revision() == "0004"
    with pytest.raises(SystemFailure, match=r"\['0004'\].*not the revision this release supports.*'0003'"):
        previous_release_checks_the_database(db, monkeypatch)
    assert one(db, "SELECT version_num FROM alembic_version") == "0004"  # (it repaired nothing and wrote nothing)


def test_the_way_back_is_open_while_nothing_was_recorded_and_it_is_the_exact_inverse(db, restore_head) -> None:
    before = signature(db)
    alembic(db, "downgrade", "0003")
    assert one(db, "SELECT version_num FROM alembic_version") == "0003"
    alembic(db, "upgrade", "head")  # and forward again, to the same schema
    assert signature(db) == before


@pytest.mark.parametrize("fill", FILLS)
def test_the_way_back_is_closed_once_anything_was_recorded_and_nothing_gives_way(db, restore_head, monkeypatch, fill) -> None:
    fill(db)
    before = signature(db)

    with pytest.raises(DBAPIError, match="cannot downgrade 0004"):
        alembic(db, "downgrade", "0003")  # there is no option that forces it

    assert one(db, "SELECT version_num FROM alembic_version") == "0004" and signature(db) == before
    with pytest.raises(SystemFailure, match="not the revision this release supports"):
        previous_release_checks_the_database(db, monkeypatch)  # and the previous release still refuses the database


def test_the_way_back_to_the_deployed_schema_is_open_while_nothing_was_recorded(db, restore_head) -> None:
    before = signature(db)
    alembic(db, "downgrade", "0002")  # 0004 -> 0003 -> 0002: what `e124beb` serves
    assert one(db, "SELECT version_num FROM alembic_version") == "0002"
    alembic(db, "upgrade", "head")
    assert signature(db) == before


def test_registering_a_price_closes_the_way_back_to_the_deployed_schema_before_any_call_or_start(db, restore_head) -> None:
    """The activation registers the price before the first start: the way back to `0002` is shut from there."""
    add_price(db)  # a plain price row (04_register_price.sql without an attestation): no epoch, no reservation, no ledger row
    before = signature(db)

    with pytest.raises(DBAPIError, match="cannot downgrade 0003"):
        alembic(db, "downgrade", "0002")

    assert one(db, "SELECT version_num FROM alembic_version") == "0004" and signature(db) == before  # nothing half-done
    alembic(db, "downgrade", "0003")  # the guard's own step back is still allowed (a plain price is not a guard record) ...
    with pytest.raises(DBAPIError, match="cannot downgrade 0003"):
        alembic(db, "downgrade", "0002")  # ... and the next step is not
