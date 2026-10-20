"""Shared fixtures for tests that need a real PostgreSQL (M8-4).

Database safety. Everything here is skipped without `DASK_TEST_DATABASE_URL`, so
the default `pytest` run stays database-free. The helpers DROP the `public`
schema of that database, so `assert_disposable_target` identifies the target
before any destructive statement (M8-5): a name ending in `_test` is necessary,
not sufficient. Point it at a throwaway cluster, never at the operating `dask`
database or the Docker PostgreSQL service (migrations/README.md).
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
URL = os.environ.get("DASK_TEST_DATABASE_URL", "").strip()

requires_postgres = pytest.mark.skipif(not URL, reason="DASK_TEST_DATABASE_URL is not set")


LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
# The operating `dask` database (5433) and the Docker PostgreSQL service (5432).
OPERATING_PORTS = frozenset({5432, 5433})


def assert_disposable_target(engine) -> None:
    """Refuse, loudly, unless `engine` points at a throwaway test cluster.

    Checked before any `DROP SCHEMA`, and every check is a way a name ending in
    `_test` can still be the wrong database:

      * the URL's host is loopback and its port is not 5432/5433 — the operating
        and Docker services are named by port, whatever the database is called;
      * the *server* reports the same database name and the same port it was
        asked for. A local port-forward or SSH tunnel to a remote cluster looks
        like `127.0.0.1:54392` to the URL while `inet_server_port()` answers with
        the real server's port, so a mismatch means we are not talking to what the
        URL says;
      * the cluster hosts no database called `dask`. The operating cluster does; a
        disposable one never has.
    """
    from sqlalchemy import text

    url = engine.url
    name = url.database or ""
    if not name.endswith("_test"):
        raise RuntimeError("refusing: the database name does not end in '_test'")
    if url.host not in LOOPBACK_HOSTS:
        raise RuntimeError("refusing: the test database host must be loopback")
    port = url.port or 5432
    if port in OPERATING_PORTS:
        raise RuntimeError("refusing: port 5432/5433 belongs to an operating PostgreSQL service")
    with engine.connect() as connection:
        reported_name, reported_port, has_operating_db = connection.execute(
            text(
                "SELECT current_database(), inet_server_port(),"
                " EXISTS (SELECT 1 FROM pg_database WHERE datname = 'dask')"
            )
        ).one()
    if reported_name != name:
        raise RuntimeError("refusing: the server reports a different database than the URL names")
    if reported_port != port or reported_port in OPERATING_PORTS:
        raise RuntimeError("refusing: the server's own port differs from the URL's (tunnel?)")
    if has_operating_db:
        raise RuntimeError("refusing: this cluster hosts a database named 'dask'")


def mark_database(engine, environment: str | None = "test") -> None:
    """Set (or, with `None`, remove) the `dask.environment` marker of the connected database.

    The application refuses a database that does not carry the marker for its own
    environment (`verify_database_environment`). Only ever applied after
    `assert_disposable_target`; a database-level setting survives `DROP SCHEMA`.
    """
    from sqlalchemy import text

    assert_disposable_target(engine)
    action = "RESET dask.environment" if environment is None else "SET dask.environment = %L"
    args = "" if environment is None else f", {environment!r}"
    with engine.begin() as connection:
        connection.execute(
            text(f"DO $$ BEGIN EXECUTE format('ALTER DATABASE %I {action}', current_database(){args}); END $$")
        )


def head_revision() -> str:
    """The revision the adapter supports (= Alembic `head`; a migration test pins the two).

    Tests that put `alembic_version` back after faking an unsupported revision restore *this*,
    not a literal, so adding a revision does not silently leave a database that start-up refuses.
    """
    from dask.infrastructure.persistence.postgres_conversations import EXPECTED_SCHEMA_REVISION

    return EXPECTED_SCHEMA_REVISION


def reset_to_head(engine, revision: str = "head") -> None:
    """Drop the `public` schema of a disposable test database and migrate it to `revision`.

    `head` by default; a test that needs an older schema (a 0001 database) names it and must
    restore `head` afterwards, as `reset_to_head(engine)`.
    """
    from alembic import command
    from alembic.config import Config
    from sqlalchemy import text

    assert_disposable_target(engine)
    mark_database(engine, "test")
    with engine.begin() as connection:
        connection.execute(text("DROP SCHEMA public CASCADE"))
        connection.execute(text("CREATE SCHEMA public"))
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "migrations"))
    with engine.connect() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, revision)
        connection.commit()


def ensure_head(engine) -> None:
    """Re-migrate if another test module (the migration tests) left the schema bare."""
    from sqlalchemy import text

    with engine.connect() as connection:
        # The newest table of the newest revision: a database left at 0001 (or bare) by a
        # migration test is not at head, however many of the older tables it has.
        present = connection.execute(
            text("SELECT to_regclass('public.structured_result_snapshots')")
        ).scalar()
    if present is None:
        reset_to_head(engine)


def migrated_engine() -> Iterator[object]:
    """Yield an engine on a database reset to Alembic `head`; dispose it after."""
    pytest.importorskip("alembic")
    pytest.importorskip("psycopg")
    pytest.importorskip("sqlalchemy")
    from dask.infrastructure.persistence.postgres_conversations import (
        create_conversation_engine,
    )

    # A distinct name so tests can count the connections an *application* holds
    # (`application_name = 'dask-conversations'`) apart from the test's own.
    engine = create_conversation_engine(
        URL,
        pool_size=20,
        max_overflow=0,
        connect_args={"application_name": "dask-test-harness"},
    )
    name = engine.url.database or ""
    if not name.endswith("_test"):
        engine.dispose()
        raise RuntimeError(
            "DASK_TEST_DATABASE_URL must name a database ending in '_test'; "
            "these tests drop its public schema."
        )
    reset_to_head(engine)
    try:
        yield engine
    finally:
        engine.dispose()


def truncate(engine) -> None:
    from sqlalchemy import text

    with engine.begin() as connection:
        connection.execute(text("TRUNCATE conversations CASCADE"))
