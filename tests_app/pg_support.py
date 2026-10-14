"""Shared fixtures for tests that need a real PostgreSQL (M8-4).

Database safety. Everything here is skipped without `DASK_TEST_DATABASE_URL`, so
the default `pytest` run stays database-free. The helpers DROP the `public`
schema of that database, therefore its name must end in `_test`; any other name
fails loudly. Point it at a throwaway cluster, never at the operating `dask`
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


def reset_to_head(engine) -> None:
    """Drop the `public` schema of a `*_test` database and migrate it to `head`."""
    from alembic import command
    from alembic.config import Config
    from sqlalchemy import text

    if not (engine.url.database or "").endswith("_test"):
        raise RuntimeError("refusing to reset a database whose name does not end in '_test'")
    with engine.begin() as connection:
        connection.execute(text("DROP SCHEMA public CASCADE"))
        connection.execute(text("CREATE SCHEMA public"))
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "migrations"))
    with engine.connect() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")
        connection.commit()


def ensure_head(engine) -> None:
    """Re-migrate if another test module (the migration tests) left the schema bare."""
    from sqlalchemy import text

    with engine.connect() as connection:
        present = connection.execute(text("SELECT to_regclass('public.citation_snapshots')")).scalar()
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

    engine = create_conversation_engine(URL, pool_size=20, max_overflow=0)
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
