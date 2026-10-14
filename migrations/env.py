"""Alembic environment — DDL only, no ORM metadata (M8-3, ADR-016).

The domain types in `dask.conversation` stay plain dataclasses; the schema is
written as explicit SQL in each revision, so there is no model metadata to
autogenerate from and `--autogenerate` is deliberately unsupported.

The database URL comes from `DASK_DATABASE_URL`, or from a connection a caller
(the test suite) hands in through `config.attributes["connection"]`. It is never
read from `alembic.ini` and never logged: SQLAlchemy URLs can carry a password.
"""

from __future__ import annotations

import os

from alembic import context
from sqlalchemy import create_engine

config = context.config
target_metadata = None


def _database_url() -> str:
    url = os.environ.get("DASK_DATABASE_URL", "").strip()
    if not url:
        raise RuntimeError(
            "DASK_DATABASE_URL is not set; migrations never fall back to a default database."
        )
    return url


def run_migrations_offline() -> None:
    raise RuntimeError(
        "offline (--sql) mode is not supported: revisions run DDL that is verified only online."
    )


def run_migrations_online() -> None:
    connection = config.attributes.get("connection")
    if connection is not None:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()
        return
    engine = create_engine(_database_url())
    try:
        with engine.connect() as connection:
            context.configure(connection=connection, target_metadata=target_metadata)
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
