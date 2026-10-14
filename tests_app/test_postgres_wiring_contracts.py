"""Contracts around the PostgreSQL wiring that are not HTTP scenarios — M8-5.

* the adapter's expected schema revision is pinned to the Alembic head, so a new
  revision cannot be added without revisiting the adapter;
* `verify_schema_revision` reports what is wrong without revealing where it is;
* the test-database guard really refuses what it claims to refuse, before any
  destructive statement.
"""

from __future__ import annotations

import pytest

pytest.importorskip("alembic")
pytest.importorskip("psycopg")
pytest.importorskip("sqlalchemy")

from pathlib import Path  # noqa: E402

from alembic.config import Config  # noqa: E402
from alembic.script import ScriptDirectory  # noqa: E402
from sqlalchemy import create_engine, text  # noqa: E402

from dask.errors import FailedComponent, SystemFailure  # noqa: E402
from dask.infrastructure.persistence.postgres_conversations import (  # noqa: E402
    EXPECTED_SCHEMA_REVISION,
    create_conversation_engine,
    verify_schema_revision,
)
from tests_app import pg_support  # noqa: E402
from tests_app.pg_support import assert_disposable_target, requires_postgres  # noqa: E402
from tests_app.test_postgres_api_integration import admin, pg  # noqa: E402,F401

ROOT = Path(__file__).resolve().parents[1]


def test_the_expected_schema_revision_is_the_alembic_head() -> None:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "migrations"))
    heads = ScriptDirectory.from_config(config).get_heads()
    assert heads == [EXPECTED_SCHEMA_REVISION], (
        "a migration revision was added or changed: review PostgresConversationRepository "
        "against it and update EXPECTED_SCHEMA_REVISION in the same change"
    )


# ------------------------------------------------- the engine's session bounds


@requires_postgres
def test_the_engine_applies_the_bounds_to_every_connection_it_hands_out(pg) -> None:
    engine = create_conversation_engine(
        pg.url.render_as_string(hide_password=False),
        lock_timeout_ms=1234,
        statement_timeout_ms=5678,
        connect_timeout_seconds=3,
        pool_size=2,
        max_overflow=0,
    )
    try:
        with engine.connect() as first, engine.connect() as second:
            for connection in (first, second):  # two distinct pooled connections
                values = connection.execute(
                    text(
                        "SELECT current_setting('lock_timeout'), current_setting('statement_timeout'),"
                        " current_setting('TimeZone'), current_setting('application_name')"
                    )
                ).one()
                assert tuple(values) == ("1234ms", "5678ms", "UTC", "dask-conversations")
        assert engine.pool.size() == 2
    finally:
        engine.dispose()


@requires_postgres
def test_without_bounds_the_engine_leaves_the_server_defaults(pg) -> None:
    engine = create_conversation_engine(pg.url.render_as_string(hide_password=False))
    try:
        with engine.connect() as connection:
            assert connection.execute(text("SELECT current_setting('lock_timeout')")).scalar() == "0"
    finally:
        engine.dispose()


# ----------------------------------------------------- verify_schema_revision


@requires_postgres
def test_a_migrated_database_passes_the_start_up_check(pg) -> None:
    engine = create_conversation_engine(pg.url.render_as_string(hide_password=False))
    try:
        verify_schema_revision(engine)
    finally:
        engine.dispose()


@requires_postgres
def test_two_revision_rows_or_none_are_refused(pg) -> None:
    engine = create_conversation_engine(pg.url.render_as_string(hide_password=False))
    try:
        with pg.begin() as connection:
            connection.execute(text("DELETE FROM alembic_version"))
        with pytest.raises(SystemFailure, match="revision \\[\\]"):
            verify_schema_revision(engine)
        with pg.begin() as connection:
            connection.execute(text("INSERT INTO alembic_version VALUES ('0001'), ('0002')"))
        with pytest.raises(SystemFailure, match="not the revision this release supports"):
            verify_schema_revision(engine)
    finally:
        engine.dispose()
        pg_support.reset_to_head(pg)


def test_an_unreachable_database_message_names_no_host_user_or_password() -> None:
    engine = create_conversation_engine(
        "postgresql+psycopg://leaky-user:leaky-pw@127.0.0.1:1/leaky_db", connect_timeout_seconds=1
    )
    try:
        with pytest.raises(SystemFailure) as raised:
            verify_schema_revision(engine)
    finally:
        engine.dispose()
    failure = raised.value
    assert failure.component is FailedComponent.DATABASE
    for secret in ("leaky-user", "leaky-pw", "leaky_db", "127.0.0.1", ":1/"):
        assert secret not in failure.message
    assert failure.__cause__ is None and failure.__suppress_context__


# ------------------------------------------------- the test-database guard


def _engine(url: str):
    return create_engine(url)  # lazy: nothing connects until the guard asks


@pytest.mark.parametrize(
    "url,reason",
    [
        ("postgresql+psycopg://u@127.0.0.1:54392/dask", "does not end in '_test'"),
        ("postgresql+psycopg://u@127.0.0.1:54392/dask_prod", "does not end in '_test'"),
        ("postgresql+psycopg://u@db.example.com:54392/x_test", "must be loopback"),
        ("postgresql+psycopg://u@10.0.0.5:54392/x_test", "must be loopback"),
        ("postgresql+psycopg://u@127.0.0.1:5433/dask_test", "5432/5433"),
        ("postgresql+psycopg://u@127.0.0.1:5432/dask_test", "5432/5433"),
        ("postgresql+psycopg://u@127.0.0.1/dask_test", "5432/5433"),  # the default port is 5432
        ("postgresql+psycopg://u@localhost:5433/dask_test", "5432/5433"),
    ],
)
def test_the_guard_refuses_before_connecting(url: str, reason: str) -> None:
    with pytest.raises(RuntimeError, match=reason):
        assert_disposable_target(_engine(url))


@requires_postgres
def test_the_guard_accepts_the_disposable_cluster(pg) -> None:
    assert_disposable_target(pg)


@requires_postgres
def test_the_guard_refuses_a_cluster_that_hosts_a_database_named_dask(pg) -> None:
    """The operating cluster has one; a disposable cluster never does."""
    plain = create_engine(pg.url.set(database="postgres"), isolation_level="AUTOCOMMIT")
    try:
        with plain.connect() as connection:
            connection.execute(text("CREATE DATABASE dask"))
        try:
            with pytest.raises(RuntimeError, match="named 'dask'"):
                assert_disposable_target(pg)
        finally:
            with plain.connect() as connection:
                connection.execute(text("DROP DATABASE dask"))
    finally:
        plain.dispose()
    assert_disposable_target(pg)


@requires_postgres
def test_the_guard_refuses_a_forward_to_a_different_port(pg) -> None:
    """A tunnel looks like loopback to the URL; the server still reports its own port."""
    from tests_app.test_postgres_api_integration import TcpProxy

    proxy = TcpProxy(pg.url.host, pg.url.port)
    proxy.start()
    try:
        via_proxy = create_engine(pg.url.set(port=proxy.port))
        try:
            with pytest.raises(RuntimeError, match="tunnel"):
                assert_disposable_target(via_proxy)
        finally:
            via_proxy.dispose()
    finally:
        proxy.stop()


@requires_postgres
def test_reset_to_head_runs_the_guard_before_dropping_anything(pg) -> None:
    with pg.begin() as connection:
        connection.execute(text("CREATE TABLE guard_canary (x int)"))
    wrong = create_engine(pg.url.set(host="localhost", port=5433, database="dask_test"))
    try:
        with pytest.raises(RuntimeError, match="5432/5433"):
            pg_support.reset_to_head(wrong)
    finally:
        wrong.dispose()
    with pg.connect() as connection:  # the canary survived: nothing was dropped
        assert connection.execute(text("SELECT to_regclass('public.guard_canary')")).scalar() is not None
    with pg.begin() as connection:
        connection.execute(text("DROP TABLE guard_canary"))
