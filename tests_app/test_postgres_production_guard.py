"""Production activation of the PostgreSQL Conversation store — M11-5-10 (ADR-016 §10.10 / A-6 prep).

What is pinned here, none of it against an operating server:

    static      the provisioning scripts (`deploy/postgres/*.sql`) name exactly the tables and
                the revision the code requires, hard-code the `production` marker and carry no
                secret;
    real roles  on a throwaway cluster the three scripts create an owner (migrator) role and a
                runtime role, the owner runs Alembic and the grants, and then
                `verify_production_runtime` and `build_conversation_store` accept the runtime
                role — and refuse the owner, a superuser, and a runtime role that holds one
                privilege too many, **before** the instance lock is taken or recovery writes;
    refusals    a wrong marker, a 0001 schema and a port that is not the URL's stop a production
                start, and the scripts themselves refuse the wrong database, port, marker or a
                database holding anything else.

Needs `DASK_TEST_DATABASE_URL` (superuser on a disposable cluster, trust authentication) and a
`psql` client; skipped without them. Every database created here is named `dask_prod_*_test`, the
roles `dask_t_*`, and both are dropped afterwards.
"""

from __future__ import annotations

import re
import secrets
import shutil
import subprocess
from decimal import Decimal
from pathlib import Path

import pytest

from tests_app import pg_support
from tests_app.pg_support import requires_postgres

ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = ROOT / "deploy" / "postgres"
SCRIPTS = ("00_inspect.sql", "01_provision.sql", "02_grants.sql", "03_verify.sql")
# M11-3 / M11-4: owner-run registration of a price, an exchange rate, an external observation
# (not part of provisioning). Each names the values it refuses to run without.
REGISTRATION_REQUIRED = {
    "04_register_price.sql": ("db", "expected_port", "migrator", "model", "effective_from", "input_usd",
                              "output_usd", "source_url", "source_checked_at"),
    "05_register_fx_rate.sql": ("db", "expected_port", "migrator", "effective_from", "krw_per_usd",
                                "source_url", "source_checked_at"),
    "06_register_budget_observation.sql": ("db", "expected_port", "migrator", "month", "purpose", "cutoff_at",
                                           "external_spend_usd", "observed_at", "provider_view",
                                           "scope_description", "evidence_ref", "source_note",
                                           "key_scope_attested"),
}
REGISTRATION_SCRIPTS = tuple(REGISTRATION_REQUIRED)


# ------------------------------------------------------------------ static (no database)


def _script(name: str) -> str:
    return (SQL_DIR / name).read_text(encoding="utf-8")


def test_the_scripts_exist_and_are_the_documented_four_plus_three_registrations() -> None:
    assert sorted(p.name for p in SQL_DIR.glob("*.sql")) == sorted((*SCRIPTS, *REGISTRATION_SCRIPTS))
    assert (SQL_DIR / "README.md").is_file()


def test_the_grant_script_lists_exactly_the_tables_the_code_requires() -> None:
    from dask.infrastructure.persistence.postgres_production_guard import TABLE_RULES
    from dask.infrastructure.persistence.postgres_schema import (
        APPEND_ONLY_TABLES,
        CONVERSATION_TABLES,
        READ_ONLY_TABLES,
        REQUIRED_TABLES,
    )

    grants = _script("02_grants.sql")
    granted = re.search(r"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE(.*?)TO :\"runtime\";", grants, re.S)
    assert granted, "the DML grant is missing"
    tables = tuple(re.findall(r"public\.(\w+)", granted.group(1)))
    assert sorted(tables) == sorted(CONVERSATION_TABLES)
    # ADR-022 §3: the ledger is SELECT/INSERT only; prices and rates and the revision SELECT only.
    append_only = re.search(r"GRANT SELECT, INSERT ON TABLE(.*?)TO :\"runtime\";", grants, re.S)
    assert append_only and sorted(re.findall(r"public\.(\w+)", append_only.group(1))) == sorted(
        APPEND_ONLY_TABLES
    )
    selects = re.findall(r"GRANT SELECT ON TABLE(.*?)TO :\"runtime\";", grants, re.S)
    read_only = sorted(t for chunk in selects for t in re.findall(r"public\.(\w+)", chunk) if t != "alembic_version")
    assert read_only == sorted(READ_ONLY_TABLES)
    assert "GRANT SELECT ON TABLE public.alembic_version TO :\"runtime\";" in grants
    # Every table is in exactly one class, and the guard's rules and the grants agree.
    assert sorted(TABLE_RULES) == sorted((*REQUIRED_TABLES, "alembic_version"))
    for table in APPEND_ONLY_TABLES:
        assert TABLE_RULES[table][0] == ("SELECT", "INSERT")
        assert {"UPDATE", "DELETE", "TRUNCATE"} <= set(TABLE_RULES[table][1])
    # Nothing beyond the list: no blanket grant, no default privileges, no sequences.
    for script in SCRIPTS:
        text = _script(script)
        statements = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
        # (01 and 03 mention the phrase inside messages; a statement would be followed by GRANT/REVOKE)
        assert not re.search(r"ALTER\s+DEFAULT\s+PRIVILEGES[^;']*\b(GRANT|REVOKE)\b", statements, re.I)
        assert not re.search(r"GRANT\s+ALL", statements, re.I)


@pytest.mark.parametrize("script", ["02_grants.sql", "03_verify.sql"])
def test_the_scripts_require_exactly_the_revision_the_code_supports(script: str) -> None:
    from dask.infrastructure.persistence.postgres_conversations import EXPECTED_SCHEMA_REVISION

    literals = set(re.findall(r"'(000\d)'", _script(script)))
    assert literals == {EXPECTED_SCHEMA_REVISION}


def test_the_marker_is_a_literal_production_and_cannot_be_set_to_anything_else() -> None:
    provision = _script("01_provision.sql")
    assert re.findall(r"SET dask\.environment = '([^']*)'", provision) == ["production"]
    assert "-v marker" not in provision and ":'marker'" not in provision
    for script in SCRIPTS:
        for value in re.findall(r"dask\.environment\s*=\s*'([^']*)'", _script(script)):
            assert value == "production"


def test_no_script_carries_a_password_or_a_url() -> None:
    for script in SCRIPTS + REGISTRATION_SCRIPTS + ("README.md",):
        text = _script(script)
        assert not re.search(r"\bPASSWORD\s+'", text, re.I), script
        assert "postgresql+psycopg://" not in text.replace("postgresql+psycopg://<", ""), script
        assert not re.search(r"postgres(ql)?://[^\s<]*:[^\s<@]+@", text), script


def test_every_script_stops_at_the_first_error_and_demands_its_target() -> None:
    for script in SCRIPTS:
        text = _script(script)
        assert "\\set ON_ERROR_STOP on" in text
        for variable in ("db", "expected_port", "migrator", "runtime"):
            assert f"\\if :{{?{variable}}}" in text, (script, variable)


def test_the_registration_scripts_demand_their_target_and_the_owner_and_carry_no_price() -> None:
    for script in REGISTRATION_SCRIPTS:
        text = _script(script)
        assert "\\set ON_ERROR_STOP on" in text
        for variable in REGISTRATION_REQUIRED[script]:
            assert f"\\if :{{?{variable}}}" in text, (script, variable)
            assert f"RAISE EXCEPTION 'missing -v {variable}'" in text, (script, variable)  # fails, not just prints
        assert "run this step as the owner role" in text
        # Nothing is seeded or defaulted: every number arrives as a psql variable.
        assert not re.search(r"VALUES\s*\([^)]*\b\d+\.\d+\b", text), script
        from dask.infrastructure.persistence.postgres_conversations import EXPECTED_SCHEMA_REVISION

        assert re.findall(r"'(000\d)'", text) == [EXPECTED_SCHEMA_REVISION]


# ------------------------------------------------------------------ real roles


def _psql_available() -> bool:
    return shutil.which("psql") is not None


requires_psql = pytest.mark.skipif(not _psql_available(), reason="psql client not installed")


class Cluster:
    """A freshly provisioned `production` database on the disposable cluster."""

    def __init__(self, superuser_engine, database: str, migrator: str, runtime: str) -> None:
        self.superuser = superuser_engine
        self.database = database
        self.migrator = migrator
        self.runtime = runtime
        self.host = superuser_engine.url.host
        self.port = superuser_engine.url.port or 5432

    # -- psql ------------------------------------------------------------------

    def psql(self, script: str, *, as_user: str, database: str | None = None, **overrides: str):
        values = {
            "db": self.database,
            "expected_port": str(self.port),
            "migrator": self.migrator,
            "runtime": self.runtime,
            **overrides,
        }
        command = [
            "psql", "-X", "-v", "ON_ERROR_STOP=1", "-h", self.host, "-p", str(self.port),
            "-U", as_user, "-d", database or self.database, "-f", str(SQL_DIR / script),
        ]
        for name, value in values.items():
            command += ["-v", f"{name}={value}"]
        return subprocess.run(command, capture_output=True, text=True, timeout=60, check=False)

    # -- engines ---------------------------------------------------------------

    def url(self, user: str) -> str:
        return self.superuser.url.set(username=user, database=self.database).render_as_string(
            hide_password=False
        )

    def engine(self, user: str, **options):
        from dask.infrastructure.persistence.postgres_conversations import create_conversation_engine

        return create_conversation_engine(self.url(user), **options)

    def admin(self, sql: str) -> None:
        """A statement as the cluster superuser, in the provisioned database."""
        from sqlalchemy import create_engine

        engine = create_engine(self.url(self.superuser.url.username), isolation_level="AUTOCOMMIT")
        try:
            with engine.connect() as connection:
                connection.exec_driver_sql(sql)
        finally:
            engine.dispose()

    def repair(self) -> None:
        # The test drifts may have given the role attributes or memberships; repairing them is the
        # point, so the acknowledgement of what that takes away is part of the repair.
        for script, user, extra in (
            ("01_provision.sql", self.superuser.url.username, {"accept_existing_role_changes": "yes"}),
            ("02_grants.sql", self.migrator, {}),
        ):
            done = self.psql(script, as_user=user, **extra)
            assert done.returncode == 0, done.stderr

    def verify(self):
        return self.psql("03_verify.sql", as_user=self.superuser.url.username)


def _migrate(cluster: Cluster, user: str | None = None) -> None:
    from alembic import command
    from alembic.config import Config

    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "migrations"))
    engine = cluster.engine(user or cluster.migrator)
    try:
        with engine.connect() as connection:
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
            connection.commit()
    finally:
        engine.dispose()


@pytest.fixture(scope="module")
def cluster():
    yield from _provisioned_cluster()


@pytest.fixture
def isolated_cluster():
    """Use a fresh database when real-clock rows can overlap the fixed guard month."""
    yield from _provisioned_cluster()


def _provisioned_cluster():
    pytest.importorskip("alembic")
    pytest.importorskip("psycopg")
    pytest.importorskip("sqlalchemy")
    if not _psql_available():
        pytest.skip("psql client not installed")
    from sqlalchemy import create_engine

    suffix = secrets.token_hex(4)
    database = f"dask_prod_{suffix}_test"
    migrator, runtime = f"dask_t_mig_{suffix}", f"dask_t_app_{suffix}"
    base = create_engine(pg_support.URL, isolation_level="AUTOCOMMIT")
    pg_support.assert_disposable_target(base)
    with base.connect() as connection:
        connection.exec_driver_sql(f'CREATE DATABASE "{database}"')
    made = Cluster(base, database, migrator, runtime)
    try:
        # The disposable-target check again, now naming the new database.
        probe = made.engine(base.url.username)
        pg_support.assert_disposable_target(probe)
        probe.dispose()
        first = made.psql("01_provision.sql", as_user=base.url.username)
        assert first.returncode == 0, first.stderr
        _migrate(made)
        second = made.psql("02_grants.sql", as_user=migrator)
        assert second.returncode == 0, second.stderr
        third = made.verify()
        assert third.returncode == 0, third.stderr
        yield made
    finally:
        with base.connect() as connection:
            connection.exec_driver_sql(f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)')
            for role in (migrator, runtime):
                connection.exec_driver_sql(f'DROP ROLE IF EXISTS "{role}"')
        base.dispose()


def _production_settings(cluster: Cluster, user: str, **overrides):
    from dask.composition_root import Settings

    return Settings(
        environment="production",
        admin_bearer_secret="A" * 43,
        cors_allow_origins=("https://example.org",),
        conversation_store="postgres",
        database_url=cluster.url(user),
        **overrides,
    )


def _message(raised) -> str:
    return str(raised.value)


@requires_postgres
@requires_psql
def test_the_provisioned_runtime_role_passes_the_guard(cluster) -> None:
    from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime

    engine = cluster.engine(cluster.runtime)
    try:
        verify_production_runtime(engine)
    finally:
        engine.dispose()


@requires_postgres
@requires_psql
@pytest.mark.parametrize(
    ("user", "expected"),
    [
        ("owner", "owns"),
        ("superuser", "SUPERUSER"),
    ],
)
def test_the_guard_refuses_the_owner_role_and_a_superuser(cluster, user, expected) -> None:
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime

    name = {"owner": cluster.migrator, "superuser": cluster.superuser.url.username}[user]
    engine = cluster.engine(name)
    try:
        with pytest.raises(SystemFailure) as raised:
            verify_production_runtime(engine)
    finally:
        engine.dispose()
    message = _message(raised)
    assert expected in message
    # NFR-S05: neither the role, the database nor the address appears in the message.
    for secret in (cluster.migrator, cluster.runtime, cluster.database, cluster.host):
        assert secret not in message


# Each way a runtime role can hold one thing too many (or too few). The guard and the operator's
# 03_verify.sql must both see it, and `repair()` — scripts 01 and 02 again — must undo it.
_DRIFTS = [
    ("create_in_schema", "GRANT CREATE ON SCHEMA public TO {runtime}", "CREATE in schema public"),
    ("create_in_database", "GRANT CREATE ON DATABASE {db} TO {runtime}", "CREATE in the database"),
    ("truncate", "GRANT TRUNCATE ON turns TO {runtime}", "grants TRUNCATE"),
    ("references", "GRANT REFERENCES ON messages TO {runtime}", "grants REFERENCES"),
    ("trigger", "GRANT TRIGGER ON conversations TO {runtime}", "grants TRIGGER"),
    ("version_write", "GRANT UPDATE ON alembic_version TO {runtime}", "alembic_version grants"),
    ("missing_delete", "REVOKE DELETE ON citation_snapshots FROM {runtime}", "lacks DELETE"),
    ("missing_update_on_new_table", "REVOKE UPDATE ON structured_result_snapshots FROM {runtime}", "lacks UPDATE"),
    # M11-3 (ADR-022): the ledger is append-only, the price and rate tables read-only.
    ("ledger_update", "GRANT UPDATE ON llm_usage_ledger TO {runtime}", "grants UPDATE"),
    ("ledger_delete", "GRANT DELETE ON llm_usage_ledger TO {runtime}", "grants DELETE"),
    ("ledger_truncate", "GRANT TRUNCATE ON llm_usage_ledger TO {runtime}", "grants TRUNCATE"),
    ("ledger_trigger", "GRANT TRIGGER ON llm_usage_ledger TO {runtime}", "grants TRIGGER"),
    # has_table_privilege cannot see a column-level grant; the guard asks has_any_column_privilege.
    ("ledger_column_update", "GRANT UPDATE (model) ON llm_usage_ledger TO {runtime}", "grants UPDATE on a column"),
    ("ledger_column_references", "GRANT REFERENCES (call_id) ON llm_usage_ledger TO {runtime}", "grants REFERENCES on a column"),
    ("ledger_missing_insert", "REVOKE INSERT ON llm_usage_ledger FROM {runtime}", "lacks INSERT"),
    ("ledger_missing_select", "REVOKE SELECT ON llm_usage_ledger FROM {runtime}", "lacks SELECT"),
    ("price_insert", "GRANT INSERT ON llm_price_versions TO {runtime}", "grants INSERT"),
    ("price_update", "GRANT UPDATE ON llm_price_versions TO {runtime}", "grants UPDATE"),
    ("price_column_insert", "GRANT INSERT (model) ON llm_price_versions TO {runtime}", "grants INSERT on a column"),
    ("price_missing_select", "REVOKE SELECT ON llm_price_versions FROM {runtime}", "lacks SELECT"),
    ("fx_delete", "GRANT DELETE ON fx_rate_versions TO {runtime}", "grants DELETE"),
    ("fx_truncate", "GRANT TRUNCATE ON fx_rate_versions TO {runtime}", "grants TRUNCATE"),
    ("fx_column_update", "GRANT UPDATE (source_url) ON fx_rate_versions TO {runtime}", "grants UPDATE on a column"),
    ("version_column_update", "GRANT UPDATE (version_num) ON alembic_version TO {runtime}", "grants UPDATE on a column"),
    # M11-3 review: the five conversation tables get the column-level check too. REFERENCES is the
    # one column-capable privilege they must not grant; the required DML stays table-level, so a
    # column-level grant never stands in for it.
    ("conversations_column_references", "GRANT REFERENCES (conversation_id) ON conversations TO {runtime}", "grants REFERENCES on a column"),
    ("messages_column_references", "GRANT REFERENCES (message_id) ON messages TO {runtime}", "grants REFERENCES on a column"),
    ("turns_column_references", "GRANT REFERENCES (turn_id) ON turns TO {runtime}", "grants REFERENCES on a column"),
    ("citation_snapshots_column_references", "GRANT REFERENCES (message_id) ON citation_snapshots TO {runtime}", "grants REFERENCES on a column"),
    ("structured_snapshots_column_references", "GRANT REFERENCES (message_id) ON structured_result_snapshots TO {runtime}", "grants REFERENCES on a column"),
    ("turns_column_update_instead_of_table", "REVOKE UPDATE ON turns FROM {runtime}; GRANT UPDATE (status, claim_token) ON turns TO {runtime}", "lacks UPDATE"),
    ("messages_column_insert_instead_of_table", "REVOKE INSERT ON messages FROM {runtime}; GRANT INSERT (message_id, conversation_id, sequence, role, content, created_at) ON messages TO {runtime}", "lacks INSERT"),
    ("no_usage", "REVOKE USAGE ON SCHEMA public FROM {runtime}", "no USAGE"),
    ("createdb", "ALTER ROLE {runtime} CREATEDB", "CREATEDB"),
    ("createrole", "ALTER ROLE {runtime} CREATEROLE", "CREATEROLE"),
    ("replication", "ALTER ROLE {runtime} REPLICATION", "REPLICATION"),
    ("bypassrls", "ALTER ROLE {runtime} BYPASSRLS", "BYPASSRLS"),
    ("member_of_owner", "GRANT {migrator} TO {runtime}", "owner of"),
    ("write_all_data", "GRANT pg_write_all_data TO {runtime}", "pg_write_all_data"),
    ("read_server_files", "GRANT pg_read_server_files TO {runtime}", "pg_read_server_files"),
    ("public_create", "GRANT CREATE ON SCHEMA public TO PUBLIC", "CREATE in schema public"),
]


@requires_postgres
@requires_psql
@pytest.mark.parametrize(("name", "sql", "expected"), _DRIFTS, ids=[d[0] for d in _DRIFTS])
def test_the_guard_and_the_verify_script_both_refuse_one_privilege_too_many_or_too_few(
    cluster, name, sql, expected
) -> None:
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime

    cluster.admin(sql.format(runtime=cluster.runtime, migrator=cluster.migrator, db=f'"{cluster.database}"'))
    try:
        engine = cluster.engine(cluster.runtime)
        try:
            with pytest.raises(SystemFailure) as raised:
                verify_production_runtime(engine)
        finally:
            engine.dispose()
        assert expected in _message(raised)
        assert cluster.runtime not in _message(raised)
        verdict = cluster.verify()
        assert verdict.returncode != 0, "03_verify.sql accepted what the application guard refuses"
    finally:
        cluster.admin("GRANT USAGE ON SCHEMA public TO " + cluster.runtime)
        cluster.admin(f"REVOKE {cluster.migrator} FROM {cluster.runtime}") if name == "member_of_owner" else None
        cluster.repair()
    clean = cluster.verify()
    assert clean.returncode == 0, clean.stderr
    engine = cluster.engine(cluster.runtime)
    try:
        verify_production_runtime(engine)
    finally:
        engine.dispose()


@requires_postgres
@requires_psql
def test_the_guard_refuses_a_server_that_is_not_the_port_the_url_names(cluster) -> None:
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime
    from tests_app.test_postgres_api_integration import TcpProxy

    proxy = TcpProxy(cluster.host, cluster.port)
    proxy.start()
    try:
        engine = cluster.engine(cluster.runtime)
        engine.dispose()
        from dask.infrastructure.persistence.postgres_conversations import create_conversation_engine

        url = cluster.superuser.url.set(username=cluster.runtime, database=cluster.database, port=proxy.port)
        through_proxy = create_conversation_engine(url.render_as_string(hide_password=False))
        try:
            with pytest.raises(SystemFailure) as raised:
                verify_production_runtime(through_proxy)
        finally:
            through_proxy.dispose()
    finally:
        proxy.stop()
    assert "port differs" in _message(raised)


@requires_postgres
@requires_psql
def test_the_guard_refuses_a_database_name_the_server_does_not_report(cluster) -> None:
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime

    engine = cluster.engine(cluster.runtime)
    try:
        # What a rewriting proxy or pooler would cause: the URL says one database, the server another.
        engine.url = engine.url.set(database="another_database")
        with pytest.raises(SystemFailure) as raised:
            verify_production_runtime(engine)
    finally:
        engine.dispose()
    assert "different database" in _message(raised)
    assert "another_database" not in _message(raised)


@requires_postgres
@requires_psql
def test_the_guard_judges_the_session_role_not_a_role_the_session_was_switched_to(cluster) -> None:
    """A login as a stronger role made to look like the runtime role (`options=-c role=…`)."""
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime

    # A superuser may always switch; the owner role may once it is (wrongly) a member of the runtime role.
    cluster.admin(f"GRANT {cluster.runtime} TO {cluster.migrator}")
    try:
        _check_switched_sessions(cluster)
    finally:
        cluster.admin(f"REVOKE {cluster.runtime} FROM {cluster.migrator}")


def _check_switched_sessions(cluster) -> None:
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime

    for login in (cluster.migrator, cluster.superuser.url.username):
        engine = cluster.engine(login, connect_args={"options": f"-c role={cluster.runtime}"})
        try:
            with engine.connect() as connection:  # the switch really happened: the runtime role is current
                assert connection.exec_driver_sql("SELECT current_user").scalar() == cluster.runtime
            with pytest.raises(SystemFailure) as raised:
                verify_production_runtime(engine)
        finally:
            engine.dispose()
        assert "session role was switched" in _message(raised)
        assert login not in _message(raised) and cluster.runtime not in _message(raised)


@requires_postgres
@requires_psql
def test_the_guard_refuses_a_session_user_the_url_does_not_name(cluster) -> None:
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime

    engine = cluster.engine(cluster.runtime)
    try:
        engine.url = engine.url.set(username=cluster.migrator)  # what a user-rewriting layer would cause
        with pytest.raises(SystemFailure) as raised:
            verify_production_runtime(engine)
    finally:
        engine.dispose()
    assert "not the user the URL names" in _message(raised)


@requires_postgres
@requires_psql
def test_a_socket_style_url_is_checked_against_the_servers_own_port(cluster) -> None:
    """Over a socket there is no port in the authority: it is the `port=` parameter, and the server's
    own `port` setting is what it is compared with (no TCP address exists to compare)."""
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_production_guard import (
        expected_port,
        verify_production_runtime,
    )

    from sqlalchemy.engine import URL

    engine = cluster.engine(cluster.runtime)

    def without_authority_port(**query: str) -> URL:
        # URL.set(port=None) means "unchanged", so build the URL again.
        real = engine.url
        return URL.create(
            real.drivername, username=real.username, password=real.password, host=real.host,
            port=None, database=real.database, query=query,
        )

    try:
        engine.url = without_authority_port(port=str(cluster.port))
        assert expected_port(engine.url) == cluster.port
        verify_production_runtime(engine)  # the same server, the port named the socket way
        engine.url = without_authority_port(port="1")
        with pytest.raises(SystemFailure) as raised:
            verify_production_runtime(engine)
        assert "port differs" in _message(raised)
        engine.url = without_authority_port()  # libpq's default, 5432, is not this cluster
        with pytest.raises(SystemFailure):
            verify_production_runtime(engine)
    finally:
        engine.dispose()


def test_expected_port_follows_libpq() -> None:
    from sqlalchemy.engine import make_url

    from dask.infrastructure.persistence.postgres_production_guard import expected_port

    assert expected_port(make_url("postgresql+psycopg://u@127.0.0.1:5433/d")) == 5433
    assert expected_port(make_url("postgresql+psycopg://u@/d?host=/run/postgresql&port=5433")) == 5433
    assert expected_port(make_url("postgresql+psycopg://u@/d?host=/run/postgresql")) == 5432


@requires_postgres
@requires_psql
@pytest.mark.parametrize(
    ("setup", "teardown", "expected"),
    [
        (
            "CREATE FUNCTION public.owned_by_runtime() RETURNS integer LANGUAGE sql AS 'SELECT 1';"
            " ALTER FUNCTION public.owned_by_runtime() OWNER TO {runtime}",
            "DROP FUNCTION public.owned_by_runtime()",
            "owns function",
        ),
        (
            "CREATE TYPE public.owned_type AS ENUM ('a'); ALTER TYPE public.owned_type OWNER TO {runtime}",
            "DROP TYPE public.owned_type",
            "owns type",
        ),
    ],
    ids=["function", "type"],
)
def test_the_guard_refuses_a_runtime_role_that_owns_any_other_object_of_the_database(
    cluster, setup, teardown, expected
) -> None:
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime

    cluster.admin(setup.format(runtime=cluster.runtime))
    try:
        engine = cluster.engine(cluster.runtime)
        try:
            with pytest.raises(SystemFailure) as raised:
                verify_production_runtime(engine)
        finally:
            engine.dispose()
        assert expected in _message(raised)
        assert cluster.verify().returncode != 0, "03_verify.sql must see what the guard sees"
    finally:
        cluster.admin(teardown)
    assert cluster.verify().returncode == 0


# ------------------------------------------------------------------ the whole start-up


def _superuser_engine(cluster):
    from sqlalchemy import create_engine

    return create_engine(cluster.url(cluster.superuser.url.username))


@requires_postgres
@requires_psql
def test_a_production_start_with_the_runtime_role_serves_and_keeps_the_conversation(cluster) -> None:
    from dask.composition_root.wiring import build_conversation_store
    from tests_app.test_postgres_instance_lock import instance_lock_holder_pid

    watcher = _superuser_engine(cluster)
    store = build_conversation_store(_production_settings(cluster, cluster.runtime))
    try:
        assert store.backend == "postgres" and store.gate is not None
        assert instance_lock_holder_pid(watcher) is not None
        # Round trip through the real service with the least-privileged role.
        created = store.service.create("owner-prod")
        again = store.service.get_owned(created.conversation_id, "owner-prod")
        assert again.conversation_id == created.conversation_id
        store.service.delete_owned(created.conversation_id, "owner-prod")
    finally:
        store.close()
    try:
        assert instance_lock_holder_pid(watcher) is None
    finally:
        watcher.dispose()


@requires_postgres
@requires_psql
@pytest.mark.parametrize("user", ["owner", "superuser"])
def test_a_production_start_with_an_over_privileged_role_stops_before_the_lock_and_before_recovery(
    cluster, user
) -> None:
    from dask.composition_root.wiring import build_conversation_store
    from dask.errors import SystemFailure
    from tests_app.test_postgres_instance_lock import instance_lock_holder_pid, strand, turn_row

    name = {"owner": cluster.migrator, "superuser": cluster.superuser.url.username}[user]
    engine = _superuser_engine(cluster)
    try:
        strand(engine, "c-stranded", "t-stranded", "tok-stranded")
        with pytest.raises(SystemFailure):
            build_conversation_store(_production_settings(cluster, name))
        # Recovery would have failed this turn; the lock would be visible. Neither happened.
        assert turn_row(engine, "c-stranded", "t-stranded") == ("PROCESSING", "tok-stranded")
        assert instance_lock_holder_pid(engine) is None
        with engine.begin() as connection:
            connection.exec_driver_sql("DELETE FROM conversations WHERE conversation_id = 'c-stranded'")
    finally:
        engine.dispose()


@requires_postgres
@requires_psql
def test_a_production_start_recovers_a_stranded_turn_once_the_guard_has_passed(cluster) -> None:
    from dask.composition_root.wiring import build_conversation_store
    from tests_app.test_postgres_instance_lock import strand, turn_row

    engine = _superuser_engine(cluster)
    try:
        strand(engine, "c-orphan", "t-orphan", "tok-orphan")
        store = build_conversation_store(_production_settings(cluster, cluster.runtime))
        try:
            assert turn_row(engine, "c-orphan", "t-orphan") == ("FAILED", None)
        finally:
            store.close()
        with engine.begin() as connection:
            connection.exec_driver_sql("DELETE FROM conversations WHERE conversation_id = 'c-orphan'")
    finally:
        engine.dispose()


@requires_postgres
@requires_psql
@pytest.mark.parametrize(
    ("marker", "message"),
    [("test", "does not match"), ("local", "does not match"), ("Staging", "does not match"), (None, "no 'dask.environment' marker")],
)
def test_a_production_start_needs_the_production_marker(cluster, marker, message) -> None:
    from dask.composition_root.wiring import build_conversation_store
    from dask.errors import SystemFailure

    statement = (
        f'ALTER DATABASE "{cluster.database}" RESET dask.environment'
        if marker is None
        else f"ALTER DATABASE \"{cluster.database}\" SET dask.environment = '{marker}'"
    )
    cluster.admin(statement)
    try:
        with pytest.raises(SystemFailure) as raised:
            build_conversation_store(_production_settings(cluster, cluster.runtime))
        assert message in _message(raised)
        assert cluster.verify().returncode != 0
    finally:
        cluster.admin(f"ALTER DATABASE \"{cluster.database}\" SET dask.environment = 'production'")


@requires_postgres
@requires_psql
def test_a_process_of_another_environment_still_cannot_use_the_production_database(cluster) -> None:
    from dask.composition_root import Settings
    from dask.composition_root.wiring import build_conversation_store
    from dask.errors import SystemFailure

    for environment in ("test", "local"):
        settings = Settings(
            environment=environment, conversation_store="postgres", database_url=cluster.url(cluster.runtime)
        )
        with pytest.raises(SystemFailure) as raised:
            build_conversation_store(settings)
        assert "does not match" in _message(raised)


@requires_postgres
@requires_psql
@pytest.mark.parametrize("revision", ["0001", "0002", "0003", ""])
def test_a_production_start_needs_exactly_the_supported_revision(cluster, revision) -> None:
    from dask.composition_root.wiring import build_conversation_store
    from dask.errors import SystemFailure

    cluster.admin(f"UPDATE alembic_version SET version_num = '{revision}'")
    try:
        with pytest.raises(SystemFailure) as raised:
            build_conversation_store(_production_settings(cluster, cluster.superuser.url.username))
        assert "revision" in _message(raised)
        assert cluster.verify().returncode != 0
    finally:
        cluster.admin(f"UPDATE alembic_version SET version_num = '{pg_support.head_revision()}'")


# ------------------------------------------------------------------ the scripts' own refusals


@requires_postgres
@requires_psql
def test_the_scripts_are_idempotent_and_leave_the_state_verified(cluster) -> None:
    for _ in range(2):
        cluster.repair()
        assert cluster.verify().returncode == 0


@requires_postgres
@requires_psql
@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({"db": "dask_prod_someone_else_test"}, "not the one named"),
        ({"expected_port": "5433"}, "different port"),
        ({"expected_port": "5432"}, "different port"),
        ({"runtime": "same_role", "migrator": "same_role"}, "two different roles"),
        ({"runtime": "Bad-Role"}, "lowercase"),
        ({"runtime": "pg_evil"}, "system names"),
        ({"migrator": "postgres"}, "system names"),
    ],
)
def test_provisioning_refuses_the_wrong_target_or_role_names_and_changes_nothing(
    cluster, overrides, expected
) -> None:
    before = cluster.verify()
    refused = cluster.psql("01_provision.sql", as_user=cluster.superuser.url.username, **overrides)
    assert refused.returncode != 0 and expected in refused.stderr
    assert "CREATE ROLE" not in refused.stdout
    for role in {overrides.get("runtime"), overrides.get("migrator")} - {None, cluster.runtime, cluster.migrator}:
        exists = _role_exists(cluster, role)
        assert not exists, "a refused run must not have created a role"
    assert cluster.verify().returncode == before.returncode == 0


def _role_exists(cluster, role: str) -> bool:
    engine = _superuser_engine(cluster)
    try:
        with engine.connect() as connection:
            return bool(
                connection.exec_driver_sql("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).scalar()
            )
    finally:
        engine.dispose()


@requires_postgres
@requires_psql
def test_provisioning_refuses_a_database_marked_for_another_environment(cluster) -> None:
    cluster.admin(f"ALTER DATABASE \"{cluster.database}\" SET dask.environment = 'test'")
    try:
        refused = cluster.psql("01_provision.sql", as_user=cluster.superuser.url.username)
        assert refused.returncode != 0 and "marker that is not production" in refused.stderr
        # And it did not overwrite the marker.
        assert cluster.verify().returncode != 0
        assert _marker(cluster) == "test"
    finally:
        cluster.admin(f"ALTER DATABASE \"{cluster.database}\" SET dask.environment = 'production'")
    assert cluster.verify().returncode == 0


def _marker(cluster) -> str | None:
    engine = _superuser_engine(cluster)
    try:
        with engine.connect() as connection:
            return connection.exec_driver_sql(
                "SELECT substr(s, length('dask.environment') + 2) FROM pg_db_role_setting r,"
                " unnest(r.setconfig) AS s WHERE r.setrole = 0 AND r.setdatabase ="
                " (SELECT oid FROM pg_database WHERE datname = current_database())"
                " AND s LIKE 'dask.environment=%%'"
            ).scalar()
    finally:
        engine.dispose()


@requires_postgres
@requires_psql
def test_provisioning_refuses_a_database_that_holds_anything_else(cluster) -> None:
    cluster.admin("CREATE TABLE someone_elses_data (id integer)")
    try:
        refused = cluster.psql("01_provision.sql", as_user=cluster.superuser.url.username)
        assert refused.returncode != 0
        assert "not Conversation tables" in refused.stderr and "someone_elses_data" in refused.stderr
    finally:
        cluster.admin("DROP TABLE someone_elses_data")


@requires_postgres
@requires_psql
def test_provisioning_refuses_a_runtime_role_that_owns_the_database_or_a_table(cluster) -> None:
    cluster.admin(f'ALTER DATABASE "{cluster.database}" OWNER TO {cluster.runtime}')
    try:
        refused = cluster.psql("01_provision.sql", as_user=cluster.superuser.url.username)
        assert refused.returncode != 0 and "owns the database" in refused.stderr
        assert cluster.verify().returncode != 0
    finally:
        cluster.admin(f'ALTER DATABASE "{cluster.database}" OWNER TO {cluster.superuser.url.username}')
        cluster.repair()  # an ownership change moves the owner's grants with it
    cluster.admin(f"ALTER TABLE turns OWNER TO {cluster.runtime}")
    try:
        refused = cluster.psql("01_provision.sql", as_user=cluster.superuser.url.username)
        assert refused.returncode != 0 and "owns Conversation tables" in refused.stderr
    finally:
        cluster.admin(f"ALTER TABLE turns OWNER TO {cluster.migrator}")
        cluster.repair()
    assert cluster.verify().returncode == 0


@requires_postgres
@requires_psql
def test_the_grant_step_must_run_as_the_owner_and_only_on_the_supported_revision(cluster) -> None:
    wrong_user = cluster.psql("02_grants.sql", as_user=cluster.superuser.url.username)
    assert wrong_user.returncode != 0 and "as the owner role" in wrong_user.stderr

    cluster.admin("UPDATE alembic_version SET version_num = '0001'")
    try:
        wrong_revision = cluster.psql("02_grants.sql", as_user=cluster.migrator)
        assert wrong_revision.returncode != 0 and f"not {pg_support.head_revision()}" in wrong_revision.stderr
    finally:
        cluster.admin(f"UPDATE alembic_version SET version_num = '{pg_support.head_revision()}'")

    cluster.admin(f"ALTER TABLE messages OWNER TO {cluster.superuser.url.username}")
    try:
        foreign = cluster.psql("02_grants.sql", as_user=cluster.migrator)
        assert foreign.returncode != 0 and "not owned by the owner role" in foreign.stderr
    finally:
        cluster.admin(f"ALTER TABLE messages OWNER TO {cluster.migrator}")
        cluster.repair()
    assert cluster.verify().returncode == 0


@requires_postgres
@requires_psql
def test_the_grant_step_removes_a_privilege_the_runtime_role_should_not_have(cluster) -> None:
    cluster.admin(f"GRANT ALL ON TABLE turns, alembic_version TO {cluster.runtime}")
    assert cluster.verify().returncode != 0
    done = cluster.psql("02_grants.sql", as_user=cluster.migrator)
    assert done.returncode == 0, done.stderr
    assert cluster.verify().returncode == 0


@requires_postgres
@requires_psql
def test_the_verify_script_can_require_that_a_developer_role_cannot_connect(cluster) -> None:
    developer = f"dask_t_dev_{secrets.token_hex(3)}"
    cluster.admin(f"CREATE ROLE {developer} LOGIN")
    try:
        # The database is closed to PUBLIC by script 01, so an ordinary role cannot connect.
        ok = cluster.psql("03_verify.sql", as_user=cluster.superuser.url.username, dev_role=developer)
        assert ok.returncode == 0, ok.stderr
        cluster.admin(f'GRANT CONNECT ON DATABASE "{cluster.database}" TO {developer}')
        bad = cluster.psql("03_verify.sql", as_user=cluster.superuser.url.username, dev_role=developer)
        assert bad.returncode != 0 and "dev_role role can CONNECT" in bad.stderr
        # The operating guard does not look at other roles, and says so by not failing for it.
        from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime

        engine = cluster.engine(cluster.runtime)
        try:
            verify_production_runtime(engine)
        finally:
            engine.dispose()
    finally:
        cluster.admin(f'REVOKE CONNECT ON DATABASE "{cluster.database}" FROM {developer}')
        cluster.admin(f"DROP ROLE {developer}")


@requires_postgres
@requires_psql
@pytest.mark.parametrize(
    ("grant", "expected"),
    [
        ('GRANT CONNECT ON DATABASE "{db}" TO {other}', "the database grants a privilege directly"),
        ("GRANT USAGE ON SCHEMA public TO {other}", "schema public grants a privilege directly"),
        ("GRANT SELECT ON turns TO {other}", "table turns grants a privilege directly"),
        ("GRANT SELECT (turn_id) ON turns TO {other}", "table turns (column turn_id) grants a privilege directly"),
        ("GRANT SELECT (turn_id) ON turns TO PUBLIC", "to role PUBLIC"),
    ],
    ids=["database", "schema", "table", "column", "column-to-public"],
)
def test_the_verify_script_fails_on_a_direct_privilege_left_to_any_other_role(
    cluster, grant, expected
) -> None:
    """The previous owner's (or another service's) leftover grants are not the scripts' to remove —
    02 touches only PUBLIC and the runtime role — so 03 must make them visible."""
    other = f"dask_t_bystander_{secrets.token_hex(3)}"
    cluster.admin(f"CREATE ROLE {other} NOLOGIN")
    try:
        cluster.admin(grant.format(db=cluster.database, other=other))
        failed = cluster.verify()
        assert failed.returncode != 0 and expected in failed.stderr
        assert other in failed.stderr or "PUBLIC" in grant
    finally:
        cluster.admin("REVOKE ALL (turn_id) ON turns FROM PUBLIC")
        cluster.admin(f"DROP OWNED BY {other}")  # in this database only; the role is ours
        cluster.admin(f"DROP ROLE {other}")
    assert cluster.verify().returncode == 0


@requires_postgres
@requires_psql
def test_the_runtime_role_cannot_change_the_schema_the_revision_or_the_marker(cluster) -> None:
    from sqlalchemy.exc import DBAPIError

    engine = cluster.engine(cluster.runtime)
    try:
        for statement in (
            "CREATE TABLE intruder (id integer)",
            "CREATE TEMPORARY TABLE intruder (id integer)",
            "DROP TABLE turns",
            "TRUNCATE messages",
            "ALTER TABLE turns ADD COLUMN x integer",
            "UPDATE alembic_version SET version_num = '0000'",
            "DELETE FROM alembic_version",
            "UPDATE llm_usage_ledger SET model = 'x'",
            "DELETE FROM llm_usage_ledger",
            "TRUNCATE llm_usage_ledger",
            "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
            " output_usd_per_mtok, source_url, source_checked_at)"
            " VALUES (repeat('a', 32), 'm', now(), 1, 1, 'https://example.org', now())",
            "TRUNCATE fx_rate_versions",
            f"ALTER DATABASE \"{cluster.database}\" SET dask.environment = 'test'",
            "CREATE SCHEMA other",
        ):
            with pytest.raises(DBAPIError) as raised, engine.begin() as connection:
                connection.exec_driver_sql(statement)
            assert getattr(raised.value.orig, "sqlstate", None) == "42501", statement
        # But it does the work of the service.
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "INSERT INTO conversations (conversation_id, owner_id, created_at)"
                " VALUES ('c-dml', 'o', now())"
            )
            connection.exec_driver_sql("DELETE FROM conversations WHERE conversation_id = 'c-dml'")
    finally:
        engine.dispose()


# ------------------------------------------------------- the usage ledger under the runtime role (M11-3)


def _ledger_record(**kwargs):
    from dask.usage import CallOutcome, TokenUsage, UsagePurpose, UsageRecord, UsageStatus

    return UsageRecord(
        purpose=UsagePurpose.GENERATION, outcome=CallOutcome.SUCCEEDED,
        usage_status=UsageStatus.REPORTED, usage=TokenUsage(10, 2, 0), model="model-a", **kwargs
    )


@requires_postgres
@requires_psql
def test_the_runtime_role_appends_to_the_ledger_reads_it_and_cannot_change_or_empty_it(isolated_cluster) -> None:
    from sqlalchemy.exc import DBAPIError

    from dask.infrastructure.persistence.postgres_usage_ledger import PostgresUsageLedger
    from dask.usage_ledger import CalendarMonth, LedgerHealthState

    cluster = isolated_cluster
    engine = cluster.engine(cluster.runtime, pool_size=2, max_overflow=0)
    ledger = PostgresUsageLedger(engine)
    try:
        record = _ledger_record()
        ledger.sink.record(record)
        ledger.sink.record(record)                    # idempotent: INSERT … ON CONFLICT DO NOTHING + SELECT
        assert ledger.health.snapshot().state is LedgerHealthState.OK, ledger.health.snapshot()
        spend = ledger.reader.monthly_spend(CalendarMonth.containing(record.occurred_at))
        assert spend.calls_total == 1 and spend.unknown_calls == 1  # reads prices; none registered
        for statement in (
            "UPDATE llm_usage_ledger SET model = 'x'",
            "DELETE FROM llm_usage_ledger",
            "TRUNCATE llm_usage_ledger",
            f"INSERT INTO llm_usage_ledger (call_id, occurred_at, purpose, outcome, usage_status)"
            f" VALUES ('{record.call_id}', now(), 'GENERATION', 'SUCCEEDED', 'UNAVAILABLE')"
            f" ON CONFLICT (call_id) DO UPDATE SET model = 'x'",
            "UPDATE llm_price_versions SET model = 'x'",
            "DELETE FROM fx_rate_versions",
        ):
            with pytest.raises(DBAPIError) as raised, engine.begin() as connection:
                connection.exec_driver_sql(statement)
            assert getattr(raised.value.orig, "sqlstate", None) == "42501", statement  # insufficient_privilege
    finally:
        engine.dispose()


@requires_postgres
@requires_psql
def test_the_owner_role_registers_prices_but_the_triggers_still_refuse_any_change(cluster) -> None:
    from sqlalchemy import text
    from sqlalchemy.exc import DBAPIError

    engine = cluster.engine(cluster.migrator)
    try:
        with engine.begin() as connection:
            connection.execute(text(
                "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
                " output_usd_per_mtok, source_url, source_checked_at)"
                " VALUES (repeat('b', 32), 'guard-model', now(), 1, 1, 'https://example.org/p', now())"
            ))
        # restrict_violation from the append-only trigger. A plain TRUNCATE is refused even earlier:
        # the budget guard's reservations reference the price table (0004) and PostgreSQL will not
        # truncate a referenced table (0A000) — with CASCADE it is the trigger that refuses.
        for statement, expected in (
            ("UPDATE llm_price_versions SET input_usd_per_mtok = 2", "23001"),
            ("DELETE FROM llm_price_versions", "23001"),
            ("TRUNCATE llm_price_versions", "0A000"),
            ("TRUNCATE llm_price_versions CASCADE", "23001"),
        ):
            with pytest.raises(DBAPIError) as raised, engine.begin() as connection:
                connection.exec_driver_sql(statement)
            assert getattr(raised.value.orig, "sqlstate", None) == expected, statement
    finally:
        engine.dispose()


def pin_budget_clock(monkeypatch, instant) -> None:
    """The clock the budget guard reads from the database, fixed. The budget guard judges a month by its own
    record (S7), and these tests use fixed dates in a cluster shared by the module."""
    import dask.infrastructure.persistence.postgres_budget_guard as guard_module

    monkeypatch.setattr(
        guard_module,
        "_FACTS",
        __import__("sqlalchemy").text(
            "SELECT TIMESTAMPTZ '" + instant.isoformat() + "', current_setting('transaction_isolation')"
        ),
    )


def collect_budget_since(cluster) -> None:
    """An epoch from long before the months used, with the guard and the ledger on: collection under way."""
    cluster.admin(
        "INSERT INTO llm_budget_epochs (epoch_id, started_at, environment, schema_revision, guard_mode,"
        " ledger_enabled, model, config_fingerprint, budget_krw, usable_ratio)"
        " VALUES (repeat('9', 32), '2026-08-01T00:00:00Z', 'production', '" + pg_support.head_revision() + "',"
        " 'ENFORCE', TRUE, 'budget-model', repeat('ab', 32), 5000, 0.9) ON CONFLICT (epoch_id) DO NOTHING"
    )


@requires_postgres
@requires_psql
def test_the_budget_guard_reserves_in_production_as_the_runtime_role_and_refuses_the_rest(cluster, monkeypatch) -> None:
    """M11-4 S5 with the real roles: the least-privileged runtime role is enough to open the guard,
    record its epoch, reserve and read the month; the owner and the superuser are refused; and what the
    role may not do (change or remove a reservation, register a price) stays refused."""
    from datetime import datetime, timezone
    from decimal import Decimal

    from sqlalchemy import text
    from sqlalchemy.exc import DBAPIError

    from dask.budget import BlockReason, BudgetBlocked, BudgetConfig
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_budget_guard import open_budget_guard
    from dask.usage import UsagePurpose
    from dask.usage_ledger import CalendarMonth

    config = BudgetConfig(
        krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192, unknown_call_penalty_usd=Decimal("0.05")
    )
    cluster.admin(
        "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
        " cached_input_usd_per_mtok, output_usd_per_mtok, source_url, source_checked_at,"
        " budget_assumption_set, service_tier_policy, dedicated_key_attested, regional_processing,"
        " assumption_evidence_urls, assumption_checked_at)"
        " VALUES (repeat('c', 32), 'budget-model', '2026-01-01T00:00:00Z', 0.75, 0.075, 4.50,"
        " 'https://example.org/p', '2026-12-10T00:00:00Z', 'budget-assumptions-v1', 'PINNED_DEFAULT', TRUE, 'NONE',"
        " 'https://example.org/e', '2026-12-10T00:00:00Z')"
    )
    # The guard needs uninterrupted collection and no unreserved row in the fixed December window.
    at = datetime(2026, 12, 10, 3, 0, tzinfo=timezone.utc)
    pin_budget_clock(monkeypatch, datetime(2026, 12, 10, 4, 0, tzinfo=timezone.utc))
    collect_budget_since(cluster)

    def open_as(user):
        return open_budget_guard(
            cluster.url(user), environment="production", connect_timeout_seconds=3, config=config,
            model="budget-model", pool_size=2,
        )

    for user in (cluster.migrator, cluster.superuser.url.username):
        with pytest.raises(SystemFailure) as raised:
            open_as(user)
        assert cluster.database not in str(raised.value)

    guard = open_as(cluster.runtime)
    try:
        # The cluster is shared by the tests of this module: what an earlier one left in the month is
        # the baseline, and only this test's own reservation is asserted.
        baseline = guard.spend(CalendarMonth(2026, 12)).total_usd
        quote = guard.reserve(
            call_id="d" * 32, occurred_at=at, purpose=UsagePurpose.GENERATION, model="budget-model", prompt_bytes=1000
        )
        assert quote.reserved_usd == Decimal("0.037806")
        assert guard.spend(quote.month).total_usd == baseline + Decimal("0.037806")
        with pytest.raises(BudgetBlocked) as blocked:  # no price for this model: refused, nothing written
            guard.reserve(
                call_id="e" * 32, occurred_at=at, purpose=UsagePurpose.GENERATION, model="other-model", prompt_bytes=1
            )
        assert blocked.value.reasons == (BlockReason.PRICE_MISSING,)
        with pytest.raises(BudgetBlocked) as again:  # the same call id twice: refused, counted once
            guard.reserve(
                call_id="d" * 32, occurred_at=at, purpose=UsagePurpose.GENERATION, model="budget-model", prompt_bytes=1000
            )
        assert again.value.reasons == (BlockReason.GUARD_UNAVAILABLE,)
        assert guard.spend(quote.month).total_usd == baseline + Decimal("0.037806")
    finally:
        guard.close()

    runtime = cluster.engine(cluster.runtime)
    try:
        with runtime.connect() as connection:
            assert connection.execute(
                text("SELECT count(*) FROM llm_budget_reservations WHERE call_id = :id"), {"id": "d" * 32}
            ).scalar_one() == 1
            assert connection.execute(text("SELECT count(*) FROM llm_budget_epochs")).scalar_one() >= 1
        # The role that may append a reservation may not rewrite, remove or price anything.
        for statement in (
            "UPDATE llm_budget_reservations SET reserved_usd = 0",
            "DELETE FROM llm_budget_reservations",
            "TRUNCATE llm_budget_reservations",
            "UPDATE llm_budget_epochs SET guard_mode = 'OFF'",
            "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
            " output_usd_per_mtok, source_url, source_checked_at)"
            " VALUES (repeat('f', 32), 'x', now(), 1, 1, 'https://example.org/p', now())",
        ):
            with pytest.raises(DBAPIError) as refused, runtime.begin() as connection:
                connection.exec_driver_sql(statement)
            assert getattr(refused.value.orig, "sqlstate", None) == "42501", statement  # insufficient_privilege
    finally:
        runtime.dispose()


@requires_postgres
@requires_psql
def test_the_assumption_checks_run_as_the_runtime_role_and_fail_closed_without_the_privileges(cluster, monkeypatch) -> None:
    """M11-4 S6 with the real roles: the attestation and the invariants are read with the privileges the
    runtime role actually has, a violation written by the runtime role blocks the model, and a privilege
    that is taken away blocks the call instead of letting it through unchecked."""
    from datetime import datetime, timezone
    from decimal import Decimal

    from sqlalchemy import text

    from dask.budget import BlockReason, BudgetBlocked, BudgetConfig, Invariant
    from dask.infrastructure.persistence.postgres_budget_guard import open_budget_guard
    from dask.usage import UsagePurpose

    config = BudgetConfig(
        krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192, unknown_call_penalty_usd=Decimal("0.05")
    )
    at = datetime(2026, 12, 12, 3, 0, tzinfo=timezone.utc)
    pin_budget_clock(monkeypatch, datetime(2026, 12, 12, 4, 0, tzinfo=timezone.utc))
    collect_budget_since(cluster)
    # an attested model, and one whose price carries no attestation
    cluster.admin(
        "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
        " output_usd_per_mtok, source_url, source_checked_at, budget_assumption_set, service_tier_policy,"
        " dedicated_key_attested, regional_processing, assumption_evidence_urls, assumption_checked_at)"
        " VALUES (repeat('7', 32), 's6-attested', '2026-01-01T00:00:00Z', 1, 1, 'https://example.org/p',"
        " '2026-12-12T00:00:00Z', 'budget-assumptions-v1', 'PINNED_DEFAULT', TRUE, 'NONE', 'https://example.org/e',"
        " '2026-12-12T00:00:00Z'),"
        " (repeat('8', 32), 's6-bare', '2026-01-01T00:00:00Z', 1, 1, 'https://example.org/p', '2026-12-12T00:00:00Z',"
        " NULL, NULL, NULL, NULL, NULL, NULL)"
    )

    def open_runtime():
        return open_budget_guard(
            cluster.url(cluster.runtime), environment="production", connect_timeout_seconds=3, config=config,
            model="s6-attested", pool_size=2, service_tier_policy="PINNED_DEFAULT",
        )

    def reserve(guard, model, call_id):
        return guard.reserve(
            call_id=call_id, occurred_at=at, purpose=UsagePurpose.GENERATION, model=model, prompt_bytes=100
        )

    guard = open_runtime()
    try:
        reserve(guard, "s6-attested", "1" * 32)  # attested: admitted
        with pytest.raises(BudgetBlocked) as bare:
            reserve(guard, "s6-bare", "2" * 32)
        assert bare.value.reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)

        # A response that did not come on the standard tier, recorded by the runtime role itself: the
        # ledger row of the reservation above. It is what the next reservation must read and refuse.
        runtime = cluster.engine(cluster.runtime)
        try:
            with runtime.begin() as connection:
                connection.execute(
                    text(
                        "INSERT INTO llm_usage_ledger (call_id, occurred_at, recorded_at, purpose, model, outcome,"
                        " usage_status, input_tokens, cached_tokens, output_tokens, service_tier, response_model,"
                        " response_check, unverified_reasons)"
                        " VALUES (:id, :at, now(), 'GENERATION', 's6-attested', 'SUCCEEDED', 'REPORTED', 10, 0, 10,"
                        " 'flex', 's6-attested-2026-03-17', 'UNVERIFIED', ARRAY['SERVICE_TIER'])"
                    ),
                    {"id": "1" * 32, "at": at},
                )
        finally:
            runtime.dispose()
        with pytest.raises(BudgetBlocked) as violated:
            reserve(guard, "s6-attested", "3" * 32)
        assert violated.value.reasons == (BlockReason.ASSUMPTION_VIOLATED,)
        assert violated.value.invariants == (
            Invariant.I3_SERVICE_TIER_NOT_VERIFIED, Invariant.I4_RESPONSE_NOT_VERIFIED,
        )
    finally:
        guard.close()

    # a restart: a new pool, a new epoch, the same refusal
    restarted = open_runtime()
    try:
        with pytest.raises(BudgetBlocked) as again:
            reserve(restarted, "s6-attested", "4" * 32)
        assert again.value.reasons == (BlockReason.ASSUMPTION_VIOLATED,)
    finally:
        restarted.close()

    # a privilege taken away after the guard opened: the read fails, the call is blocked, nothing is written
    for table in ("llm_price_versions", "llm_usage_ledger"):
        clean = open_runtime()
        cluster.admin(f"REVOKE SELECT ON {table} FROM {cluster.runtime}")
        try:
            with pytest.raises(BudgetBlocked) as denied:
                reserve(clean, "s6-attested", "5" * 32)
            assert denied.value.reasons == (BlockReason.GUARD_UNAVAILABLE,), table
        finally:
            cluster.repair()
            clean.close()
    check = cluster.engine(cluster.superuser.url.username)
    try:
        with check.connect() as connection:
            assert connection.execute(
                text("SELECT count(*) FROM llm_budget_reservations WHERE call_id IN (:a, :b)"),
                {"a": "3" * 32, "b": "5" * 32},
            ).scalar_one() == 0
    finally:
        check.dispose()


@requires_postgres
@requires_psql
def test_the_continuity_reads_run_as_the_runtime_role_and_fail_closed_without_the_privileges(cluster, monkeypatch) -> None:
    """M11-4 S7 with the real roles: the epochs, the observations and the ledger are read with the privileges
    the runtime role actually has; a row the runtime role itself wrote without a reservation is a bypass; an
    observation entered by the owner is believed; and a privilege taken away blocks the call."""
    from datetime import datetime, timezone
    from decimal import Decimal

    from sqlalchemy import text

    from dask.budget import BlockReason, BudgetBlocked, BudgetConfig
    from dask.infrastructure.persistence.postgres_budget_guard import open_budget_guard
    from dask.usage import UsagePurpose
    from dask.usage_ledger import CalendarMonth

    config = BudgetConfig(
        krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192, unknown_call_penalty_usd=Decimal("0.05")
    )
    at = datetime(2026, 12, 13, 3, 0, tzinfo=timezone.utc)
    pin_budget_clock(monkeypatch, datetime(2026, 12, 14, 4, 0, tzinfo=timezone.utc))
    collect_budget_since(cluster)
    cluster.admin(
        "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
        " output_usd_per_mtok, source_url, source_checked_at, budget_assumption_set, service_tier_policy,"
        " dedicated_key_attested, regional_processing, assumption_evidence_urls, assumption_checked_at)"
        " VALUES (repeat('6', 32), 's7-model', '2026-01-01T00:00:00Z', 1, 1, 'https://example.org/p',"
        " '2026-12-14T00:00:00Z', 'budget-assumptions-v1', 'PINNED_DEFAULT', TRUE, 'NONE', 'https://example.org/e',"
        " '2026-12-14T00:00:00Z')"
    )

    def open_runtime():
        return open_budget_guard(
            cluster.url(cluster.runtime), environment="production", connect_timeout_seconds=3, config=config,
            model="s7-model", pool_size=2, service_tier_policy="PINNED_DEFAULT",
        )

    def reserve(guard, call_id):
        return guard.reserve(
            call_id=call_id, occurred_at=at, purpose=UsagePurpose.GENERATION, model="s7-model", prompt_bytes=100
        )

    guard = open_runtime()
    try:
        reserve(guard, "a1" * 16)  # the guard has collected since August; the month needs no checkpoint

        # A call that did not go through the guard, recorded by the runtime role (it may append ledger rows).
        runtime = cluster.engine(cluster.runtime)
        try:
            with runtime.begin() as connection:
                connection.execute(
                    text(
                        "INSERT INTO llm_usage_ledger (call_id, occurred_at, recorded_at, purpose, model, outcome,"
                        " usage_status) VALUES (:id, :at, now(), 'GENERATION', 's7-model', 'FAILED', 'NO_RESPONSE')"
                    ),
                    {"id": "a2" * 16, "at": at},
                )
        finally:
            runtime.dispose()
        with pytest.raises(BudgetBlocked) as bypass:
            reserve(guard, "a3" * 16)
        assert bypass.value.reasons == (BlockReason.BYPASS_SUSPECTED,)
        assert guard.continuity(CalendarMonth(2026, 12)).unreserved_rows == 1

        # The owner enters the provider's figure for the interval that contains it: believed, and it covers the row.
        cluster.admin(
            "INSERT INTO llm_budget_observations (observation_id, month, purpose, cutoff_at, external_spend_usd,"
            " observed_at, provider_view, scope_description, evidence_ref, source_note, key_scope_attested, entered_at)"
            " VALUES (repeat('5', 32), '2026-12', 'RECONCILIATION', '2026-12-13T03:30:00Z', 0.10,"
            " '2026-12-14T04:00:00Z', 'usage dashboard', 'the service key', 'evidence/dec.txt', 'a test', TRUE,"
            " '2026-12-14T04:00:00Z')"  # (written down when read: the test runs on a simulated December clock)
        )
        reserve(guard, "a4" * 16)
        assert guard.continuity(CalendarMonth(2026, 12)).checkpoint.observation_id == "5" * 32
    finally:
        guard.close()

    # privileges taken away after the guard opened: the read fails, the call is blocked, nothing is written
    for table in ("llm_budget_epochs", "llm_budget_observations"):
        clean = open_runtime()
        cluster.admin(f"REVOKE SELECT ON {table} FROM {cluster.runtime}")
        try:
            with pytest.raises(BudgetBlocked) as denied:
                reserve(clean, "a5" * 16)
            assert denied.value.reasons == (BlockReason.GUARD_UNAVAILABLE,), table
        finally:
            cluster.repair()
            clean.close()
    check = cluster.engine(cluster.superuser.url.username)
    try:
        with check.connect() as connection:
            assert connection.execute(
                text("SELECT count(*) FROM llm_budget_reservations WHERE call_id IN (:a, :b)"),
                {"a": "a3" * 16, "b": "a5" * 16},
            ).scalar_one() == 0
    finally:
        check.dispose()


@requires_postgres
@requires_psql
def test_the_modes_and_readiness_run_as_the_runtime_role(cluster, monkeypatch) -> None:
    """M11-4 S8 with the real roles: the runtime role records an epoch in any mode, reads what `readiness()`
    needs with SELECT alone, serves a SHADOW call the budget would refuse, and a privilege taken away makes
    `readiness()` raise instead of reporting ready."""
    from datetime import datetime, timedelta, timezone
    from decimal import Decimal

    from sqlalchemy import text

    from dask.budget import BudgetConfig, GuardMode, GuardState
    from dask.infrastructure.persistence.postgres_budget_guard import open_budget_guard
    from dask.usage import UsagePurpose

    config = BudgetConfig(
        krw_per_usd_ceiling=Decimal(1500), max_output_tokens=8192, unknown_call_penalty_usd=Decimal("0.05"),
        monthly_budget_krw=Decimal(50),  # 0.0333 USD: not even one call fits
    )
    # The real clock: the epochs a start writes carry the database's own time, so the window is judged by it,
    # whatever day this runs on.
    at = datetime.now(timezone.utc)
    cluster.admin(
        "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
        " output_usd_per_mtok, source_url, source_checked_at, budget_assumption_set, service_tier_policy,"
        " dedicated_key_attested, regional_processing, assumption_evidence_urls, assumption_checked_at)"
        " VALUES (repeat('4', 32), 's8-model', '2026-01-01T00:00:00Z', 1, 1, 'https://example.org/p',"
        " now(), 'budget-assumptions-v1', 'PINNED_DEFAULT', TRUE, 'NONE', 'https://example.org/e', now())"
    )

    def open_as(mode):
        return open_budget_guard(
            cluster.url(cluster.runtime), environment="production", connect_timeout_seconds=3, config=config,
            model="s8-model", pool_size=2, service_tier_policy="PINNED_DEFAULT", mode=mode,
        )

    off = open_as(GuardMode.OFF)  # an OFF epoch, written by the runtime role
    try:
        assert off.reserve(
            call_id="b1" * 16, occurred_at=at, purpose=UsagePurpose.GENERATION, model="s8-model", prompt_bytes=10
        ) is None
    finally:
        off.close()

    shadow = open_as(GuardMode.SHADOW)  # the OFF start broke any run: this one opens a window, 2027's first
    try:
        report = shadow.readiness()
        assert report.state is GuardState.SHADOW and report.mode is GuardMode.SHADOW  # (ready or not: the day decides)
        quote = shadow.reserve(
            call_id="b2" * 16, occurred_at=at, purpose=UsagePurpose.GENERATION, model="s8-model", prompt_bytes=100
        )
        assert quote is not None and shadow.shadow_would_block == 1  # served, and observed
    finally:
        shadow.close()

    check = cluster.engine(cluster.superuser.url.username)
    try:
        with check.connect() as connection:
            modes = connection.execute(
                text("SELECT guard_mode FROM llm_budget_epochs WHERE model = 's8-model' ORDER BY started_at")
            ).scalars().all()
            assert modes == ["OFF", "SHADOW"]
            assert connection.execute(
                text("SELECT count(*) FROM llm_budget_reservations WHERE call_id = :id"), {"id": "b2" * 16}
            ).scalar_one() == 1
    finally:
        check.dispose()

    # a privilege taken away: readiness() raises, it does not say "ready"
    for table in ("llm_budget_epochs", "llm_budget_observations"):
        probe = open_as(GuardMode.SHADOW)
        cluster.admin(f"REVOKE SELECT ON {table} FROM {cluster.runtime}")
        try:
            with pytest.raises(Exception):
                probe.readiness()
            probe.log_startup()  # ... and saying so at start-up does not raise
        finally:
            cluster.repair()
            probe.close()


@requires_postgres
@requires_psql
def test_the_budget_guard_start_in_production_refuses_an_unprepared_model_and_starts_a_prepared_one(cluster) -> None:
    """M11-4 S9 with the real roles: production will not start a guard for a model nobody registered a price and
    an attestation for (that is a deployment that was not prepared, not a guard that is momentarily not ready),
    leaves no connection behind when it refuses, and starts the guard for a prepared one — in SHADOW, which does
    not need the rest to be ready yet."""
    from decimal import Decimal

    from sqlalchemy import text

    from dask.budget import BlockReason, GuardMode
    from dask.composition_root.wiring import build_budget_guard

    def settings(model: str, **over):
        return _production_settings(
            cluster, cluster.runtime, generation_model=model, usage_ledger_enabled=True,
            budget_guard_mode="SHADOW", budget_monthly_krw=Decimal(5000),
            budget_krw_per_usd_ceiling=Decimal(1500), budget_unknown_call_penalty_usd=Decimal("0.05"),
            budget_service_tier_policy="PINNED_DEFAULT", **over,
        )

    def price(price_id: str, model: str, attestation: str) -> None:
        cluster.admin(
            "INSERT INTO llm_price_versions (price_id, model, effective_from, input_usd_per_mtok,"
            " output_usd_per_mtok, source_url, source_checked_at"
            + (", budget_assumption_set, service_tier_policy, dedicated_key_attested, regional_processing,"
               " assumption_evidence_urls, assumption_checked_at" if attestation else "")
            + f") VALUES (repeat('{price_id}', 32), '{model}', '2026-01-01T00:00:00Z', 1, 1, 'https://example.org/p', now()"
            + (f", 'budget-assumptions-v1', '{attestation}', TRUE, 'NONE', 'https://example.org/e', now()" if attestation else "")
            + ")"
        )

    price("1", "s9-bare", "")  # a price, no attestation
    price("2", "s9-other-policy", "PROJECT_ATTESTED_DEFAULT")  # attests another policy than the setting declares
    price("3", "s9-ready", "PINNED_DEFAULT")

    def app_connections() -> int:
        check = cluster.engine(cluster.superuser.url.username)
        try:
            with check.connect() as connection:
                return connection.execute(
                    text("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'dask-budget-guard'")
                ).scalar_one()
        finally:
            check.dispose()

    for model, expected in (
        ("s9-missing", "PRICE_MISSING"),
        ("s9-bare", "ASSUMPTION_UNVERIFIED"),
        ("s9-other-policy", "ASSUMPTION_UNVERIFIED"),
    ):
        with pytest.raises(ValueError, match=f"production start refused.*{expected}"):
            build_budget_guard(settings(model))
        assert app_connections() == 0, model  # the refusal left nothing behind

    handle = build_budget_guard(settings("s9-ready"))
    try:
        report = handle.guard.readiness()
        assert handle.mode is GuardMode.SHADOW and report.model == "s9-ready"
        # (whether it is *ready* depends on the day and on what has been collected; it is *prepared*)
        assert BlockReason.PRICE_MISSING not in report.reasons
        assert BlockReason.ASSUMPTION_UNVERIFIED not in report.reasons
    finally:
        handle.close()
    assert app_connections() == 0


@requires_postgres
@requires_psql
def test_opening_the_ledger_in_production_accepts_the_runtime_role_and_refuses_the_rest(cluster) -> None:
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_usage_ledger import open_usage_ledger

    opened = open_usage_ledger(cluster.url(cluster.runtime), environment="production", connect_timeout_seconds=3)
    opened.close()
    for user in (cluster.migrator, cluster.superuser.url.username):
        with pytest.raises(SystemFailure) as raised:
            open_usage_ledger(cluster.url(user), environment="production", connect_timeout_seconds=3)
        assert cluster.database not in str(raised.value)
    # A runtime role that could change the ledger is refused before a single call is recorded.
    cluster.admin(f"GRANT UPDATE (model) ON llm_usage_ledger TO {cluster.runtime}")
    try:
        with pytest.raises(SystemFailure, match="llm_usage_ledger grants UPDATE on a column"):
            open_usage_ledger(cluster.url(cluster.runtime), environment="production", connect_timeout_seconds=3)
    finally:
        cluster.repair()
    open_usage_ledger(cluster.url(cluster.runtime), environment="production", connect_timeout_seconds=3).close()


@requires_postgres
@requires_psql
def test_the_registration_scripts_append_one_row_only_as_the_owner_and_need_every_value(cluster) -> None:
    from sqlalchemy import text

    values = {
        "model": "script-model", "effective_from": "2026-11-01T00:00:00+09:00",
        "input_usd": "1.5", "output_usd": "6", "cached_usd": "0.5",
        "source_url": "https://example.org/pricing", "source_checked_at": "2026-10-27T10:00:00+09:00",
    }
    as_runtime = cluster.psql("04_register_price.sql", as_user=cluster.runtime, **values)
    assert as_runtime.returncode != 0                                             # the runtime role cannot register
    missing = cluster.psql("04_register_price.sql", as_user=cluster.migrator, **{k: v for k, v in values.items() if k != "source_url"})
    assert missing.returncode != 0 and "source_url" in (missing.stderr + missing.stdout)
    insecure = cluster.psql("04_register_price.sql", as_user=cluster.migrator, **{**values, "source_url": "http://example.org"})
    assert insecure.returncode != 0
    ok = cluster.psql("04_register_price.sql", as_user=cluster.migrator, **values)
    assert ok.returncode == 0, ok.stderr
    rate = cluster.psql(
        "05_register_fx_rate.sql", as_user=cluster.migrator,
        effective_from="2026-11-01T00:00:00+09:00", krw_per_usd="1390.25",
        source_url="https://example.org/fx", source_checked_at="2026-10-27T10:00:00+09:00",
    )
    assert rate.returncode == 0, rate.stderr
    wrong_revision = cluster.psql("04_register_price.sql", as_user=cluster.superuser.url.username, **values)
    assert wrong_revision.returncode != 0 and "owner role" in wrong_revision.stderr
    engine = cluster.engine(cluster.runtime)
    try:
        with engine.connect() as connection:
            row = connection.execute(text(
                "SELECT input_usd_per_mtok, cached_input_usd_per_mtok, output_usd_per_mtok, supersedes_price_id"
                " FROM llm_price_versions WHERE model = 'script-model'"
            )).one()
            assert (row[0], row[1], row[2], row[3]) == (1.5, 0.5, 6, None)
            assert connection.execute(text("SELECT count(*) FROM fx_rate_versions")).scalar_one() == 1
    finally:
        engine.dispose()
    assert cluster.verify().returncode == 0


# ------------------------------------------------ the budget guard's tables (0004, ADR-023 §3.10)

ATTESTATION = {
    "assumption_set": "budget-assumptions-v1", "service_tier_policy": "PINNED_DEFAULT",
    "dedicated_key_attested": "true", "regional_processing": "NONE",
    "evidence_urls": "https://example.org/a|https://example.org/b",
    "assumption_checked_at": "2026-10-27T10:00:00+09:00",
}
PRICE_VALUES = {
    "effective_from": "2026-11-01T00:00:00+09:00", "input_usd": "0.75", "output_usd": "4.5",
    "source_url": "https://example.org/pricing", "source_checked_at": "2026-10-27T10:00:00+09:00",
}


def _register_price(cluster, model: str, **extra):
    return cluster.psql("04_register_price.sql", as_user=cluster.migrator, model=model, **PRICE_VALUES, **extra)


def _price_id(cluster, model: str) -> str:
    from sqlalchemy import text

    engine = cluster.engine(cluster.runtime)
    try:
        with engine.connect() as connection:
            return connection.execute(text("SELECT price_id FROM llm_price_versions WHERE model = :m"), {"m": model}).scalar_one()
    finally:
        engine.dispose()


@requires_postgres
@requires_psql
def test_the_registration_script_attests_a_price_only_with_every_value_and_stores_the_evidence(cluster) -> None:
    from sqlalchemy import text

    ok = _register_price(cluster, "attested-model", **ATTESTATION)
    assert ok.returncode == 0, ok.stderr
    partial = _register_price(cluster, "half-attested", **{k: v for k, v in ATTESTATION.items() if k != "evidence_urls"})
    assert partial.returncode != 0 and "all of assumption_set" in partial.stderr
    not_attested = _register_price(cluster, "unattested-key", **{**ATTESTATION, "dedicated_key_attested": "false"})
    assert not_attested.returncode != 0
    insecure = _register_price(cluster, "insecure-evidence", **{**ATTESTATION, "evidence_urls": "http://example.org/a"})
    assert insecure.returncode != 0
    plain = _register_price(cluster, "plain-model")  # no attestation: the old behaviour, an unverified model
    assert plain.returncode == 0, plain.stderr
    engine = cluster.engine(cluster.runtime)
    try:
        with engine.connect() as connection:
            attested = connection.execute(text(
                "SELECT budget_assumption_set, service_tier_policy, dedicated_key_attested, regional_processing,"
                " assumption_evidence_urls FROM llm_price_versions WHERE model = 'attested-model'")).one()
            assert attested == ("budget-assumptions-v1", "PINNED_DEFAULT", True, "NONE",
                                "https://example.org/a\nhttps://example.org/b")  # `|` became a newline
            assert connection.execute(text(
                "SELECT count(*) FROM llm_price_versions WHERE model IN ('half-attested', 'unattested-key', 'insecure-evidence')"
            )).scalar_one() == 0                                          # refused rows left nothing behind
            assert connection.execute(text(
                "SELECT budget_assumption_set IS NULL FROM llm_price_versions WHERE model = 'plain-model'")).scalar_one()
    finally:
        engine.dispose()
    assert cluster.verify().returncode == 0


@requires_postgres
@requires_psql
def test_the_runtime_role_writes_the_guards_two_tables_reads_the_rest_and_changes_nothing(cluster) -> None:
    import uuid

    from sqlalchemy import text
    from sqlalchemy.exc import DBAPIError

    assert _register_price(cluster, "runtime-model", **ATTESTATION).returncode == 0
    price_id, epoch_id, call_id = _price_id(cluster, "runtime-model"), uuid.uuid4().hex, uuid.uuid4().hex
    engine = cluster.engine(cluster.runtime)
    try:
        with engine.begin() as connection:
            connection.execute(text(
                "INSERT INTO llm_budget_epochs (epoch_id, environment, schema_revision, guard_mode, ledger_enabled,"
                " model, config_fingerprint, budget_krw, usable_ratio)"
                " VALUES (:e, 'production', '0004', 'SHADOW', true, 'runtime-model', repeat('ab', 32), 5000, 0.9)"), {"e": epoch_id})
            connection.execute(text(
                "INSERT INTO llm_budget_reservations (call_id, occurred_at, purpose, model, price_id, reserved_usd,"
                " input_bound_tokens, output_bound_tokens, epoch_id, limit_usd, spent_before_usd)"
                " VALUES (:c, now(), 'GENERATION', 'runtime-model', :p, 0.037806, 1256, 8192, :e, 3, 0)"),
                {"c": call_id, "p": price_id, "e": epoch_id})
            # the ledger columns added by 0004 are covered by the table-level INSERT the role already has
            connection.execute(text(
                "INSERT INTO llm_usage_ledger (call_id, occurred_at, purpose, model, outcome, usage_status,"
                " input_tokens, output_tokens, cached_tokens, response_model, service_tier, response_check,"
                " unverified_reasons)"
                " VALUES (:c, now(), 'GENERATION', 'runtime-model', 'SUCCEEDED', 'REPORTED', 1, 1, 0,"
                " 'runtime-model-2026-03-17', 'default', 'VERIFIED', ARRAY[]::text[])"), {"c": call_id})
            assert connection.execute(text("SELECT count(*) FROM llm_budget_observations")).scalar_one() >= 0
            assert connection.execute(text("SELECT count(*) FROM llm_price_versions WHERE model = 'runtime-model'")).scalar_one() == 1
        denied = [
            "UPDATE llm_budget_epochs SET environment = 'x'", "DELETE FROM llm_budget_epochs", "TRUNCATE llm_budget_epochs",
            "UPDATE llm_budget_reservations SET reserved_usd = 0", "DELETE FROM llm_budget_reservations",
            "TRUNCATE llm_budget_reservations",
            "UPDATE llm_usage_ledger SET response_check = 'VERIFIED'", "DELETE FROM llm_usage_ledger",
            "INSERT INTO llm_budget_observations (observation_id) VALUES ('x')",
            "UPDATE llm_budget_observations SET source_note = 'x'", "DELETE FROM llm_budget_observations",
            "UPDATE llm_price_versions SET budget_assumption_set = 'x'",
            "INSERT INTO llm_price_versions (price_id) VALUES ('x')",
        ]
        for statement in denied:
            with pytest.raises(DBAPIError) as raised, engine.begin() as connection:
                connection.exec_driver_sql(statement)
            assert getattr(raised.value.orig, "sqlstate", None) == "42501", statement  # insufficient_privilege
    finally:
        engine.dispose()
    assert cluster.verify().returncode == 0


NEW_TABLE_EXTRAS = [
    ("GRANT UPDATE ON llm_budget_reservations TO {rt}", "llm_budget_reservations"),
    ("GRANT DELETE ON llm_budget_epochs TO {rt}", "llm_budget_epochs"),
    ("GRANT TRUNCATE ON llm_budget_epochs TO {rt}", "llm_budget_epochs"),
    ("GRANT INSERT ON llm_budget_observations TO {rt}", "llm_budget_observations"),
    ("GRANT UPDATE (reserved_usd) ON llm_budget_reservations TO {rt}", "llm_budget_reservations"),
    ("GRANT INSERT (source_note) ON llm_budget_observations TO {rt}", "llm_budget_observations"),
    ("GRANT UPDATE (response_check) ON llm_usage_ledger TO {rt}", "llm_usage_ledger"),
    ("GRANT INSERT (budget_assumption_set) ON llm_price_versions TO {rt}", "llm_price_versions"),
]


@requires_postgres
@requires_psql
@pytest.mark.parametrize(("grant", "table"), NEW_TABLE_EXTRAS, ids=[g[0].split(" TO")[0] for g in NEW_TABLE_EXTRAS])
def test_a_runtime_role_with_one_privilege_too_many_on_a_new_table_or_column_is_refused_everywhere(cluster, grant, table) -> None:
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_production_guard import verify_production_runtime

    cluster.admin(grant.format(rt=cluster.runtime))
    try:
        engine = cluster.engine(cluster.runtime)
        try:
            with pytest.raises(SystemFailure, match=table):
                verify_production_runtime(engine)
        finally:
            engine.dispose()
        failed = cluster.verify()
        assert failed.returncode != 0 and table in failed.stderr          # and so does the verify script
    finally:
        cluster.repair()
    engine = cluster.engine(cluster.runtime)
    try:
        verify_production_runtime(engine)
    finally:
        engine.dispose()
    assert cluster.verify().returncode == 0


@requires_postgres
@requires_psql
@pytest.mark.parametrize("table", ["llm_budget_epochs", "llm_budget_reservations", "llm_budget_observations"])
@pytest.mark.parametrize("action", ["DISABLE", "DROP"])
def test_a_disabled_or_dropped_append_only_trigger_on_a_new_table_is_found(cluster, table, action) -> None:
    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_conversations import verify_schema_revision

    trigger = f"trg_{table}_no_modify"
    cluster.admin(f"ALTER TABLE {table} DISABLE TRIGGER {trigger}" if action == "DISABLE" else f"DROP TRIGGER {trigger} ON {table}")
    try:
        engine = cluster.engine(cluster.runtime)
        try:
            with pytest.raises(SystemFailure, match="trigger"):  # the catalog check, not the privilege check
                verify_schema_revision(engine)
        finally:
            engine.dispose()
        failed = cluster.verify()
        assert failed.returncode != 0 and "append-only triggers" in failed.stderr
    finally:
        if action == "DISABLE":
            cluster.admin(f"ALTER TABLE {table} ENABLE TRIGGER {trigger}")
        else:
            cluster.admin(f"CREATE TRIGGER {trigger} BEFORE UPDATE OR DELETE ON {table} "
                          "FOR EACH ROW EXECUTE FUNCTION dask_forbid_modify()")
    assert cluster.verify().returncode == 0


def _observation_values() -> dict[str, str]:
    """An observation read in the past of the real clock (M11-4 R2: the script refuses an `observed_at` later than the
    database's now, so a fixed date here would stop passing the day before it and start failing the day it is wrong)."""
    from datetime import datetime, timedelta, timezone

    from dask.usage_ledger import CalendarMonth

    now = datetime.now(timezone.utc)
    cutoff, read = now - timedelta(days=3), now - timedelta(hours=1)  # 71 hours between them: settled
    return {
        "month": CalendarMonth.containing(cutoff).label, "purpose": "BASELINE", "cutoff_at": cutoff.isoformat(),
        "external_spend_usd": "1.2", "observed_at": read.isoformat(), "provider_view": "usage dashboard",
        "scope_description": "the service key and the key it replaced", "evidence_ref": "evidence/test.txt",
        "source_note": "read by a test", "key_scope_attested": "true",
    }


OBSERVATION = _observation_values()


def _before(timestamp: str):
    """An hour before an ISO timestamp (an `observed_at` earlier than its cutoff, which the table refuses)."""
    from datetime import datetime, timedelta

    return (datetime.fromisoformat(timestamp) - timedelta(hours=1)).isoformat()


@requires_postgres
@requires_psql
def test_the_observation_script_appends_one_row_only_as_the_owner_and_demands_every_value(isolated_cluster) -> None:
    from sqlalchemy import text

    cluster = isolated_cluster
    script = "06_register_budget_observation.sql"
    assert cluster.psql(script, as_user=cluster.runtime, **OBSERVATION).returncode != 0  # the runtime role cannot
    superuser = cluster.psql(script, as_user=cluster.superuser.url.username, **OBSERVATION)
    assert superuser.returncode != 0 and "owner role" in superuser.stderr
    for variable in OBSERVATION:
        missing = cluster.psql(script, as_user=cluster.migrator, **{k: v for k, v in OBSERVATION.items() if k != variable})
        assert missing.returncode != 0 and f"missing -v {variable}" in missing.stderr + missing.stdout, variable
    for bad in ({"key_scope_attested": "false"}, {"purpose": "CORRECTION"}, {"month": "2026-13"},
                {"external_spend_usd": "-1"}, {"observed_at": _before(OBSERVATION["cutoff_at"])}, {"source_note": " "}):
        refused = cluster.psql(script, as_user=cluster.migrator, **{**OBSERVATION, **bad})
        assert refused.returncode != 0, bad
    ok = cluster.psql(script, as_user=cluster.migrator, **OBSERVATION)
    assert ok.returncode == 0, ok.stderr
    twice = cluster.psql(script, as_user=cluster.migrator, **OBSERVATION)  # the same cutoff counts once
    assert twice.returncode != 0 and "uq_llm_budget_observations_cutoff" in twice.stderr
    engine = cluster.engine(cluster.runtime)  # the runtime role reads what the owner registered
    try:
        with engine.connect() as connection:
            row = connection.execute(text(
                "SELECT month, purpose, external_spend_usd, key_scope_attested FROM llm_budget_observations"
                " WHERE month = :m"), {"m": OBSERVATION["month"]}).one()
    finally:
        engine.dispose()
    assert row == (OBSERVATION["month"], "BASELINE", Decimal("1.2"), True)
    assert cluster.verify().returncode == 0


@requires_postgres
@requires_psql
def test_the_observation_script_needs_exactly_the_supported_revision(cluster) -> None:
    cluster.admin("UPDATE alembic_version SET version_num = '0003'")
    try:
        refused = cluster.psql("06_register_budget_observation.sql", as_user=cluster.migrator,
                               **{**OBSERVATION, "cutoff_at": _before(_before(OBSERVATION["cutoff_at"]))})  # (another cutoff)
        assert refused.returncode != 0 and "schema revision is not 0004" in refused.stderr
    finally:
        cluster.admin(f"UPDATE alembic_version SET version_num = '{pg_support.head_revision()}'")
