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
from pathlib import Path

import pytest

from tests_app import pg_support
from tests_app.pg_support import requires_postgres

ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = ROOT / "deploy" / "postgres"
SCRIPTS = ("00_inspect.sql", "01_provision.sql", "02_grants.sql", "03_verify.sql")


# ------------------------------------------------------------------ static (no database)


def _script(name: str) -> str:
    return (SQL_DIR / name).read_text(encoding="utf-8")


def test_the_scripts_exist_and_are_the_documented_four() -> None:
    assert sorted(p.name for p in SQL_DIR.glob("*.sql")) == sorted(SCRIPTS)
    assert (SQL_DIR / "README.md").is_file()


def test_the_grant_script_lists_exactly_the_tables_the_code_requires() -> None:
    from dask.infrastructure.persistence.postgres_schema import REQUIRED_TABLES

    grants = _script("02_grants.sql")
    granted = re.search(r"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE(.*?)TO :\"runtime\";", grants, re.S)
    assert granted, "the DML grant is missing"
    tables = tuple(re.findall(r"public\.(\w+)", granted.group(1)))
    assert sorted(tables) == sorted(REQUIRED_TABLES)
    assert "GRANT SELECT ON TABLE public.alembic_version TO :\"runtime\";" in grants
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
    for script in SCRIPTS + ("README.md",):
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
@pytest.mark.parametrize("revision", ["0001", "0003", ""])
def test_a_production_start_needs_exactly_revision_0002(cluster, revision) -> None:
    from dask.composition_root.wiring import build_conversation_store
    from dask.errors import SystemFailure

    cluster.admin(f"UPDATE alembic_version SET version_num = '{revision}'")
    try:
        with pytest.raises(SystemFailure) as raised:
            build_conversation_store(_production_settings(cluster, cluster.superuser.url.username))
        assert "revision" in _message(raised)
        assert cluster.verify().returncode != 0
    finally:
        cluster.admin("UPDATE alembic_version SET version_num = '0002'")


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
        assert wrong_revision.returncode != 0 and "not 0002" in wrong_revision.stderr
    finally:
        cluster.admin("UPDATE alembic_version SET version_num = '0002'")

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
