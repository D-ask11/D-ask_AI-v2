"""An operating database that already exists and is owned by the runtime role — M11-5-10 review.

The first provisioning script stopped at "the runtime role owns the database" and told the
operator to change the owner by hand, which left schema `public` and the tables with the old
owner and the application guard refusing the result. These tests run the real scenario on
throwaway databases of a disposable cluster:

    legacy database    created by (and owned by) a role that later becomes the *runtime* role,
                       with schema `public` and the Conversation tables (and a row of data)
                       owned by it too — the shape the operating `dask` / `dask_app` is
                       reported to have.
    takeover           `01_provision.sql` with the explicit switches moves database, schema and
                       tables to a new owner (migrator) role in one transaction; `02`, `03` and
                       the application guard then accept the runtime role, and the data is
                       still there.
    refusals           without a switch, and whatever the switches say for foreign data, the
                       script stops and changes nothing (verified by comparing catalog snapshots).
    cluster-wide       what an existing role loses is acknowledged, listed, and limited to that
                       role: another database owned by the same role is not touched.

Needs `DASK_TEST_DATABASE_URL` (superuser, disposable cluster) and a `psql` client. Databases are
`dask_leg_*_test`, roles `dask_t_*`; everything is dropped afterwards.
"""

from __future__ import annotations

import re
import secrets

import pytest

from tests_app import pg_support
from tests_app.pg_support import requires_postgres
from tests_app.test_postgres_production_guard import (
    Cluster,
    _migrate,
    _production_settings,
    requires_psql,
)


def _snapshot(cluster: Cluster) -> dict:
    """What a refused or dry run must leave exactly as it was."""
    from sqlalchemy import create_engine

    engine = create_engine(cluster.url(cluster.superuser.url.username))
    try:
        with engine.connect() as connection:
            scalar = lambda sql: connection.exec_driver_sql(sql).scalar()  # noqa: E731
            return {
                "db_owner": scalar(
                    "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = current_database()"
                ),
                "db_acl": scalar("SELECT datacl::text FROM pg_database WHERE datname = current_database()"),
                "schema_owner": scalar("SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = 'public'"),
                "schema_acl": scalar("SELECT nspacl::text FROM pg_namespace WHERE nspname = 'public'"),
                "relations": connection.exec_driver_sql(
                    "SELECT relname, pg_get_userbyid(relowner), relacl::text FROM pg_class"
                    " WHERE relnamespace = 'public'::regnamespace AND relkind = 'r' ORDER BY 1"
                ).all(),
                "roles": connection.exec_driver_sql(
                    "SELECT rolname, rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls"
                    " FROM pg_roles WHERE rolname IN (%s, %s, %s) ORDER BY 1",
                    (cluster.migrator, cluster.runtime, getattr(cluster, "legacy", None) or cluster.runtime),
                ).all(),
                "memberships": connection.exec_driver_sql(
                    "SELECT pg_get_userbyid(member), pg_get_userbyid(roleid) FROM pg_auth_members"
                    " WHERE member = (SELECT oid FROM pg_roles WHERE rolname = %s)",
                    (cluster.runtime,),
                ).all(),
                "marker": scalar(
                    "SELECT substr(s, length('dask.environment') + 2) FROM pg_db_role_setting ds,"
                    " unnest(ds.setconfig) AS s WHERE ds.setrole = 0 AND ds.setdatabase ="
                    " (SELECT oid FROM pg_database WHERE datname = current_database())"
                    " AND s LIKE 'dask.environment=%%'"
                ),
            }
    finally:
        engine.dispose()


class Legacy:
    """Builds legacy databases and removes everything it built."""

    def __init__(self, base) -> None:
        self.base = base
        self.databases: list[str] = []
        self.roles: list[str] = []
        self.sessions: list[object] = []

    def admin(self, sql: str, database: str = "postgres") -> None:
        from sqlalchemy import create_engine

        engine = create_engine(self.base.url.set(database=database), isolation_level="AUTOCOMMIT")
        try:
            with engine.connect() as connection:
                connection.exec_driver_sql(sql)
        finally:
            engine.dispose()

    def make(
        self,
        *,
        owns_database: bool = True,
        owns_schema: bool = True,
        owns_tables: bool = True,
        role_attributes: str = "",
        member_of: str | None = None,
        dedicated_runtime: bool = False,
    ) -> Cluster:
        """`dedicated_runtime`: the old owner is a THIRD role and the runtime role is a new,
        different one (not created yet) — the "do not reuse dask_app" alternative."""
        suffix = secrets.token_hex(4)
        database = f"dask_leg_{suffix}_test"
        old, migrator = f"dask_t_old_{suffix}", f"dask_t_new_{suffix}"
        runtime = f"dask_t_app_{suffix}" if dedicated_runtime else old
        self.roles += [old, runtime, migrator]
        self.admin(f"CREATE ROLE {old} LOGIN {role_attributes}")
        if member_of:
            self.admin(f"CREATE ROLE {member_of} NOLOGIN")
            self.roles.append(member_of)
            self.admin(f"GRANT {member_of} TO {old}")
        owner = old if owns_database else self.base.url.username
        self.admin(f'CREATE DATABASE "{database}" OWNER {owner}')
        self.databases.append(database)
        made = Cluster(self.base, database, migrator, runtime)
        made.legacy = old if dedicated_runtime else None
        if owns_schema:
            made.admin(f"ALTER SCHEMA public OWNER TO {old}")
        if owns_tables:
            _migrate(made, user=old)
            made.admin(
                "INSERT INTO conversations (conversation_id, owner_id, created_at)"
                " VALUES ('c-legacy', 'owner-legacy', now())"
            )
        return made

    def teardown(self) -> None:
        for session in self.sessions:
            try:
                session.close()
            except Exception:  # noqa: BLE001
                pass
        for database in self.databases:
            self.admin(f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)')
        for role in self.roles:
            self.admin(f'DROP ROLE IF EXISTS "{role}"')


@pytest.fixture()
def legacy():
    pytest.importorskip("alembic")
    pytest.importorskip("psycopg")
    from sqlalchemy import create_engine

    if not pg_support.URL:
        pytest.skip("DASK_TEST_DATABASE_URL is not set")
    base = create_engine(pg_support.URL, isolation_level="AUTOCOMMIT")
    pg_support.assert_disposable_target(base)
    builder = Legacy(base)
    try:
        yield builder
    finally:
        builder.teardown()
        base.dispose()


def _first(cluster: Cluster, **switches: str):
    done = cluster.psql("01_provision.sql", as_user=cluster.superuser.url.username, **switches)
    return done


ADOPT = {"adopt_runtime_ownership": "yes"}


def _finish_and_serve(cluster: Cluster) -> None:
    """02, 03 and the production start-up on the runtime role, after a successful 01."""
    from dask.composition_root.wiring import build_conversation_store

    _migrate(cluster)  # a no-op for a database already at head; creates the schema otherwise
    granted = cluster.psql("02_grants.sql", as_user=cluster.migrator)
    assert granted.returncode == 0, granted.stderr
    verified = cluster.verify()
    assert verified.returncode == 0, verified.stderr
    store = build_conversation_store(_production_settings(cluster, cluster.runtime))
    store.close()


# ------------------------------------------------------------------ the old behaviour, pinned


@requires_postgres
@requires_psql
def test_without_a_switch_the_script_stops_at_the_database_owner_and_changes_nothing(legacy) -> None:
    cluster = legacy.make()
    before = _snapshot(cluster)
    refused = _first(cluster)
    assert refused.returncode != 0
    assert "owns the database" in refused.stderr and "adopt_runtime_ownership=yes" in refused.stderr
    assert _snapshot(cluster) == before


@requires_postgres
@requires_psql
@pytest.mark.parametrize(
    ("layers", "expected"),
    [
        ({"owns_database": False, "owns_schema": True, "owns_tables": False}, "owns schema public"),
        ({"owns_database": False, "owns_schema": False, "owns_tables": True}, "owns Conversation tables"),
    ],
    ids=["schema-only", "tables-only"],
)
def test_each_ownership_layer_needs_the_switch_on_its_own(legacy, layers, expected) -> None:
    cluster = legacy.make(**layers)
    before = _snapshot(cluster)
    refused = _first(cluster)
    assert refused.returncode != 0 and expected in refused.stderr
    assert _snapshot(cluster) == before


# ------------------------------------------------------------------ the takeover itself


@requires_postgres
@requires_psql
@pytest.mark.parametrize(
    "layers",
    [
        {"owns_database": True, "owns_schema": True, "owns_tables": True},
        {"owns_database": True, "owns_schema": False, "owns_tables": False},
        {"owns_database": True, "owns_schema": True, "owns_tables": False},
        {"owns_database": False, "owns_schema": True, "owns_tables": True},
        {"owns_database": False, "owns_schema": False, "owns_tables": True},
    ],
    ids=["db+schema+tables", "db-only", "db+schema", "schema+tables", "tables-only"],
)
def test_a_database_owned_by_the_runtime_role_is_moved_to_the_owner_role_and_then_served(
    legacy, layers
) -> None:
    cluster = legacy.make(**layers)
    done = _first(cluster, **ADOPT)
    assert done.returncode == 0, done.stderr

    after = _snapshot(cluster)
    assert after["db_owner"] != cluster.runtime and after["schema_owner"] != cluster.runtime
    assert all(owner != cluster.runtime for _, owner, _ in after["relations"])
    if layers["owns_database"]:
        assert after["db_owner"] == cluster.migrator
    if layers["owns_schema"]:
        assert after["schema_owner"] == cluster.migrator
    if layers["owns_tables"]:
        assert {owner for _, owner, _ in after["relations"]} == {cluster.migrator}
    assert after["marker"] == "production"

    _finish_and_serve(cluster)
    if layers["owns_tables"]:
        # The Conversation written by the old owner is still there, and now the runtime role reads it.
        from sqlalchemy import text

        engine = cluster.engine(cluster.runtime)
        try:
            with engine.connect() as connection:
                assert connection.execute(
                    text("SELECT owner_id FROM conversations WHERE conversation_id = 'c-legacy'")
                ).scalar() == "owner-legacy"
        finally:
            engine.dispose()


@requires_postgres
@requires_psql
def test_the_takeover_is_idempotent_and_a_second_run_changes_nothing(legacy) -> None:
    cluster = legacy.make()
    assert _first(cluster, **ADOPT).returncode == 0
    once = _snapshot(cluster)
    again = _first(cluster, **ADOPT)
    assert again.returncode == 0, again.stderr
    assert _snapshot(cluster) == once
    again_without = _first(cluster)  # nothing is owned by the runtime role any more
    assert again_without.returncode == 0, again_without.stderr


@requires_postgres
@requires_psql
def test_a_dry_run_runs_every_check_and_statement_and_changes_nothing(legacy) -> None:
    cluster = legacy.make()
    before = _snapshot(cluster)
    dry = _first(cluster, dry_run="yes", **ADOPT)
    assert dry.returncode == 0, dry.stderr
    assert "rolled back" in dry.stdout
    assert _snapshot(cluster) == before
    # ... and it did not pretend: the same switches really work afterwards, the dry run did not.
    assert _first(cluster, **ADOPT).returncode == 0

    refused_dry = legacy.make()
    before = _snapshot(refused_dry)
    dry = _first(refused_dry, dry_run="yes")  # without the switch the dry run refuses like the real one
    assert dry.returncode != 0 and "owns the database" in dry.stderr
    assert _snapshot(refused_dry) == before


@requires_postgres
@requires_psql
def test_the_inspect_script_is_read_only_and_shows_what_the_decision_needs(legacy) -> None:
    cluster = legacy.make()
    before = _snapshot(cluster)
    done = cluster.psql("00_inspect.sql", as_user=cluster.superuser.url.username)
    assert done.returncode == 0, done.stderr
    out = done.stdout
    assert cluster.runtime in out and "Relations in public" in out and "Default privileges" in out
    assert "c-legacy" not in out and "owner-legacy" not in out  # names of roles and objects, never data
    assert _snapshot(cluster) == before
    wrong_port = cluster.psql("00_inspect.sql", as_user=cluster.superuser.url.username, expected_port="5433")
    assert wrong_port.returncode != 0 and "different port" in wrong_port.stderr


# ------------------------------------------------------------------ what is never adopted


@requires_postgres
@requires_psql
@pytest.mark.parametrize(
    ("setup", "expected"),
    [
        ("CREATE TABLE someone_elses_data (id integer)", "not Conversation tables"),
        ("CREATE SCHEMA other_app AUTHORIZATION {runtime}", "own a schema other than public"),
        (
            "CREATE FUNCTION public.f() RETURNS integer LANGUAGE sql AS 'SELECT 1';"
            " ALTER FUNCTION public.f() OWNER TO {runtime}",
            "does not move",
        ),
        (
            "ALTER DEFAULT PRIVILEGES FOR ROLE {runtime} IN SCHEMA public GRANT SELECT ON TABLES TO PUBLIC",
            "does not move|ALTER DEFAULT PRIVILEGES",  # caught as an owned object, then by its own check
        ),
        ("ALTER ROLE {runtime} SET role = 'postgres'", "role/session_authorization"),
    ],
    ids=["foreign-table", "foreign-schema", "foreign-function", "default-privileges", "role-setting"],
)
def test_foreign_data_and_odd_configuration_stop_the_takeover_whatever_the_switches_say(
    legacy, setup, expected
) -> None:
    cluster = legacy.make()
    cluster.admin(setup.format(runtime=cluster.runtime))
    before = _snapshot(cluster)
    refused = _first(
        cluster,
        accept_existing_role_changes="yes",
        accept_other_roles_lose_access="yes",
        **ADOPT,
    )
    assert refused.returncode != 0 and re.search(expected, refused.stderr), refused.stderr
    assert _snapshot(cluster) == before, "a refused run must change nothing"


# ------------------------------------------------------------------ roles are cluster-wide


@requires_postgres
@requires_psql
@pytest.mark.parametrize(
    ("attributes", "member_of", "loses"),
    [
        ("CREATEDB", None, "CREATEDB"),
        ("CREATEROLE REPLICATION", None, "CREATEROLE"),
        ("SUPERUSER", None, "SUPERUSER"),
        ("", "dask_t_group_{sfx}", "membership"),
    ],
    ids=["createdb", "createrole+replication", "superuser", "membership"],
)
def test_an_existing_role_that_has_more_than_the_target_needs_an_explicit_acknowledgement(
    legacy, attributes, member_of, loses
) -> None:
    group = member_of.format(sfx=secrets.token_hex(3)) if member_of else None
    cluster = legacy.make(role_attributes=attributes, member_of=group)
    before = _snapshot(cluster)
    refused = _first(cluster, **ADOPT)
    assert refused.returncode != 0 and loses in refused.stderr
    assert "accept_existing_role_changes=yes" in refused.stderr
    assert _snapshot(cluster) == before

    accepted = _first(cluster, accept_existing_role_changes="yes", **ADOPT)
    assert accepted.returncode == 0, accepted.stderr
    assert "accepted role changes" in accepted.stderr
    after = _snapshot(cluster)
    runtime_row = next(row for row in after["roles"] if row[0] == cluster.runtime)
    assert runtime_row[1:] == (False, False, False, False, False)
    assert after["memberships"] == []
    _finish_and_serve(cluster)


@requires_postgres
@requires_psql
def test_the_error_names_every_other_database_the_role_is_used_in_and_touches_none_of_them(legacy) -> None:
    cluster = legacy.make(role_attributes="CREATEDB")
    other = f"dask_leg_other_{secrets.token_hex(3)}_test"
    legacy.admin(f'CREATE DATABASE "{other}" OWNER {cluster.runtime}')
    legacy.databases.append(other)

    refused = _first(cluster, **ADOPT)
    assert refused.returncode != 0
    assert "Also used in" in refused.stderr
    assert "(cluster-wide objects)" in refused.stderr, "owning a database elsewhere is a cluster-wide use"

    accepted = _first(cluster, accept_existing_role_changes="yes", **ADOPT)
    assert accepted.returncode == 0, accepted.stderr
    from sqlalchemy import create_engine

    engine = create_engine(legacy.base.url.set(database="postgres"))
    try:
        with engine.connect() as connection:
            owner = connection.exec_driver_sql(
                "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = %s", (other,)
            ).scalar()
    finally:
        engine.dispose()
    assert owner == cluster.runtime, "ownership of another database is never reassigned"


@requires_postgres
@requires_psql
def test_a_role_connected_through_public_connect_must_be_acknowledged(legacy) -> None:
    import psycopg

    cluster = legacy.make()
    bystander = f"dask_t_other_{secrets.token_hex(3)}"
    legacy.admin(f"CREATE ROLE {bystander} LOGIN")
    legacy.roles.append(bystander)
    connection = psycopg.connect(
        host=cluster.host, port=cluster.port, dbname=cluster.database, user=bystander, autocommit=True
    )
    legacy.sessions.append(connection)

    before = _snapshot(cluster)
    refused = _first(cluster, **ADOPT)
    assert refused.returncode != 0 and "would lose CONNECT" in refused.stderr
    assert bystander in refused.stderr
    assert _snapshot(cluster) == before

    accepted = _first(cluster, accept_other_roles_lose_access="yes", **ADOPT)
    assert accepted.returncode == 0, accepted.stderr
    with pytest.raises(psycopg.OperationalError):
        psycopg.connect(host=cluster.host, port=cluster.port, dbname=cluster.database, user=bystander)


@requires_postgres
@requires_psql
def test_the_switches_accept_only_yes_or_no(legacy) -> None:
    cluster = legacy.make()
    refused = _first(cluster, adopt_runtime_ownership="true")
    assert refused.returncode != 0 and "yes or no" in refused.stderr


@requires_postgres
@requires_psql
def test_a_takeover_that_fails_half_way_rolls_back_to_the_old_owner(legacy) -> None:
    """One BEGIN ... COMMIT: ALTER DATABASE ... OWNER has run when a later statement fails."""
    cluster = legacy.make()
    # An event trigger that refuses `ALTER SCHEMA`, the second ownership statement of the script.
    cluster.admin(
        "CREATE FUNCTION public.refuse_alter_schema() RETURNS event_trigger LANGUAGE plpgsql AS"
        " $$ BEGIN IF tg_tag = 'ALTER SCHEMA' THEN RAISE EXCEPTION 'refused by test'; END IF; END $$"
    )
    cluster.admin(
        "CREATE EVENT TRIGGER refuse_alter_schema ON ddl_command_start"
        " EXECUTE FUNCTION public.refuse_alter_schema()"
    )
    before = _snapshot(cluster)
    assert before["db_owner"] == cluster.runtime
    failed = _first(cluster, **ADOPT)
    assert failed.returncode != 0 and "refused by test" in failed.stderr
    after = _snapshot(cluster)
    assert after == before, "the database owner change must not survive a failure after it"
    assert after["roles"] and all(row[0] != cluster.migrator for row in after["roles"]), (
        "the owner role created by the failed run must not exist either"
    )


# ------------------------------------------------ a dedicated runtime role (do not reuse the old one)


def _legacy_switches(cluster: Cluster, **more: str) -> dict[str, str]:
    return {"legacy_owner": cluster.legacy, **ADOPT, **more}


@requires_postgres
@requires_psql
def test_a_database_owned_by_a_third_role_stops_unless_that_role_is_named(legacy) -> None:
    cluster = legacy.make(dedicated_runtime=True)
    before = _snapshot(cluster)
    refused = _first(cluster, **ADOPT)  # the switch alone does not guess who the old owner is
    assert refused.returncode != 0 and "owned by another role" in refused.stderr
    assert cluster.legacy in refused.stderr and "legacy_owner" in refused.stderr
    assert _snapshot(cluster) == before

    without_adopt = _first(cluster, legacy_owner=cluster.legacy)  # naming it is not consent to move
    assert without_adopt.returncode != 0 and "owns the database" in without_adopt.stderr
    assert _snapshot(cluster) == before


@requires_postgres
@requires_psql
@pytest.mark.parametrize(
    "layers",
    [
        {"owns_database": True, "owns_schema": True, "owns_tables": True},
        {"owns_database": True, "owns_schema": False, "owns_tables": False},
        {"owns_database": False, "owns_schema": False, "owns_tables": True},
    ],
    ids=["db+schema+tables", "db-only", "tables-only"],
)
def test_a_new_runtime_role_takes_over_from_a_legacy_owner_that_is_left_untouched(legacy, layers) -> None:
    import psycopg

    cluster = legacy.make(dedicated_runtime=True, role_attributes="CREATEDB", **layers)
    other = f"dask_leg_other_{secrets.token_hex(3)}_test"
    legacy.admin(f'CREATE DATABASE "{other}" OWNER {cluster.legacy}')  # the old role's other database
    legacy.databases.append(other)

    inspected = cluster.psql(
        "00_inspect.sql", as_user=cluster.superuser.url.username, legacy_owner=cluster.legacy
    )
    assert inspected.returncode == 0 and cluster.legacy in inspected.stdout

    legacy_row_before = next(r for r in _snapshot(cluster)["roles"] if r[0] == cluster.legacy)
    dry = _first(cluster, dry_run="yes", **_legacy_switches(cluster))
    assert dry.returncode == 0, dry.stderr
    done = _first(cluster, **_legacy_switches(cluster))
    assert done.returncode == 0, done.stderr

    after = _snapshot(cluster)
    legacy_row_after = next(r for r in after["roles"] if r[0] == cluster.legacy)
    assert legacy_row_after == legacy_row_before, "the legacy role itself is never altered (it keeps CREATEDB)"
    assert after["db_owner"] != cluster.legacy and after["schema_owner"] != cluster.legacy
    assert all(owner != cluster.legacy for _, owner, _ in after["relations"])

    _finish_and_serve(cluster)  # creates nothing new: the runtime role was made by 01; 02/03/guard pass
    # The old role lost its way into this database ...
    with pytest.raises(psycopg.OperationalError):
        psycopg.connect(host=cluster.host, port=cluster.port, dbname=cluster.database, user=cluster.legacy)
    # ... and nothing in its other database changed.
    from sqlalchemy import create_engine

    engine = create_engine(legacy.base.url.set(database="postgres"))
    try:
        with engine.connect() as connection:
            assert connection.exec_driver_sql(
                "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = %s", (other,)
            ).scalar() == cluster.legacy
    finally:
        engine.dispose()
    if layers["owns_tables"]:
        from sqlalchemy import text

        engine = cluster.engine(cluster.runtime)
        try:
            with engine.connect() as connection:
                assert connection.execute(
                    text("SELECT owner_id FROM conversations WHERE conversation_id = 'c-legacy'")
                ).scalar() == "owner-legacy"
        finally:
            engine.dispose()


@requires_postgres
@requires_psql
@pytest.mark.parametrize(
    ("variable", "expected"),
    [
        ("dask_t_does_not_exist", "does not exist"),
        ("Bad-Name", "lowercase"),
        ("postgres", "lowercase"),
        ("SUPERUSER", "superuser"),
        ("RUNTIME", "neither the owner role nor the runtime role"),
        ("MIGRATOR", "neither the owner role nor the runtime role"),
    ],
)
def test_a_legacy_owner_must_be_a_real_ordinary_third_role(legacy, variable, expected) -> None:
    cluster = legacy.make(dedicated_runtime=True)
    value = {
        "SUPERUSER": cluster.superuser.url.username,
        "RUNTIME": cluster.runtime,
        "MIGRATOR": cluster.migrator,
    }.get(variable, variable)
    before = _snapshot(cluster)
    refused = _first(cluster, legacy_owner=value, **ADOPT)
    assert refused.returncode != 0 and expected in refused.stderr, refused.stderr
    assert _snapshot(cluster) == before


@requires_postgres
@requires_psql
def test_something_the_legacy_owner_owns_besides_the_moved_objects_stops_the_takeover(legacy) -> None:
    cluster = legacy.make(dedicated_runtime=True)
    cluster.admin(
        "CREATE FUNCTION public.legacy_fn() RETURNS integer LANGUAGE sql AS 'SELECT 1';"
        f" ALTER FUNCTION public.legacy_fn() OWNER TO {cluster.legacy}"
    )
    before = _snapshot(cluster)
    refused = _first(
        cluster, accept_other_roles_lose_access="yes", accept_existing_role_changes="yes",
        **_legacy_switches(cluster),
    )
    assert refused.returncode != 0 and "does not move" in refused.stderr
    assert _snapshot(cluster) == before


@requires_postgres
@requires_psql
def test_a_session_of_the_legacy_owner_counts_as_losing_access(legacy) -> None:
    import psycopg

    cluster = legacy.make(dedicated_runtime=True)
    session = psycopg.connect(
        host=cluster.host, port=cluster.port, dbname=cluster.database, user=cluster.legacy, autocommit=True
    )
    legacy.sessions.append(session)
    refused = _first(cluster, **_legacy_switches(cluster))
    assert refused.returncode != 0 and "would lose CONNECT" in refused.stderr and cluster.legacy in refused.stderr
    accepted = _first(cluster, **_legacy_switches(cluster, accept_other_roles_lose_access="yes"))
    assert accepted.returncode == 0, accepted.stderr
