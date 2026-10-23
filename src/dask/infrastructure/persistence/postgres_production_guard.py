"""Production start-up guard for the PostgreSQL Conversation store — ADR-016 §10.10, M11-5-10.

`verify_production_runtime` runs only for `DASK_ENVIRONMENT=production`, after the
`dask.environment` marker and the revision/catalog check have passed and **before** the
instance lock is taken and start-up recovery writes anything. It asks the database two
things the marker cannot tell:

  1. *Is this the database the URL named?* The server must report the database name the
     URL asked for, the port the URL asked for (its own `port` setting, so a socket
     connection is covered too) and — over TCP — a loopback address. A port forward, a
     rewriting proxy, a pooler, or `PGHOSTADDR` in the process environment (which libpq
     honours and no URL rule sees) answers with something else.
  2. *Is the connecting role the runtime role and nothing more?* ADR-016 §10.10 item 3:
     DML on the five tables, `SELECT` on `alembic_version`, and no way to change the
     schema, the revision or the marker. A process started with the owner (migrator)
     role, a superuser, or a role that can still `CREATE` in `public` is refused, so a
     mistyped URL in `dask.env` cannot put a DDL-capable role behind the public API.
     "The role" means the *session* role: `session_user` must equal `current_user` (a
     connection that logged in as a stronger role and was switched with
     `options=-c role=…` or `ALTER ROLE … SET role` would otherwise be judged by the
     weaker identity and could switch back) and must be the user the URL names.

What it deliberately does **not** claim:

    * it cannot know which database is "the operating one" — only that the target is
      internally consistent and marked `production`, by someone with the right to mark it
      (the marker is a guard against a wrong URL, not against a wrong operator);
    * a tunnel that terminates on loopback of another host and keeps the port number is
      not detected (the network side of ADR-016 §10.10 item 4 still has to hold);
    * column-level grants, default privileges and function `EXECUTE` are not inspected;
    * it does not prove the role cannot `SET` configuration (the marker is read from the
      database-wide setting for that reason, `verify_database_environment`).

Read-only: one REPEATABLE READ, `READ ONLY` snapshot of catalog functions; nothing is
created or changed. The failure message names checks and schema objects only — never the
URL, host, port, role or database name (NFR-S05).
"""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.engine import URL, Engine

from dask.infrastructure.persistence.postgres_conversations import (
    _DRIVER_ERRORS,
    _store_failure,
    _unreachable,
)
from dask.infrastructure.persistence.postgres_schema import REQUIRED_TABLES

__all__ = [
    "REQUIRED_DML",
    "FORBIDDEN_PREDEFINED_ROLES",
    "FORBIDDEN_TABLE_PRIVILEGES",
    "expected_port",
    "verify_production_runtime",
]

# ADR-016 §10.10 item 3 / §11.3: what the runtime role must hold on each of the five tables.
REQUIRED_DML = ("SELECT", "INSERT", "UPDATE", "DELETE")
# Held by neither the runtime role nor, in this list, anything beyond it. `TRUNCATE` skips
# row-level protection, `REFERENCES` and `TRIGGER` change what other writes do.
FORBIDDEN_TABLE_PRIVILEGES = ("TRUNCATE", "REFERENCES", "TRIGGER")
# Predefined roles that read or write every table or reach outside the database.
FORBIDDEN_PREDEFINED_ROLES = (
    "pg_execute_server_program",
    "pg_read_all_data",
    "pg_read_server_files",
    "pg_signal_backend",
    "pg_write_all_data",
    "pg_write_server_files",
)
_VERSION_TABLE = "alembic_version"
_ALEMBIC_FORBIDDEN = ("INSERT", "UPDATE", "DELETE", *FORBIDDEN_TABLE_PRIVILEGES)

_IDENTITY_SQL = text(
    "SELECT current_database(), current_setting('port'),"
    " coalesce(inet_server_addr() <<= '127.0.0.0/8'::inet OR inet_server_addr() = '::1'::inet,"
    "          true),"
    " session_user = current_user, session_user::text,"
    " r.rolsuper, r.rolcreatedb, r.rolcreaterole, r.rolreplication, r.rolbypassrls"
    " FROM pg_roles r WHERE r.rolname = current_user"
)

# Ownership is "member of the owning role", so a runtime role granted the migrator role is
# caught even though it owns nothing itself.
_OWNERSHIP_SQL = text(
    "SELECT 'database' AS kind, 'the connected database' AS name"
    "  FROM pg_database d WHERE d.datname = current_database()"
    "   AND pg_has_role(current_user, d.datdba, 'MEMBER')"
    " UNION ALL"
    " SELECT 'schema', n.nspname FROM pg_namespace n"
    "  WHERE n.nspname = 'public' AND pg_has_role(current_user, n.nspowner, 'MEMBER')"
    " UNION ALL"
    " SELECT 'relation', c.relname FROM pg_class c"
    "  WHERE c.relnamespace = 'public'::regnamespace"
    "    AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')"
    "    AND pg_has_role(current_user, c.relowner, 'MEMBER')"
    " ORDER BY 1, 2"
)

_PREDEFINED_SQL = text(
    "SELECT rolname FROM pg_roles"
    " WHERE rolname = ANY(:names) AND pg_has_role(current_user, oid, 'MEMBER')"
    " ORDER BY rolname"
)

# Everything else the role owns in this database (functions, types, schemas other than
# `public`, …) and the database itself. Relations, `public` and the database are reported
# by the ownership query above, which also follows membership.
_OWNED_OBJECTS_SQL = text(
    "SELECT pg_describe_object(d.classid, d.objid, d.objsubid)"
    " FROM pg_shdepend d"
    " WHERE d.refclassid = 'pg_authid'::regclass"
    "   AND d.refobjid = (SELECT oid FROM pg_roles WHERE rolname = current_user)"
    "   AND d.deptype = 'o'"
    "   AND d.dbid = (SELECT oid FROM pg_database WHERE datname = current_database())"
    "   AND d.classid NOT IN ('pg_class'::regclass, 'pg_namespace'::regclass)"
    " ORDER BY 1"
)

_PRIVILEGES_SQL = text(
    "SELECT c.relname, p.priv, has_table_privilege(current_user, c.oid, p.priv)"
    " FROM pg_class c"
    " CROSS JOIN unnest(CAST(:privileges AS text[])) AS p(priv)"
    " WHERE c.relnamespace = 'public'::regnamespace AND c.relname = ANY(:tables)"
    " ORDER BY c.relname, p.priv"
)

_NAMESPACE_SQL = text(
    "SELECT has_schema_privilege(current_user, 'public', 'USAGE'),"
    " has_schema_privilege(current_user, 'public', 'CREATE'),"
    " has_database_privilege(current_user, current_database(), 'CREATE')"
)


def expected_port(url: URL) -> int:
    """The port the URL asks for: the authority's, else the `port=` parameter (the form a
    socket URL uses), else libpq's default. Compared with the server's own `port` setting."""
    if url.port is not None:
        return int(url.port)
    raw = url.query.get("port")
    if isinstance(raw, tuple):
        raw = raw[0] if len(raw) == 1 else None
    return int(raw) if raw else 5432


def verify_production_runtime(engine: Engine) -> None:
    """Refuse unless `engine` reaches its named database as the least-privileged runtime role.

    Raises `SystemFailure(DATABASE)`. A connection that cannot be made or a query the
    server refuses is the same failure as in the other start-up checks (`_unreachable`).
    """
    problems: list[str] = []
    try:
        with engine.connect() as connection:
            connection = connection.execution_options(
                isolation_level="REPEATABLE READ", postgresql_readonly=True
            )
            with connection.begin():
                (
                    database,
                    server_port,
                    loopback,
                    same_role,
                    session_role,
                    superuser,
                    createdb,
                    createrole,
                    replication,
                    bypassrls,
                ) = connection.execute(_IDENTITY_SQL).one()
                owned = connection.execute(_OWNERSHIP_SQL).all()
                owned_objects = connection.execute(_OWNED_OBJECTS_SQL).scalars().all()
                predefined = connection.execute(
                    _PREDEFINED_SQL, {"names": list(FORBIDDEN_PREDEFINED_ROLES)}
                ).scalars().all()
                privileges = connection.execute(
                    _PRIVILEGES_SQL,
                    {
                        "privileges": list(
                            dict.fromkeys(
                                (*REQUIRED_DML, *FORBIDDEN_TABLE_PRIVILEGES, *_ALEMBIC_FORBIDDEN)
                            )
                        ),
                        "tables": [*REQUIRED_TABLES, _VERSION_TABLE],
                    },
                ).all()
                usage, create_schema, create_database = connection.execute(_NAMESPACE_SQL).one()
    except _DRIVER_ERRORS as exc:
        raise _unreachable(exc) from None

    url = engine.url
    if database != url.database:
        problems.append("the server reports a different database than the URL names")
    if int(server_port) != expected_port(url):
        problems.append("the server's own port differs from the URL's")
    if not same_role:
        problems.append("the session role was switched (session_user differs from current_user)")
    if session_role != url.username:
        problems.append("the session role is not the user the URL names")
    if not loopback:
        problems.append("the server address is not loopback")

    for flag, label in (
        (superuser, "SUPERUSER"),
        (createdb, "CREATEDB"),
        (createrole, "CREATEROLE"),
        (replication, "REPLICATION"),
        (bypassrls, "BYPASSRLS"),
    ):
        if flag:
            problems.append(f"the role has {label}")
    for kind, name in owned:
        problems.append(f"the role owns, or is a member of the owner of, {kind} {name}")
    for description in owned_objects[:10]:
        problems.append(f"the role owns {description}")
    for name in predefined:
        problems.append(f"the role is a member of {name}")
    if not usage:
        problems.append("the role has no USAGE on schema public")
    if create_schema:
        problems.append("the role can CREATE in schema public")
    if create_database:
        problems.append("the role can CREATE in the database")

    held: dict[str, dict[str, bool]] = {}
    for table, privilege, granted in privileges:
        held.setdefault(table, {})[privilege] = bool(granted)
    for table in (*REQUIRED_TABLES, _VERSION_TABLE):
        if table not in held:
            problems.append(f"table {table} is not visible")
            continue
        if table == _VERSION_TABLE:
            required: tuple[str, ...] = ("SELECT",)
            forbidden = _ALEMBIC_FORBIDDEN
        else:
            required = REQUIRED_DML
            forbidden = FORBIDDEN_TABLE_PRIVILEGES
        missing = [p for p in required if not held[table].get(p)]
        extra = [p for p in forbidden if held[table].get(p)]
        if missing:
            problems.append(f"table {table} lacks {'/'.join(missing)}")
        if extra:
            problems.append(f"table {table} grants {'/'.join(extra)}")

    if problems:
        raise _store_failure(
            "the production conversation database is not the expected target or the "
            "connecting role is not the least-privileged runtime role: "
            + "; ".join(problems[:20])
            + (f"; and {len(problems) - 20} more" if len(problems) > 20 else "")
            + " (migrations and grants are an operator step, deploy/postgres/README.md)"
        )
