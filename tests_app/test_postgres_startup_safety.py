"""Start-up safety of the PostgreSQL Conversation store — ADR-016 §10.10.

Two guards added after the M8-5 review:

1. `verify_schema_revision` compares the live catalog with revision 0002, so a
   database that merely *claims* the revision (`alembic stamp`) is refused.
2. A `local`/`test` label is not proof that a database is not the operating one:
   `DASK_ENVIRONMENT` must be set explicitly for postgres, and the database must
   carry a matching `dask.environment` marker (`verify_database_environment`).

Everything that needs PostgreSQL runs only against the disposable cluster that
`DASK_TEST_DATABASE_URL` names (`pg_support.assert_disposable_target`), and every
broken-schema test restores a pristine schema afterwards.
"""

from __future__ import annotations

import pytest

pytest.importorskip("alembic")
pytest.importorskip("psycopg")
pytest.importorskip("sqlalchemy")

from sqlalchemy import event, text  # noqa: E402

from dask.api.app import create_app, create_openai_app  # noqa: E402
from dask.composition_root import Settings, load_settings, wiring  # noqa: E402
from dask.errors import FailedComponent, SystemFailure  # noqa: E402
from dask.infrastructure.persistence import postgres_conversations as pgc  # noqa: E402
from dask.infrastructure.persistence import postgres_schema  # noqa: E402
from dask.infrastructure.persistence.postgres_conversations import (  # noqa: E402
    create_conversation_engine,
    verify_database_environment,
    verify_schema_revision,
)
from tests_app import pg_support  # noqa: E402
from tests_app.pg_support import requires_postgres  # noqa: E402
from tests_app.test_postgres_api_integration import (  # noqa: E402,F401
    PASSWORD,
    admin,
    connections_of_service,
    logs,
    make_settings,
    pg,
    url_with_password,
)

STORE_ENV = {
    "DASK_CONVERSATION_STORE": "postgres",
    "DASK_DATABASE_URL": "postgresql+psycopg://leak-user:leak-pw@leak-host.invalid:5432/leak_db",
}
TABLES = (
    "conversations", "messages", "turns", "citation_snapshots", "structured_result_snapshots",
)


# ------------------------------------------------------------------ helpers


@pytest.fixture
def pristine(pg):
    """`pg` at head and marked 'test'; whatever a test breaks is rebuilt afterwards."""
    try:
        yield pg
    finally:
        _database_setting(pg, "search_path", None)
        with pg.begin() as connection:
            connection.execute(text("DROP SCHEMA IF EXISTS shadow CASCADE"))
        pg_support.reset_to_head(pg)


def _database_setting(engine, name: str, value: str | None) -> None:
    """`ALTER DATABASE <current> SET name = value` (or RESET) — disposable DB only."""
    pg_support.assert_disposable_target(engine)
    action = f"RESET {name}" if value is None else f"SET {name} = {value}"
    with engine.begin() as connection:
        connection.execute(
            text(f"DO $$ BEGIN EXECUTE format('ALTER DATABASE %I {action}', current_database()); END $$")
        )


def _verify(pg, *, url: str | None = None) -> None:
    engine = create_conversation_engine(url or pg.url.render_as_string(hide_password=False))
    try:
        verify_schema_revision(engine)
    finally:
        engine.dispose()


def _refused(pg, match: str, *, url: str | None = None) -> SystemFailure:
    with pytest.raises(SystemFailure, match=match) as raised:
        _verify(pg, url=url)
    assert raised.value.component is FailedComponent.DATABASE
    return raised.value


def _run(pg, *statements: str) -> None:
    with pg.begin() as connection:
        for statement in statements:
            connection.execute(text(statement))


def _catalog_fingerprint(pg) -> tuple:
    with pg.connect() as connection:
        return (
            connection.execute(
                text(
                    "SELECT count(*), coalesce(string_agg(relname || relkind, ',' ORDER BY relname), '')"
                    " FROM pg_class WHERE relnamespace = 'public'::regnamespace"
                )
            ).one(),
            connection.execute(text("SELECT count(*) FROM pg_constraint")).scalar_one(),
            connection.execute(text("SELECT count(*) FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
                                    "WHERE c.relnamespace = 'public'::regnamespace AND a.attnum > 0")).scalar_one(),
            tuple(connection.execute(text("SELECT to_regclass('public.alembic_version')")).scalars()),
        )


# ----------------------------------------------------- 1. schema verification


@requires_postgres
def test_a_correctly_migrated_database_passes_and_has_no_schema_problems(pristine) -> None:
    _verify(pristine)
    with pristine.connect() as connection:
        assert postgres_schema.schema_problems(connection) == []


@requires_postgres
def test_an_empty_database_is_refused(pristine) -> None:
    _run(pristine, "DROP SCHEMA public CASCADE", "CREATE SCHEMA public")
    _refused(pristine, "not migrated")


@requires_postgres
def test_a_revision_row_without_tables_is_refused(pristine) -> None:
    """`alembic stamp <head>` on an empty database — the case the review found accepted."""
    _run(
        pristine,
        "DROP SCHEMA public CASCADE",
        "CREATE SCHEMA public",
        "CREATE TABLE alembic_version (version_num varchar(32) NOT NULL PRIMARY KEY)",
        f"INSERT INTO alembic_version VALUES ('{pg_support.head_revision()}')",
    )
    failure = _refused(pristine, f"claims revision '{pg_support.head_revision()}' but its schema does not match")
    for table in TABLES:
        assert f"table {table} is missing" in failure.message


@requires_postgres
@pytest.mark.parametrize("table", TABLES)
def test_a_missing_required_table_is_refused(pristine, table: str) -> None:
    _run(pristine, f"DROP TABLE {table} CASCADE")
    failure = _refused(pristine, f"table {table} is missing")
    assert "never repairs" in failure.message


@requires_postgres
def test_a_view_in_place_of_a_table_is_refused(pristine) -> None:
    _run(pristine, "DROP TABLE citation_snapshots", "CREATE VIEW citation_snapshots AS SELECT 1 AS x")
    _refused(pristine, "table citation_snapshots is missing")


BREAKAGES = {
    "missing-column": (("ALTER TABLE turns DROP COLUMN claim_token",), "column turns.claim_token is missing"),
    "wrong-type": (
        ("ALTER TABLE messages ALTER COLUMN sequence TYPE bigint",),
        "column messages.sequence has type bigint, expected integer",
    ),
    "not-null-dropped": (
        ("ALTER TABLE messages ALTER COLUMN content DROP NOT NULL",),
        "column messages.content should be NOT NULL",
    ),
    "nullable-made-required": (
        ("ALTER TABLE citation_snapshots ALTER COLUMN page SET NOT NULL",),
        "column citation_snapshots.page should be nullable",
    ),
    "generated-column-replaced": (
        ("ALTER TABLE turns DROP COLUMN user_role CASCADE", "ALTER TABLE turns ADD COLUMN user_role text"),
        "column turns.user_role should be a stored generated column",
    ),
    "primary-key-missing": (
        ("ALTER TABLE conversations DROP CONSTRAINT pk_conversations CASCADE",),
        "primary key constraint pk_conversations",
    ),
    "unique-missing": (
        ("ALTER TABLE messages DROP CONSTRAINT uq_messages_conversation_sequence",),
        "unique constraint uq_messages_conversation_sequence",
    ),
    "foreign-key-missing": (
        ("ALTER TABLE messages DROP CONSTRAINT fk_messages_conversation",),
        "foreign key fk_messages_conversation",
    ),
    "foreign-key-without-cascade": (
        (
            "ALTER TABLE turns DROP CONSTRAINT fk_turns_conversation",
            "ALTER TABLE turns ADD CONSTRAINT fk_turns_conversation "
            "FOREIGN KEY (conversation_id) REFERENCES conversations (conversation_id)",
        ),
        "foreign key fk_turns_conversation",
    ),
    "foreign-key-on-other-columns": (
        (
            "ALTER TABLE citation_snapshots DROP CONSTRAINT fk_citation_snapshots_message",
            "ALTER TABLE citation_snapshots ADD CONSTRAINT fk_citation_snapshots_message "
            "FOREIGN KEY (message_id, owner_role) REFERENCES messages (message_id, role)",
        ),
        "foreign key fk_citation_snapshots_message",  # lost ON DELETE CASCADE
    ),
    "check-missing": (
        ("ALTER TABLE turns DROP CONSTRAINT ck_turns_status",),
        "check constraint ck_turns_status on turns is missing",
    ),
    "check-not-validated": (
        (
            "ALTER TABLE turns DROP CONSTRAINT ck_turns_status",
            "ALTER TABLE turns ADD CONSTRAINT ck_turns_status "
            "CHECK (status IN ('PROCESSING', 'FAILED', 'COMPLETED')) NOT VALID",
        ),
        "constraint ck_turns_status on turns is not validated",
    ),
    "structured-column-missing": (
        ("ALTER TABLE structured_result_snapshots DROP COLUMN cross_check",),
        "column structured_result_snapshots.cross_check is missing",
    ),
    "structured-column-made-nullable": (
        ("ALTER TABLE structured_result_snapshots ALTER COLUMN freshness DROP NOT NULL",),
        "column structured_result_snapshots.freshness should be NOT NULL",
    ),
    "structured-primary-key-missing": (
        ("ALTER TABLE structured_result_snapshots DROP CONSTRAINT pk_structured_result_snapshots",),
        "primary key constraint pk_structured_result_snapshots",
    ),
    "structured-foreign-key-without-cascade": (
        (
            "ALTER TABLE structured_result_snapshots "
            "DROP CONSTRAINT fk_structured_result_snapshots_message",
            "ALTER TABLE structured_result_snapshots "
            "ADD CONSTRAINT fk_structured_result_snapshots_message "
            "FOREIGN KEY (message_id, owner_role) REFERENCES messages (message_id, role)",
        ),
        "foreign key fk_structured_result_snapshots_message",
    ),
    "structured-check-missing": (
        ("ALTER TABLE structured_result_snapshots DROP CONSTRAINT "
         "ck_structured_result_snapshots_data_object",),
        "check constraint ck_structured_result_snapshots_data_object on structured_result_snapshots "
        "is missing",
    ),
    "result-type-check-is-revision-0001s": (
        (
            "ALTER TABLE messages DROP CONSTRAINT ck_messages_result_type",
            "ALTER TABLE messages ADD CONSTRAINT ck_messages_result_type CHECK (result_type IS NULL "
            "OR result_type IN ('GROUNDED_ANSWER', 'INSUFFICIENT_EVIDENCE'))",
        ),
        "check constraint ck_messages_result_type on messages does not admit STRUCTURED_ANSWER",
    ),
    "unexpected-required-column": (
        ("ALTER TABLE turns ADD COLUMN extra text NOT NULL",),
        "table turns has an unexpected required column extra",
    ),
}


@requires_postgres
@pytest.mark.parametrize("name", BREAKAGES)
def test_a_schema_that_differs_from_the_revision_is_refused(pristine, name: str) -> None:
    statements, expected = BREAKAGES[name]
    _run(pristine, *statements)
    failure = _refused(pristine, "does not match")
    assert expected in failure.message


@requires_postgres
def test_a_database_still_at_revision_0001_is_refused_by_this_release(pristine) -> None:
    """Migrate first, then deploy: this release does not run against a 0001 database."""
    pg_support.reset_to_head(pristine, "0001")
    failure = _refused(pristine, "is not the revision this release supports")
    assert "'0001'" in failure.message and f"'{pg_support.head_revision()}'" in failure.message


@requires_postgres
def test_a_database_still_at_the_previous_revision_is_refused_by_this_release(pristine) -> None:
    """Migrate first, then deploy: a 0004 release does not run against the 0003 database it replaces."""
    pg_support.reset_to_head(pristine, "0003")
    failure = _refused(pristine, "is not the revision this release supports")
    assert "'0003'" in failure.message and f"'{pg_support.head_revision()}'" in failure.message
    pg_support.reset_to_head(pristine)


@requires_postgres
def test_the_head_marker_row_over_the_0001_schema_is_refused_by_the_catalog_check(pristine) -> None:
    """`UPDATE alembic_version SET version_num = <head>` on a 0001 database: the tables are missing."""
    pg_support.reset_to_head(pristine, "0001")
    _run(pristine, f"UPDATE alembic_version SET version_num = '{pg_support.head_revision()}'")
    failure = _refused(pristine, f"claims revision '{pg_support.head_revision()}' but its schema does not match")
    assert "table llm_usage_ledger is missing" in failure.message or "and " in failure.message
    assert "table structured_result_snapshots is missing" in failure.message
    assert "does not admit STRUCTURED_ANSWER" in failure.message


@requires_postgres
def test_extras_the_revision_does_not_forbid_are_tolerated(pristine) -> None:
    """Documented scope: extra tables, nullable columns and defaulted columns pass."""
    _run(
        pristine,
        "CREATE TABLE unrelated (x int)",
        "ALTER TABLE turns ADD COLUMN note text",
        "ALTER TABLE turns ADD COLUMN stamp text NOT NULL DEFAULT 'x'",
    )
    _verify(pristine)


@requires_postgres
def test_the_text_of_a_check_expression_is_not_compared_and_that_is_the_documented_limit(pristine) -> None:
    """A re-created CHECK with the same name passes. Pinned so the limit stays written down."""
    _run(
        pristine,
        "ALTER TABLE turns DROP CONSTRAINT ck_turns_status",
        "ALTER TABLE turns ADD CONSTRAINT ck_turns_status CHECK (status IN ('PROCESSING', 'FAILED', 'COMPLETED', 'X'))",
    )
    _verify(pristine)


# ------------------------------------------------------ search_path resolution


@requires_postgres
def test_a_shadowing_table_on_search_path_cannot_pass_verification_of_public(pristine) -> None:
    """public is correct, but the adapter's unqualified `conversations` would read `shadow`."""
    _run(pristine, "CREATE SCHEMA shadow", "CREATE TABLE shadow.conversations (conversation_id text)")
    _database_setting(pristine, "search_path", "shadow, public")
    failure = _refused(pristine, "does not match")
    assert "unqualified name conversations does not resolve to public.conversations" in failure.message


@requires_postgres
def test_tables_that_exist_only_outside_public_are_refused(pristine) -> None:
    _run(pristine, "CREATE SCHEMA shadow", *(f"ALTER TABLE {t} SET SCHEMA shadow" for t in TABLES))
    _database_setting(pristine, "search_path", "shadow, public")
    failure = _refused(pristine, "does not match")
    for table in TABLES:
        assert f"table {table} is missing" in failure.message


# -------------------------------------------- the check never changes anything


@requires_postgres
def test_a_refused_database_is_left_exactly_as_it_was(pristine) -> None:
    _run(pristine, "DROP TABLE turns CASCADE", "ALTER TABLE messages DROP COLUMN content")
    before = _catalog_fingerprint(pristine)
    engine = create_conversation_engine(pristine.url.render_as_string(hide_password=False))
    statements: list[str] = []
    event.listen(engine, "before_cursor_execute", lambda *a: statements.append(a[2]))
    try:
        with pytest.raises(SystemFailure):
            verify_schema_revision(engine)
    finally:
        engine.dispose()
    assert _catalog_fingerprint(pristine) == before
    assert statements, "the check ran"
    writes = ("CREATE", "ALTER", "DROP", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "GRANT")
    assert not [s for s in statements if s.lstrip().upper().startswith(writes)]


@requires_postgres
def test_the_check_runs_in_a_read_only_transaction(pristine, monkeypatch) -> None:
    """Even a bug that tried to repair something would be refused by the database."""
    monkeypatch.setattr(
        pgc, "schema_problems", lambda connection: connection.execute(text("CREATE TABLE sneaky (x int)"))
    )
    with pytest.raises(SystemFailure, match="25006|ReadOnlySqlTransaction"):
        _verify(pristine)
    with pristine.connect() as connection:
        assert connection.execute(text("SELECT to_regclass('public.sneaky')")).scalar() is None


@requires_postgres
def test_schema_failures_reveal_neither_the_url_nor_credentials(pristine) -> None:
    _run(pristine, "DROP TABLE citation_snapshots", "ALTER TABLE turns DROP COLUMN status CASCADE")
    failure = _refused(pristine, "does not match", url=url_with_password(pristine))
    for secret in (PASSWORD, "127.0.0.1", "pgtest", "dask_test", "postgresql"):
        assert secret not in failure.message
    # Raised outside any `except`: there is no driver exception to chain at all.
    assert failure.__cause__ is None and failure.__context__ is None


def test_a_wrecked_schema_produces_a_bounded_message() -> None:
    problems = [f"table t{i} is missing" for i in range(40)]
    described = postgres_schema.describe(problems)
    assert described.count(";") == 12 and described.endswith("and 28 more")


# ------------------------------------------------ 2. database environment marker


def _engine(pg):
    return create_conversation_engine(pg.url.render_as_string(hide_password=False))


@requires_postgres
def test_a_database_marked_for_this_environment_is_accepted(pristine) -> None:
    engine = _engine(pristine)
    try:
        verify_database_environment(engine, "test")
        pg_support.mark_database(pristine, "local")
        engine.dispose()  # the marker applies to connections opened after it was set
        engine = _engine(pristine)
        verify_database_environment(engine, "local")
    finally:
        engine.dispose()


@requires_postgres
def test_an_unmarked_database_is_refused_whatever_the_environment_says(pristine) -> None:
    pg_support.mark_database(pristine, None)
    for environment in ("local", "test"):
        engine = _engine(pristine)
        try:
            with pytest.raises(SystemFailure, match="carries no 'dask.environment' marker") as raised:
                verify_database_environment(engine, environment)
        finally:
            engine.dispose()
        assert raised.value.component is FailedComponent.DATABASE


@requires_postgres
@pytest.mark.parametrize(
    "marker,environment",
    [("production", "test"), ("production", "local"), ("test", "local"), ("local", "test"), ("", "test")],
)
def test_a_marker_for_another_environment_is_refused(pristine, marker: str, environment: str) -> None:
    pg_support.mark_database(pristine, marker)
    engine = _engine(pristine)
    try:
        with pytest.raises(SystemFailure, match="marker|no 'dask.environment'") as raised:
            verify_database_environment(engine, environment)
    finally:
        engine.dispose()
    assert "SECRET" not in raised.value.message


@requires_postgres
def test_a_role_level_marker_follows_the_role_into_any_database_so_it_does_not_count(pristine) -> None:
    """`ALTER ROLE … SET` travels with the login into the operating database too."""
    pg_support.mark_database(pristine, None)
    role = pristine.url.username
    try:
        _run(pristine, f"ALTER ROLE {role} SET dask.environment = 'test'")
        engine = _engine(pristine)
        try:
            with engine.connect() as connection:  # the role setting is really in effect
                assert connection.execute(text("SELECT current_setting('dask.environment', true)")).scalar() == "test"
            with pytest.raises(SystemFailure, match="carries no 'dask.environment' marker"):
                verify_database_environment(engine, "test")
        finally:
            engine.dispose()
    finally:
        _run(pristine, f"ALTER ROLE {role} RESET dask.environment")


@requires_postgres
def test_a_session_option_cannot_stand_in_for_the_marker(pristine) -> None:
    pg_support.mark_database(pristine, None)
    engine = create_conversation_engine(
        pristine.url.render_as_string(hide_password=False),
        connect_args={"options": "-c dask.environment=test"},
    )
    try:
        with pytest.raises(SystemFailure, match="carries no 'dask.environment' marker"):
            verify_database_environment(engine, "test")
    finally:
        engine.dispose()


@requires_postgres
def test_a_session_option_cannot_override_a_marker_for_another_environment(pristine) -> None:
    pg_support.mark_database(pristine, "production")
    engine = create_conversation_engine(
        pristine.url.render_as_string(hide_password=False),
        connect_args={"options": "-c dask.environment=test"},
    )
    try:
        with pytest.raises(SystemFailure, match="does not match"):
            verify_database_environment(engine, "test")
    finally:
        engine.dispose()


@requires_postgres
def test_the_markers_value_is_not_echoed(pristine) -> None:
    pg_support.mark_database(pristine, "SECRET-MARKER-9")
    engine = _engine(pristine)
    try:
        with pytest.raises(SystemFailure) as raised:
            verify_database_environment(engine, "test")
    finally:
        engine.dispose()
    assert "SECRET-MARKER-9" not in raised.value.message


@requires_postgres
def test_an_unmarked_database_stops_start_up_before_its_schema_is_read(pristine, monkeypatch) -> None:
    """The cheapest, most important check comes first, and the engine is released."""
    pg_support.mark_database(pristine, None)

    def never(_engine):
        raise AssertionError("the schema must not be read from an unmarked database")

    monkeypatch.setattr(pgc, "verify_schema_revision", never)
    with pytest.raises(SystemFailure, match="marker"):
        wiring.build_conversation_store(make_settings("postgres", pristine))
    assert connections_of_service(pristine) == 0


@requires_postgres
def test_a_forged_schema_stops_start_up_and_releases_the_engine(pristine) -> None:
    _run(pristine, "DROP TABLE citation_snapshots")
    with pytest.raises(SystemFailure, match="does not match"):
        create_app(make_settings("postgres", pristine))
    assert connections_of_service(pristine) == 0


@requires_postgres
def test_the_local_label_alone_does_not_start_the_store_against_an_unmarked_database(pristine) -> None:
    pg_support.mark_database(pristine, None)
    settings = make_settings("postgres", pristine, environment="local")
    assert settings.environment == "local"
    with pytest.raises(SystemFailure, match="marker"):
        create_app(settings)
    assert connections_of_service(pristine) == 0


@requires_postgres
def test_an_explicitly_marked_test_database_starts(pristine) -> None:
    from fastapi.testclient import TestClient

    app = create_app(make_settings("postgres", pristine))
    with TestClient(app) as client:
        assert client.get("/health").status_code == 200
        assert client.post("/api/v1/conversations", headers={"X-Owner-Id": "o"}).status_code == 201
    assert connections_of_service(pristine) == 0


@requires_postgres
def test_start_up_failures_leave_no_url_credential_or_host_in_any_log(pristine, logs) -> None:
    url = url_with_password(pristine)
    for prepare in (
        lambda: pg_support.mark_database(pristine, None),
        lambda: pg_support.mark_database(pristine, "production"),
        lambda: (pg_support.mark_database(pristine, "test"), _run(pristine, "DROP TABLE turns CASCADE")),
    ):
        prepare()
        with pytest.raises(SystemFailure):
            create_app(make_settings("postgres", pristine, database_url=url))
    out = logs.text()
    for secret in (PASSWORD, url, "127.0.0.1", "pgtest@", "dask_test"):
        assert secret not in out


# ------------------------------------- 3. configuration (no database needed)


@pytest.fixture
def clean_environment(monkeypatch):
    import os

    for name in list(os.environ):
        if name.startswith("DASK_"):
            monkeypatch.delenv(name)
    return monkeypatch


@pytest.fixture
def no_engine(monkeypatch):
    """Fails the test if anything tries to build a database engine."""
    built: list[str] = []

    def refuse(*_a, **_k):
        built.append("engine")
        raise AssertionError("an engine was created: a database connection could follow")

    monkeypatch.setattr(pgc, "create_conversation_engine", refuse)
    yield built
    assert built == []


def test_the_default_start_up_is_in_process_and_needs_no_environment(clean_environment, no_engine) -> None:
    app = create_app()  # load_settings() from a bare environment: no DASK_ENVIRONMENT at all
    assert app.state.settings.environment == "local"
    assert type(app.state.conversations._repository).__name__ == "InMemoryConversationRepository"


def test_a_stray_database_url_selects_nothing(clean_environment, no_engine) -> None:
    clean_environment.setenv("DASK_DATABASE_URL", STORE_ENV["DASK_DATABASE_URL"])
    app = create_app()
    assert type(app.state.conversations._repository).__name__ == "InMemoryConversationRepository"


@pytest.mark.parametrize("environment", [None, "", "   "])
def test_postgres_without_an_explicit_environment_is_refused(environment) -> None:
    env = dict(STORE_ENV)
    if environment is not None:
        env["DASK_ENVIRONMENT"] = environment
    with pytest.raises(ValueError, match="DASK_ENVIRONMENT must be set explicitly") as raised:
        load_settings(env)
    assert "leak-pw" not in str(raised.value) and "leak-host" not in str(raised.value)


@pytest.mark.parametrize("environment", ["local", "test", " Local ", "TEST"])
def test_postgres_with_an_explicit_non_serving_environment_loads(environment) -> None:
    settings = load_settings({**STORE_ENV, "DASK_ENVIRONMENT": environment})
    assert settings.conversation_store == "postgres" and settings.environment in ("local", "test")
    assert "leak-pw" not in repr(settings)


@pytest.mark.parametrize("environment", ["prod", "staging", "dev", "production-eu"])
def test_postgres_is_refused_in_every_other_environment(environment) -> None:
    env = {**STORE_ENV, "DASK_ENVIRONMENT": environment, "DASK_ADMIN_BEARER_SECRET": "A" * 43,
           "DASK_CORS_ALLOW_ORIGINS": "https://example.org"}
    with pytest.raises(ValueError, match="refused in environment") as raised:
        load_settings(env)
    assert "leak-pw" not in str(raised.value)


@pytest.mark.parametrize("environment", ["production", "Production", " production "])
def test_production_postgres_loads_only_with_a_local_direct_url(environment) -> None:
    """STORE_ENV points at a remote host, so the operating environment refuses it (M11-5-10)."""
    env = {**STORE_ENV, "DASK_ENVIRONMENT": environment, "DASK_ADMIN_BEARER_SECRET": "A" * 43,
           "DASK_CORS_ALLOW_ORIGINS": "https://example.org"}
    with pytest.raises(ValueError, match="directly on this host") as raised:
        load_settings(env)
    assert "leak-pw" not in str(raised.value) and "leak-host" not in str(raised.value)
    local = {**env, "DASK_DATABASE_URL": "postgresql+psycopg://leak-user:leak-pw@127.0.0.1:5433/leak_db"}
    assert load_settings(local).environment == "production"


def test_postgres_without_a_database_url_is_refused() -> None:
    with pytest.raises(ValueError, match="database_url is not set"):
        load_settings({"DASK_CONVERSATION_STORE": "postgres", "DASK_ENVIRONMENT": "test"})


@pytest.mark.parametrize("factory", [create_app, create_openai_app], ids=["create_app", "create_openai_app"])
def test_a_direct_start_without_preflight_stops_before_any_connection(
    clean_environment, no_engine, factory
) -> None:
    """The deployed entry point is `uvicorn --factory create_openai_app`; preflight is a separate step."""
    for name, value in STORE_ENV.items():
        clean_environment.setenv(name, value)  # DASK_ENVIRONMENT deliberately absent
    with pytest.raises(ValueError, match="DASK_ENVIRONMENT must be set explicitly"):
        factory()


@pytest.mark.parametrize("factory", [create_app, create_openai_app], ids=["create_app", "create_openai_app"])
def test_a_direct_production_start_with_a_remote_database_stops_before_any_connection(
    clean_environment, no_engine, factory
) -> None:
    for name, value in {
        **STORE_ENV,
        "DASK_ENVIRONMENT": "production",
        "DASK_ADMIN_BEARER_SECRET": "A" * 43,
        "DASK_CORS_ALLOW_ORIGINS": "https://example.org",
    }.items():
        clean_environment.setenv(name, value)
    with pytest.raises(ValueError, match="directly on this host"):
        factory()


def test_settings_built_in_code_still_validate_without_a_connection(no_engine) -> None:
    """`Settings(...)` is code, where `environment=` is typed; the allow-list still applies."""
    with pytest.raises(ValueError, match="refused in environment"):
        Settings(
            environment="staging",
            admin_bearer_secret=None,
            conversation_store="postgres",
            database_url=STORE_ENV["DASK_DATABASE_URL"],
        )
