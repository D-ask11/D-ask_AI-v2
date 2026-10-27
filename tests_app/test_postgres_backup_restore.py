"""Logical backup and restore of the Conversation database, rehearsed — M8 final (backup).

A rehearsal on a **disposable cluster**, not an operating procedure and not an approval of
one (ADR-016 A-6 stays Open; `deploy/postgres-activation-readiness.md` row 8). Everything
runs between throw-away `*_test` databases that this module creates inside the test
cluster and drops again; the operating `dask` database (5433), the Docker service (5432)
and `dask.service` are never addressed, and every `pg_dump`/`pg_restore` call is preceded
by `pg_support.assert_disposable_target` on the database it is about to touch.

The tool chain under test is the standard one: `pg_dump -Fc` and
`pg_restore --single-transaction --exit-on-error`. What the tests establish:

    happy path   a restored copy is row-for-row and structure-for-structure the source;
                 the service served from it shows the API exactly as before; the same
                 `turn_id` is replayed without the AI; a different owner is still refused;
    marker       a dump does **not** carry the `dask.environment` marker, so a restored
                 database is refused by the service until an operator marks it — the
                 restore cannot smuggle an environment from one cluster to another;
    bad input    garbage, empty, truncated and non-archive files, and an archive of some
                 other schema: the restore fails or the service refuses, and nothing is
                 half-restored or silently served;
    mid-restore  a restore that fails after the data is loaded rolls everything back with the
                 required flags; without them the copy keeps every row but misses a key, and
                 only the service's start-up schema check refuses it;
    repeat       a second restore into a populated database changes nothing;
    PROCESSING   a backup that contains an in-flight turn restores byte-identically, and
                 the next start-up recovery fails that turn so the same `turn_id` finishes.

Data hygiene. The dump files hold conversation text. They live in a 0700 directory with
0600 files, are deleted by the fixture (and a test proves it), and **no helper here puts a
tool's stderr or a row into an assertion message** — `pg_restore` quotes the offending row
of a failed `COPY`, and pytest output and the CI artifact must not carry conversation
data. Failures report an exit status and a table name, nothing else. The data itself is
synthetic.

Needs `DASK_TEST_DATABASE_URL` and the PostgreSQL client tools of the server's major
version (`pg_dump`, `pg_restore`); a missing tool fails, it does not skip — a rehearsal that
could not run is not a result.
"""

from __future__ import annotations

import glob
import hashlib
import json
import os
import shutil
import signal
import stat
import subprocess
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from tests_app import pg_support
from tests_app.pg_support import requires_postgres
from tests_app.test_m2_e2e import (  # noqa: F401
    CURFEW,
    OTHER_OWNER,
    OWNER,
    headers,
    pdftotext,
)
from tests_app.test_postgres_api_integration import (  # noqa: F401
    admin,
    pg,
    url_with_password,
)
from tests_app.test_postgres_crash_recovery import CHILD_PASSWORD, free_port
from tests_app.test_postgres_restart_persistence import (  # noqa: F401
    CONVERSATIONS,
    QUESTION,
    SERVER,
    Instance,
    instances,
)
from tests_app.turns import new_turn_id

ROOT = Path(__file__).resolve().parents[1]
CHAT = "/api/v1/chat"
T0 = datetime(2026, 10, 14, 9, 0, tzinfo=UTC)

# The invocation an operator must use. Both flags matter: see the mid-restore tests.
SAFE_RESTORE = ("--single-transaction", "--exit-on-error", "--no-owner", "--no-privileges")

ORDERED = {
    "conversations": "conversation_id",
    "messages": "conversation_id, sequence",
    "turns": "conversation_id, turn_id",
    "citation_snapshots": "message_id, position",
}


# ------------------------------------------------------------------------------ tools


def pg_bin() -> Path:
    """The client tools of the newest installed PostgreSQL (the start script's rule)."""
    installed = sorted(glob.glob("/usr/lib/postgresql/*/bin"), key=lambda p: [int(x) for x in p.split("/")[4].split(".")])
    if installed:
        return Path(installed[-1])
    found = shutil.which("pg_dump")
    if found is None:
        pytest.fail("pg_dump/pg_restore are required for the backup rehearsal and were not found")
    return Path(found).parent


class ToolResult:
    """What a backup tool call is allowed to leave in a test: its exit status, nothing it printed.

    `pg_restore` quotes the offending row of a failed COPY, and pytest prints the operands of a
    failed `assert`. Holding only the status here means no assertion can put conversation data
    into the console or the CI artifact.
    """

    __slots__ = ("returncode",)

    def __init__(self, returncode: int) -> None:
        self.returncode = returncode

    def __repr__(self) -> str:
        return f"ToolResult(exit status {self.returncode})"


def describe(done: ToolResult, what: str) -> str:
    return f"{what}: exit status {done.returncode}"


class Scratch:
    """Databases and files of one test; everything is removed by `close()`."""

    def __init__(self, admin_engine, directory: Path) -> None:
        pg_support.assert_disposable_target(admin_engine)
        self.admin = admin_engine
        self.directory = directory
        self.directory.mkdir(mode=0o700)
        self.names: list[str] = []
        self.engines: list = []
        self.bin = pg_bin()

    # -- databases
    def create(self, label: str, *, migrated: bool = False):
        from sqlalchemy import text

        from dask.infrastructure.persistence.postgres_conversations import (
            create_conversation_engine,
        )

        name = f"bk_{label}_{uuid.uuid4().hex[:8]}_test"
        with self.admin.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            connection.execute(text(f'CREATE DATABASE "{name}"'))
        self.names.append(name)
        engine = create_conversation_engine(
            self.admin.url.set(database=name).render_as_string(hide_password=False),
            pool_size=5,
            max_overflow=0,
            connect_args={"application_name": "dask-test-harness"},
        )
        self.engines.append(engine)
        pg_support.assert_disposable_target(engine)
        if migrated:
            pg_support.reset_to_head(engine)  # also marks it as a 'test' database
        return engine

    # -- the tools, each preceded by the disposable-target check
    def _run(self, tool: str, engine, *args: str) -> subprocess.CompletedProcess:
        pg_support.assert_disposable_target(engine)
        url = engine.url
        argv = [
            str(self.bin / tool), "-h", str(url.host), "-p", str(url.port), "-U", str(url.username),
            *args,
        ]
        previous = os.umask(0o077)  # dump files hold conversation text: owner-only, whatever the tool does
        try:
            return subprocess.run(
                argv,
                capture_output=True,
                text=True,
                timeout=180,
                cwd=self.directory,
                env={"PATH": "/usr/bin:/bin"},
                check=False,
            )
        finally:
            os.umask(previous)

    def dump(self, engine, name: str, *flags: str) -> Path:
        path = self.directory / f"{name}.dump"
        done = self._run("pg_dump", engine, *(flags or ("-Fc",)), "--no-owner", "--no-privileges", "-f", str(path), "-d", engine.url.database)
        assert done.returncode == 0, "pg_dump failed"
        return path

    def restore(self, path: Path, engine, *flags: str) -> ToolResult:
        done = self._run("pg_restore", engine, *(flags or SAFE_RESTORE), "-d", engine.url.database, str(path))
        return ToolResult(done.returncode)

    # -- teardown
    def close(self) -> None:
        from sqlalchemy import text

        for engine in self.engines:
            engine.dispose()
        self.engines.clear()
        with self.admin.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            for name in self.names:
                connection.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        remaining = self.databases_left(self.names)
        self.names.clear()
        shutil.rmtree(self.directory, ignore_errors=True)
        assert not remaining, "a rehearsal database was left behind"

    def databases_left(self, names) -> list[str]:
        from sqlalchemy import text

        with self.admin.connect() as connection:
            existing = {row[0] for row in connection.execute(text("SELECT datname FROM pg_database"))}
        return [name for name in names if name in existing]


@pytest.fixture
def scratch(pg, tmp_path):
    work = Scratch(pg, tmp_path / "backup")
    try:
        yield work
    finally:
        work.close()


# ----------------------------------------------------------------- comparing databases


def digest(engine) -> dict[str, str]:
    """Row count and SHA-256 of every table, in a stable order. Never the rows themselves."""
    from sqlalchemy import text

    out: dict[str, str] = {}
    with engine.connect() as connection:
        for table, order in ORDERED.items():
            rows = [tuple(r) for r in connection.execute(text(f"SELECT * FROM {table} ORDER BY {order}"))]
            out[table] = f"{len(rows)}:{hashlib.sha256(repr(rows).encode()).hexdigest()}"
        revisions = [r[0] for r in connection.execute(text("SELECT version_num FROM alembic_version"))]
        out["alembic_version"] = repr(revisions)
    return out


def structure(engine) -> str:
    """A hash of the public schema's columns, constraints and indexes (names, types, definitions)."""
    from sqlalchemy import text

    queries = (
        (
            "SELECT table_name, column_name, data_type, is_nullable, coalesce(column_default, ''),"
            " is_generated, coalesce(generation_expression, '') FROM information_schema.columns"
            " WHERE table_schema = 'public' ORDER BY 1, 2"
        ),
        (
            "SELECT conrelid::regclass::text, conname, contype::text, pg_get_constraintdef(oid)"
            " FROM pg_constraint WHERE connamespace = 'public'::regnamespace ORDER BY 1, 2"
        ),
        "SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = 'public' ORDER BY 1, 2",
    )
    with engine.connect() as connection:
        material = [[tuple(r) for r in connection.execute(text(q))] for q in queries]
    return hashlib.sha256(repr(material).encode()).hexdigest()


def table_names(engine) -> list[str]:
    from sqlalchemy import text

    with engine.connect() as connection:
        return [r[0] for r in connection.execute(text("SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1"))]


def marker_of(engine) -> str | None:
    from sqlalchemy import text

    with engine.connect() as connection:
        return connection.execute(
            text(
                "SELECT substr(s, length('dask.environment') + 2) FROM pg_db_role_setting r,"
                " unnest(r.setconfig) AS s WHERE r.setrole = 0 AND s LIKE 'dask.environment=%'"
                " AND r.setdatabase = (SELECT oid FROM pg_database WHERE datname = current_database())"
            )
        ).scalar()


def same(left: dict[str, str], right: dict[str, str]) -> bool:
    return left == right


def view_digest(instance: Instance, conversations: dict[str, str]) -> str:
    """What the API shows of the given {conversation_id: owner}, as one hash."""
    shown = {}
    for cid, owner in sorted(conversations.items()):
        for suffix in ("", "/messages"):
            response = instance.http.get(f"{CONVERSATIONS}/{cid}{suffix}", headers=headers(owner))
            shown[f"{cid}{suffix}"] = (response.status_code, response.json())
    for owner in sorted(set(conversations.values())):
        response = instance.http.get(CONVERSATIONS, headers=headers(owner))
        shown[f"list:{owner}"] = (response.status_code, response.json())
    return hashlib.sha256(json.dumps(shown, sort_keys=True).encode()).hexdigest()


# ----------------------------------------------------------------------- the service


def start_attempt(engine) -> tuple[int | None, str]:
    """Start the real server on `engine`'s database: (exit status, stderr), or (None, "") if it served.

    A refused start must exit on its own and never listen; a server that answers is killed.
    """
    port = free_port()
    process = subprocess.Popen(
        [sys.executable, "-I", "-c", SERVER, "postgres", url_with_password(engine, CHILD_PASSWORD),
         str(ROOT), str(ROOT / "src"), str(port), os.devnull],
        cwd=ROOT,
        env={"PATH": "/usr/bin:/bin"},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if process.poll() is not None:
                return process.returncode, process.stderr.read()
            try:
                if httpx.get(f"http://127.0.0.1:{port}/health", timeout=1).status_code == 200:
                    return None, ""
            except httpx.TransportError:
                pass
            time.sleep(0.1)
        raise AssertionError("the server neither served nor exited")
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=30)
        for stream in (process.stdout, process.stderr):
            stream.close()


def assert_refused(engine) -> None:
    """The service must refuse to start on this database, without changing it and without a secret in its log."""
    before = digest_or_none(engine)
    code, stderr = start_attempt(engine)
    assert code is not None and code != 0, "the service started on a database it must refuse"
    leaked = CHILD_PASSWORD in stderr
    assert not leaked, "the start-up log carried the database password"
    assert digest_or_none(engine) == before, "a refused start must change nothing"


def digest_or_none(engine):
    from sqlalchemy.exc import SQLAlchemyError

    try:
        return digest(engine)
    except SQLAlchemyError:  # a database without the tables has no digest; "unchanged" is then "still without"
        return table_names(engine)


def exchange(instance: Instance, owner: str, cid: str, turn: str, query: str = QUESTION) -> httpx.Response:
    return instance.http.post(CHAT, headers=headers(owner), json={"conversation_id": cid, "turn_id": turn, "query": query})


class World:
    """A source database populated through the real HTTP API by a real server process."""

    def __init__(self) -> None:
        self.conversations: dict[str, str] = {}
        self.turns: dict[str, list[tuple[str, dict]]] = {}
        self.view = ""


@pytest.fixture
def world(pdftotext, scratch, instances):  # noqa: F811
    """`source`: two owners, three answered turns (one a follow-up), citations stored. The server is stopped."""
    source = scratch.create("src", migrated=True)
    first = instances("postgres", source)
    first.register_document()
    result = World()
    result.source = source
    for owner in (OWNER, OTHER_OWNER):
        created = first.http.post(CONVERSATIONS, headers=headers(owner))
        assert created.status_code == 201
        cid = created.json()["conversation_id"]
        result.conversations[cid] = owner
        result.turns[cid] = []
    result.a_cid = next(c for c, o in result.conversations.items() if o == OWNER)
    result.b_cid = next(c for c, o in result.conversations.items() if o == OTHER_OWNER)
    for cid, query in ((result.a_cid, QUESTION), (result.a_cid, "weekends dormitory curfew"), (result.b_cid, QUESTION)):
        turn = new_turn_id()
        answered = exchange(first, result.conversations[cid], cid, turn, query)
        assert answered.status_code == 200, "populating the source failed"
        assert answered.json()["citations"], "the source needs citations to rehearse their restore"
        result.turns[cid].append((turn, answered.json(), query))
    result.view = view_digest(first, result.conversations)
    first.stop(signal.SIGTERM)
    return result


# ====================================================================== 1. happy path


@requires_postgres
def test_a_restored_copy_equals_its_source_and_serves_the_same_api(world, scratch, instances, tmp_path) -> None:
    source = world.source
    stored = digest(source)
    assert stored["conversations"].startswith("2:") and stored["citation_snapshots"] != "0:"

    backup = scratch.dump(source, "full")
    mode = stat.S_IMODE(backup.stat().st_mode)
    assert mode == 0o600 and stat.S_IMODE(scratch.directory.stat().st_mode) == 0o700, "a dump holds conversation text"

    target = scratch.create("dst")
    assert table_names(target) == [], "the restore target must start empty"
    done = scratch.restore(backup, target)
    assert done.returncode == 0, describe(done, "pg_restore")

    # Rows, schema and revision: identical.
    assert same(digest(target), stored)
    assert structure(target) == structure(source)
    assert json.loads(digest(target)["alembic_version"].replace("'", '"')) == [pg_support.head_revision()]

    # The environment marker is not part of a dump: the restored database is unmarked, so the
    # service refuses it — and, being read-only, leaves it exactly as restored.
    assert marker_of(source) == "test" and marker_of(target) is None
    assert_refused(target)

    # The operator declares the environment (the same step as for any new database) …
    mark(target)
    from dask.infrastructure.persistence.postgres_conversations import (
        verify_database_environment,
        verify_schema_revision,
    )
    from dask.infrastructure.persistence.postgres_schema import schema_problems

    verify_database_environment(target, "test")
    verify_schema_revision(target)
    with target.connect() as connection:
        assert schema_problems(connection) == []

    # … and the service serves it exactly as it served the source.
    counter = tmp_path / "restored-ai-calls.txt"
    restored = instances("postgres", target, counter)
    assert view_digest(restored, world.conversations) == world.view
    assert restored.ai_calls == 0

    # The same turn_id: the stored answer, no AI. A different query under it: a conflict.
    turn, answer, query = world.turns[world.a_cid][0]
    replay = exchange(restored, OWNER, world.a_cid, turn, query)
    assert replay.status_code == 200 and replay.json() == answer
    assert restored.ai_calls == 0, "a replayed turn must not run the AI"
    conflict = exchange(restored, OWNER, world.a_cid, turn, "something else")
    assert conflict.status_code == 409 and conflict.json()["error"]["code"] == "TURN_ID_CONFLICT"

    # The owner partition survived the round trip.
    forbidden = exchange(restored, OTHER_OWNER, world.a_cid, turn, query)
    assert forbidden.status_code == 403 and forbidden.json()["error"]["code"] == "CONVERSATION_FORBIDDEN"

    # A new question on the restored copy works (the document registry is in-process: register again),
    # and it touches only the copy.
    restored.register_document()
    fresh = exchange(restored, OWNER, world.a_cid, new_turn_id(), QUESTION)
    assert fresh.status_code == 200 and restored.ai_calls >= 1
    assert digest(target)["messages"] != stored["messages"]
    assert same(digest(source), stored), "the source must not notice what happens to its restored copy"
    restored.stop(signal.SIGTERM)


# =================================================================== 2. wrong backup files


def corrupt_variants(backup: Path, directory: Path) -> dict[str, Path]:
    size = backup.stat().st_size
    variants = {
        "garbage": directory / "garbage.dump",
        "empty": directory / "empty.dump",
        "truncated": directory / "truncated.dump",
        "flipped": directory / "flipped.dump",
    }
    variants["garbage"].write_bytes(os.urandom(4096))
    variants["empty"].write_bytes(b"")
    variants["truncated"].write_bytes(backup.read_bytes()[: size * 6 // 10])
    flipped = bytearray(backup.read_bytes())
    for offset in range(size - 96, size - 32):  # inside the data blocks, after the table of contents
        flipped[offset] ^= 0xFF
    variants["flipped"].write_bytes(bytes(flipped))
    return variants


@requires_postgres
def test_a_wrong_or_damaged_backup_restores_nothing(world, scratch) -> None:
    backup = scratch.dump(world.source, "full")
    for kind, path in corrupt_variants(backup, scratch.directory).items():
        target = scratch.create(f"bad_{kind}")
        done = scratch.restore(path, target)
        assert done.returncode != 0, f"{kind}: pg_restore accepted a damaged archive"
        assert table_names(target) == [], f"{kind}: a failed restore left objects behind"
        assert_refused(target)  # and an empty database is not a service


@requires_postgres
def test_a_plain_sql_script_is_not_accepted_as_an_archive(world, scratch) -> None:
    script = scratch.dump(world.source, "plain", "-Fp")  # a SQL script, not an archive
    target = scratch.create("plain")
    restored = scratch.restore(script, target)
    assert restored.returncode != 0
    assert table_names(target) == []


# ======================================================== 3. schema version / structure


def alter(engine, *statements: str) -> None:
    from sqlalchemy import text

    with engine.begin() as connection:
        for statement in statements:
            connection.execute(text(statement))


MISMATCHES = {
    "a newer revision": lambda engine: ("UPDATE alembic_version SET version_num = '0004'",),
    "an empty revision table": lambda engine: ("DELETE FROM alembic_version",),
    "no revision table": lambda engine: ("DROP TABLE alembic_version",),
    "a missing table": lambda engine: ("DROP TABLE citation_snapshots",),
    "a missing column": lambda engine: ("ALTER TABLE turns DROP COLUMN claim_token CASCADE",),
    "a removed constraint": lambda engine: (
        f"ALTER TABLE messages DROP CONSTRAINT {constraint_name_for_messages_sequence(engine)}",
    ),
}


def constraint_name_for_messages_sequence(engine) -> str:
    from sqlalchemy import text

    with engine.connect() as connection:
        return connection.execute(
            text(
                "SELECT conname FROM pg_constraint WHERE conrelid = 'messages'::regclass AND contype = 'u'"
                " AND pg_get_constraintdef(oid) LIKE '%sequence%' ORDER BY 1 LIMIT 1"
            )
        ).scalar_one()


@requires_postgres
@pytest.mark.parametrize("mismatch", sorted(MISMATCHES))
def test_a_backup_of_another_schema_restores_but_is_never_served(world, scratch, mismatch) -> None:
    """`pg_restore` cannot know what the application expects; the service's start-up check does."""
    donor = scratch.create("donor")
    done = scratch.restore(scratch.dump(world.source, "good"), donor)
    assert done.returncode == 0, describe(done, "pg_restore")
    alter(donor, *MISMATCHES[mismatch](donor))

    target = scratch.create("target")
    done = scratch.restore(scratch.dump(donor, "other"), target)
    assert done.returncode == 0, describe(done, "pg_restore")
    mark(target)  # the environment is right; only the schema is wrong

    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_conversations import (
        verify_schema_revision,
    )

    with pytest.raises(SystemFailure):
        verify_schema_revision(target)
    assert_refused(target)
    # Whatever the donor held is exactly what the target holds: refusing does not repair or delete.
    after = digest_or_none(target)
    assert after == digest_or_none(donor)


# ======================================================================= 4. environment


@requires_postgres
@pytest.mark.parametrize("declared", [None, "production", "local", "staging", ""])
def test_a_restored_database_declares_its_environment_or_is_refused(world, scratch, declared) -> None:
    target = scratch.create("env")
    done = scratch.restore(scratch.dump(world.source, "full"), target)
    assert done.returncode == 0, describe(done, "pg_restore")
    assert marker_of(target) is None, "a dump must not carry the environment marker"

    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_conversations import (
        verify_database_environment,
    )

    if declared is not None:
        alter_marker(target, declared)
    with pytest.raises(SystemFailure):
        verify_database_environment(target, "test")
    assert_refused(target)


def mark(engine, environment: str = "test") -> None:
    """Declare the environment, then drop pooled connections: a session keeps the setting it connected with."""
    pg_support.mark_database(engine, environment)
    engine.dispose()


def alter_marker(engine, value: str) -> None:
    from sqlalchemy import text

    pg_support.assert_disposable_target(engine)
    assert "'" not in value  # a fixed test constant, spliced into DDL (which takes no parameters)
    with engine.begin() as connection:
        connection.execute(text(f"ALTER DATABASE \"{engine.url.database}\" SET dask.environment = '{value}'"))
    engine.dispose()


# ===================================================================== 5. mid-restore


def late_collision(scratch: Scratch, source, label: str) -> tuple[object, str]:
    """An empty database holding a table that has the name of one of the archive's late objects.

    The restore creates the tables and loads every row first and builds keys and indexes last, so
    a clash on a primary-key index name makes it fail *after* all the data is in — a restore that
    died half-way. (`--data-only` into a migrated database is not an option for this schema:
    foreign keys are checked as the rows load, in table-name order, and avoiding that needs
    `--disable-triggers`, which needs a superuser.)
    """
    from sqlalchemy import text

    with source.connect() as connection:
        index = connection.execute(
            text("SELECT conname FROM pg_constraint WHERE conrelid = 'public.citation_snapshots'::regclass AND contype = 'p'")
        ).scalar_one()
    target = scratch.create(label)
    alter(target, f'CREATE TABLE "{index}" (placeholder int)')
    return target, index


@requires_postgres
def test_a_restore_that_fails_after_loading_the_data_leaves_nothing_behind(world, scratch) -> None:
    backup = scratch.dump(world.source, "full")
    target, blocker = late_collision(scratch, world.source, "mid")

    done = scratch.restore(backup, target)
    assert done.returncode != 0
    assert table_names(target) == [blocker], "an atomic restore must roll every table back"

    # The failure was the restore's, not a lasting one: remove the cause and the same file restores.
    alter(target, f'DROP TABLE "{blocker}"')
    done = scratch.restore(backup, target)
    assert done.returncode == 0, describe(done, "pg_restore")
    assert same(digest(target), digest(world.source))
    assert structure(target) == structure(world.source)


@requires_postgres
def test_without_the_required_flags_a_failed_restore_leaves_a_copy_the_service_refuses(world, scratch) -> None:
    """Why the runbook mandates `--single-transaction --exit-on-error`: the alternative looks restored.

    The rows are all there; a key is not. Nothing but the service's start-up schema check stands
    between that copy and users, so it is what this test relies on — and the reason the flags are
    not optional.
    """
    backup = scratch.dump(world.source, "full")
    target2, _ = late_collision(scratch, world.source, "partial")

    done = scratch.restore(backup, target2, "--no-owner", "--no-privileges")  # the flags left out
    assert done.returncode != 0, "pg_restore must still report that it ignored an error"
    assert digest_rows(target2) == digest_rows(world.source), "every row was loaded"
    assert structure(target2) != structure(world.source), "but a key is missing"

    from dask.errors import SystemFailure
    from dask.infrastructure.persistence.postgres_conversations import (
        verify_schema_revision,
    )

    mark(target2)
    with pytest.raises(SystemFailure):
        verify_schema_revision(target2)
    assert_refused(target2)


def counts(engine) -> dict[str, int]:
    return {table: int(value.split(":")[0]) for table, value in digest(engine).items() if table in ORDERED}


def digest_rows(engine) -> dict[str, str]:
    return {table: value for table, value in digest(engine).items() if table in ORDERED}


# ========================================================================= 6. repeated


@requires_postgres
def test_restoring_twice_changes_nothing_the_second_time(world, scratch) -> None:
    backup = scratch.dump(world.source, "full")
    target = scratch.create("twice")
    assert scratch.restore(backup, target).returncode == 0
    once = digest(target)
    structure_once = structure(target)

    # Same archive, same database: the schema already exists, so the restore fails as a whole …
    assert scratch.restore(backup, target).returncode != 0
    assert digest(target) == once and structure(target) == structure_once
    # … and so does a data-only restore on top of rows, which would duplicate primary keys.
    assert scratch.restore(backup, target, "--data-only", *SAFE_RESTORE).returncode != 0
    assert digest(target) == once and structure(target) == structure_once


@requires_postgres
def test_restoring_over_a_database_with_other_data_does_not_merge_into_it(world, scratch) -> None:
    """A restore target that already holds conversations: refused, and those conversations survive."""
    backup = scratch.dump(world.source, "full")
    target = scratch.create("occupied", migrated=True)
    alter(
        target,
        "INSERT INTO conversations (conversation_id, owner_id, created_at)"
        " VALUES ('c-existing', 'owner-existing', now())",
    )
    before = digest(target)
    done = scratch.restore(backup, target)  # schema objects exist already
    assert done.returncode != 0 and digest(target) == before


# ====================================================================== 7. PROCESSING


@requires_postgres
def test_a_backup_holding_an_in_flight_turn_restores_unchanged_and_is_recovered_at_start(
    world, scratch, instances, tmp_path
) -> None:
    from sqlalchemy import text

    from dask.conversation.models import ClaimOutcome, Message, MessageRole
    from dask.infrastructure.persistence.postgres_conversations import (
        PostgresConversationRepository,
    )

    # A copy of the source with one more turn that a dead process left PROCESSING.
    stranded_source = scratch.create("stranded")
    assert scratch.restore(scratch.dump(world.source, "base"), stranded_source).returncode == 0
    mark(stranded_source)
    stranded_turn = new_turn_id()
    claim = PostgresConversationRepository(stranded_source).begin_turn(
        world.a_cid, stranded_turn, Message("m-stranded", MessageRole.USER, QUESTION, T0), "claim-token-synthetic"
    )
    assert claim is not None and claim.outcome is ClaimOutcome.STARTED

    def turn_state(engine):
        with engine.connect() as connection:
            return tuple(
                connection.execute(
                    text("SELECT status, claim_token FROM turns WHERE conversation_id = :c AND turn_id = :t"),
                    {"c": world.a_cid, "t": stranded_turn},
                ).one()
            )

    assert turn_state(stranded_source) == ("PROCESSING", "claim-token-synthetic")

    # The restore reproduces it exactly: a backup is a copy, not an interpretation.
    target = scratch.create("recovered")
    done = scratch.restore(scratch.dump(stranded_source, "in-flight"), target)
    assert done.returncode == 0, describe(done, "pg_restore")
    assert same(digest(target), digest(stranded_source))
    assert turn_state(target) == ("PROCESSING", "claim-token-synthetic")
    mark(target)

    # Start-up recovery runs before the first request: the turn is FAILED, its claim gone, and
    # the three completed turns are untouched.
    counter = tmp_path / "recovered-ai-calls.txt"
    restarted = instances("postgres", target, counter)
    assert turn_state(target) == ("FAILED", None)
    now, then = digest(target), digest(stranded_source)
    for table in ("conversations", "messages", "citation_snapshots"):
        assert now[table] == then[table], table
    assert now["turns"] != then["turns"]  # the one stranded turn, and only that table, was changed by recovery
    for turn, answer, query in world.turns[world.a_cid]:
        replay = exchange(restarted, OWNER, world.a_cid, turn, query)
        assert replay.status_code == 200 and replay.json() == answer
    assert restarted.ai_calls == 0

    # The same turn_id now finishes: the question is reused, not duplicated.
    restarted.register_document()
    questions_before = counts(target)["messages"]
    retried = exchange(restarted, OWNER, world.a_cid, stranded_turn, QUESTION)
    assert retried.status_code == 200 and retried.json()["citations"]
    assert restarted.ai_calls >= 1
    assert turn_state(target) == ("COMPLETED", None)
    assert counts(target)["messages"] == questions_before + 1, "only the answer is new; the question was already stored"
    restarted.stop(signal.SIGTERM)


# ============================================================ 8. hygiene and clean-up


@requires_postgres
def test_the_rehearsal_leaves_no_database_and_no_file_behind(world, scratch) -> None:
    backup = scratch.dump(world.source, "full")
    target = scratch.create("cleanup")
    assert scratch.restore(backup, target).returncode == 0
    created = list(scratch.names)
    assert len(created) >= 2 and backup.exists()

    scratch.close()
    assert scratch.databases_left(created) == []
    assert not scratch.directory.exists(), "the dump files hold conversation text and must be deleted"


@requires_postgres
def test_a_failed_tool_call_leaves_no_conversation_data_in_what_a_test_can_print(world, scratch) -> None:
    """`pg_restore` quotes the row that broke a COPY. The harness must never carry that text onward."""
    backup = scratch.dump(world.source, "full")
    target = scratch.create("quote")
    assert scratch.restore(backup, target).returncode == 0

    # A data-only restore on top of rows: duplicate keys. Read the raw output once, to learn
    # whether the hazard is real, and reduce it to booleans at once.
    raw = scratch._run("pg_restore", target, "--data-only", *SAFE_RESTORE, "-d", target.url.database, str(backup))
    assert raw.returncode != 0
    quoted_values = "Key (" in raw.stderr  # "DETAIL: Key (column)=(value) already exists"
    del raw

    result = scratch.restore(backup, target, "--data-only", *SAFE_RESTORE)
    printable = f"{result!r} {describe(result, 'pg_restore')}"
    assert world.a_cid not in printable and OWNER not in printable and QUESTION not in printable
    assert quoted_values, "pg_restore no longer quotes values; the precaution can be reviewed, not assumed"


def test_the_backup_tools_refuse_an_operating_port_before_running_anything(tmp_path, monkeypatch) -> None:
    pytest.importorskip("sqlalchemy")
    from sqlalchemy import create_engine

    def spawned(*args, **kwargs):
        raise AssertionError("a tool was started against an operating port")

    monkeypatch.setattr(subprocess, "run", spawned)
    for port in (5432, 5433):
        engine = create_engine(f"postgresql+psycopg://x@127.0.0.1:{port}/anything_test")  # never connects
        scratch = Scratch.__new__(Scratch)
        scratch.directory, scratch.bin = tmp_path, Path("/usr/bin")
        with pytest.raises(RuntimeError, match="operating"):
            scratch.dump(engine, "x")
        with pytest.raises(RuntimeError, match="operating"):
            scratch.restore(tmp_path / "x.dump", engine)
