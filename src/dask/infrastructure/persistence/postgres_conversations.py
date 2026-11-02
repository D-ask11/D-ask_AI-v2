"""PostgreSQL Conversation store — ADR-016, M8-4 (wired in M8-5).

Implements `ConversationRepositoryPort` over the schema owned by Alembic revision
0001 (`migrations/versions/0001_conversation_persistence.py`) as extended by revision 0002
(`0002_structured_result_snapshots.py`: the STRUCTURED_ANSWER result type).

Wired in M8-5, and only by an explicit setting: `Settings.conversation_store ==
"postgres"` makes `dask.composition_root.wiring.build_conversation_store` build this
class. The default is still `InMemoryConversationRepository`. This module is an
optional-dependency module (`uv sync --extra postgres`): import it explicitly,
never from a package `__init__`; the Composition Root imports it lazily.

The domain stays the owner of every rule.
    Each turn operation (1) locks the `conversations` row `FOR UPDATE`, (2) rebuilds
    the stored `Conversation` from rows, (3) applies exactly the pure transition
    the port names — `claim_turn`, `complete_turn` or `fail_turn` — and (4) writes
    back the difference between the two conversations, all in one transaction.
    Idempotency, claim-token ownership, `sequence` assignment (`len(messages)+1`)
    and every invariant in `Conversation.__post_init__` are therefore the domain
    type's own code, run unchanged against PostgreSQL data; this module contains
    no second copy of them. The database constraints are the backstop for what a
    row or a key can say, not a replacement.

Locking and ordering (NFR-P03).
    Every write and `delete` takes the same per-conversation row lock first, so
    all of them are totally ordered: of two claims of one `turn_id` exactly one is
    told to run the AI, a turn write ordered after a `delete` finds no row and
    returns `None` (no resurrection), and of two deletes one returns `True`.
    Different conversations never contend. A lock is held for one short
    transaction and is released by commit or rollback — there is no lease, no
    expiry and no recovery logic here: a PROCESSING turn left by a dead process is
    failed by `postgres_recovery` under the single-instance lock (ADR-017), never
    by a write path of this class.

Atomicity.
    A transaction either commits entirely or not at all: `complete_turn` stores
    the ASSISTANT message, its citation snapshots or structured snapshot, and the
    COMPLETED turn together,
    and a `TurnClaimLost`, a domain refusal or a database error rolls all of it
    back, so an answer is never stored for a turn that did not complete.

Reads.
    `get` and `list_by_owner` read the tables in one `REPEATABLE READ`,
    read-only transaction, so a concurrent `complete_turn` is seen whole or not at
    all — never as a COMPLETED turn whose answer row is missing. They take no lock.

Failures (§31 / §32).
    A driver or integrity error is `SystemFailure(FailedComponent.DATABASE, …)`.
    The message names the error class and SQLSTATE only: never the statement, the
    bound values (user content) or the connection URL. The driver exception is
    not chained (`from None`, NFR-S05, as in the LLM and embedding adapters):
    `dask.api.errors` logs a `SystemFailure` with `exc_info`, and the `text` log
    format prints the whole cause chain, parameters included. Absence stays `None` /
    `False`, and `TurnClaimLost` is raised as itself.

Known differences from the in-memory store are recorded in
`docs/adr/ADR-016-postgresql-conversation-persistence.md` §9.
"""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TypeVar

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine, Row
from sqlalchemy.exc import SQLAlchemyError

from dask.conversation.models import (
    AssistantResult,
    Conversation,
    Message,
    MessageRole,
    ResultSource,
    ResultType,
    StructuredResult,
    Turn,
    TurnClaim,
    TurnStatus,
)
from dask.conversation.repository import ConversationRepositoryPort
from dask.conversation.structured import StructuredSource, thaw
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.persistence.postgres_schema import describe as describe_problems
from dask.infrastructure.persistence.postgres_schema import schema_problems

__all__ = [
    "DATABASE_ENVIRONMENT_SETTING",
    "EXPECTED_SCHEMA_REVISION",
    "PostgresConversationRepository",
    "create_conversation_engine",
    "verify_database_environment",
    "verify_schema_revision",
]

_T = TypeVar("_T")

# The Alembic revision this adapter's SQL was written against (`migrations/versions/`).
# Kept as a literal so a running service needs neither Alembic nor the `migrations/`
# directory; a test pins it to the script directory's head, so adding a revision
# without revisiting this adapter fails the suite instead of the deployment.
EXPECTED_SCHEMA_REVISION = "0004"

# The database-level setting that marks a database as a non-operating one
# (`ALTER DATABASE … SET dask.environment = 'test'`); see `verify_database_environment`.
DATABASE_ENVIRONMENT_SETTING = "dask.environment"

# What the driver stack raises for a value PostgreSQL cannot store. A lone
# surrogate is refused by psycopg's encoder before any SQL runs, as a bare
# `UnicodeEncodeError` that SQLAlchemy does not wrap; NUL arrives as a `DataError`.
_DRIVER_ERRORS = (SQLAlchemyError, UnicodeError)


def create_conversation_engine(
    url: str,
    *,
    lock_timeout_ms: int | None = None,
    statement_timeout_ms: int | None = None,
    connect_timeout_seconds: int | None = None,
    **options: object,
) -> Engine:
    """A SQLAlchemy engine configured the way this adapter expects.

    `url` is passed in by the caller; this module never reads an environment
    variable (the Composition Root owns configuration, M8-5). The session time
    zone is pinned to UTC so `TIMESTAMPTZ` values come back as UTC instants
    whatever the server default is, and dead pooled connections are replaced.

    The three timeouts are the bounds on every wait this store can impose; each,
    when given, is applied to **every** pooled connection as a session setting, so
    no statement the adapter issues can wait forever (ADR-016 §10):

        lock_timeout_ms        a `FOR UPDATE` that cannot get the row lock fails
                               (SQLSTATE 55P03) instead of queueing behind a stuck session
        statement_timeout_ms   a statement running longer is cancelled (57014)
        connect_timeout_seconds  libpq gives up connecting; an unreachable host
                               is an error, not a hang

    Left `None` (the tests that predate M8-5), PostgreSQL's own defaults apply.
    Pool sizing (`pool_size`, `max_overflow`, `pool_timeout`) passes through
    `options` unchanged.
    """
    connect_args = dict(options.pop("connect_args", None) or {})  # type: ignore[call-overload]
    session = ["-c timezone=UTC"]
    if lock_timeout_ms is not None:
        session.append(f"-c lock_timeout={int(lock_timeout_ms)}")
    if statement_timeout_ms is not None:
        session.append(f"-c statement_timeout={int(statement_timeout_ms)}")
    connect_args.setdefault("options", " ".join(session))
    if connect_timeout_seconds is not None:
        connect_args.setdefault("connect_timeout", int(connect_timeout_seconds))
    # Names the connection in `pg_stat_activity`; carries no secret and no data.
    connect_args.setdefault("application_name", "dask-conversations")
    options.setdefault("pool_pre_ping", True)
    # Bound parameters are user content. SQLAlchemy does not log them at the log
    # levels D-ask allows (verified, tests_app/test_postgres_api_integration.py), but
    # it also embeds them in some exception messages; this keeps them out of both.
    options.setdefault("hide_parameters", True)
    return create_engine(url, connect_args=connect_args, **options)  # type: ignore[arg-type]


def verify_schema_revision(engine: Engine) -> None:
    """Refuse to serve unless the database really holds the adapter's schema.

    Two checks, in one read-only snapshot (REPEATABLE READ, `READ ONLY`), which also
    serves as the start-up connectivity check:

      1. `public.alembic_version` holds exactly `EXPECTED_SCHEMA_REVISION`. An older
         schema and a newer one (a revision this adapter has not been reviewed
         against) are both refused: the SQL here is written for that revision only.
      2. The catalog matches that revision's structure (`postgres_schema`): tables,
         columns, keys, foreign keys, check constraints, and that the adapter's
         unqualified names resolve to them. A revision row alone proves nothing —
         `alembic stamp 0001` on an empty database writes it.

    Nothing is created, altered or repaired: the transaction is read-only, so a
    database that fails is left exactly as it was, and migrations stay an explicit
    operator step (migrations/README.md). `postgres_schema` documents what is *not*
    compared (CHECK expressions, indexes, triggers, grants, rows).

    Raises `SystemFailure(DATABASE)` whose message names the failure class, SQLSTATE
    and schema object names only: never the URL, host, user, statement or a value
    (NFR-S05). The driver exception is not chained for the same reason as in the
    repository.
    """
    try:
        with engine.connect() as connection:
            connection = connection.execution_options(
                isolation_level="REPEATABLE READ", postgresql_readonly=True
            )
            with connection.begin():
                present = connection.execute(
                    text("SELECT to_regclass('public.alembic_version')")
                ).scalar()
                if present is None:
                    raise _store_failure(
                        "database is not migrated: alembic_version is missing "
                        "(run `alembic upgrade head` as an explicit operator step)"
                    )
                revisions = [
                    row[0]
                    for row in connection.execute(
                        text("SELECT version_num FROM public.alembic_version")
                    )
                ]
                problems = (
                    schema_problems(connection) if revisions == [EXPECTED_SCHEMA_REVISION] else []
                )
    except _DRIVER_ERRORS as exc:
        raise _unreachable(exc) from None
    if revisions != [EXPECTED_SCHEMA_REVISION]:
        raise _store_failure(
            f"database schema revision {revisions!r} is not the revision this release "
            f"supports ({EXPECTED_SCHEMA_REVISION!r}); migrate or deploy the matching release"
        )
    if problems:
        raise _store_failure(
            f"database claims revision {EXPECTED_SCHEMA_REVISION!r} but its schema does not "
            f"match it: {describe_problems(problems)}; the service never repairs a schema "
            "(restore the database or re-run the migrations as an operator step)"
        )


def verify_database_environment(engine: Engine, environment: str) -> None:
    """Refuse unless the database itself says it is meant for `environment`.

    `DASK_ENVIRONMENT` and `DASK_DATABASE_URL` are strings an operator can get
    wrong together — a `local` process pointed at the operating database looks, to
    the process, exactly like a developer's. The one thing that does not travel
    with those strings is the database. So the database must carry a marker, set
    by whoever provisions a non-operating database::

        ALTER DATABASE <name> SET dask.environment = 'test';   -- or 'local'

    and it must equal this process's environment. The marker is read from the
    database-wide setting itself (`pg_db_role_setting`, role 0), **not** from
    `current_setting` alone: that also reflects `ALTER ROLE … SET` and session
    options, which follow a role or a connection into any database — including the
    operating one — and would prove nothing about *this* database. Both must agree.

    An unmarked database — the operating one, unless someone marked it — is refused
    after this one SELECT; nothing else is read or written. A marker guards against
    a wrong URL, not against someone who sets it on the wrong database
    (docs/adr/ADR-016 §10.10 lists the limits and the grants that back it).

    The messages do not quote the marker's value.
    """
    try:
        with engine.connect() as connection:
            effective, declared = connection.execute(
                text(
                    "SELECT current_setting(:name, true),"
                    " (SELECT substr(s, length(:name) + 2)"
                    "    FROM pg_db_role_setting r, unnest(r.setconfig) AS s"
                    "   WHERE r.setrole = 0"
                    "     AND r.setdatabase = (SELECT oid FROM pg_database WHERE datname = current_database())"
                    "     AND s LIKE :prefix)"
                ),
                {"name": DATABASE_ENVIRONMENT_SETTING, "prefix": DATABASE_ENVIRONMENT_SETTING + "=%"},
            ).one()
    except _DRIVER_ERRORS as exc:
        raise _unreachable(exc) from None
    if not declared or not declared.strip():
        raise _store_failure(
            f"database carries no {DATABASE_ENVIRONMENT_SETTING!r} marker, so it is not "
            f"declared as a {environment!r} database; mark a non-operating database "
            f"explicitly (ALTER DATABASE … SET {DATABASE_ENVIRONMENT_SETTING} = '{environment}')"
        )
    if (
        declared.strip().lower() != environment
        or (effective or "").strip().lower() != environment
    ):
        raise _store_failure(
            f"the database's {DATABASE_ENVIRONMENT_SETTING!r} marker does not match this "
            f"process's environment {environment!r}"
        )


def _unreachable(exc: SQLAlchemyError | UnicodeError) -> SystemFailure:
    failure = _driver_failure(exc)
    return _store_failure(
        f"{failure.message}; the conversation database is unreachable or refused the "
        "start-up check (verify DASK_DATABASE_URL, network reachability and credentials)"
    )


def _store_failure(message: str) -> SystemFailure:
    """§31 / §32: a store fault is a System Failure attributed to the database."""
    return SystemFailure(FailedComponent.DATABASE, message)


def _driver_failure(exc: SQLAlchemyError | UnicodeError) -> SystemFailure:
    # Neither `str(exc)` nor `exc.statement`/`exc.params`: they carry the SQL and
    # the bound values — user content — and must not reach a response or a log.
    # Callers raise the result `from None` (NFR-S05): a chained cause would put
    # that same text back into any log record that prints the traceback.
    original = getattr(exc, "orig", None) or exc
    state = getattr(original, "sqlstate", None) or getattr(original, "pgcode", None)
    detail = type(original).__name__ + (f" (SQLSTATE {state})" if state else "")
    return _store_failure(f"conversation store error: {detail}")


@dataclass(frozen=True, slots=True)
class _Header:
    conversation_id: str
    owner_id: str
    created_at: datetime


class PostgresConversationRepository(ConversationRepositoryPort):
    """`ConversationRepositoryPort` over four PostgreSQL tables.

    `engine` is owned by the caller (pooling, TLS, credentials, disposal). One
    repository may be shared by any number of threads: it holds no mutable state.
    """

    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    # ------------------------------------------------------------ transactions

    def _transaction(self, work: Callable[[Connection], _T]) -> _T:
        """Run `work` in one read-committed transaction; commit, or roll back on any error."""
        try:
            with self._engine.begin() as connection:
                return work(connection)
        except _DRIVER_ERRORS as exc:
            raise _driver_failure(exc) from None

    def _snapshot(self, work: Callable[[Connection], _T]) -> _T:
        """Run `work` against one consistent, read-only snapshot."""
        try:
            with self._engine.connect() as connection:
                connection = connection.execution_options(
                    isolation_level="REPEATABLE READ", postgresql_readonly=True
                )
                with connection.begin():
                    return work(connection)
        except _DRIVER_ERRORS as exc:
            raise _driver_failure(exc) from None

    def _write(
        self,
        conversation_id: str,
        transition: Callable[[Conversation], tuple[Conversation, _T]],
    ) -> _T | None:
        """Apply one `Conversation` transition under the conversation's row lock.

        Returns `None` when the conversation is gone (deleted after the use case
        looked it up — a normal answer, not a store fault). A transition the
        domain refuses with `ValueError` is an integrity fault, exactly as in the
        in-memory store; `TurnClaimLost` is not a `ValueError` and propagates as
        itself, rolling the transaction back.
        """

        def work(connection: Connection) -> _T | None:
            headers = self._lock(connection, conversation_id)
            if headers is None:
                return None
            current = self._hydrate(connection, [headers])[0]
            try:
                updated, outcome = transition(current)
            except ValueError as exc:
                raise _store_failure(f"conversation integrity violated: {exc}") from exc
            if updated is not current:
                self._apply(connection, current, updated)
            return outcome

        return self._transaction(work)

    # ------------------------------------------------------------------ write

    def create(self, conversation: Conversation) -> None:
        def work(connection: Connection) -> None:
            # A duplicate id fails on `pk_conversations`; ids are server-generated,
            # so a collision is a fault in the generator or the store.
            connection.execute(
                text(
                    "INSERT INTO conversations (conversation_id, owner_id, created_at)"
                    " VALUES (:conversation_id, :owner_id, :created_at)"
                ),
                {
                    "conversation_id": conversation.conversation_id,
                    "owner_id": conversation.owner_id,
                    "created_at": conversation.created_at,
                },
            )
            empty = Conversation(
                conversation.conversation_id, conversation.owner_id, conversation.created_at
            )
            self._apply(connection, empty, conversation)

        self._transaction(work)

    def begin_turn(
        self, conversation_id: str, turn_id: str, question: Message, claim_token: str
    ) -> TurnClaim | None:
        return self._write(
            conversation_id,
            lambda conversation: conversation.claim_turn(turn_id, question, claim_token),
        )

    def complete_turn(
        self, conversation_id: str, turn_id: str, answer: Message, claim_token: str
    ) -> Message | None:
        return self._write(
            conversation_id,
            lambda conversation: conversation.complete_turn(turn_id, answer, claim_token),
        )

    def fail_turn(self, conversation_id: str, turn_id: str, claim_token: str) -> None:
        self._write(
            conversation_id,
            lambda conversation: (conversation.fail_turn(turn_id, claim_token), None),
        )

    def delete(self, conversation_id: str) -> bool:
        def work(connection: Connection) -> bool:
            if self._lock(connection, conversation_id) is None:
                return False
            # ON DELETE CASCADE removes messages, turns and citation snapshots in
            # the same statement; nothing else can write meanwhile (row lock).
            connection.execute(
                text("DELETE FROM conversations WHERE conversation_id = :conversation_id"),
                {"conversation_id": conversation_id},
            )
            return True

        return self._transaction(work)

    # ------------------------------------------------------------------- read

    def get(self, conversation_id: str) -> Conversation | None:
        def work(connection: Connection) -> Conversation | None:
            row = connection.execute(
                text(
                    "SELECT conversation_id, owner_id, created_at FROM conversations"
                    " WHERE conversation_id = :conversation_id"
                ),
                {"conversation_id": conversation_id},
            ).first()
            if row is None:
                return None
            return self._hydrate(connection, [_Header(*row)])[0]

        return self._snapshot(work)

    def list_by_owner(self, owner_id: str) -> tuple[Conversation, ...]:
        def work(connection: Connection) -> tuple[Conversation, ...]:
            rows = connection.execute(
                text(
                    "SELECT conversation_id, owner_id, created_at FROM conversations"
                    " WHERE owner_id = :owner_id ORDER BY created_at, conversation_id"
                ),
                {"owner_id": owner_id},
            ).all()
            return tuple(self._hydrate(connection, [_Header(*row) for row in rows]))

        return self._snapshot(work)

    # ------------------------------------------------------- rows -> domain

    @staticmethod
    def _lock(connection: Connection, conversation_id: str) -> _Header | None:
        """Take the conversation's row lock (blocking) and return its header, or `None`."""
        row = connection.execute(
            text(
                "SELECT conversation_id, owner_id, created_at FROM conversations"
                " WHERE conversation_id = :conversation_id FOR UPDATE"
            ),
            {"conversation_id": conversation_id},
        ).first()
        return None if row is None else _Header(*row)

    @staticmethod
    def _hydrate(connection: Connection, headers: Sequence[_Header]) -> list[Conversation]:
        """Rebuild whole conversations from rows, re-validated by the domain types."""
        if not headers:
            return []
        ids = [header.conversation_id for header in headers]
        message_rows = connection.execute(
            text(
                "SELECT conversation_id, message_id, sequence, role, content, created_at,"
                " reply_to, result_type FROM messages"
                " WHERE conversation_id = ANY(CAST(:ids AS text[])) ORDER BY conversation_id, sequence"
            ),
            {"ids": ids},
        ).all()
        source_rows = connection.execute(
            text(
                "SELECT s.message_id, s.title, s.source_name, s.source_type, s.source_uri,"
                " s.page, s.evidence_text"
                " FROM citation_snapshots s JOIN messages m ON m.message_id = s.message_id"
                " WHERE m.conversation_id = ANY(CAST(:ids AS text[]))"
                " ORDER BY s.message_id, s.position"
            ),
            {"ids": ids},
        ).all()
        structured_rows = connection.execute(
            text(
                "SELECT s.message_id, s.schema_version, s.kind, s.status, s.source_kind,"
                " s.source_name, s.source_organization, s.as_of, s.freshness, s.query,"
                " s.cross_check, s.data"
                " FROM structured_result_snapshots s JOIN messages m ON m.message_id = s.message_id"
                " WHERE m.conversation_id = ANY(CAST(:ids AS text[]))"
            ),
            {"ids": ids},
        ).all()
        turn_rows = connection.execute(
            text(
                "SELECT t.conversation_id, t.turn_id, t.user_message_id, t.status, t.claim_token"
                " FROM turns t JOIN messages m ON m.message_id = t.user_message_id"
                " WHERE t.conversation_id = ANY(CAST(:ids AS text[]))"
                " ORDER BY t.conversation_id, m.sequence"
            ),
            {"ids": ids},
        ).all()

        sources: dict[str, list[ResultSource]] = defaultdict(list)
        structured: dict[str, StructuredResult] = {}
        messages: dict[str, list[Message]] = defaultdict(list)
        turns: dict[str, list[Turn]] = defaultdict(list)
        try:
            for row in source_rows:
                sources[row.message_id].append(
                    ResultSource(
                        title=row.title,
                        source_name=row.source_name,
                        source_type=row.source_type,
                        source_uri=row.source_uri,
                        page=row.page,
                        evidence_text=row.evidence_text,
                    )
                )
            for row in structured_rows:
                structured[row.message_id] = StructuredResult(
                    schema_version=row.schema_version,
                    kind=row.kind,
                    status=row.status,
                    source=StructuredSource(
                        kind=row.source_kind,
                        name=row.source_name,
                        organization=row.source_organization,
                        cross_check=row.cross_check,
                    ),
                    as_of=row.as_of,
                    freshness=row.freshness,
                    query=row.query,
                    data=row.data,
                )
            for row in message_rows:
                messages[row.conversation_id].append(
                    _message(row, sources[row.message_id], structured.get(row.message_id))
                )
            for row in turn_rows:
                turns[row.conversation_id].append(
                    Turn(
                        turn_id=row.turn_id,
                        user_message_id=row.user_message_id,
                        status=TurnStatus(row.status),
                        claim_token=row.claim_token,
                    )
                )
            return [
                Conversation(
                    conversation_id=header.conversation_id,
                    owner_id=header.owner_id,
                    created_at=header.created_at,
                    messages=messages[header.conversation_id],
                    turns=turns[header.conversation_id],
                )
                for header in headers
            ]
        except (ValueError, TypeError) as exc:
            # The rows do not form a valid conversation: a stored state the domain
            # refuses. Never repaired or skipped silently.
            raise _store_failure(f"stored conversation violates its invariants: {exc}") from exc

    # ------------------------------------------------------- domain -> rows

    def _apply(self, connection: Connection, before: Conversation, after: Conversation) -> None:
        """Persist what changed from `before` to `after`.

        Messages are append-only and immutable, so the change is the tail beyond
        `before`. A turn is new or changed in status/claim. Messages go first:
        a turn references its question.
        """
        for message in after.messages[len(before.messages) :]:
            self._insert_message(connection, after.conversation_id, message)
        previous = {turn.turn_id: turn for turn in before.turns}
        for turn in after.turns:
            old = previous.get(turn.turn_id)
            if old is None:
                self._insert_turn(connection, after.conversation_id, turn)
            elif old != turn:
                self._update_turn(connection, after.conversation_id, old, turn)

    @staticmethod
    def _insert_message(connection: Connection, conversation_id: str, message: Message) -> None:
        result = message.result
        connection.execute(
            text(
                "INSERT INTO messages (message_id, conversation_id, sequence, role, content,"
                " created_at, reply_to, result_type)"
                " VALUES (:message_id, :conversation_id, :sequence, :role, :content,"
                " :created_at, :reply_to, :result_type)"
            ),
            {
                "message_id": message.message_id,
                "conversation_id": conversation_id,
                "sequence": message.sequence,
                "role": message.role.value,
                "content": message.content,
                "created_at": message.created_at,
                "reply_to": message.reply_to,
                "result_type": None if result is None else result.result_type.value,
            },
        )
        if result is not None and result.sources:
            connection.execute(
                text(
                    "INSERT INTO citation_snapshots (message_id, position, title, source_name,"
                    " source_type, source_uri, page, evidence_text)"
                    " VALUES (:message_id, :position, :title, :source_name, :source_type,"
                    " :source_uri, :page, :evidence_text)"
                ),
                [
                    {
                        "message_id": message.message_id,
                        "position": position,
                        "title": source.title,
                        "source_name": source.source_name,
                        "source_type": source.source_type,
                        "source_uri": source.source_uri,
                        "page": source.page,
                        "evidence_text": source.evidence_text,
                    }
                    for position, source in enumerate(result.sources, start=1)
                ],
            )
        if result is not None and result.structured is not None:
            structured = result.structured
            connection.execute(
                text(
                    "INSERT INTO structured_result_snapshots (message_id, schema_version, kind,"
                    " status, source_kind, source_name, source_organization, as_of, freshness,"
                    " query, cross_check, data)"
                    " VALUES (:message_id, :schema_version, :kind, :status, :source_kind,"
                    " :source_name, :source_organization, :as_of, :freshness,"
                    " CAST(:query AS jsonb), CAST(:cross_check AS jsonb), CAST(:data AS jsonb))"
                ),
                {
                    "message_id": message.message_id,
                    "schema_version": structured.schema_version,
                    "kind": structured.kind,
                    "status": structured.status,
                    "source_kind": structured.source.kind,
                    "source_name": structured.source.name,
                    "source_organization": structured.source.organization,
                    "as_of": structured.as_of,
                    "freshness": structured.freshness,
                    "query": _json(structured.query),
                    "cross_check": (
                        None
                        if structured.source.cross_check is None
                        else _json(structured.source.cross_check)
                    ),
                    "data": _json(structured.data),
                },
            )

    @staticmethod
    def _insert_turn(connection: Connection, conversation_id: str, turn: Turn) -> None:
        connection.execute(
            text(
                "INSERT INTO turns (conversation_id, turn_id, user_message_id, status, claim_token)"
                " VALUES (:conversation_id, :turn_id, :user_message_id, :status, :claim_token)"
            ),
            {
                "conversation_id": conversation_id,
                "turn_id": turn.turn_id,
                "user_message_id": turn.user_message_id,
                "status": turn.status.value,
                "claim_token": turn.claim_token,
            },
        )

    @staticmethod
    def _update_turn(connection: Connection, conversation_id: str, old: Turn, new: Turn) -> None:
        # Guarded by the state the lock let us read: under the row lock this always
        # matches one row, so a miss means a writer bypassed the lock protocol.
        result = connection.execute(
            text(
                "UPDATE turns SET status = :status, claim_token = :claim_token"
                " WHERE conversation_id = :conversation_id AND turn_id = :turn_id"
                " AND status = :old_status AND claim_token IS NOT DISTINCT FROM :old_claim_token"
            ),
            {
                "conversation_id": conversation_id,
                "turn_id": new.turn_id,
                "status": new.status.value,
                "claim_token": new.claim_token,
                "old_status": old.status.value,
                "old_claim_token": old.claim_token,
            },
        )
        if result.rowcount != 1:
            raise _store_failure("turn changed outside the conversation lock")


def _json(value: object) -> str:
    """The canonical JSON text of a frozen payload, bound as a `jsonb` parameter."""
    return json.dumps(thaw(value), ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _message(
    row: Row, sources: Iterable[ResultSource], structured: StructuredResult | None = None
) -> Message:
    role = MessageRole(row.role)
    result = (
        AssistantResult(ResultType(row.result_type), tuple(sources), structured)
        if role is MessageRole.ASSISTANT
        else None
    )
    return Message(
        message_id=row.message_id,
        role=role,
        content=row.content,
        created_at=row.created_at,
        reply_to=row.reply_to,
        sequence=row.sequence,
        result=result,
    )
