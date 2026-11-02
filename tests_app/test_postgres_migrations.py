"""Alembic revisions 0001 to 0004 against a real PostgreSQL — M8-3, ADR-016.

(0003, the usage ledger, has its own file: `test_postgres_usage_ledger_migration.py`. Here its three
tables only count as part of `head`.)

Scope. These tests exercise the *schema* (and the row-lock protocol the M8-4
adapter will use) with plain SQL. No `ConversationRepositoryPort` adapter exists
yet, so nothing here proves the port; it proves the tables can carry every state
the domain produces, reject the states it forbids, and serialize the way
`docs/persistence-design.md` §7 requires.

Database safety. The module needs `DASK_TEST_DATABASE_URL` and is skipped
without it, so the default `pytest` run stays database-free. The tests DROP the
`public` schema of that database, therefore the database name must end in
`_test`; any other name fails loudly instead of being quietly reset. Point it at
a throwaway cluster, never at the operating `dask` database (migrations/README.md).
"""

from __future__ import annotations

import os
import threading
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytest.importorskip("alembic")
pytest.importorskip("psycopg")
sa = pytest.importorskip("sqlalchemy")

from alembic import command  # noqa: E402
from alembic.config import Config  # noqa: E402
from sqlalchemy import text  # noqa: E402
from sqlalchemy.engine import Connection, Engine  # noqa: E402
from sqlalchemy.exc import DBAPIError, IntegrityError  # noqa: E402

from dask.conversation.models import (  # noqa: E402
    AssistantResult,
    ClaimOutcome,
    Conversation,
    Message,
    MessageRole,
    ResultSource,
    ResultType,
    TurnStatus,
)

URL = os.environ.get("DASK_TEST_DATABASE_URL", "").strip()
pytestmark = pytest.mark.skipif(not URL, reason="DASK_TEST_DATABASE_URL is not set")

ROOT = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 10, 14, 9, 0, tzinfo=timezone.utc)
TABLES = {"conversations", "messages", "turns", "citation_snapshots", "structured_result_snapshots"}
TABLES_0001 = TABLES - {"structured_result_snapshots"}
LEDGER_TABLES = {"llm_usage_ledger", "llm_price_versions", "fx_rate_versions"}  # revision 0003
BUDGET_TABLES = {"llm_budget_epochs", "llm_budget_reservations", "llm_budget_observations"}  # revision 0004
HEAD_TABLES = TABLES | LEDGER_TABLES | BUDGET_TABLES


# ------------------------------------------------------------------ fixtures


@pytest.fixture(scope="module")
def engine() -> Iterator[Engine]:
    created = sa.create_engine(URL)
    name = created.url.database or ""
    if not name.endswith("_test"):
        created.dispose()
        raise RuntimeError(
            "DASK_TEST_DATABASE_URL must name a database ending in '_test'; "
            "these tests drop its public schema."
        )
    yield created
    created.dispose()


def _alembic(connection: Connection) -> Config:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "migrations"))
    config.attributes["connection"] = connection
    return config


def _run(engine: Engine, action: Callable[..., None], revision: str) -> None:
    with engine.connect() as connection:
        action(_alembic(connection), revision)
        connection.commit()


def _reset(engine: Engine) -> None:
    from tests_app.pg_support import assert_disposable_target

    assert_disposable_target(engine)  # M8-5: identify the target before DROP SCHEMA
    with engine.begin() as connection:
        connection.execute(text("DROP SCHEMA public CASCADE"))
        connection.execute(text("CREATE SCHEMA public"))


@pytest.fixture
def bare(engine: Engine) -> Engine:
    """An empty database: no migration applied."""
    _reset(engine)
    return engine


@pytest.fixture
def db(bare: Engine) -> Engine:
    """A database at `head`."""
    _run(bare, command.upgrade, "head")
    return bare


def _signature(engine: Engine) -> dict[str, list[tuple]]:
    """Everything structural about the four tables, comparable across runs."""
    queries = {
        "columns": """
            SELECT table_name, column_name, data_type, is_nullable, is_generated,
                   generation_expression
              FROM information_schema.columns
             WHERE table_schema = 'public' AND table_name <> 'alembic_version'
             ORDER BY table_name, ordinal_position""",
        "constraints": """
            SELECT c.conrelid::regclass::text, c.conname, pg_get_constraintdef(c.oid)
              FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace
             WHERE n.nspname = 'public' AND c.conrelid::regclass::text <> 'alembic_version'
             ORDER BY 1, 2""",
        "indexes": """
            SELECT tablename, indexname, indexdef FROM pg_indexes
             WHERE schemaname = 'public' AND tablename <> 'alembic_version'
             ORDER BY 1, 2""",
    }
    with engine.connect() as connection:
        return {k: [tuple(r) for r in connection.execute(text(q))] for k, q in queries.items()}


def _tables(engine: Engine) -> set[str]:
    with engine.connect() as connection:
        rows = connection.execute(
            text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
        )
        return {row[0] for row in rows}


# ------------------------------------------------------------- SQL helpers


def _conv(c: Connection, cid: str = "c1", owner: str = "o1", at: datetime = T0) -> None:
    c.execute(
        text("INSERT INTO conversations VALUES (:id, :owner, :at)"),
        {"id": cid, "owner": owner, "at": at},
    )


def _msg(
    c: Connection,
    mid: str,
    seq: int,
    role: str = "USER",
    *,
    cid: str = "c1",
    content: str = "q",
    reply_to: str | None = None,
    result_type: str | None = None,
    at: datetime = T0,
) -> None:
    c.execute(
        text(
            "INSERT INTO messages (message_id, conversation_id, sequence, role, content,"
            " created_at, reply_to, result_type) VALUES (:m, :c, :s, :r, :t, :a, :rt, :ty)"
        ),
        {"m": mid, "c": cid, "s": seq, "r": role, "t": content, "a": at, "rt": reply_to,
         "ty": result_type},
    )


def _ask(c: Connection, mid: str, seq: int, **kw) -> None:
    _msg(c, mid, seq, "USER", **kw)


def _answer(c: Connection, mid: str, seq: int, reply_to: str, **kw) -> None:
    kw.setdefault("result_type", "INSUFFICIENT_EVIDENCE")
    _msg(c, mid, seq, "ASSISTANT", reply_to=reply_to, **kw)


def _turn(
    c: Connection,
    turn_id: str,
    user_message_id: str,
    status: str = "PROCESSING",
    token: str | None = "tok",
    cid: str = "c1",
) -> None:
    c.execute(
        text("INSERT INTO turns (conversation_id, turn_id, user_message_id, status, claim_token)"
             " VALUES (:c, :t, :u, :s, :k)"),
        {"c": cid, "t": turn_id, "u": user_message_id, "s": status, "k": token},
    )


def _cite(c: Connection, mid: str, pos: int = 1, **over) -> None:
    row = {"m": mid, "p": pos, "title": "t", "name": "n", "type": "PDF", "uri": None,
           "page": 1, "ev": "evidence"}
    row.update(over)
    c.execute(
        text("INSERT INTO citation_snapshots (message_id, position, title, source_name,"
             " source_type, source_uri, page, evidence_text)"
             " VALUES (:m, :p, :title, :name, :type, :uri, :page, :ev)"),
        row,
    )


def _count(engine: Engine, table: str) -> int:
    with engine.connect() as connection:
        return connection.execute(text(f"SELECT count(*) FROM {table}")).scalar_one()


def _refused(engine: Engine, statements: Callable[[Connection], None]) -> None:
    """Run `statements` in one transaction and require the database to refuse it."""
    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            statements(connection)


# ----------------------------------------------------------- migration cycle


def test_upgrade_creates_the_eleven_tables_and_records_the_revision(bare: Engine) -> None:
    _run(bare, command.upgrade, "head")
    assert _tables(bare) == HEAD_TABLES | {"alembic_version"}
    with bare.connect() as connection:
        assert connection.execute(text("SELECT version_num FROM alembic_version")).scalars().all() == ["0004"]
        index = connection.execute(
            text("SELECT indexdef FROM pg_indexes WHERE indexname = 'ix_conversations_owner_created'")
        ).scalar_one()
    assert "(owner_id, created_at DESC)" in index


def test_upgrade_head_twice_is_a_no_op(db: Engine) -> None:
    before = _signature(db)
    _run(db, command.upgrade, "head")
    assert _signature(db) == before


def test_downgrade_base_removes_every_table_then_reapply_restores_the_same_schema(db: Engine) -> None:
    first = _signature(db)
    _run(db, command.downgrade, "base")
    assert _tables(db) == {"alembic_version"}
    with db.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM alembic_version")).scalar_one() == 0
    _run(db, command.upgrade, "head")
    assert _signature(db) == first


def test_downgrade_removes_data_so_it_is_a_test_database_tool(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
        _ask(c, "m1", 1)
    _run(db, command.downgrade, "base")
    _run(db, command.upgrade, "head")
    assert _count(db, "conversations") == 0 and _count(db, "messages") == 0


def test_a_failed_upgrade_leaves_no_partial_schema(bare: Engine) -> None:
    # The last table of the revision already exists: the DDL fails after three
    # tables were created, and PostgreSQL's transactional DDL must undo them.
    with bare.begin() as c:
        c.execute(text("CREATE TABLE citation_snapshots (blocker INTEGER)"))
    with pytest.raises(DBAPIError):
        _run(bare, command.upgrade, "head")
    assert _tables(bare) == {"citation_snapshots"}
    # Remove the blocker: the same revisions then apply cleanly.
    with bare.begin() as c:
        c.execute(text("DROP TABLE citation_snapshots"))
    _run(bare, command.upgrade, "head")
    assert _tables(bare) == HEAD_TABLES | {"alembic_version"}


# --------------------------------------------------- conversation / message


def test_blank_ids_owner_and_content_are_refused(db: Engine) -> None:
    for cid, owner in [("", "o"), ("  ", "o"), ("c", ""), ("c", " \t\n")]:
        _refused(db, lambda c, cid=cid, owner=owner: _conv(c, cid, owner))
    with db.begin() as c:
        _conv(c)
    for content in ("", "   ", "\n\t "):
        _refused(db, lambda c, content=content: _ask(c, "m1", 1, content=content))
    _refused(db, lambda c: _ask(c, " ", 1))
    # A string with any non-whitespace character is stored verbatim, padding included.
    with db.begin() as c:
        _ask(c, "m1", 1, content="  질문 ")
        assert c.execute(text("SELECT content FROM messages")).scalar_one() == "  질문 "


def test_role_decides_which_reply_columns_are_required(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
    _refused(db, lambda c: _ask(c, "u2", 2, reply_to="u1"))                      # USER with reply_to
    _refused(db, lambda c: _ask(c, "u2", 2, result_type="GROUNDED_ANSWER"))      # USER with result
    _refused(db, lambda c: _msg(c, "a1", 2, "ASSISTANT", result_type="GROUNDED_ANSWER"))  # no reply_to
    _refused(db, lambda c: _msg(c, "a1", 2, "ASSISTANT", reply_to="u1"))         # no result_type
    _refused(db, lambda c: _answer(c, "a1", 2, "u1", result_type="OTHER"))       # unknown result
    _refused(db, lambda c: _msg(c, "x1", 2, "SYSTEM"))                           # unknown role
    with db.begin() as c:
        _answer(c, "a1", 2, "u1", result_type="GROUNDED_ANSWER")


def test_sequence_is_one_based_and_unique_per_conversation(db: Engine) -> None:
    with db.begin() as c:
        _conv(c, "c1")
        _conv(c, "c2")
        _ask(c, "m1", 1)
    _refused(db, lambda c: _ask(c, "m0", 0))
    _refused(db, lambda c: _ask(c, "m-1", -1))
    _refused(db, lambda c: _ask(c, "mdup", 1))                                   # same slot again
    with db.begin() as c:
        _ask(c, "other", 1, cid="c2")                                            # another conversation
    with db.begin() as c:
        _ask(c, "m3", 3)                                                         # a gap is not a DB concern
    assert _count(db, "messages") == 3


def test_message_id_is_unique_across_conversations(db: Engine) -> None:
    with db.begin() as c:
        _conv(c, "c1")
        _conv(c, "c2")
        _ask(c, "m1", 1)
    _refused(db, lambda c: _ask(c, "m1", 1, cid="c2"))


def test_message_order_is_the_sequence_not_the_clock(db: Engine) -> None:
    # Two concurrent turns can stamp T1 < T2 and still be stored B-then-A
    # (models.py module docstring). Reading by `sequence` must keep store order.
    with db.begin() as c:
        _conv(c)
        _ask(c, "A", 1, at=T0 + timedelta(seconds=5))
        _ask(c, "B", 2, at=T0)
    with db.connect() as c:
        ordered = c.execute(
            text("SELECT message_id FROM messages WHERE conversation_id = 'c1' ORDER BY sequence")
        ).scalars().all()
    assert ordered == ["A", "B"]


def test_timestamps_keep_their_instant_across_offsets(db: Engine) -> None:
    kst = timezone(timedelta(hours=9))
    with db.begin() as c:
        _conv(c, at=datetime(2026, 10, 14, 18, 0, tzinfo=kst))
    with db.connect() as c:
        stored = c.execute(text("SELECT created_at FROM conversations")).scalar_one()
    assert stored == datetime(2026, 10, 14, 9, 0, tzinfo=timezone.utc)


# --------------------------------------------------------------- reply_to


def test_reply_to_must_name_a_user_message_of_the_same_conversation(db: Engine) -> None:
    with db.begin() as c:
        _conv(c, "c1")
        _conv(c, "c2")
        _ask(c, "u1", 1)
        _answer(c, "a1", 2, "u1")
        _ask(c, "u-other", 1, cid="c2")
    _refused(db, lambda c: _answer(c, "a2", 3, "ghost"))                         # no such message
    _refused(db, lambda c: _answer(c, "a2", 3, "a1"))                            # an ASSISTANT target
    _refused(db, lambda c: _answer(c, "a2", 3, "u-other"))                       # another conversation
    _refused(db, lambda c: _answer(c, "a2", 2, "u1", cid="c2"))                  # c2 cannot answer c1


def test_a_user_message_is_answered_at_most_once(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _answer(c, "a1", 2, "u1")
    _refused(db, lambda c: _answer(c, "a2", 3, "u1"))
    assert _count(db, "messages") == 2


def test_an_answer_cannot_precede_its_question_in_the_insert_order(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
    _refused(db, lambda c: _answer(c, "a1", 1, "u1"))


def test_reply_to_pointing_at_a_later_message_is_not_a_database_constraint(db: Engine) -> None:
    # Documented gap (migration docstring): "earlier" is cross-row ordering, kept by
    # the sequence assignment inside the locked transaction and by the domain's
    # reconstruction check, which the last assertion proves refuses this state.
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 2)
        _answer(c, "a1", 1, "u1")
    with db.connect() as c:
        rows = c.execute(
            text("SELECT message_id, sequence, role, content, created_at, reply_to"
                 " FROM messages ORDER BY sequence")
        ).all()
    messages = tuple(
        Message(
            r.message_id, MessageRole(r.role), r.content, r.created_at, r.reply_to, r.sequence,
            AssistantResult(ResultType.INSUFFICIENT_EVIDENCE) if r.reply_to else None,
        )
        for r in rows
    )
    with pytest.raises(ValueError):
        Conversation("c1", "o1", T0, messages)


# ------------------------------------------------------------------ turns


def test_turn_key_status_and_claim_token_rules(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _ask(c, "u2", 2)
        _turn(c, "t1", "u1")
    _refused(db, lambda c: _turn(c, "t1", "u2"))                                 # turn_id reused
    _refused(db, lambda c: _turn(c, "t2", "u1"))                                 # question already has a turn
    _refused(db, lambda c: _turn(c, "t2", "ghost"))                              # unknown question
    _refused(db, lambda c: _turn(c, " ", "u2"))                                  # blank turn_id
    _refused(db, lambda c: _turn(c, "t2", "u2", "PROCESSING", None))             # PROCESSING needs a token
    _refused(db, lambda c: _turn(c, "t2", "u2", "FAILED", "tok"))                # FAILED holds none
    _refused(db, lambda c: _turn(c, "t2", "u2", "COMPLETED", "tok"))
    _refused(db, lambda c: _turn(c, "t2", "u2", "PROCESSING", "  "))             # blank token
    _refused(db, lambda c: _turn(c, "t2", "u2", "RUNNING", None))                # unknown status
    with db.begin() as c:
        _turn(c, "t2", "u2", "FAILED", None)


def test_a_turn_question_must_be_a_user_message_of_its_own_conversation(db: Engine) -> None:
    with db.begin() as c:
        _conv(c, "c1")
        _conv(c, "c2")
        _ask(c, "u1", 1)
        _answer(c, "a1", 2, "u1")
        _ask(c, "u-other", 1, cid="c2")
    _refused(db, lambda c: _turn(c, "t1", "a1"))                                 # ASSISTANT as question
    _refused(db, lambda c: _turn(c, "t1", "u-other"))                            # another conversation's


def test_the_same_turn_id_may_exist_in_different_conversations(db: Engine) -> None:
    with db.begin() as c:
        _conv(c, "c1")
        _conv(c, "c2")
        _ask(c, "u1", 1)
        _ask(c, "u2", 1, cid="c2")
        _turn(c, "same", "u1")
        _turn(c, "same", "u2", cid="c2")
    assert _count(db, "turns") == 2


def test_retry_of_a_failed_turn_reuses_the_question_row(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _turn(c, "t1", "u1", "FAILED", None)
    with db.begin() as c:                                                        # FAILED -> PROCESSING
        c.execute(
            text("UPDATE turns SET status = 'PROCESSING', claim_token = 'tok2'"
                 " WHERE conversation_id = 'c1' AND turn_id = 't1' AND status = 'FAILED'")
        )
    assert _count(db, "messages") == 1
    with db.connect() as c:
        assert c.execute(text("SELECT status, claim_token FROM turns")).one() == ("PROCESSING", "tok2")


# ------------------------------------------------------- citation snapshots


def test_citation_snapshots_hang_off_an_assistant_message_in_position_order(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _answer(c, "a1", 2, "u1", result_type="GROUNDED_ANSWER")
        _cite(c, "a1", 2, title="second")
        _cite(c, "a1", 1, title="first", source_uri=None, page=None)
    _refused(db, lambda c: _cite(c, "a1", 1))                                    # position reused
    _refused(db, lambda c: _cite(c, "a1", 0))
    _refused(db, lambda c: _cite(c, "a1", 3, page=0))
    _refused(db, lambda c: _cite(c, "a1", 3, title=" "))
    _refused(db, lambda c: _cite(c, "a1", 3, ev="\n"))
    _refused(db, lambda c: _cite(c, "u1", 1))                                    # a USER message
    _refused(db, lambda c: _cite(c, "ghost", 1))                                 # no message
    with db.connect() as c:
        titles = c.execute(
            text("SELECT title FROM citation_snapshots WHERE message_id = 'a1' ORDER BY position")
        ).scalars().all()
    assert titles == ["first", "second"]


def test_source_cardinality_is_a_transaction_and_domain_rule_not_a_database_constraint(db: Engine) -> None:
    # GROUNDED_ANSWER needs >= 1 source and INSUFFICIENT_EVIDENCE 0 (AssistantResult).
    # Child-row counts cannot be a row CHECK, so the database accepts both wrong shapes;
    # `complete_turn` must write message + snapshots atomically and the reader re-validates.
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _ask(c, "u2", 2)
        _answer(c, "a1", 3, "u1", result_type="GROUNDED_ANSWER")                 # no snapshot
        _answer(c, "a2", 4, "u2", result_type="INSUFFICIENT_EVIDENCE")
        _cite(c, "a2", 1)                                                        # one snapshot
    with pytest.raises(ValueError):
        AssistantResult(ResultType.GROUNDED_ANSWER, ())
    with pytest.raises(ValueError):
        AssistantResult(ResultType.INSUFFICIENT_EVIDENCE, (ResultSource("t", "n", "PDF", None, 1, "e"),))


def test_citation_snapshots_have_no_foreign_key_to_documents_or_chunks(db: Engine) -> None:
    with db.connect() as c:
        references = c.execute(
            text("SELECT confrelid::regclass::text FROM pg_constraint"
                 " WHERE contype = 'f' AND conrelid = 'citation_snapshots'::regclass")
        ).scalars().all()
    assert references == ["messages"]


# --------------------------------------------------------------- delete


def test_deleting_a_conversation_removes_every_descendant(db: Engine) -> None:
    with db.begin() as c:
        for cid in ("c1", "c2"):
            _conv(c, cid)
        _ask(c, "u1", 1)
        _answer(c, "a1", 2, "u1", result_type="GROUNDED_ANSWER")
        _turn(c, "t1", "u1", "COMPLETED", None)
        _cite(c, "a1", 1)
        _cite(c, "a1", 2)
        _ask(c, "keep", 1, cid="c2")
        _turn(c, "t1", "keep", cid="c2")
    with db.begin() as c:
        assert c.execute(text("DELETE FROM conversations WHERE conversation_id = 'c1'")).rowcount == 1
    assert (_count(db, "messages"), _count(db, "turns"), _count(db, "citation_snapshots")) == (1, 1, 0)
    with db.begin() as c:
        assert c.execute(text("DELETE FROM conversations WHERE conversation_id = 'c1'")).rowcount == 0


def test_a_message_cannot_be_written_into_a_deleted_conversation(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
    with db.begin() as c:
        c.execute(text("DELETE FROM conversations"))
    _refused(db, lambda c: _ask(c, "u1", 1))                                     # no resurrection
    assert _count(db, "conversations") == 0


# ---------------------------------------------- domain states round-trip


def _persist(c: Connection, conversation: Conversation) -> None:
    c.execute(
        text("INSERT INTO conversations VALUES (:i, :o, :a)"),
        {"i": conversation.conversation_id, "o": conversation.owner_id, "a": conversation.created_at},
    )
    for m in conversation.messages:
        _msg(
            c, m.message_id, m.sequence, m.role.value, cid=conversation.conversation_id,
            content=m.content, reply_to=m.reply_to, at=m.created_at,
            result_type=m.result.result_type.value if m.result else None,
        )
        for position, s in enumerate(m.result.sources if m.result else (), start=1):
            _cite(c, m.message_id, position, title=s.title, name=s.source_name, type=s.source_type,
                  uri=s.source_uri, page=s.page, ev=s.evidence_text)
    for turn in conversation.turns:
        _turn(c, turn.turn_id, turn.user_message_id, turn.status.value, turn.claim_token,
              cid=conversation.conversation_id)


def _load(c: Connection, conversation_id: str) -> Conversation:
    head = c.execute(
        text("SELECT owner_id, created_at FROM conversations WHERE conversation_id = :i"),
        {"i": conversation_id},
    ).one()
    sources: dict[str, list[ResultSource]] = {}
    for r in c.execute(
        text("SELECT s.* FROM citation_snapshots s JOIN messages m USING (message_id)"
             " WHERE m.conversation_id = :i ORDER BY s.message_id, s.position"),
        {"i": conversation_id},
    ):
        sources.setdefault(r.message_id, []).append(
            ResultSource(r.title, r.source_name, r.source_type, r.source_uri, r.page, r.evidence_text)
        )
    messages = tuple(
        Message(
            r.message_id, MessageRole(r.role), r.content, r.created_at, r.reply_to, r.sequence,
            AssistantResult(ResultType(r.result_type), tuple(sources.get(r.message_id, ())))
            if r.role == "ASSISTANT" else None,
        )
        for r in c.execute(
            text("SELECT * FROM messages WHERE conversation_id = :i ORDER BY sequence"),
            {"i": conversation_id},
        )
    )
    # A turn has no position of its own; it is ordered by its question's sequence,
    # which is the order claim_turn appends turns in.
    from dask.conversation.models import Turn

    turns = tuple(
        Turn(r.turn_id, r.user_message_id, TurnStatus(r.status), r.claim_token)
        for r in c.execute(
            text("SELECT t.* FROM turns t JOIN messages m"
                 " ON m.conversation_id = t.conversation_id AND m.message_id = t.user_message_id"
                 " WHERE t.conversation_id = :i ORDER BY m.sequence"),
            {"i": conversation_id},
        )
    )
    return Conversation(conversation_id, head.owner_id, head.created_at, messages, turns)


def _question(mid: str, content: str) -> Message:
    return Message(mid, MessageRole.USER, content, T0)


def _reply(mid: str, to: str, result: AssistantResult) -> Message:
    return Message(mid, MessageRole.ASSISTANT, "답변", T0 + timedelta(seconds=1), to, None, result)


SOURCE_FULL = ResultSource("2026 모집요강", "guide.pdf", "PDF", "https://example.test/a", 3, "근거 문장")
SOURCE_BARE = ResultSource("기숙사 안내", "dorm.txt", "TXT", None, None, "텍스트 근거")


def _scenarios() -> dict[str, Conversation]:
    empty = Conversation("c-empty", "o1", T0)

    started, claim = Conversation("c-started", "o1", T0).claim_turn("t1", _question("u1", "질문"), "k1")
    assert claim.outcome is ClaimOutcome.STARTED

    grounded, _ = started.complete_turn(
        "t1", _reply("a1", "u1", AssistantResult(ResultType.GROUNDED_ANSWER, (SOURCE_BARE, SOURCE_FULL))), "k1"
    )
    grounded = Conversation("c-grounded", "o2", T0, grounded.messages, grounded.turns)

    failed = Conversation("c-failed", "o1", T0).claim_turn("t1", _question("u1", "질문"), "k1")[0]
    failed = failed.fail_turn("t1", "k1")
    assert failed.turn("t1").status is TurnStatus.FAILED

    resumed, claim = failed.claim_turn("t1", _question("u-new", "질문"), "k2")
    assert claim.outcome is ClaimOutcome.RESUMED and len(resumed.messages) == 1
    retried, _ = resumed.complete_turn(
        "t1", _reply("a1", "u1", AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)), "k2"
    )

    # U1, U2, A1, A2 — two turns in flight; A1 is stored after U2.
    mixed, _ = Conversation("c-mixed", "o1", T0).claim_turn("t1", _question("u1", "첫째"), "k1")
    mixed, _ = mixed.claim_turn("t2", _question("u2", "둘째"), "k2")
    mixed, _ = mixed.complete_turn("t1", _reply("a1", "u1", AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)), "k1")
    mixed, _ = mixed.complete_turn("t2", _reply("a2", "u2", AssistantResult(ResultType.GROUNDED_ANSWER, (SOURCE_FULL,))), "k2")
    mixed = mixed.claim_turn("t3", _question("u3", "셋째"), "k3")[0]

    retried = Conversation("c-retried", "o1", T0, retried.messages, retried.turns)
    return {
        "empty": empty, "processing": started, "grounded": grounded, "failed": failed,
        "retried": retried, "interleaved": mixed,
    }


@pytest.mark.parametrize("name", list(_scenarios()))
def test_every_domain_state_survives_a_store_and_reload(db: Engine, name: str) -> None:
    original = _scenarios()[name]
    with db.begin() as c:
        _persist(c, original)
    with db.connect() as c:
        assert _load(c, original.conversation_id) == original


def test_list_by_owner_uses_the_owner_index_and_filters_exactly(db: Engine) -> None:
    with db.begin() as c:
        for cid, owner, offset in [("a", "o1", 1), ("b", "o2", 2), ("c", "o1", 3)]:
            _conv(c, cid, owner, T0 + timedelta(minutes=offset))
        c.execute(text("SET LOCAL enable_seqscan = off"))
        plan = "\n".join(
            row[0] for row in c.execute(
                text("EXPLAIN SELECT conversation_id FROM conversations WHERE owner_id = 'o1'"
                     " ORDER BY created_at DESC")
            )
        )
        rows = c.execute(
            text("SELECT conversation_id FROM conversations WHERE owner_id = 'o1' ORDER BY created_at DESC")
        ).scalars().all()
    assert "ix_conversations_owner_created" in plan
    assert rows == ["c", "a"]


# ------------------------------------------- transaction protocol (§7)


def _claim_like_begin_turn(engine: Engine, conversation_id: str, turn_id: str, mid: str) -> str:
    """The row-lock protocol the M8-4 adapter will use, in plain SQL.

    Lock the aggregate row, look at the turn, and only then append question + turn.
    """
    with engine.begin() as c:
        locked = c.execute(
            text("SELECT 1 FROM conversations WHERE conversation_id = :c FOR UPDATE"),
            {"c": conversation_id},
        ).first()
        if locked is None:
            return "NOT_FOUND"
        if c.execute(
            text("SELECT 1 FROM turns WHERE conversation_id = :c AND turn_id = :t"),
            {"c": conversation_id, "t": turn_id},
        ).first():
            return "EXISTING"
        sequence = c.execute(
            text("SELECT count(*) + 1 FROM messages WHERE conversation_id = :c"), {"c": conversation_id}
        ).scalar_one()
        _ask(c, mid, sequence, cid=conversation_id)
        _turn(c, turn_id, mid, cid=conversation_id)
        return "STARTED"


def test_concurrent_claims_of_one_turn_start_exactly_once(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
    workers = 8
    barrier = threading.Barrier(workers)
    outcomes: list[str] = []

    def claim(index: int) -> None:
        barrier.wait()
        outcomes.append(_claim_like_begin_turn(db, "c1", "t1", f"u{index}"))

    threads = [threading.Thread(target=claim, args=(i,)) for i in range(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    assert sorted(outcomes) == ["EXISTING"] * (workers - 1) + ["STARTED"]
    assert _count(db, "messages") == 1 and _count(db, "turns") == 1


def test_concurrent_claims_of_different_turns_get_a_gapless_sequence(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
    workers = 8
    barrier = threading.Barrier(workers)

    def claim(index: int) -> None:
        barrier.wait()
        assert _claim_like_begin_turn(db, "c1", f"t{index}", f"u{index}") == "STARTED"

    threads = [threading.Thread(target=claim, args=(i,)) for i in range(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    with db.connect() as c:
        sequences = c.execute(text("SELECT sequence FROM messages ORDER BY sequence")).scalars().all()
    assert sequences == list(range(1, workers + 1))


def test_without_the_row_lock_the_unique_key_still_admits_one_claim(db: Engine) -> None:
    # The declarative backstop alone: two transactions race to insert the same turn.
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _ask(c, "u2", 2)
    first = db.connect()
    second = db.connect()
    try:
        first.execute(text("BEGIN"))
        _turn(first, "t1", "u1")
        errors: list[Exception] = []

        def racer() -> None:
            try:
                with second.begin():
                    _turn(second, "t1", "u2")
            except IntegrityError as exc:
                errors.append(exc)

        thread = threading.Thread(target=racer)
        thread.start()
        thread.join(1)
        assert thread.is_alive(), "the second claim must wait for the first to finish"
        first.commit()
        thread.join(30)
        assert len(errors) == 1
    finally:
        first.close()
        second.close()
    assert _count(db, "turns") == 1


def test_delete_waits_for_an_in_flight_completion_and_then_removes_all_of_it(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _turn(c, "t1", "u1")
    completing = db.connect()
    deleting = db.connect()
    deleted: list[int] = []
    try:
        completing.execute(text("BEGIN"))
        completing.execute(text("SELECT 1 FROM conversations WHERE conversation_id = 'c1' FOR UPDATE"))

        def delete() -> None:
            with deleting.begin():
                deleted.append(
                    deleting.execute(
                        text("SELECT 1 FROM conversations WHERE conversation_id = 'c1' FOR UPDATE")
                    ).rowcount
                )
                deleting.execute(text("DELETE FROM conversations WHERE conversation_id = 'c1'"))

        thread = threading.Thread(target=delete)
        thread.start()
        thread.join(1)
        assert thread.is_alive(), "delete must queue behind the completing transaction"
        _answer(completing, "a1", 2, "u1", result_type="GROUNDED_ANSWER")
        _cite(completing, "a1", 1)
        completing.execute(
            text("UPDATE turns SET status = 'COMPLETED', claim_token = NULL WHERE turn_id = 't1'")
        )
        completing.commit()
        thread.join(30)
    finally:
        completing.close()
        deleting.close()
    assert deleted == [1]
    assert [_count(db, t) for t in ("conversations", "messages", "turns", "citation_snapshots")] == [0] * 4


def test_a_completion_ordered_after_delete_finds_nothing_and_writes_nothing(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _turn(c, "t1", "u1")
    with db.begin() as c:
        c.execute(text("DELETE FROM conversations WHERE conversation_id = 'c1'"))
    with db.begin() as c:
        assert c.execute(
            text("SELECT 1 FROM conversations WHERE conversation_id = 'c1' FOR UPDATE")
        ).first() is None
    _refused(db, lambda c: _answer(c, "a1", 2, "u1"))
    assert [_count(db, t) for t in ("conversations", "messages", "turns")] == [0, 0, 0]


def test_a_completion_that_fails_midway_publishes_nothing(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _turn(c, "t1", "u1")

    class Injected(RuntimeError):
        pass

    with pytest.raises(Injected):
        with db.begin() as c:
            _answer(c, "a1", 2, "u1", result_type="GROUNDED_ANSWER")
            _cite(c, "a1", 1)
            c.execute(text("UPDATE turns SET status = 'COMPLETED', claim_token = NULL"))
            raise Injected                                                       # before COMMIT

    with db.connect() as c:
        assert c.execute(text("SELECT status, claim_token FROM turns")).one() == ("PROCESSING", "tok")
    assert (_count(db, "messages"), _count(db, "citation_snapshots")) == (1, 0)


def test_a_stale_claim_cannot_complete_or_fail_the_turn(db: Engine) -> None:
    # The conditional-write form of "only the claim holder may finish the turn".
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _turn(c, "t1", "u1", "PROCESSING", "current")
    with db.begin() as c:
        stale = c.execute(
            text("UPDATE turns SET status = 'FAILED', claim_token = NULL"
                 " WHERE conversation_id = 'c1' AND turn_id = 't1'"
                 " AND status = 'PROCESSING' AND claim_token = 'stale'")
        ).rowcount
        holder = c.execute(
            text("UPDATE turns SET status = 'FAILED', claim_token = NULL"
                 " WHERE conversation_id = 'c1' AND turn_id = 't1'"
                 " AND status = 'PROCESSING' AND claim_token = 'current'")
        ).rowcount
    assert (stale, holder) == (0, 1)


# ======================================================= revision 0002 (R1)
#
# STRUCTURED_ANSWER: `ck_messages_result_type` admits it and `structured_result_snapshots`
# holds its provenance. The schema is a superset of 0001; downgrade is refused while any
# structured answer exists.


def _snap(c: Connection, mid: str, **over) -> None:
    row = {"m": mid, "v": 1, "kind": "MEAL", "status": "OK", "sk": "NEIS_OPENAPI", "sn": "NEIS",
           "so": "학교", "asof": T0, "fresh": "FRESH", "query": "{}", "cc": None,
           "data": '{"meals": []}'}
    row.update(over)
    c.execute(
        text("INSERT INTO structured_result_snapshots (message_id, schema_version, kind, status,"
             " source_kind, source_name, source_organization, as_of, freshness, query,"
             " cross_check, data) VALUES (:m, :v, :kind, :status, :sk, :sn, :so, :asof, :fresh,"
             " CAST(:query AS jsonb), CAST(:cc AS jsonb), CAST(:data AS jsonb))"),
        row,
    )


def _structured_answer(c: Connection, mid: str = "a1", seq: int = 2, **over) -> None:
    _conv(c)
    _ask(c, "u1", 1)
    _answer(c, mid, seq, "u1", result_type="STRUCTURED_ANSWER")
    _snap(c, mid, **over)


def _upgrade_to(engine: Engine, revision: str) -> None:
    _run(engine, command.upgrade, revision)


def test_0002_is_a_superset_of_0001_and_keeps_what_0001_stored(bare: Engine) -> None:
    _upgrade_to(bare, "0001")
    assert _tables(bare) == TABLES_0001 | {"alembic_version"}
    with bare.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _answer(c, "a1", 2, "u1")
        _answer_with_source = None  # noqa: F841 - the grounded case is covered below
        _ask(c, "u2", 3)
        _answer(c, "a2", 4, "u2", result_type="GROUNDED_ANSWER")
        _cite(c, "a2")
    _upgrade_to(bare, "0002")
    assert _tables(bare) == TABLES | {"alembic_version"}
    with bare.connect() as connection:
        assert connection.execute(text("SELECT version_num FROM alembic_version")).scalars().all() == ["0002"]
        rows = connection.execute(text("SELECT message_id, result_type FROM messages ORDER BY sequence")).all()
    assert [tuple(r) for r in rows] == [("u1", None), ("a1", "INSUFFICIENT_EVIDENCE"), ("u2", None), ("a2", "GROUNDED_ANSWER")]
    assert _count(bare, "citation_snapshots") == 1


def test_a_0001_database_refuses_a_structured_message(bare: Engine) -> None:
    _upgrade_to(bare, "0001")
    with bare.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
    _refused(bare, lambda c: _answer(c, "a1", 2, "u1", result_type="STRUCTURED_ANSWER"))
    assert "structured_result_snapshots" not in _tables(bare)


def test_0002_admits_structured_answer_and_still_refuses_an_unknown_type(db: Engine) -> None:
    with db.begin() as c:
        _structured_answer(c)
    assert _count(db, "structured_result_snapshots") == 1
    _refused(db, lambda c: _answer(c, "a9", 4, "u1", result_type="STRUCTURED_ANSWER_V2"))
    with db.begin() as c:  # the two original types are still admitted
        _ask(c, "u2", 3)
        _answer(c, "a2", 4, "u2", result_type="INSUFFICIENT_EVIDENCE")


def test_a_snapshot_hangs_off_an_assistant_message_only(db: Engine) -> None:
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
    _refused(db, lambda c: _snap(c, "u1"))                # a USER message
    _refused(db, lambda c: _snap(c, "nope"))              # no such message
    assert _count(db, "structured_result_snapshots") == 0


def test_a_message_has_at_most_one_snapshot(db: Engine) -> None:
    with db.begin() as c:
        _structured_answer(c)
    _refused(db, lambda c: _snap(c, "a1"))


@pytest.mark.parametrize(
    "bad",
    [
        {"kind": " "}, {"status": ""}, {"sk": "  "}, {"sn": ""}, {"so": " "}, {"fresh": ""},
        {"v": 0}, {"v": -3},
        {"query": "[]"}, {"query": '"x"'}, {"query": "null"},
        {"data": "[1]"}, {"data": "3"},
        {"cc": "[]"}, {"cc": '"x"'},
    ],
    ids=lambda b: next(iter(b)) + "=" + str(next(iter(b.values()))),
)
def test_the_snapshot_constraints_refuse_a_malformed_row(db: Engine, bad: dict) -> None:
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _answer(c, "a1", 2, "u1", result_type="STRUCTURED_ANSWER")
    _refused(db, lambda c: _snap(c, "a1", **bad))
    assert _count(db, "structured_result_snapshots") == 0


def test_optional_snapshot_fields_may_be_null(db: Engine) -> None:
    with db.begin() as c:
        _structured_answer(c, so=None, cc=None)
        row = c.execute(text("SELECT source_organization, cross_check FROM structured_result_snapshots")).one()
    assert tuple(row) == (None, None)


def test_jsonb_payload_round_trips_unicode_numbers_and_nesting(db: Engine) -> None:
    payload = '{"한글": "😀", "i": 7, "f": 1167.9, "z": 0.0, "n": null, "t": true, "a": [{"x": [1, 2]}]}'
    with db.begin() as c:
        _structured_answer(c, data=payload)
        data = c.execute(text("SELECT data FROM structured_result_snapshots")).scalar_one()
    assert data == {"한글": "😀", "i": 7, "f": 1167.9, "z": 0.0, "n": None, "t": True, "a": [{"x": [1, 2]}]}


def test_deleting_the_conversation_removes_the_snapshot(db: Engine) -> None:
    with db.begin() as c:
        _structured_answer(c)
    with db.begin() as c:
        c.execute(text("DELETE FROM conversations WHERE conversation_id = 'c1'"))
    assert _count(db, "structured_result_snapshots") == 0 and _count(db, "messages") == 0


def test_a_snapshot_has_no_foreign_key_to_any_source(db: Engine) -> None:
    with db.connect() as connection:
        targets = connection.execute(
            text("SELECT confrelid::regclass::text FROM pg_constraint"
                 " WHERE conrelid = 'structured_result_snapshots'::regclass AND contype = 'f'")
        ).scalars().all()
    assert targets == ["messages"]


def test_row_cardinality_is_a_domain_rule_not_a_database_constraint(db: Engine) -> None:
    """Pinned so the limit stays written down: the schema alone admits a STRUCTURED_ANSWER
    without a snapshot, and a snapshot on a non-structured answer. The transaction in
    `complete_turn` and the domain's `AssistantResult` re-validation refuse both on read."""
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _answer(c, "a1", 2, "u1", result_type="STRUCTURED_ANSWER")        # no snapshot
        _ask(c, "u2", 3)
        _answer(c, "a2", 4, "u2", result_type="INSUFFICIENT_EVIDENCE")
        _snap(c, "a2")                                                      # stray snapshot
    from dask.infrastructure.persistence.postgres_conversations import PostgresConversationRepository
    from dask.errors import SystemFailure

    with pytest.raises(SystemFailure, match="violates its invariants"):
        PostgresConversationRepository(db).get("c1")


def test_downgrade_0002_restores_0001_and_keeps_its_data(db: Engine) -> None:
    before = {}
    with db.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        _answer(c, "a1", 2, "u1")
    _run(db, command.downgrade, "0001")
    assert _tables(db) == TABLES_0001 | {"alembic_version"}
    with db.connect() as connection:
        assert connection.execute(text("SELECT version_num FROM alembic_version")).scalars().all() == ["0001"]
        assert connection.execute(text("SELECT result_type FROM messages WHERE message_id = 'a1'")).scalar_one() == "INSUFFICIENT_EVIDENCE"
    _refused(db, lambda c: (_ask(c, "u2", 3), _answer(c, "a2", 4, "u2", result_type="STRUCTURED_ANSWER")))
    del before


def test_downgrade_then_upgrade_restores_the_same_schema(db: Engine) -> None:
    first = _signature(db)
    _run(db, command.downgrade, "0001")
    _run(db, command.upgrade, "head")
    assert _signature(db) == first


def test_downgrade_is_refused_while_a_structured_answer_exists_and_changes_nothing(db: Engine) -> None:
    with db.begin() as c:
        _structured_answer(c)
    before = _signature(db)
    with pytest.raises(DBAPIError, match="STRUCTURED_ANSWER messages exist"):
        _run(db, command.downgrade, "0001")
    assert _signature(db) == before                      # the whole transaction rolled back
    assert _count(db, "structured_result_snapshots") == 1 and _count(db, "messages") == 2
    with db.connect() as connection:
        assert connection.execute(text("SELECT version_num FROM alembic_version")).scalars().all() == ["0004"]
    # Removing the answer deliberately is what allows the downgrade.
    with db.begin() as c:
        c.execute(text("DELETE FROM conversations WHERE conversation_id = 'c1'"))
    _run(db, command.downgrade, "0001")
    assert _tables(db) == TABLES_0001 | {"alembic_version"}


def test_a_failed_0002_upgrade_leaves_0001_untouched(bare: Engine) -> None:
    _upgrade_to(bare, "0001")
    with bare.begin() as c:
        _conv(c)
        _ask(c, "u1", 1)
        c.execute(text("CREATE TABLE structured_result_snapshots (blocker INTEGER)"))
    before_constraints = _signature(bare)["constraints"]
    with pytest.raises(DBAPIError):
        _upgrade_to(bare, "0002")
    with bare.connect() as connection:
        assert connection.execute(text("SELECT version_num FROM alembic_version")).scalars().all() == ["0001"]
    assert _signature(bare)["constraints"] == before_constraints   # ck_messages_result_type is back
    _refused(bare, lambda c: _answer(c, "a1", 2, "u1", result_type="STRUCTURED_ANSWER"))
    with bare.begin() as c:
        c.execute(text("DROP TABLE structured_result_snapshots"))
    _upgrade_to(bare, "0002")
    assert _tables(bare) == TABLES | {"alembic_version"}


def test_the_0002_adapter_refuses_a_0001_database_for_reads_and_for_structured_writes(bare: Engine) -> None:
    """Defence in depth: start-up already refuses a 0001 database, but if the adapter is ever
    pointed at one it must neither read it nor store a structured answer into it."""
    from datetime import datetime, timezone

    from dask.conversation.models import (
        AssistantResult, Message, MessageRole, ResultType, StructuredResult,
    )
    from dask.conversation.structured import StructuredSource
    from dask.errors import FailedComponent, SystemFailure
    from dask.infrastructure.persistence.postgres_conversations import PostgresConversationRepository

    _upgrade_to(bare, "0001")
    with bare.begin() as c:                              # a conversation with a PROCESSING turn
        _conv(c)
        _ask(c, "u1", 1)
        _turn(c, "t1", "u1", "PROCESSING", "k1")
    repo = PostgresConversationRepository(bare)
    result = AssistantResult(
        ResultType.STRUCTURED_ANSWER, (),
        StructuredResult(1, "MEAL", "OK", StructuredSource("NEIS_OPENAPI", "n"), T0, "FRESH", {}, {}),
    )
    answer = Message("a1", MessageRole.ASSISTANT, "답", datetime(2026, 10, 14, 9, 1, tzinfo=timezone.utc),
                     reply_to="u1", result=result)
    for call in (lambda: repo.complete_turn("c1", "t1", answer, "k1"), lambda: repo.get("c1")):
        with pytest.raises(SystemFailure) as failure:
            call()
        assert failure.value.component is FailedComponent.DATABASE
    assert _count(bare, "messages") == 1                 # nothing of the answer was committed
    with bare.connect() as connection:
        assert connection.execute(text("SELECT status FROM turns")).scalar_one() == "PROCESSING"
