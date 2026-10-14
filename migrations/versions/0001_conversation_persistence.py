"""Conversation persistence: conversations, messages, turns, citation_snapshots.

Revision ID: 0001
Revises: (base)

The relational projection of the `Conversation` aggregate (System-Architecture
§6 / §33, docs/persistence-design.md §6–§7, ADR-016). Nothing here changes a
domain rule: `Conversation.__post_init__`, `claim_turn`, `complete_turn` and
`fail_turn` stay the owner of the state machine, and a future adapter applies
them under a row lock (M8-4). The constraints below are the declarative backstop
for what a single row, a key, or a foreign key can say.

What the database enforces
    * ids, owner and content are non-blank (`~ '\\S'`, the same "has a
      non-whitespace character" test the dataclasses make with `str.strip()`);
    * message order is a unique, 1-based `sequence` per conversation;
    * USER carries no `reply_to`/`result_type`, ASSISTANT carries both;
    * `reply_to` names a USER message of the SAME conversation, and a USER
      message is answered at most once;
    * a turn's question is a USER message of the same conversation, and a
      question belongs to one turn;
    * a turn has a `claim_token` exactly while PROCESSING;
    * citation snapshots hang off an ASSISTANT message, keep a unique 1-based
      `position`, and leave with their message;
    * deleting a conversation removes everything beneath it.

What it cannot say, and the transaction + domain reconstruction must keep
    * `sequence` is exactly 1..n with no gap, and `reply_to` points to an
      EARLIER message (no cross-row ordering check);
    * a turn is COMPLETED exactly when its question has an answer (cross-table);
    * GROUNDED_ANSWER has >= 1 snapshot and INSUFFICIENT_EVIDENCE has 0
      (child-row cardinality). `complete_turn` writes the message, its snapshots
      and the COMPLETED turn in ONE transaction and the reader re-validates with
      `Conversation(...)` / `AssistantResult(...)`.

`reply_to_role`, `user_role` and `owner_role` are constant generated columns.
They exist only so a composite foreign key can also pin the referenced row's
`role`; they are never read or written by application code.

Downgrade drops every table and therefore ALL conversation data. It is meant for
a disposable test database, not for production rollback.
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        r"""
        CREATE TABLE conversations (
            conversation_id TEXT        NOT NULL,
            owner_id        TEXT        NOT NULL,
            created_at      TIMESTAMPTZ NOT NULL,
            CONSTRAINT pk_conversations PRIMARY KEY (conversation_id),
            CONSTRAINT ck_conversations_conversation_id_not_blank CHECK (conversation_id ~ '\S'),
            CONSTRAINT ck_conversations_owner_id_not_blank CHECK (owner_id ~ '\S')
        )
        """
    )
    # list_by_owner. Title is derived from the first USER message and never stored.
    op.execute(
        "CREATE INDEX ix_conversations_owner_created "
        "ON conversations (owner_id, created_at DESC)"
    )

    op.execute(
        r"""
        CREATE TABLE messages (
            message_id      TEXT        NOT NULL,
            conversation_id TEXT        NOT NULL,
            sequence        INTEGER     NOT NULL,
            role            TEXT        NOT NULL,
            content         TEXT        NOT NULL,
            created_at      TIMESTAMPTZ NOT NULL,
            reply_to        TEXT,
            result_type     TEXT,
            reply_to_role   TEXT GENERATED ALWAYS AS
                (CASE WHEN reply_to IS NULL THEN NULL ELSE 'USER' END) STORED,
            CONSTRAINT pk_messages PRIMARY KEY (message_id),
            CONSTRAINT fk_messages_conversation FOREIGN KEY (conversation_id)
                REFERENCES conversations (conversation_id) ON DELETE CASCADE,
            CONSTRAINT ck_messages_message_id_not_blank CHECK (message_id ~ '\S'),
            CONSTRAINT ck_messages_sequence_positive CHECK (sequence >= 1),
            CONSTRAINT ck_messages_role CHECK (role IN ('USER', 'ASSISTANT')),
            CONSTRAINT ck_messages_content_not_blank CHECK (content ~ '\S'),
            CONSTRAINT ck_messages_reply_to_not_blank
                CHECK (reply_to IS NULL OR reply_to ~ '\S'),
            CONSTRAINT ck_messages_result_type
                CHECK (result_type IS NULL
                       OR result_type IN ('GROUNDED_ANSWER', 'INSUFFICIENT_EVIDENCE')),
            CONSTRAINT ck_messages_role_columns CHECK (
                (role = 'USER' AND reply_to IS NULL AND result_type IS NULL)
                OR (role = 'ASSISTANT' AND reply_to IS NOT NULL AND result_type IS NOT NULL)
            ),
            CONSTRAINT uq_messages_conversation_sequence UNIQUE (conversation_id, sequence),
            -- Composite FK targets. A two-column (conversation_id, message_id) key is
            -- implied by the primary key, so only the role-qualified keys are declared.
            CONSTRAINT uq_messages_conversation_message_role
                UNIQUE (conversation_id, message_id, role),
            CONSTRAINT uq_messages_message_role UNIQUE (message_id, role),
            -- One answer per question.
            CONSTRAINT uq_messages_conversation_reply_to UNIQUE (conversation_id, reply_to),
            -- reply_to must be a USER message of the same conversation.
            CONSTRAINT fk_messages_reply_to FOREIGN KEY (conversation_id, reply_to, reply_to_role)
                REFERENCES messages (conversation_id, message_id, role)
        )
        """
    )

    op.execute(
        r"""
        CREATE TABLE turns (
            conversation_id TEXT NOT NULL,
            turn_id         TEXT NOT NULL,
            user_message_id TEXT NOT NULL,
            status          TEXT NOT NULL,
            claim_token     TEXT,
            user_role       TEXT GENERATED ALWAYS AS ('USER') STORED,
            CONSTRAINT pk_turns PRIMARY KEY (conversation_id, turn_id),
            CONSTRAINT fk_turns_conversation FOREIGN KEY (conversation_id)
                REFERENCES conversations (conversation_id) ON DELETE CASCADE,
            CONSTRAINT fk_turns_user_message
                FOREIGN KEY (conversation_id, user_message_id, user_role)
                REFERENCES messages (conversation_id, message_id, role),
            CONSTRAINT uq_turns_conversation_user_message UNIQUE (conversation_id, user_message_id),
            CONSTRAINT ck_turns_turn_id_not_blank CHECK (turn_id ~ '\S'),
            CONSTRAINT ck_turns_status CHECK (status IN ('PROCESSING', 'FAILED', 'COMPLETED')),
            CONSTRAINT ck_turns_claim_token_not_blank
                CHECK (claim_token IS NULL OR claim_token ~ '\S'),
            -- A claim token exists exactly while the turn is PROCESSING.
            CONSTRAINT ck_turns_claim_token_iff_processing
                CHECK ((status = 'PROCESSING') = (claim_token IS NOT NULL))
        )
        """
    )

    op.execute(
        r"""
        CREATE TABLE citation_snapshots (
            message_id    TEXT    NOT NULL,
            position      INTEGER NOT NULL,
            title         TEXT    NOT NULL,
            source_name   TEXT    NOT NULL,
            source_type   TEXT    NOT NULL,
            source_uri    TEXT,
            page          INTEGER,
            evidence_text TEXT    NOT NULL,
            owner_role    TEXT GENERATED ALWAYS AS ('ASSISTANT') STORED,
            CONSTRAINT pk_citation_snapshots PRIMARY KEY (message_id, position),
            -- No FK to a Document or Chunk: a snapshot is history and must outlive
            -- the source's lifecycle. It hangs off an ASSISTANT message only.
            CONSTRAINT fk_citation_snapshots_message FOREIGN KEY (message_id, owner_role)
                REFERENCES messages (message_id, role) ON DELETE CASCADE,
            CONSTRAINT ck_citation_snapshots_position CHECK (position >= 1),
            CONSTRAINT ck_citation_snapshots_page CHECK (page IS NULL OR page >= 1),
            CONSTRAINT ck_citation_snapshots_title_not_blank CHECK (title ~ '\S'),
            CONSTRAINT ck_citation_snapshots_source_name_not_blank CHECK (source_name ~ '\S'),
            CONSTRAINT ck_citation_snapshots_source_type_not_blank CHECK (source_type ~ '\S'),
            CONSTRAINT ck_citation_snapshots_evidence_text_not_blank CHECK (evidence_text ~ '\S')
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE citation_snapshots")
    op.execute("DROP TABLE turns")
    op.execute("DROP TABLE messages")
    op.execute("DROP INDEX ix_conversations_owner_created")
    op.execute("DROP TABLE conversations")
