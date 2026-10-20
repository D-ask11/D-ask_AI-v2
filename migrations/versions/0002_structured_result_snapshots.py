"""Structured answers: the STRUCTURED_ANSWER result type and structured_result_snapshots.

Revision ID: 0002
Revises: 0001

Lets an assistant message record that its answer came from structured data rather
than from documents (`docs/design/structured-lookup-response-contract.md`,
`api-specification.md` §5.4, System-Architecture §6 / §30). Two changes, one
transaction:

    * `ck_messages_result_type` also admits 'STRUCTURED_ANSWER';
    * `structured_result_snapshots`: one row per STRUCTURED_ANSWER message, holding
      what the user was given and where it came from — the structured counterpart of
      `citation_snapshots`, with the same principle: a snapshot is history, so it has
      no foreign key to any source and leaves only with its message.

What the database enforces
    * a snapshot hangs off an ASSISTANT message, one per message, and leaves with it;
    * kind, status, source kind/name and freshness are non-blank; the schema version
      is >= 1; `query` and `data` are JSON objects, `cross_check` an object or NULL.

What it cannot say, and the transaction + domain reconstruction must keep
    * STRUCTURED_ANSWER has exactly one snapshot and no citation snapshot; the other
      two result types have none (child-row cardinality). `complete_turn` writes the
      message and its snapshot in ONE transaction and the reader re-validates with
      `AssistantResult(...)`, which refuses a mismatch;
    * the *vocabulary* of kind / status / freshness. It is deliberately not a CHECK
      list: a new kind of structured lookup must not need a migration, and the values
      are the producer's and the external contract's, not Conversation's.

Fidelity. `query` and `data` are `jsonb`: numbers read back unchanged below the
domain's float bound, and key order is not preserved (the domain value sorts keys, so
a result serializes the same before and after a round trip).

Cost. Re-adding the CHECK validates every existing `messages` row, which briefly
blocks writes to that table. It is a metadata-sized scan at this deployment's scale
(a handful of users); it is deliberately not `NOT VALID`, because the start-up schema
check requires every constraint to be validated.

Upgrade is a superset of 0001: a 0001-era release never writes the new type, so the
data written under 0001 is untouched. Start-up requires the exact revision, so a release
built for one revision refuses a database at the other (`EXPECTED_SCHEMA_REVISION`).

Downgrade restores 0001 **only if no STRUCTURED_ANSWER message exists** and refuses
(whole transaction rolled back) otherwise: it never deletes a stored answer and never
re-labels one as another type. Remove or export those rows deliberately first.
"""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE messages DROP CONSTRAINT ck_messages_result_type")
    op.execute(
        r"""
        ALTER TABLE messages ADD CONSTRAINT ck_messages_result_type
            CHECK (result_type IS NULL
                   OR result_type IN ('GROUNDED_ANSWER', 'INSUFFICIENT_EVIDENCE',
                                      'STRUCTURED_ANSWER'))
        """
    )
    op.execute(
        r"""
        CREATE TABLE structured_result_snapshots (
            message_id          TEXT        NOT NULL,
            schema_version      INTEGER     NOT NULL,
            kind                TEXT        NOT NULL,
            status              TEXT        NOT NULL,
            source_kind         TEXT        NOT NULL,
            source_name         TEXT        NOT NULL,
            source_organization TEXT,
            as_of               TIMESTAMPTZ NOT NULL,
            freshness           TEXT        NOT NULL,
            query               JSONB       NOT NULL,
            cross_check         JSONB,
            data                JSONB       NOT NULL,
            owner_role          TEXT GENERATED ALWAYS AS ('ASSISTANT') STORED,
            CONSTRAINT pk_structured_result_snapshots PRIMARY KEY (message_id),
            -- No FK to any source: a snapshot is history and must outlive the source's
            -- lifecycle. It hangs off an ASSISTANT message only.
            CONSTRAINT fk_structured_result_snapshots_message FOREIGN KEY (message_id, owner_role)
                REFERENCES messages (message_id, role) ON DELETE CASCADE,
            CONSTRAINT ck_structured_result_snapshots_schema_version CHECK (schema_version >= 1),
            CONSTRAINT ck_structured_result_snapshots_kind_not_blank CHECK (kind ~ '\S'),
            CONSTRAINT ck_structured_result_snapshots_status_not_blank CHECK (status ~ '\S'),
            CONSTRAINT ck_structured_result_snapshots_source_kind_not_blank
                CHECK (source_kind ~ '\S'),
            CONSTRAINT ck_structured_result_snapshots_source_name_not_blank
                CHECK (source_name ~ '\S'),
            CONSTRAINT ck_structured_result_snapshots_source_organization_not_blank
                CHECK (source_organization IS NULL OR source_organization ~ '\S'),
            CONSTRAINT ck_structured_result_snapshots_freshness_not_blank
                CHECK (freshness ~ '\S'),
            CONSTRAINT ck_structured_result_snapshots_query_object
                CHECK (jsonb_typeof(query) = 'object'),
            CONSTRAINT ck_structured_result_snapshots_data_object
                CHECK (jsonb_typeof(data) = 'object'),
            CONSTRAINT ck_structured_result_snapshots_cross_check_object
                CHECK (cross_check IS NULL OR jsonb_typeof(cross_check) = 'object')
        )
        """
    )


def downgrade() -> None:
    # Refuse, loudly and atomically, rather than delete or re-label a stored answer.
    op.execute(
        r"""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM messages WHERE result_type = 'STRUCTURED_ANSWER') THEN
                RAISE EXCEPTION
                    'cannot downgrade 0002: STRUCTURED_ANSWER messages exist; remove or export them first'
                    USING ERRCODE = 'restrict_violation';
            END IF;
        END
        $$
        """
    )
    op.execute("DROP TABLE structured_result_snapshots")
    op.execute("ALTER TABLE messages DROP CONSTRAINT ck_messages_result_type")
    op.execute(
        r"""
        ALTER TABLE messages ADD CONSTRAINT ck_messages_result_type
            CHECK (result_type IS NULL
                   OR result_type IN ('GROUNDED_ANSWER', 'INSUFFICIENT_EVIDENCE'))
        """
    )
