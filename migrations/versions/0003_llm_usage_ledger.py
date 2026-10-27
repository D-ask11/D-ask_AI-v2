"""LLM usage ledger: llm_usage_ledger, llm_price_versions, fx_rate_versions (M11-3, ADR-022).

Revision ID: 0003
Revises: 0002

Three append-only tables and the trigger that keeps them so. Nothing existing is altered
(no CHECK is re-validated, no conversation write is blocked) and nothing is seeded: a
price or an exchange rate is data an operator registers from an official source, and an
unverified one is worse than none (a call without a price is *unknown spend*, never free).

    llm_usage_ledger     one row per provider call, keyed by `call_id`. Facts only: the
                         tokens the provider reported, or none. NULL means "not reported";
                         0 is a count. No cost column — cost is derived from a price
                         version at read time (`dask.usage_ledger`).
    llm_price_versions   USD per 1M tokens per model, effective from an instant. A row is a
                         CHANGE (the provider's price changed; `supersedes_price_id` NULL)
                         or a CORRECTION (an entry error; names the row it fixes, same model
                         and `effective_from`, with a reason). Corrections never edit: the
                         wrong row stays and is superseded. One correction per row (no fork).
    fx_rate_versions     KRW per USD for the month containing `effective_from`; the same
                         CHANGE/CORRECTION shape.

Immutability, two layers
    * privileges (`deploy/postgres/02_grants.sql`): the runtime role holds SELECT, INSERT on
      the ledger and SELECT on the other two; UPDATE, DELETE, TRUNCATE are never granted;
    * `dask_forbid_modify()` triggers (row-level UPDATE/DELETE, statement-level TRUNCATE) on
      all three tables, which stop the owner role too. The owner can still drop a trigger —
      that is the operator's trust boundary, not the runtime's.

No sequence is created (the key is `call_id`), so the runtime role needs no sequence grant.

Downgrade refuses (whole transaction rolled back) while any of the three tables holds a
row: it never deletes a ledger entry or a registered price. Export or remove them
deliberately first.

Start-up requires the exact revision (`EXPECTED_SCHEMA_REVISION`): migrate first, then start
a release built for `0003`; a release built for `0002` refuses this database.
"""

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

_TABLES = ("llm_usage_ledger", "llm_price_versions", "fx_rate_versions")


def upgrade() -> None:
    op.execute(
        r"""
        CREATE FUNCTION dask_forbid_modify() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION '% is append-only: % is not allowed', TG_TABLE_NAME, TG_OP
                USING ERRCODE = 'restrict_violation';
        END
        $$
        """
    )
    op.execute("REVOKE ALL ON FUNCTION dask_forbid_modify() FROM PUBLIC")
    op.execute(
        r"""
        CREATE TABLE llm_usage_ledger (
            call_id       TEXT        NOT NULL,
            occurred_at   TIMESTAMPTZ NOT NULL,
            recorded_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
            request_id    TEXT,
            purpose       TEXT        NOT NULL,
            model         TEXT,
            outcome       TEXT        NOT NULL,
            usage_status  TEXT        NOT NULL,
            input_tokens  BIGINT,
            output_tokens BIGINT,
            cached_tokens BIGINT,
            CONSTRAINT pk_llm_usage_ledger PRIMARY KEY (call_id),
            CONSTRAINT ck_llm_usage_ledger_call_id CHECK (call_id ~ '^[0-9a-f]{32}$'),
            CONSTRAINT ck_llm_usage_ledger_request_id_not_blank
                CHECK (request_id IS NULL OR request_id ~ '\S'),
            CONSTRAINT ck_llm_usage_ledger_purpose
                CHECK (purpose IN ('GENERATION', 'CONTEXTUALIZE')),
            CONSTRAINT ck_llm_usage_ledger_model_name
                CHECK (model IS NULL OR model ~ '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,99}$'),
            CONSTRAINT ck_llm_usage_ledger_outcome CHECK (outcome IN ('SUCCEEDED', 'FAILED')),
            CONSTRAINT ck_llm_usage_ledger_usage_status
                CHECK (usage_status IN ('REPORTED', 'UNAVAILABLE', 'NO_RESPONSE')),
            -- Tokens exist exactly under REPORTED; otherwise all three are NULL (not 0).
            CONSTRAINT ck_llm_usage_ledger_tokens_shape
                CHECK ((usage_status = 'REPORTED')
                       = (input_tokens IS NOT NULL AND output_tokens IS NOT NULL)),
            CONSTRAINT ck_llm_usage_ledger_tokens_non_negative
                CHECK ((input_tokens IS NULL OR input_tokens >= 0)
                       AND (output_tokens IS NULL OR output_tokens >= 0)
                       AND (cached_tokens IS NULL OR cached_tokens >= 0)),
            CONSTRAINT ck_llm_usage_ledger_cached_within_input
                CHECK (cached_tokens IS NULL
                       OR (usage_status = 'REPORTED' AND cached_tokens <= input_tokens))
        )
        """
    )
    op.execute("CREATE INDEX ix_llm_usage_ledger_occurred_at ON llm_usage_ledger (occurred_at)")
    op.execute(
        "CREATE INDEX ix_llm_usage_ledger_model_occurred_at "
        "ON llm_usage_ledger (model, occurred_at)"
    )
    op.execute(
        r"""
        CREATE TABLE llm_price_versions (
            price_id                  TEXT          NOT NULL,
            model                     TEXT          NOT NULL,
            effective_from            TIMESTAMPTZ   NOT NULL,
            input_usd_per_mtok        NUMERIC(20,10) NOT NULL,
            cached_input_usd_per_mtok NUMERIC(20,10),
            output_usd_per_mtok       NUMERIC(20,10) NOT NULL,
            supersedes_price_id       TEXT,
            correction_reason         TEXT,
            source_url                TEXT          NOT NULL,
            source_checked_at         TIMESTAMPTZ   NOT NULL,
            entered_at                TIMESTAMPTZ   NOT NULL DEFAULT now(),
            CONSTRAINT pk_llm_price_versions PRIMARY KEY (price_id),
            CONSTRAINT uq_llm_price_versions_identity UNIQUE (price_id, model, effective_from),
            -- A row can be corrected once: the chain is a line, never a fork.
            CONSTRAINT uq_llm_price_versions_supersedes UNIQUE (supersedes_price_id),
            -- A correction fixes a row of the same model and the same window start.
            CONSTRAINT fk_llm_price_versions_supersedes
                FOREIGN KEY (supersedes_price_id, model, effective_from)
                REFERENCES llm_price_versions (price_id, model, effective_from),
            CONSTRAINT ck_llm_price_versions_price_id CHECK (price_id ~ '^[0-9a-f]{32}$'),
            CONSTRAINT ck_llm_price_versions_model_name
                CHECK (model ~ '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,99}$'),
            CONSTRAINT ck_llm_price_versions_rates_non_negative
                CHECK (input_usd_per_mtok >= 0 AND output_usd_per_mtok >= 0
                       AND (cached_input_usd_per_mtok IS NULL OR cached_input_usd_per_mtok >= 0)),
            CONSTRAINT ck_llm_price_versions_correction_reason
                CHECK ((supersedes_price_id IS NULL AND correction_reason IS NULL)
                       OR (supersedes_price_id IS NOT NULL AND correction_reason IS NOT NULL
                           AND correction_reason ~ '\S')),
            CONSTRAINT ck_llm_price_versions_source_url CHECK (source_url ~ '^https://\S+$')
        )
        """
    )
    # Two real price changes cannot start at the same instant for one model.
    op.execute(
        "CREATE UNIQUE INDEX uq_llm_price_versions_change_start "
        "ON llm_price_versions (model, effective_from) WHERE supersedes_price_id IS NULL"
    )
    op.execute(
        r"""
        CREATE TABLE fx_rate_versions (
            rate_id             TEXT          NOT NULL,
            krw_per_usd         NUMERIC(20,8) NOT NULL,
            effective_from      TIMESTAMPTZ   NOT NULL,
            supersedes_rate_id  TEXT,
            correction_reason   TEXT,
            source_url          TEXT          NOT NULL,
            source_checked_at   TIMESTAMPTZ   NOT NULL,
            entered_at          TIMESTAMPTZ   NOT NULL DEFAULT now(),
            CONSTRAINT pk_fx_rate_versions PRIMARY KEY (rate_id),
            CONSTRAINT uq_fx_rate_versions_identity UNIQUE (rate_id, effective_from),
            CONSTRAINT uq_fx_rate_versions_supersedes UNIQUE (supersedes_rate_id),
            CONSTRAINT fk_fx_rate_versions_supersedes
                FOREIGN KEY (supersedes_rate_id, effective_from)
                REFERENCES fx_rate_versions (rate_id, effective_from),
            CONSTRAINT ck_fx_rate_versions_rate_id CHECK (rate_id ~ '^[0-9a-f]{32}$'),
            CONSTRAINT ck_fx_rate_versions_rate_positive CHECK (krw_per_usd > 0),
            CONSTRAINT ck_fx_rate_versions_correction_reason
                CHECK ((supersedes_rate_id IS NULL AND correction_reason IS NULL)
                       OR (supersedes_rate_id IS NOT NULL AND correction_reason IS NOT NULL
                           AND correction_reason ~ '\S')),
            CONSTRAINT ck_fx_rate_versions_source_url CHECK (source_url ~ '^https://\S+$')
        )
        """
    )
    op.execute(
        "CREATE UNIQUE INDEX uq_fx_rate_versions_change_start "
        "ON fx_rate_versions (effective_from) WHERE supersedes_rate_id IS NULL"
    )
    for table in _TABLES:
        op.execute(
            f"CREATE TRIGGER trg_{table}_no_modify BEFORE UPDATE OR DELETE ON {table} "
            "FOR EACH ROW EXECUTE FUNCTION dask_forbid_modify()"
        )
        op.execute(
            f"CREATE TRIGGER trg_{table}_no_truncate BEFORE TRUNCATE ON {table} "
            "FOR EACH STATEMENT EXECUTE FUNCTION dask_forbid_modify()"
        )


def downgrade() -> None:
    # Refuse, loudly and atomically, rather than delete a ledger entry or a registered price.
    op.execute(
        r"""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM llm_usage_ledger)
               OR EXISTS (SELECT 1 FROM llm_price_versions)
               OR EXISTS (SELECT 1 FROM fx_rate_versions) THEN
                RAISE EXCEPTION
                    'cannot downgrade 0003: the usage ledger or a registered price/rate holds rows; export them first'
                    USING ERRCODE = 'restrict_violation';
            END IF;
        END
        $$
        """
    )
    for table in reversed(_TABLES):
        op.execute(f"DROP TABLE {table}")
    op.execute("DROP FUNCTION dask_forbid_modify()")
